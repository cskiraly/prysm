package pubsub

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// The per-topic push degree: a topic with its own degree pushes to that many mesh peers and
// announces to the rest; every other topic, a negative degree and a call without a topic keep
// the node's degree.
func TestPhaseTopicDegree(t *testing.T) {
	topicDegree := func(topic string) (int, bool) {
		switch topic {
		case "agg":
			return 4, true
		case "pull":
			return 0, true
		case "neg":
			return -1, true
		}
		return 0, false
	}
	mesh := make(map[peer.ID]struct{})
	for i := range 8 {
		mesh[peer.ID(fmt.Sprintf("p%d", i))] = struct{}{}
	}
	all := func() map[peer.ID]struct{} {
		m := make(map[peer.ID]struct{}, len(mesh))
		for p := range mesh {
			m[p] = struct{}{}
		}
		return m
	}
	for _, c := range []struct {
		topic      string
		set        bool
		wantPushed int
	}{
		{"agg", true, 4},
		{"pull", true, 0},
		{"votes", true, 2},
		{"neg", true, 2},
		{"", true, 2},
		{"agg", false, 2}, // the control: without the option, every topic keeps the node's degree
	} {
		t.Run(fmt.Sprintf("%s set=%v", c.topic, c.set), func(t *testing.T) {
			pf := &phaseForwarding{degree: 2, fixedBudget: true}
			if c.set {
				pf.topicDegree = topicDegree
			}
			gs := testHaveRouter()
			mid := "m-" + c.topic
			tosend := all()
			announce := pf.trimTopic(gs, c.topic, mid, computeChecksum(mid), mesh, tosend, false)
			if len(tosend) != c.wantPushed || len(announce) != len(mesh)-c.wantPushed {
				t.Fatalf("pushed %d and announced %d, want %d and %d", len(tosend), len(announce), c.wantPushed, len(mesh)-c.wantPushed)
			}
			if c.topic == "" {
				tosend2 := all()
				if announce2 := pf.trim(gs, mid, computeChecksum(mid), mesh, tosend2, false); len(tosend2) != len(tosend) || len(announce2) != len(announce) {
					t.Fatalf("trim pushed %d and announced %d, trimTopic with no topic %d and %d", len(tosend2), len(announce2), len(tosend), len(announce))
				}
			}
		})
	}
}

// The per-topic ask wait: an id of a topic with its own wait may be asked again only after
// that wait, an id of another topic after the node's window, and the heartbeat expires each
// id's ask at its own wait and then drops the id's recorded wait.
func TestIWantTopicWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gs := &GossipSubRouter{
			iwantAsked:  make(map[string]time.Time),
			iwantWindow: 400 * time.Millisecond,
		}
		opt := WithIWantTopicWindow(func(topic string) (time.Duration, bool) {
			switch topic {
			case "agg":
				return 80 * time.Millisecond, true
			case "zero":
				return 0, true
			}
			return 0, false
		})
		if err := opt(&PubSub{rt: gs}); err != nil {
			t.Fatal(err)
		}
		p, q := peer.ID("a"), peer.ID("b")
		ask := func(mid, topic string, from peer.ID) bool {
			gs.noteIWantTopic(mid, topic)
			return gs.iwantAllowed(mid, from)
		}
		if !ask("a1", "agg", p) || !ask("v1", "votes", p) || !ask("z1", "zero", p) {
			t.Fatal("a first ask was refused")
		}
		if got := gs.iwantWindowOf("a1"); got != 80*time.Millisecond {
			t.Fatalf("a1's wait %v, want 80ms", got)
		}
		if got := gs.iwantWindowOf("v1"); got != 400*time.Millisecond {
			t.Fatalf("v1's wait %v, want the node's 400ms", got)
		}
		if got := gs.iwantWindowOf("z1"); got != 400*time.Millisecond {
			t.Fatalf("z1's wait %v, want the node's 400ms (a zero wait is ignored)", got)
		}
		time.Sleep(79 * time.Millisecond)
		if ask("a1", "agg", q) {
			t.Fatal("a1 asked again within its 80 ms")
		}
		time.Sleep(2 * time.Millisecond) // 81 ms
		if !ask("a1", "agg", q) {
			t.Fatal("a1 refused after its 80 ms")
		}
		if ask("v1", "votes", q) {
			t.Fatal("v1 asked again within the node's 400 ms")
		}
		time.Sleep(320 * time.Millisecond) // 401 ms after v1's ask, 320 ms after a1's second
		if !ask("v1", "votes", q) {
			t.Fatal("v1 refused after the node's 400 ms")
		}
		// The heartbeat: a1's second ask (320 ms old) has passed its 80 ms and goes, with its
		// recorded wait; v1's second ask (0 ms old) stays; z1's (401 ms old) has passed the node's
		// 400 ms and goes.
		gs.clearIWantAsked()
		if _, ok := gs.iwantAsked["a1"]; ok {
			t.Fatal("a1's ask outlived its 80 ms at the heartbeat")
		}
		if _, ok := gs.iwantWin["a1"]; ok {
			t.Fatal("a1's recorded wait outlived its ask")
		}
		if _, ok := gs.iwantAsked["v1"]; !ok {
			t.Fatal("v1's fresh ask expired at the heartbeat")
		}
		if _, ok := gs.iwantAsked["z1"]; ok {
			t.Fatal("z1's ask outlived the node's 400 ms")
		}
		if len(gs.iwantWin) != 0 {
			t.Fatalf("recorded waits left: %v", gs.iwantWin)
		}
	})
}

// Without WithIWantTopicWindow, noting a topic records nothing and every id keeps the node's
// window: the control for the test above.
func TestIWantTopicWindowUnset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gs := &GossipSubRouter{
			iwantAsked:  make(map[string]time.Time),
			iwantWindow: 400 * time.Millisecond,
		}
		gs.noteIWantTopic("a1", "agg")
		if !gs.iwantAllowed("a1", peer.ID("a")) {
			t.Fatal("first ask refused")
		}
		time.Sleep(81 * time.Millisecond)
		if gs.iwantAllowed("a1", peer.ID("b")) {
			t.Fatal("a1 asked again within the node's 400 ms without per-topic waits")
		}
		if gs.iwantWin != nil || gs.iwantWindowOf("a1") != 400*time.Millisecond {
			t.Fatal("a wait was recorded without the option")
		}
	})
}

// The options refuse what they cannot act on.
func TestTopicValueOptionsRefuse(t *testing.T) {
	gs := &GossipSubRouter{}
	if err := WithPhaseTopicDegree(func(string) (int, bool) { return 1, true })(&PubSub{rt: gs}); err == nil {
		t.Fatal("per-topic degree accepted without phase forwarding")
	}
	gs.phaseForward = &phaseForwarding{degree: 2}
	if err := WithPhaseTopicDegree(nil)(&PubSub{rt: gs}); err == nil {
		t.Fatal("per-topic degree accepted a nil function")
	}
	if err := WithPhaseTopicDegree(func(string) (int, bool) { return 1, true })(&PubSub{rt: gs}); err != nil || gs.phaseForward.topicDegree == nil {
		t.Fatalf("per-topic degree not set: %v", err)
	}
	if err := WithIWantTopicWindow(nil)(&PubSub{rt: gs}); err == nil {
		t.Fatal("per-topic wait accepted a nil function")
	}
}
