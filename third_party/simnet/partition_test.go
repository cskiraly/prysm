//go:build go1.25

package simnet

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// partitionRun runs a fixed schedule of packets among n nodes, in one bubble (parts 0: one Simnet,
// no exchange) or in parts partitions (node i in partition i%parts) with windows of w, and returns
// each packet's receive time since the bubbles' start, with the exchange's stats. Each node sends
// 40 rounds, 100-1,400 B a packet: heavy, a packet to every other node in each round, which queues
// in the links; light, one packet to one other node in each round, which never waits in its uplink.
func partitionRun(t *testing.T, n, parts int, w time.Duration, heavy bool) (map[string]time.Duration, ExchangeStats) {
	t.Helper()
	addr := func(i int) *net.UDPAddr { return &net.UDPAddr{IP: IntToPublicIPv4(i), Port: 8000} }
	idx := func(a net.Addr) int {
		ip := a.(*net.UDPAddr).IP.To4()
		return (int(ip[1])<<16 | int(ip[2])<<8 | int(ip[3])) - 1
	}
	// Latencies from 10 ms to about 13.5 ms, different for each ordered pair down to the microsecond,
	// so that no two packets reach a link at the same instant.
	lat := func(p *Packet) time.Duration {
		i, j := idx(p.From), idx(p.To)
		return 10*time.Millisecond + time.Duration((i*7919+j*104729)%3500)*time.Microsecond + time.Duration(i*31+j*17)*time.Nanosecond
	}
	ls := NodeBiDiLinkSettings{
		Downlink: LinkSettings{BitsPerSecond: 20 * oneMbps},
		Uplink:   LinkSettings{BitsPerSecond: 20 * oneMbps},
	}
	var mu sync.Mutex
	got := map[string]time.Duration{}
	body := func(t *testing.T, nw *Simnet, mine []int) {
		start := time.Now()
		conns := map[int]*SimConn{}
		for _, i := range mine {
			conns[i] = nw.NewEndpoint(addr(i), ls)
		}
		nw.Start()
		var wg sync.WaitGroup
		for _, i := range mine {
			c := conns[i]
			wg.Add(2)
			go func() { // the receiver
				defer wg.Done()
				buf := make([]byte, 2048)
				for {
					m, _, err := c.ReadFrom(buf)
					if err != nil {
						return
					}
					var key string
					for k, b := range buf[:m] {
						if b == ' ' {
							key = string(buf[:k])
							break
						}
					}
					mu.Lock()
					got[key] = time.Since(start)
					mu.Unlock()
				}
			}()
			// The sender, each packet at an instant of its own. Where a packet reaches a link at the
			// instant the link's timer fires, the link's select picks one at random, so a bubble does
			// not always repeat its own times under the heavy schedule; that race is simnet's.
			go func() {
				defer wg.Done()
				for k := range 40 {
					for j := range n {
						if j == i || (!heavy && j != (i+1+k%(n-1))%n) {
							continue
						}
						time.Sleep(time.Until(start.Add(time.Duration(k)*2300*time.Microsecond + time.Duration(i)*370*time.Microsecond + time.Duration(j)*41*time.Microsecond)))
						key := fmt.Sprintf("%d>%d#%d", i, j, k)
						msg := make([]byte, 100+(i*131+j*71+k*29)%1300)
						copy(msg, key+" ")
						if _, err := c.WriteTo(msg, addr(j)); err != nil {
							t.Errorf("write %s: %v", key, err)
						}
					}
				}
			}()
		}
		time.Sleep(time.Until(start.Add(400 * time.Millisecond)))
		for _, c := range conns {
			_ = c.Close()
		}
		nw.Close()
		wg.Wait()
	}
	if parts == 0 {
		synctest.Test(t, func(t *testing.T) {
			all := make([]int, n)
			for i := range all {
				all[i] = i
			}
			body(t, &Simnet{LatencyFunc: lat}, all)
		})
		return got, ExchangeStats{}
	}
	x := NewExchange(parts, w, func(a net.Addr) int {
		ua, ok := a.(*net.UDPAddr)
		if !ok {
			return -1
		}
		return idx(ua) % parts
	})
	var pw sync.WaitGroup
	for p := range parts {
		pw.Add(1)
		go func() {
			defer pw.Done()
			synctest.Test(t, func(t *testing.T) {
				var mine []int
				for i := p; i < n; i += parts {
					mine = append(mine, i)
				}
				body(t, &Simnet{LatencyFunc: lat, Exchange: x, Part: p}, mine)
			})
		}()
	}
	pw.Wait()
	return got, x.Stats()
}

// TestPartitionExactTimes: under the light schedule, a network split into partitions, each in its own
// bubble, receives every packet at the time one bubble does, when the window is below every latency
// between partitions.
func TestPartitionExactTimes(t *testing.T) {
	const n = 6
	ref, _ := partitionRun(t, n, 0, 0, false)
	if want := n * 40; len(ref) != want {
		t.Fatalf("reference: %d packets received, want %d", len(ref), want)
	}
	for _, parts := range []int{1, 2, 3} {
		got, st := partitionRun(t, n, parts, 9*time.Millisecond, false)
		if st.Early != 0 || st.Late != 0 || st.Dropped != 0 || st.Windows < 40 {
			t.Fatalf("%d partitions: stats %+v", parts, st)
		}
		for k, at := range ref {
			if got[k] != at {
				t.Fatalf("%d partitions: packet %s received at %v, one bubble at %v", parts, k, got[k], at)
			}
		}
		if len(got) != len(ref) || st.Crossed != int64(crossing(ref, parts)) {
			t.Fatalf("%d partitions: %d packets received (one bubble %d), crossed %d (want %d)", parts, len(got), len(ref), st.Crossed, crossing(ref, parts))
		}
		t.Logf("%d partitions: %d packets at one bubble's times, %d crossed, %d windows, waited %v", parts, len(got), st.Crossed, st.Windows, st.Waited)
	}
}

// TestPartitionNoLateDelivery: under the heavy schedule, every packet arrives, none is delivered
// after its due time and none crosses within a window; with a window above the smallest latency
// between partitions, the exchange counts packets due within a window and delivered late.
func TestPartitionNoLateDelivery(t *testing.T) {
	const n = 6
	for _, parts := range []int{2, 3} {
		got, st := partitionRun(t, n, parts, 9*time.Millisecond, true)
		if want := n * (n - 1) * 40; len(got) != want || st.Early != 0 || st.Late != 0 || st.Dropped != 0 || st.Crossed != int64(crossing(got, parts)) {
			t.Fatalf("%d partitions: %d packets received of %d, stats %+v, want crossed %d", parts, len(got), want, st, crossing(got, parts))
		}
		t.Logf("%d partitions: %d packets, %d crossed, %d windows, none early or late", parts, len(got), st.Crossed, st.Windows)
	}
	// The control: a window above the smallest latency between partitions.
	if _, st := partitionRun(t, n, 2, 12*time.Millisecond, true); st.Early == 0 || st.Late == 0 {
		t.Fatalf("window 12 ms over latencies from 10 ms: early %d, late %d (want both above 0)", st.Early, st.Late)
	} else {
		t.Logf("control, window 12 ms: %d packets due within a window, %d delivered late", st.Early, st.Late)
	}
}

// crossing counts the packets in got that go from one partition to another.
func crossing(got map[string]time.Duration, parts int) int {
	c := 0
	for k := range got {
		var i, j, r int
		_, _ = fmt.Sscanf(k, "%d>%d#%d", &i, &j, &r)
		if i%parts != j%parts {
			c++
		}
	}
	return c
}

// TestPartitionMeet: partitions meet at shared instants, on the barrier grid (kW - 1ns) and off it;
// only the lowest running partition runs its fn, while every partition is at the same instant; and a
// partition that has left does not hold a later meeting up.
func TestPartitionMeet(t *testing.T) {
	const parts = 3
	w := 9 * time.Millisecond
	x := NewExchange(parts, w, func(net.Addr) int { return 0 })
	at := []time.Duration{5 * time.Millisecond, 2*w - time.Nanosecond, 50 * time.Millisecond}
	var mu sync.Mutex
	led := map[int][]int{}    // meeting -> partitions whose fn ran
	when := map[int][]int64{} // meeting -> each partition's clock on arrival
	var pw sync.WaitGroup
	for p := range parts {
		pw.Add(1)
		go func() {
			defer pw.Done()
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				nw := &Simnet{LatencyFunc: StaticLatency(10 * time.Millisecond), Exchange: x, Part: p}
				nw.Start()
				for m, d := range at {
					if p == 2 && m == 2 {
						break // partition 2 leaves before the third meeting
					}
					time.Sleep(time.Until(start.Add(d)))
					synctest.Wait()
					mu.Lock()
					when[m] = append(when[m], int64(time.Since(start)))
					mu.Unlock()
					x.Meet(p, func() {
						mu.Lock()
						led[m] = append(led[m], p)
						mu.Unlock()
					})
				}
				nw.Close()
			})
		}()
	}
	pw.Wait()
	for m, d := range at {
		want := parts
		if m == 2 {
			want = parts - 1
		}
		if len(led[m]) != 1 || led[m][0] != 0 || len(when[m]) != want {
			t.Fatalf("meeting %d: led by %v, arrivals %v (want led by [0], %d arrivals)", m, led[m], when[m], want)
		}
		for _, c := range when[m] {
			if time.Duration(c) != d {
				t.Fatalf("meeting %d at %v: a partition arrived at %v", m, d, time.Duration(c))
			}
		}
	}
	t.Logf("meetings at %v: each led by partition 0 with every running partition at the same instant; stats %+v", at, x.Stats())
}
