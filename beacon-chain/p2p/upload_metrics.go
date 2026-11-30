package p2p

import (
	"sync"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// The bytes the node wrote to its gossipsub streams, as the router reports each RPC it wrote, after
// every queue filter and cancel: an RPC dropped from a queue never counts. Frames are messages, sent
// unasked or answering an IWANT; a frame's bytes include its field's tag and length. The frames, the
// control and the framing add up to the bytes written.
var (
	uploadFrameBytes = prometheus.NewDesc(
		"p2p_pubsub_written_frame_bytes_total",
		"Bytes of the message frames the node wrote to its gossipsub streams, by topic and class (all: the router does not tell a message sent unasked from one answering an IWANT).",
		[]string{"topic", "class"}, nil,
	)
	uploadFrames = prometheus.NewDesc(
		"p2p_pubsub_written_frames_total",
		"Message frames the node wrote to its gossipsub streams, by topic and class (all: the router does not tell a message sent unasked from one answering an IWANT).",
		[]string{"topic", "class"}, nil,
	)
	uploadControlBytes = prometheus.NewDesc(
		"p2p_pubsub_written_control_bytes_total",
		"Bytes of gossipsub control the node wrote, over all topics, by kind (ihave, iwant, idontwant, graft_prune). With segmented payload gossip on, ihave also carries the segment path's offers, iwant its asks, and idontwant its holdings.",
		[]string{"kind"}, nil,
	)
	uploadFramingBytes = prometheus.NewDesc(
		"p2p_pubsub_written_framing_bytes_total",
		"The rest of the node's gossipsub writes: length prefixes, subscriptions, partial messages, extensions and the RPCs' own framing.",
		nil, nil,
	)
	uploadWrites = prometheus.NewDesc(
		"p2p_pubsub_writes_total",
		"Writes to the node's gossipsub streams.",
		nil, nil,
	)
	uploadBytes = prometheus.NewDesc(
		"p2p_pubsub_written_bytes_total",
		"All bytes the node wrote to its gossipsub streams.",
		nil, nil,
	)
)

// uploadClass is the one class the frames are exported under: the router's report of a write does
// not say whether a message went unasked or answered an IWANT.
const uploadClass = "all"

// topicUpload is the message frames written on one topic.
type topicUpload struct {
	frames, bytes int64
}

// uploadStat is the totals of the writes: control by kind, the rest of the framing, the writes and
// all their bytes.
type uploadStat struct {
	ihave, iwant, idontwant, graftPrune int64
	other, writes, all                  int64
}

// uploadSource is a count of written bytes, its totals and its frames by topic read together.
type uploadSource interface {
	uploadSnapshot() (uploadStat, map[string]topicUpload)
}

// uploadTracer counts the RPCs the router wrote. The router reports a write from the writer of the
// peer's stream, so the counts are taken under a lock.
type uploadTracer struct {
	mu      sync.Mutex
	stat    uploadStat
	byTopic map[string]topicUpload
}

var _ pubsub.RawTracer = (*uploadTracer)(nil)

func newUploadTracer() *uploadTracer {
	return &uploadTracer{byTopic: make(map[string]topicUpload)}
}

// fieldBytes is the size of a length-delimited field number num whose value is n bytes.
func fieldBytes(num protowire.Number, n int) int64 {
	return int64(protowire.SizeTag(num) + protowire.SizeBytes(n))
}

// SendRPCCompleted counts an RPC the router wrote: its bytes with their length prefix, its messages
// by topic and its control by kind, the rest as framing.
func (u *uploadTracer) SendRPCCompleted(rpc *pubsub.RPC, _ peer.ID, _ time.Duration) {
	all := int64(protowire.SizeBytes(proto.Size(&rpc.RPC)))
	var ihave, iwant, idontwant, graftPrune int64
	if c := rpc.Control; c != nil {
		for _, m := range c.GetIhave() {
			ihave += fieldBytes(1, proto.Size(m))
		}
		for _, m := range c.GetIwant() {
			iwant += fieldBytes(2, proto.Size(m))
		}
		for _, m := range c.GetGraft() {
			graftPrune += fieldBytes(3, proto.Size(m))
		}
		for _, m := range c.GetPrune() {
			graftPrune += fieldBytes(4, proto.Size(m))
		}
		for _, m := range c.GetIdontwant() {
			idontwant += fieldBytes(5, proto.Size(m))
		}
	}
	frames := make([]int64, len(rpc.Publish))
	var framed int64
	for i, m := range rpc.Publish {
		frames[i] = fieldBytes(2, proto.Size(m))
		framed += frames[i]
	}

	u.mu.Lock()
	defer u.mu.Unlock()
	for i, m := range rpc.Publish {
		tu := u.byTopic[m.GetTopic()]
		tu.frames++
		tu.bytes += frames[i]
		u.byTopic[m.GetTopic()] = tu
	}
	u.stat.ihave += ihave
	u.stat.iwant += iwant
	u.stat.idontwant += idontwant
	u.stat.graftPrune += graftPrune
	u.stat.other += all - framed - ihave - iwant - idontwant - graftPrune
	u.stat.writes++
	u.stat.all += all
}

// uploadSnapshot returns the totals and the frames by topic, read together.
func (u *uploadTracer) uploadSnapshot() (uploadStat, map[string]topicUpload) {
	u.mu.Lock()
	defer u.mu.Unlock()
	byTopic := make(map[string]topicUpload, len(u.byTopic))
	for topic, tu := range u.byTopic {
		byTopic[topic] = tu
	}
	return u.stat, byTopic
}

// The rest of the router's reports count nothing.

func (*uploadTracer) AddPeer(peer.ID, protocol.ID)             {}
func (*uploadTracer) RemovePeer(peer.ID)                       {}
func (*uploadTracer) OnNewOutboundStream(peer.ID, protocol.ID) {}
func (*uploadTracer) OnClosedOutboundStream(peer.ID)           {}
func (*uploadTracer) Join(string)                              {}
func (*uploadTracer) Leave(string)                             {}
func (*uploadTracer) Graft(peer.ID, string)                    {}
func (*uploadTracer) Prune(peer.ID, string)                    {}
func (*uploadTracer) ValidateMessage(*pubsub.Message)          {}
func (*uploadTracer) DeliverMessage(*pubsub.Message)           {}
func (*uploadTracer) RejectMessage(*pubsub.Message, string)    {}
func (*uploadTracer) DuplicateMessage(*pubsub.Message)         {}
func (*uploadTracer) ThrottlePeer(peer.ID)                     {}
func (*uploadTracer) RecvRPC(*pubsub.RPC)                      {}
func (*uploadTracer) SendRPC(*pubsub.RPC, peer.ID)             {}
func (*uploadTracer) DropRPC(*pubsub.RPC, peer.ID)             {}
func (*uploadTracer) UndeliverableMessage(*pubsub.Message)     {}

// uploadCollector exports the written bytes of the node's running router, with the segment path on
// or off. It is registered once; a service points it at its router's count once the router is
// built, and its Stop clears it if it is still the one exported.
type uploadCollector struct {
	mu  sync.Mutex
	src uploadSource
}

var uploadBytesCollector = &uploadCollector{}

func init() {
	prometheus.MustRegister(uploadBytesCollector)
}

func (c *uploadCollector) set(src uploadSource) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.src = src
}

// clear stops exporting src, if it is the one exported.
func (c *uploadCollector) clear(src uploadSource) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.src == src {
		c.src = nil
	}
}

func (c *uploadCollector) source() uploadSource {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.src
}

// Describe sends every metric the collector sends.
func (*uploadCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{uploadFrameBytes, uploadFrames, uploadControlBytes, uploadFramingBytes, uploadWrites, uploadBytes} {
		ch <- d
	}
}

// Collect reads the router's counts and sends them, none before a router is built.
func (c *uploadCollector) Collect(ch chan<- prometheus.Metric) {
	src := c.source()
	if src == nil {
		return
	}
	counter := func(d *prometheus.Desc, v int64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, float64(v), labels...)
	}
	s, byTopic := src.uploadSnapshot() // one snapshot, so the series add up within a scrape
	for topic, tu := range byTopic {
		counter(uploadFrameBytes, tu.bytes, topic, uploadClass)
		counter(uploadFrames, tu.frames, topic, uploadClass)
	}
	counter(uploadControlBytes, s.ihave, "ihave")
	counter(uploadControlBytes, s.iwant, "iwant")
	counter(uploadControlBytes, s.idontwant, "idontwant")
	counter(uploadControlBytes, s.graftPrune, "graft_prune")
	counter(uploadFramingBytes, s.other)
	counter(uploadWrites, s.writes)
	counter(uploadBytes, s.all)
}
