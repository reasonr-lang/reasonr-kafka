package kafka

import (
	"context"
	"fmt"
	"sync"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/reasonr-lang/reasonr-engine/port"
)

// Hub is the link of the notification hub over Kafka (port.HubLink,
// compiler plan 0049): a message to every instance is a record of one
// topic, which each instance reads from its end with no consumer group,
// so every instance gets every message. It carries the notifications to
// other actors, the forgotten subjects, the rollouts and the change feed
// the gateways rerun live queries on, without a hub of the main store.
// Delivery is at most once, as the contract allows: an instance reading
// again starts from the topic's end.
type Hub struct {
	// Producer writes the messages; Open is the connection's settings for
	// the reader each Listen opens.
	Producer *kgo.Client
	Open     func(opts ...kgo.Opt) (*kgo.Client, error)
	Topic    string
	// Settings create the topic if there is none (create_topics); nil — it
	// must exist.
	Settings *port.TopicSettings

	once    sync.Once
	ready   error
	mu      sync.Mutex
	readers []*kgo.Client
	cancel  []context.CancelFunc
}

var _ port.HubLink = (*Hub)(nil)

// DefaultHubTopic is the hub's topic when none is set.
const DefaultHubTopic = "reasonr.hub"

func (h *Hub) topic() string {
	if h.Topic == "" {
		return DefaultHubTopic
	}
	return h.Topic
}

// ensure creates the topic once, when its settings are given.
func (h *Hub) ensure(ctx context.Context) error {
	h.once.Do(func() {
		if h.Settings == nil {
			return
		}
		found, err := describeTopics(ctx, h.Producer, []string{h.topic()})
		if err == nil && found[h.topic()] == 0 {
			err = newTopics(ctx, h.Producer, []string{h.topic()}, *h.Settings)
		}
		h.ready = err
	})
	return h.ready
}

// Send writes a message for every instance, this one included.
func (h *Hub) Send(ctx context.Context, msg []byte) error {
	if err := h.ensure(ctx); err != nil {
		return err
	}
	return produce(ctx, h.Producer, []*kgo.Record{{Topic: h.topic(), Value: msg}})
}

// Listen starts reading the topic from its end and returns once the
// reader holds the end offsets: a message sent after it is delivered;
// deliver gets each message in turn.
func (h *Hub) Listen(ctx context.Context, deliver func(msg []byte)) error {
	if err := h.ensure(ctx); err != nil {
		return err
	}
	ends, err := endOffsets(ctx, h.Producer, h.topic())
	if err != nil {
		return fmt.Errorf("kafka hub: %w", err)
	}
	parts := map[int32]kgo.Offset{}
	for p, off := range ends {
		parts[p] = kgo.NewOffset().At(off)
	}
	r, err := h.Open(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{h.topic(): parts}))
	if err != nil {
		return err
	}
	lctx, cancel := context.WithCancel(context.Background())
	go func() {
		for {
			fs := r.PollFetches(lctx)
			if lctx.Err() != nil || fs.IsClientClosed() {
				return
			}
			fs.EachRecord(func(rec *kgo.Record) { deliver(rec.Value) })
		}
	}()
	h.mu.Lock()
	h.readers, h.cancel = append(h.readers, r), append(h.cancel, cancel)
	h.mu.Unlock()
	return nil
}

// endOffsets are the next offsets of a topic's partitions.
func endOffsets(ctx context.Context, c *kgo.Client, topic string) (map[int32]int64, error) {
	found, err := describeTopics(ctx, c, []string{topic})
	if err != nil {
		return nil, err
	}
	n := found[topic]
	if n == 0 {
		return nil, fmt.Errorf("the topic %s does not exist", topic)
	}
	req := kmsg.NewPtrListOffsetsRequest()
	req.ReplicaID = -1
	rt := kmsg.NewListOffsetsRequestTopic()
	rt.Topic = topic
	for p := range n {
		rp := kmsg.NewListOffsetsRequestTopicPartition()
		rp.Partition, rp.Timestamp = int32(p), -1 // the latest
		rt.Partitions = append(rt.Partitions, rp)
	}
	req.Topics = append(req.Topics, rt)
	shards := c.RequestSharded(ctx, req)
	out := map[int32]int64{}
	for _, sh := range shards {
		if sh.Err != nil {
			return nil, sh.Err
		}
		for _, t := range sh.Resp.(*kmsg.ListOffsetsResponse).Topics {
			for _, p := range t.Partitions {
				if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
					return nil, fmt.Errorf("partition %d: %w", p.Partition, err)
				}
				out[p.Partition] = p.Offset
			}
		}
	}
	if len(out) != n {
		return nil, fmt.Errorf("the end offsets of %d of %d partitions", len(out), n)
	}
	return out, nil
}

// Close stops the readers and the producer.
func (h *Hub) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, c := range h.cancel {
		c()
	}
	for _, r := range h.readers {
		r.Close()
	}
	h.readers, h.cancel = nil, nil
	h.Producer.Close()
	return nil
}
