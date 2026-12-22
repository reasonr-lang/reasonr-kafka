package kafka

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/reasonr-lang/reasonr-engine/port"
)

var _ port.Subscriber = (*Publisher)(nil)

var errNoReader = errors.New("kafka: the bus has no reader (Publisher.Open)")

// Subscribe reads topics as the consumer group group (port.Subscriber,
// compiler plan 0050): a record's ce_* headers and value make the message;
// its offset is committed once handle took it, and a record whose handle
// failed is handed again after a pause, so the order per key holds.
func (p *Publisher) Subscribe(ctx context.Context, group string, topics []string, handle func(ctx context.Context, m *port.Message, id string) error) error {
	if p.Open == nil {
		return errNoReader
	}
	c, err := p.Open(kgo.ConsumerGroup(group), kgo.ConsumeTopics(topics...), kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return err
	}
	defer c.Close()
	for {
		fs := c.PollFetches(ctx)
		if ctx.Err() != nil || fs.IsClientClosed() {
			return nil
		}
		var failed error
		fs.EachError(func(_ string, _ int32, err error) { failed = err })
		if failed != nil {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
			}
			continue
		}
		var done []*kgo.Record
		fs.EachRecord(func(r *kgo.Record) {
			if ctx.Err() != nil {
				return
			}
			m, id := message(r)
			for wait := 100 * time.Millisecond; ; wait = min(2*wait, 10*time.Second) {
				if err := handle(ctx, m, id); err == nil || ctx.Err() != nil {
					break
				}
				select {
				case <-ctx.Done():
				case <-time.After(wait):
				}
			}
			if ctx.Err() == nil {
				done = append(done, r)
			}
		})
		if len(done) > 0 {
			if err := c.CommitRecords(context.WithoutCancel(ctx), done...); err != nil && ctx.Err() == nil {
				continue // the records come again; their ids drop the repeats
			}
		}
	}
}

// message is a record's message: the CloudEvents attributes from the ce_*
// headers, the arguments from the value.
func message(r *kgo.Record) (*port.Message, string) {
	m := &port.Message{Topic: r.Topic, Data: r.Value}
	id := ""
	for _, h := range r.Headers {
		name, ok := strings.CutPrefix(h.Key, "ce_")
		if !ok {
			if h.Key == "content-type" {
				m.ContentType = string(h.Value)
			}
			continue
		}
		v := string(h.Value)
		switch name {
		case "id":
			id = v
		case "type":
			if i := strings.LastIndexByte(v, '.'); i > 0 {
				m.Type, m.Name = v[:i], v[i+1:]
			}
		case "subject":
			m.Subject = v
		case "tenant":
			m.Tenant = port.Tenant(v)
		case "position":
			n, _ := strconv.ParseUint(v, 10, 64)
			m.Position = port.Position(n)
		case "kind":
			if v == "notification" {
				m.Kind = port.MessageNotification
			}
		case "time":
			m.At, _ = time.Parse(time.RFC3339Nano, v)
		}
		m.Attributes = append(m.Attributes, port.Attribute{Name: name, Value: v})
	}
	return m, id
}
