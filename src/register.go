package kafka

import (
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/reasonr-lang/reasonr-engine/port"
	"github.com/reasonr-lang/reasonr-engine/port/registry"
)

func init() {
	registry.RegisterPublisher("kafka", newPublisher)
	registry.RegisterIntegration("kafka", newRequests)
	registry.RegisterHub("kafka", newHub)
}

// newHub is the notification hub notifications.hub: { type: kafka,
// brokers, topic, client_id, timeout, tls, sasl, create_topics }: one topic
// (reasonr.hub by default) every instance writes and reads (compiler plan
// 0049).
func newHub(n *port.Node, d registry.Deps) (port.HubLink, error) {
	if err := n.Only(append([]string{"type", "topic"}, clientKeys...)...); err != nil {
		return nil, err
	}
	topic, err := n.String("topic", "")
	if err != nil {
		return nil, err
	}
	settings, err := topicSettings(n)
	if err != nil {
		return nil, err
	}
	c, err := newClient(n)
	if err != nil {
		return nil, err
	}
	return &Hub{Producer: c, Topic: topic, Settings: settings,
		Open: func(opts ...kgo.Opt) (*kgo.Client, error) { return newClient(n, opts...) }}, nil
}

// newPublisher is the bus bus: { type: kafka, brokers, topic,
// notifications, client_id, timeout, tls, sasl, create_topics }. The
// factory does not check the topics: reasonrd does that at startup
// (port.TopicBroker).
func newPublisher(n *port.Node, d registry.Deps) (port.Publisher, error) {
	if err := n.Only(append([]string{"type", "topic", "notifications"}, clientKeys...)...); err != nil {
		return nil, err
	}
	topic, err := n.String("topic", "")
	if err != nil {
		return nil, err
	}
	if _, err := n.Bool("notifications", false); err != nil {
		return nil, err
	}
	settings, err := topicSettings(n)
	if err != nil {
		return nil, err
	}
	c, err := newClient(n)
	if err != nil {
		return nil, err
	}
	return &Publisher{Client: c, Topic: topic, Settings: settings,
		Open: func(opts ...kgo.Opt) (*kgo.Client, error) { return newClient(n, opts...) }}, nil
}

// newRequests is the transport integrations.<system>: { type: kafka,
// brokers, topic, client_id, timeout, tls, sasl, create_topics }.
func newRequests(n *port.Node, d registry.Deps) (port.IntegrationTransport, error) {
	if err := n.Only(append([]string{"type", "topic"}, clientKeys...)...); err != nil {
		return nil, err
	}
	topic, err := n.String("topic", "")
	if err != nil {
		return nil, err
	}
	settings, err := topicSettings(n)
	if err != nil {
		return nil, err
	}
	c, err := newClient(n)
	if err != nil {
		return nil, err
	}
	return &Requests{Client: c, Topic: topic, Settings: settings}, nil
}
