package nexor

import (
	"context"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/charmmtech/nextools"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"
)

// Publish publishes a protobuf event to a JetStream subject.
//
// The body is the marshalled protobuf message. The headers are the event envelope (see Envelope): a
// new event id, which is also the JetStream Msg-Id so a retried publish isn't stored twice, the event
// type, when, the publishing service, the actor and tenant from ctx, and the id of what the event is
// about, found by SubjectIDOf. Use PublishEvent to give that id yourself.
func (n *nexor) Publish(ctx context.Context, subject string, msg proto.Message, opts ...jetstream.PublishOpt) error {
	return n.PublishEvent(ctx, subject, SubjectIDOf(subject, msg), msg, opts...)
}

// PublishEvent is Publish with the id of the thing the event is about (a supplier id, a wallet id).
func (n *nexor) PublishEvent(ctx context.Context, subject, subjectID string, msg proto.Message, opts ...jetstream.PublishOpt) error {
	data, err := proto.Marshal(msg)
	if err != nil {
		if n.cfg.Debug {
			n.logger.Error("❌ nexor: failed to encode protobuf: %v", nextools.Err(err))
		}

		return err
	}

	eventID := newEventID()
	header := Envelope(ctx, eventID, string(msg.ProtoReflect().Descriptor().FullName()), n.source(), subjectID, time.Now())
	natsMsg := &nats.Msg{Subject: subject, Data: data, Header: header}

	// The caller's options come last, so a Msg-Id they set themselves wins.
	ack, err := n.js.PublishMsg(ctx, natsMsg, append([]jetstream.PublishOpt{jetstream.WithMsgID(eventID)}, opts...)...)
	if err != nil {
		if n.cfg.Debug {
			n.logger.Error("❌ nexor: failed to publish message: %v", nextools.Err(err))
		}

		return err
	}

	if n.cfg.Debug {
		n.logger.Info("🚀 nexor: published message on domain: %s", nextools.F("ack.Domain", ack.Domain))
		n.logger.Info("🚀 nexor: published message on sequence: %d", nextools.F("ack.Sequence", ack.Sequence))
		n.logger.Info("🚀 nexor: published message on duplicate: %v", nextools.F("ack.Duplicate", ack.Duplicate))
		n.logger.Info("🚀 nexor: published message on stream: %s", nextools.F("ack.Stream", ack.Stream))
	}

	return nil
}
