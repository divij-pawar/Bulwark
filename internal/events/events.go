// Package events builds, encodes and decodes the protobuf envelopes written
// to the event log, and converts between wire and domain types.
package events

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/ids"
)

// CurrentVersion is the envelope schema version this build writes. Readers
// accept every version up to and including it.
const CurrentVersion = 1

var eventIDs = ids.New("evt")

// Meta carries causality and tracing metadata.
type Meta struct {
	CorrelationID string
	CausationID   string
	TraceParent   string
}

// New wraps a payload in an envelope with a fresh event ID.
func New(payload proto.Message, m Meta) *pb.Envelope {
	env := &pb.Envelope{
		EventId:       eventIDs.Next(),
		Version:       CurrentVersion,
		CorrelationId: m.CorrelationID,
		CausationId:   m.CausationID,
		ProducedAtNs:  time.Now().UnixNano(),
		TraceParent:   m.TraceParent,
	}
	switch p := payload.(type) {
	case *pb.OrderAccepted:
		env.Type, env.Payload = "order_accepted", &pb.Envelope_OrderAccepted{OrderAccepted: p}
	case *pb.Fill:
		env.Type, env.Payload = "fill", &pb.Envelope_Fill{Fill: p}
	case *pb.OrderClosed:
		env.Type, env.Payload = "order_closed", &pb.Envelope_OrderClosed{OrderClosed: p}
	case *pb.Deposit:
		env.Type, env.Payload = "deposit", &pb.Envelope_Deposit{Deposit: p}
	case *pb.Tick:
		env.Type, env.Payload = "tick", &pb.Envelope_Tick{Tick: p}
	case *pb.ControlEvent:
		env.Type, env.Payload = "control", &pb.Envelope_Control{Control: p}
	case *pb.AccountSnapshot:
		env.Type, env.Payload = "snapshot", &pb.Envelope_Snapshot{Snapshot: p}
	case *pb.Breach:
		env.Type, env.Payload = "breach", &pb.Envelope_Breach{Breach: p}
	case *pb.SagaEvent:
		env.Type, env.Payload = "saga", &pb.Envelope_Saga{Saga: p}
	case *pb.Probe:
		env.Type, env.Payload = "probe", &pb.Envelope_Probe{Probe: p}
	default:
		panic(fmt.Sprintf("events: unsupported payload %T", payload))
	}
	return env
}

// Encode marshals an envelope.
func Encode(env *pb.Envelope) []byte {
	b, err := proto.Marshal(env)
	if err != nil {
		// Marshal only fails on invalid UTF-8 or required-field misuse,
		// both programming errors.
		panic(err)
	}
	return b
}

// Marshal is New followed by Encode.
func Marshal(payload proto.Message, m Meta) []byte { return Encode(New(payload, m)) }

// ErrUnsupportedVersion marks envelopes written by a newer producer.
type ErrUnsupportedVersion struct{ Version uint32 }

func (e ErrUnsupportedVersion) Error() string {
	return fmt.Sprintf("unsupported envelope version %d (max %d)", e.Version, CurrentVersion)
}

// Decode unmarshals and validates an envelope. Errors are permanent: the
// caller should dead-letter the record rather than retry it.
func Decode(b []byte) (*pb.Envelope, error) {
	env := &pb.Envelope{}
	if err := proto.Unmarshal(b, env); err != nil {
		return nil, fmt.Errorf("decode envelope: %w", err)
	}
	if env.Version == 0 || env.Version > CurrentVersion {
		return nil, ErrUnsupportedVersion{env.Version}
	}
	if env.Payload == nil {
		return nil, fmt.Errorf("envelope %s (%s) has no payload", env.EventId, env.Type)
	}
	return env, nil
}

// DecodeInto unmarshals into a reused envelope, for hot consumer loops.
func DecodeInto(b []byte, env *pb.Envelope) error {
	if err := (proto.UnmarshalOptions{Merge: false}).Unmarshal(b, env); err != nil {
		return fmt.Errorf("decode envelope: %w", err)
	}
	if env.Version == 0 || env.Version > CurrentVersion {
		return ErrUnsupportedVersion{env.Version}
	}
	if env.Payload == nil {
		return fmt.Errorf("envelope %s (%s) has no payload", env.EventId, env.Type)
	}
	return nil
}

// Clone deep-copies an envelope (needed when a decoded, reused envelope must
// be retained).
func Clone(env *pb.Envelope) *pb.Envelope { return proto.Clone(env).(*pb.Envelope) }
