package loadgen

import (
	"context"
	"sync"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/client"
)

// streamSender keeps one StreamOrders stream per gateway replica for a
// worker. Decisions come back in order, so each send waits for its reply,
// keeping exactly one order in flight per worker like a unary call but
// without per-call HTTP/2 headers.
type streamSender struct {
	c       *client.Client
	mu      sync.Mutex
	streams map[pb.RiskGatewayServiceClient]pb.RiskGatewayService_StreamOrdersClient
}

func newStreamSender(c *client.Client) *streamSender {
	return &streamSender{c: c, streams: map[pb.RiskGatewayServiceClient]pb.RiskGatewayService_StreamOrdersClient{}}
}

func (s *streamSender) check(ctx context.Context, o *pb.Order) (*pb.Decision, error) {
	stub := s.c.For(o.AccountId)
	st, ok := s.streams[stub]
	if !ok {
		var err error
		if st, err = stub.StreamOrders(ctx); err != nil {
			return nil, err
		}
		s.streams[stub] = st
	}
	if err := st.Send(&pb.StreamOrdersRequest{Order: o}); err != nil {
		delete(s.streams, stub)
		return nil, err
	}
	resp, err := st.Recv()
	if err != nil {
		delete(s.streams, stub)
		return nil, err
	}
	return resp.Decision, nil
}

func (s *streamSender) close() {
	for _, st := range s.streams {
		_ = st.CloseSend()
	}
}
