package pretrade

import (
	"context"
	"errors"
	"io"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
)

// Server adapts a Gateway to the gRPC RiskGatewayService.
type Server struct {
	pb.UnimplementedRiskGatewayServiceServer
	g *Gateway
}

// NewServer wraps g.
func NewServer(g *Gateway) *Server { return &Server{g: g} }

func (s *Server) CheckOrder(ctx context.Context, req *pb.CheckOrderRequest) (*pb.CheckOrderResponse, error) {
	ctx, span := s.g.span(ctx, "pretrade.check", req.GetOrder())
	defer span.End()
	return &pb.CheckOrderResponse{Decision: s.g.Check(ctx, req.GetOrder())}, nil
}

func (s *Server) CheckOrderBatch(ctx context.Context, req *pb.CheckOrderBatchRequest) (*pb.CheckOrderBatchResponse, error) {
	out := &pb.CheckOrderBatchResponse{Decisions: make([]*pb.Decision, len(req.GetOrders()))}
	for i, o := range req.GetOrders() {
		out.Decisions[i] = s.g.Check(ctx, o)
	}
	return out, nil
}

func (s *Server) StreamOrders(stream pb.RiskGatewayService_StreamOrdersServer) error {
	ctx := stream.Context()
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(&pb.StreamOrdersResponse{Decision: s.g.Check(ctx, req.GetOrder())}); err != nil {
			return err
		}
	}
}
