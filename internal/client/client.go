// Package client is a gateway client that routes each order to the replica
// owning its account (the same rendezvous hash the gateways use), so callers
// never pay for a NOT_OWNER round trip.
package client

import (
	"context"
	"fmt"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/pretrade"
)

// Client holds connections to every gateway replica.
type Client struct {
	own   *pretrade.Ownership
	conns map[string][]pb.RiskGatewayServiceClient
	raw   []*grpc.ClientConn
	rr    atomic.Uint64
}

// Dial connects connsPerPeer HTTP/2 connections to each peer. Peers are the
// replicas' advertised addresses, exactly as configured on the gateways.
func Dial(peers []string, connsPerPeer int) (*Client, error) {
	if connsPerPeer <= 0 {
		connsPerPeer = 1
	}
	c := &Client{own: pretrade.NewOwnership(peers[0], peers), conns: map[string][]pb.RiskGatewayServiceClient{}}
	for _, p := range peers {
		for range connsPerPeer {
			cc, err := grpc.NewClient(p,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
			if err != nil {
				c.Close()
				return nil, fmt.Errorf("dial %s: %w", p, err)
			}
			c.raw = append(c.raw, cc)
			c.conns[p] = append(c.conns[p], pb.NewRiskGatewayServiceClient(cc))
		}
	}
	return c, nil
}

// For returns a stub connected to the owner of account.
func (c *Client) For(account string) pb.RiskGatewayServiceClient {
	cs := c.conns[c.own.Owner(account)]
	return cs[c.rr.Add(1)%uint64(len(cs))]
}

// Check sends one order to its owning replica.
func (c *Client) Check(ctx context.Context, o *pb.Order) (*pb.Decision, error) {
	resp, err := c.For(o.AccountId).CheckOrder(ctx, &pb.CheckOrderRequest{Order: o})
	if err != nil {
		return nil, err
	}
	return resp.Decision, nil
}

// Close closes every connection.
func (c *Client) Close() {
	for _, cc := range c.raw {
		_ = cc.Close()
	}
}
