package server

import (
	"context"
	"fmt"
	"net"

	"github.com/adventures-team/go-iprotoconn/conn"
	"github.com/adventures-team/go-iprotoconn/wire"
)

// Peer is the connection-scoped view of the remote endpoint, valid
// until the connection closes (operations then fail with
// conn.ErrConnClosed; watch Closed for cleanup — e.g., subscription
// registries). Peer requests are single attempts: no selection,
// retries, hedging, or breaker, and their message
// types must be disjoint from the locally handled ones (enforced at
// send time against the attached handler's TypeSet).
type Peer interface {
	Notify(ctx context.Context, req Request) error
	Call(ctx context.Context, req Request, resp Response) error
	RemoteAddr() net.Addr
	Closed() <-chan struct{}
}

type peerCtxKey struct{}

// PeerFrom extracts the Peer injected into every handler invocation's
// context — this is how typed handlers reach it.
func PeerFrom(ctx context.Context) (Peer, bool) {
	p, ok := ctx.Value(peerCtxKey{}).(Peer)
	return p, ok
}

func withPeer(ctx context.Context, p Peer) context.Context {
	return context.WithValue(ctx, peerCtxKey{}, p)
}

// connPeer implements Peer over the raw conn-level PeerOps. Marshaling
// happens here, keeping conn free of message contracts.
type connPeer struct {
	po     conn.PeerOps
	types  TypeSet // nil ⇒ handler without TypeSet ⇒ serves every type
	strict func() bool
	pool   wire.Pool
}

func (p *connPeer) servedLocally(cmd uint32) bool {
	if p.types == nil {
		// Serves-all fallback: a catch-all handler makes every outbound
		// send a disjointness violation by definition.
		return true
	}

	return p.types.Serves(cmd)
}

func (p *connPeer) marshal(req Request) (uint32, []byte, error) {
	cmd := req.Cmd()
	if p.servedLocally(cmd) {
		return 0, nil, fmt.Errorf("%w: 0x%X", ErrTypeHandledLocally, cmd)
	}

	out, err := req.MarshalIProto(nil)
	if err != nil {
		return 0, nil, fmt.Errorf("iproto: marshal request 0x%X: %w", cmd, err)
	}

	return cmd, out, nil
}

func (p *connPeer) Notify(ctx context.Context, req Request) error {
	cmd, out, err := p.marshal(req)
	if err != nil {
		return err
	}

	return p.po.Notify(ctx, cmd, out)
}

func (p *connPeer) Call(ctx context.Context, req Request, resp Response) error {
	cmd, out, err := p.marshal(req)
	if err != nil {
		return err
	}

	payload, err := p.po.Invoke(ctx, cmd, out)
	if err != nil {
		return err
	}

	pool := p.pool
	if pool == nil {
		pool = wire.NopPool
	}

	defer func() {
		if payload != nil {
			pool.Put(payload)
		}
	}()

	if resp == nil {
		return nil // discard the response payload
	}

	rest, err := resp.UnmarshalIProto(payload)
	if err != nil {
		return fmt.Errorf("iproto: unmarshal response 0x%X: %w", cmd, err)
	}

	if len(rest) != 0 && p.strict != nil && p.strict() {
		return fmt.Errorf("%w: %d bytes", ErrStrictUnmarshal, len(rest))
	}

	return nil
}

func (p *connPeer) RemoteAddr() net.Addr    { return p.po.RemoteAddr() }
func (p *connPeer) Closed() <-chan struct{} { return p.po.Closed() }
