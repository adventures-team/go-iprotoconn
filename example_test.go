package iprotoconn_test

import (
	"context"
	"log"
	"strconv"
	"strings"
	"time"

	iprotoconn "github.com/adventures-team/go-iprotoconn"
)

const (
	exampleAddr    = "127.0.0.1:3300"
	examplePathKey = "/masters"
)

// exampleSource is a minimal in-memory ConfigSource. Real applications
// pass an *onlineconf.Module or *onlineconf.Subtree, which satisfy the
// same interface.
type exampleSource map[string]string

func (s exampleSource) GetString(p, d string) string {
	if v, ok := s[p]; ok {
		return v
	}

	return d
}

func (s exampleSource) GetStringIfExists(p string) (string, bool) {
	v, ok := s[p]
	return v, ok
}

func (s exampleSource) GetInt(p string, d int) int {
	if v, ok := s[p]; ok {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}

	return d
}

func (s exampleSource) GetBool(p string, d bool) bool {
	if v, ok := s[p]; ok {
		return v == "true"
	}

	return d
}

func (s exampleSource) GetDuration(p string, d time.Duration) time.Duration {
	if v, ok := s[p]; ok {
		if dur, err := time.ParseDuration(v); err == nil {
			return dur
		}
	}

	return d
}

func (s exampleSource) GetFloat(p string, d float64) float64 {
	if v, ok := s[p]; ok {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}

	return d
}

func (s exampleSource) GetStrings(p string, d []string) []string {
	if v, ok := s[p]; ok {
		return strings.Split(v, ",")
	}

	return d
}

// GetUserReq is a request message: Cmd identifies its iproto message
// type, and the two codec methods are what iprotogen generates for
// types marked //adv:iproto:.
type GetUserReq struct{ ID uint32 }

func (GetUserReq) Cmd() uint32 { return 0x11 }

func (r GetUserReq) MarshalIProto(b []byte) ([]byte, error) {
	return append(b, byte(r.ID), byte(r.ID>>8), byte(r.ID>>16), byte(r.ID>>24)), nil
}

func (r *GetUserReq) UnmarshalIProto(b []byte) ([]byte, error) {
	r.ID = uint32(b[0]) | uint32(b[1])<<8 | uint32(b[2])<<16 | uint32(b[3])<<24
	return b[4:], nil
}

// GetUserResp is the matching response message.
type GetUserResp struct{ Name string }

func (GetUserResp) Cmd() uint32 { return 0x11 }

func (r GetUserResp) MarshalIProto(b []byte) ([]byte, error) {
	return append(b, r.Name...), nil
}

func (r *GetUserResp) UnmarshalIProto(b []byte) ([]byte, error) {
	r.Name = string(b)
	return nil, nil
}

// UserEvent is a notification pushed by the server to subscribed
// clients.
type UserEvent struct{ Kind uint32 }

func (UserEvent) Cmd() uint32 { return 0x21 }

func (e UserEvent) MarshalIProto(b []byte) ([]byte, error) {
	return append(b, byte(e.Kind), byte(e.Kind>>8), byte(e.Kind>>16), byte(e.Kind>>24)), nil
}

func (e *UserEvent) UnmarshalIProto(b []byte) ([]byte, error) {
	e.Kind = uint32(b[0]) | uint32(b[1])<<8 | uint32(b[2])<<16 | uint32(b[3])<<24
	return b[4:], nil
}

// ExampleNewClient issues a typed request-response call against a
// cluster configured by the source (shards, masters and replicas all
// come from configuration).
func ExampleNewClient() {
	ctx := context.Background()

	client, err := iprotoconn.NewClient(ctx, exampleSource{examplePathKey: exampleAddr})
	if err != nil {
		return
	}

	defer func() { _ = client.Close(context.Background()) }()

	var resp GetUserResp

	err = client.Call(ctx, GetUserReq{ID: 123}, &resp, iprotoconn.WithUseReplica())
	if err != nil {
		return
	}

	log.Printf("user 123 is %q", resp.Name)
}

// ExampleHandle registers a typed handler — the request/response
// contracts are checked at compile time — and serves it.
func ExampleHandle() {
	ctx := context.Background()

	mux := iprotoconn.NewMux()
	iprotoconn.MustHandle(mux, func(_ context.Context, req *GetUserReq) *GetUserResp {
		return &GetUserResp{Name: "user-" + strconv.Itoa(int(req.ID))} // nil = no response
	})

	srv, err := iprotoconn.NewServer(ctx, exampleSource{"/listen": exampleAddr}, mux)
	if err != nil {
		return
	}

	_ = srv.ListenAndServe(ctx)
}

// ExampleClient_Handle receives server-pushed notifications: the
// client attaches its own mux, and the server delivers UserEvent
// messages to it through the Peer handle it obtained from a handler
// context (PeerFrom).
func ExampleClient_Handle() {
	ctx := context.Background()

	client, err := iprotoconn.NewClient(ctx, exampleSource{examplePathKey: exampleAddr})
	if err != nil {
		return
	}

	defer func() { _ = client.Close(context.Background()) }()

	events := iprotoconn.NewMux()
	iprotoconn.MustHandleNotify(events, func(_ context.Context, ev *UserEvent) {
		log.Printf("event %d", ev.Kind)
	})

	if err := client.Handle(events); err != nil {
		return
	}
}
