package iprotoconn

import (
	"context"
	"log/slog"

	iproto "github.com/adventures-team/go-iproto"

	"github.com/adventures-team/go-iprotoconn/ilog"
	"github.com/adventures-team/go-iprotoconn/server"
)

// Handle registers a typed request-response handler.
// All four type parameters are inferred at the call site:
//
//	iprotoconn.Handle(mux, func(ctx context.Context, req *MyRequest) *MyResponse { ... })
//
// Req must carry Cmd() uint32 (value or pointer receiver — the
// constraint sits on *Req); *Req must implement [iproto.Unmarshaler] and
// *Resp [iproto.Marshaler], all checked at compile time. Cmd() is invoked
// once, on a zero value, at registration. A nil return sends no
// response; a response for a notification (sequence number 0) is
// discarded. Registration failures ([ErrDuplicateType], [ErrMuxFrozen])
// are returned; use [MustHandle] for the panicking startup idiom.
func Handle[
	Req any, Resp any,
	PReq interface {
		*Req
		iproto.Unmarshaler
		Cmder
	},
	PResp interface {
		*Resp
		iproto.Marshaler
	},
](mux *Mux, fn func(ctx context.Context, req *Req) *Resp) error {
	cmd := PReq(new(Req)).Cmd()

	return mux.Handle(cmd, server.HandlerFunc(
		func(ctx context.Context, in *Incoming, w server.ResponseWriter) {
			req := new(Req)
			if _, err := PReq(req).UnmarshalIProto(in.Payload); err != nil {
				ilog.DefaultThrottled().Error("unmarshal request failed",
					ilog.Event("unmarshal_error"), ilog.MsgType(in.Type), slog.Any("err", err))

				return // no response; the caller fails by timeout
			}

			out := fn(ctx, req)
			if out == nil || in.IsNotification() {
				return
			}

			payload, err := PResp(out).MarshalIProto(nil)
			if err != nil {
				ilog.DefaultThrottled().Error("marshal response failed",
					ilog.Event("marshal_error"), ilog.MsgType(in.Type), slog.Any("err", err))

				return
			}

			_ = w.WriteResponse(payload)
		}))
}

// MustHandle is Handle panicking on registration errors.
func MustHandle[
	Req any, Resp any,
	PReq interface {
		*Req
		iproto.Unmarshaler
		Cmder
	},
	PResp interface {
		*Resp
		iproto.Marshaler
	},
](mux *Mux, fn func(ctx context.Context, req *Req) *Resp) {
	if err := Handle[Req, Resp, PReq, PResp](mux, fn); err != nil {
		panic(err)
	}
}

// HandleNotify registers a typed handler for a notification-only
// message type: no response type and no response sent — even if the
// inbound packet carries a nonzero sequence number.
func HandleNotify[
	Req any,
	PReq interface {
		*Req
		iproto.Unmarshaler
		Cmder
	},
](mux *Mux, fn func(ctx context.Context, req *Req)) error {
	cmd := PReq(new(Req)).Cmd()

	return mux.Handle(cmd, server.HandlerFunc(
		func(ctx context.Context, in *Incoming, _ server.ResponseWriter) {
			req := new(Req)
			if _, err := PReq(req).UnmarshalIProto(in.Payload); err != nil {
				ilog.DefaultThrottled().Error("unmarshal notification failed",
					ilog.Event("unmarshal_error"), ilog.MsgType(in.Type), slog.Any("err", err))

				return
			}

			fn(ctx, req)
		}))
}

// MustHandleNotify is [HandleNotify] panicking on registration errors.
func MustHandleNotify[
	Req any,
	PReq interface {
		*Req
		iproto.Unmarshaler
		Cmder
	},
](mux *Mux, fn func(ctx context.Context, req *Req)) {
	if err := HandleNotify[Req, PReq](mux, fn); err != nil {
		panic(err)
	}
}
