package iprotoconn

import (
	"context"
	"errors"
	"log/slog"

	"github.com/adventures-team/go-iprotoconn/config"
	"github.com/adventures-team/go-iprotoconn/ilog"
	"github.com/adventures-team/go-iprotoconn/server"
)

// Server re-exports the acceptor.
type Server = server.Server

// NewServer builds a server over cfg (an onlineconf Module or Subtree,
// or any [ConfigSource]); the listen address comes from /listen. The
// handler's TypeSet is frozen on attach. SIGTERM handling stays in the
// application:
//
//	srv, err := iprotoconn.NewServer(ctx, oc.Subtree("/my-service/server"), mux)
//	err = srv.ListenAndServe(ctx)
func NewServer(ctx context.Context, cfg ConfigSource, h Handler, opts ...ClientOption) (*Server, error) {
	if cfg == nil {
		return nil, errors.New("iproto: nil config source")
	}

	if h == nil {
		return nil, errors.New("iproto: nil handler")
	}

	_ = ctx // reserved: server lifetime is bound per Serve call

	var o clientOptions
	for _, opt := range opts {
		opt(&o)
	}

	logger := o.logger
	if logger == nil {
		logCfg := config.ForLog(cfg)
		logger = slog.New(ilog.Throttle(ilog.Default(logCfg).Handler(), logCfg))
	}

	return server.New(config.ForServer(cfg), h, server.Options{
		ConnConfig: config.ForConn(cfg),
		Metrics:    o.metrics,
		Logger:     logger,
		Pool:       o.pool,
	}), nil
}
