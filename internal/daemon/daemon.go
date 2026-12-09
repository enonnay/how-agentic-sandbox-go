package daemon

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/server"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

type Options struct {
	Dir, Address string
	Backend      func() (server.Backend, func(), error)
	Ready        func(net.Addr)
	BeforeFinish func(state.Result)
	Limits       server.Limits
}

func Serve(ctx context.Context, o Options) error {
	if !o.Limits.Valid() {
		return errors.New("slots must be 1..16 and max-queued must be positive")
	}
	lock, err := state.Lock(o.Dir, "sandboxd.lock")
	if err != nil {
		return err
	}
	defer lock.Close()
	db, err := state.Open(o.Dir)
	if err != nil {
		return err
	}
	defer db.Close()
	backend, closeBackend, err := o.Backend()
	if err != nil {
		return err
	}
	defer closeBackend()
	if err := db.Recover(); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", o.Address)
	if err != nil {
		return err
	}
	defer ln.Close()
	svc := server.New(db, backend, o.Limits)
	svc.BeforeFinish = o.BeforeFinish
	httpd := &http.Server{Handler: svc.Routes(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 90 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	workers, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { svc.Work(workers); close(done) }()
	defer func() { cancel(); <-done }()
	failure := make(chan error, 1)
	go func() { failure <- httpd.Serve(ln) }()
	if o.Ready != nil {
		o.Ready(ln.Addr())
	}
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-failure:
	}
	cancel()
	// A graceful stop releases the lock only after handlers and workers finish.
	shutdownErr := httpd.Shutdown(context.Background())
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(serveErr, shutdownErr)
}
