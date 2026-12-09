package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/daemon"
	"github.com/enonnay/how-agentic-sandbox-go/internal/dockerexec"
	"github.com/enonnay/how-agentic-sandbox-go/internal/server"
)

func main() {
	dir := flag.String("data", "run/sandbox", "service state directory")
	address := flag.String("listen", "127.0.0.1:8090", "loopback listen address")
	image := flag.String("image", dockerexec.Image, "locally built Linux image")
	slots := flag.Int("slots", server.DefaultSlots, "maximum concurrent executions (1..16)")
	queued := flag.Int("max-queued", server.DefaultMaxQueued, "maximum waiting executions across workspaces")
	flag.Parse()
	host, _, err := net.SplitHostPort(*address)
	if err != nil || net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback() {
		log.Fatal("-listen requires a numeric loopback address")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err = daemon.Serve(ctx, daemon.Options{Dir: *dir, Address: *address,
		Limits: server.Limits{Slots: *slots, MaxQueued: *queued},
		Ready:  func(addr net.Addr) { fmt.Printf("sandboxd listening at http://%s\n", addr) },
		Backend: func() (server.Backend, func(), error) {
			start, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			engine, err := dockerexec.Open(start, *image)
			if err != nil {
				return nil, nil, err
			}
			return engine, func() { _ = engine.Close() }, nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}
}
