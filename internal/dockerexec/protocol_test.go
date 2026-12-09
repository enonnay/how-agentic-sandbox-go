package dockerexec

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/docker/docker/client"

	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

func TestEngineExecProtocol(t *testing.T) {
	for _, loseReply := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost_start_reply_%t", loseReply), func(t *testing.T) {
			var starts atomic.Int32
			var saved, finished atomic.Bool
			payload := []byte{0, 9, 255, 10}
			received := make(chan []byte, 1)
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1.51/containers/unit/exec":
					if r.Method != "POST" {
						t.Error(r.Method)
					}
					_ = json.NewEncoder(w).Encode(map[string]string{"Id": "exec-test"})
				case "/v1.51/exec/exec-test/start":
					if _, err := io.Copy(io.Discard, r.Body); err != nil {
						t.Error(err)
						return
					}
					starts.Add(1)
					if !saved.Load() {
						t.Error("start called before durable ID callback")
					}
					conn, wire, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					defer conn.Close()
					if loseReply {
						return
					}
					_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
					_, _ = wire.WriteString("HTTP/1.1 101 UPGRADED\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n")
					_ = wire.Flush()
					data, err := io.ReadAll(wire.Reader)
					if err != nil {
						t.Error(err)
						return
					}
					received <- data
					_, _ = wire.Write([]byte{1, 0, 0, 0, 0, 0, 0, 2, 'o', 'k'})
					_, _ = wire.Write([]byte{2, 0, 0, 0, 0, 0, 0, 2, 'e', 'r'})
					_ = wire.Flush()
					finished.Store(true)
				case "/v1.51/exec/exec-test/json":
					info := execState{ID: "exec-test", ContainerID: "unit", Pid: 12, Running: !finished.Load()}
					if !info.Running {
						zero := 0
						info.ExitCode = &zero
					}
					_ = json.NewEncoder(w).Encode(info)
				default:
					t.Error(r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer h.Close()
			api, err := client.NewClientWithOpts(client.WithHost("tcp://"+strings.TrimPrefix(h.URL, "http://")), client.WithVersion("1.51"))
			if err != nil {
				t.Fatal(err)
			}
			defer api.Close()
			engine := Engine{api: api}
			var sawStart bool
			r, out := engine.run(t.Context(), "unit", state.Input{Argv: []string{"fake"}, Workdir: ".", TimeoutMS: 5000, Stdin: payload},
				func(id string) error { saved.Store(id == "exec-test"); return nil }, func() error { sawStart = true; return nil }, 64)
			if !saved.Load() || starts.Load() != 1 {
				t.Fatalf("saved=%t starts=%d", saved.Load(), starts.Load())
			}
			if loseReply {
				if r.Status != state.Unknown || r.ExitCode != nil || sawStart {
					t.Fatalf("%+v", r)
				}
				return
			}
			if r.Status != state.Succeeded || r.ExitCode == nil || *r.ExitCode != 0 || r.Stderr != "er" || string(out) != "ok" ||
				!r.OutputComplete || !sawStart || !bytes.Equal(<-received, payload) {
				t.Fatalf("%+v stdout=%q", r, out)
			}
		})
	}
}
