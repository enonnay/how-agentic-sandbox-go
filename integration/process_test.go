package integration

import (
	"archive/tar"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/docker/docker/api/types/events"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/client"

	"github.com/enonnay/how-agentic-sandbox-go/internal/agent"
	"github.com/enonnay/how-agentic-sandbox-go/internal/daemon"
	"github.com/enonnay/how-agentic-sandbox-go/internal/dockerexec"
	"github.com/enonnay/how-agentic-sandbox-go/internal/migration"
	"github.com/enonnay/how-agentic-sandbox-go/internal/server"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

var evidenceDir = flag.String("evidence-dir", "", "save process acceptance evidence in a fresh directory")
var engineTests = flag.Bool("docker", false, "use real Docker Engine")
var liveModel = flag.Bool("live-model", false, "use configured model for Agent recovery scenario")
var shellImage = flag.String("image", dockerexec.Image, "locally built Docker test image")

type signal struct {
	Kind   string       `json:"kind"`
	Result state.Result `json:"result"`
}
type observer struct {
	url      string
	events   chan signal
	mu       sync.Mutex
	launches []state.Result
}

func observe(t *testing.T) *observer {
	o := &observer{events: make(chan signal, 16)}
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var s signal
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128<<10)).Decode(&s); err != nil {
			w.WriteHeader(400)
			return
		}
		if s.Kind == "launch" {
			o.mu.Lock()
			o.launches = append(o.launches, s.Result)
			o.mu.Unlock()
		} else {
			o.events <- s
		}
		w.WriteHeader(204)
	}))
	o.url = h.URL
	t.Cleanup(h.Close)
	return o
}

func notify(endpoint, kind string, r state.Result) error {
	data, err := json.Marshal(signal{kind, r})
	if err != nil {
		return err
	}
	response, err := (&http.Client{Timeout: 5 * time.Second}).Post(endpoint, "application/json", bytes.NewReader(data))
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != 204 {
		return fmt.Errorf("observer status %d", response.StatusCode)
	}
	return nil
}

// The component backend only runs the synthetic SQLite CLI task. It does not
// implement the Engine's isolation or lifecycle behavior.
type component struct{ dir, observe string }

func (b component) Create(_ context.Context, w state.Workspace, source []byte) error {
	dir := filepath.Join(b.dir, w.ID)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "source.db"), source, 0600)
}
func (b component) Stop(_ context.Context, w state.Workspace) error {
	return notify(b.observe, "startup_stop", state.Result{WorkspaceID: w.ID})
}
func (b component) Delete(_ context.Context, w state.Workspace) error {
	return os.RemoveAll(filepath.Join(b.dir, w.ID))
}
func (b component) Backup(ctx context.Context, w state.Workspace, id string) ([]byte, error) {
	dir := filepath.Join(b.dir, w.ID, "attempts", id)
	file, err := os.CreateTemp(dir, "backup-*.db")
	if err != nil {
		return nil, err
	}
	file.Close()
	temp := file.Name()
	defer os.Remove(temp)
	if err := os.Remove(temp); err != nil {
		return nil, err
	}
	if err := migration.Backup(ctx, filepath.Join(dir, "candidate.db"), temp); err != nil {
		return nil, err
	}
	return os.ReadFile(temp)
}
func (b component) Execute(r state.Result, i state.Input, remember func(string) error, started func() error) state.Result {
	fail := func(err error) state.Result {
		return state.Result{Status: state.Unknown, Stage: "component", Detail: err.Error()}
	}
	if len(i.Argv) != 2 || i.Argv[0] != server.MigrationCommand || i.Argv[1] != r.RequestID {
		return fail(errors.New("unexpected component argv"))
	}
	dir := filepath.Join(b.dir, r.WorkspaceID, "attempts", r.RequestID)
	if err := os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		return fail(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return fail(err)
	}
	source, err := os.ReadFile(filepath.Join(b.dir, r.WorkspaceID, "source.db"))
	if err != nil {
		return fail(err)
	}
	file := filepath.Join(dir, "candidate.db")
	if err := os.WriteFile(file, source, 0600); err != nil {
		return fail(err)
	}
	id := state.NewID()
	if err := remember(id); err != nil {
		return fail(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(i.TimeoutMS)*time.Millisecond)
	defer cancel()
	initPath := filepath.Join(dir, "init.sql")
	if err := os.WriteFile(initPath, []byte("PRAGMA foreign_keys=ON;\n"), 0600); err != nil {
		return fail(err)
	}
	args := []string{"-safe", "-batch", "-bail", "-echo"}
	if runtime.GOOS == "windows" {
		args = append(args, "-vfs", "win32-longpath")
		initPath, file = windowsLongPath(initPath), windowsLongPath(file)
	}
	cmd := exec.CommandContext(ctx, "sqlite3", append(args, "-init", initPath, file)...)
	var out, stderr bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = bytes.NewReader(i.Stdin), &out, &stderr
	if err := cmd.Start(); err != nil {
		return fail(err)
	}
	r.ExecID = id
	noteErr := notify(b.observe, "launch", r)
	startErr := started()
	waitErr := cmd.Wait()
	if err := errors.Join(noteErr, startErr, ctx.Err()); err != nil {
		return fail(err)
	}
	exit := cmd.ProcessState.ExitCode()
	status := state.Succeeded
	if waitErr != nil {
		status = state.Failed
	}
	return state.Result{Status: status, ExitCode: &exit, Stdout: out.String(), Stderr: stderr.String(), OutputComplete: true}
}

func windowsLongPath(path string) string {
	if strings.HasPrefix(path, `\\?\`) {
		return path
	}
	if strings.HasPrefix(path, `\\`) {
		return `\\?\UNC\` + strings.TrimPrefix(path, `\\`)
	}
	return `\\?\` + path
}

// The parent owns the barriers and sends Kill only to processes it started.
func TestProcessHelper(t *testing.T) {
	role := os.Getenv("GAS_TEST_CHILD")
	if role == "" {
		t.Skip("child process entry")
	}
	e := func(k string) string { return os.Getenv("GAS_TEST_" + k) }
	barrier := func(kind string, r state.Result) {
		if err := notify(e("OBSERVE"), kind, r); err != nil {
			t.Fatal(err)
		}
		<-time.After(5 * time.Minute)
	}
	switch role {
	case "service":
		slots := server.DefaultSlots
		if e("SLOTS") != "" {
			var err error
			slots, err = strconv.Atoi(e("SLOTS"))
			if err != nil {
				t.Fatal(err)
			}
		}
		options := daemon.Options{
			Dir: filepath.Join(e("DIR"), "service"), Address: e("LISTEN"),
			Limits: server.Limits{Slots: slots, MaxQueued: server.DefaultMaxQueued},
			Ready: func(a net.Addr) {
				if err := os.WriteFile(e("READY"), []byte("http://"+a.String()), 0600); err != nil {
					t.Error(err)
				}
			},
			Backend: func() (server.Backend, func(), error) {
				if e("DOCKER") != "" {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					engine, err := dockerexec.Open(ctx, e("IMAGE"))
					if err != nil {
						return nil, nil, err
					}
					return engine, func() { _ = engine.Close() }, nil
				}
				return component{filepath.Join(e("DIR"), "component-volumes"), e("OBSERVE")}, func() {}, nil
			},
		}
		if e("BARRIER") != "" {
			options.BeforeFinish = func(r state.Result) {
				if r.Status == state.Succeeded {
					barrier("before_terminal_commit", r)
				}
			}
		}
		if err := daemon.Serve(t.Context(), options); err != nil {
			t.Fatal(err)
		}
	case "agent":
		options := agent.Options{Root: filepath.Join(e("DIR"), "agent"), ID: "migration", Endpoint: e("ENDPOINT"), Mode: e("MODE"), Resume: e("RESUME") != ""}
		if e("MAX_CALLS") != "" {
			var err error
			options.MaxCalls, err = strconv.Atoi(e("MAX_CALLS"))
			if err != nil {
				t.Fatal(err)
			}
		}
		if e("BARRIER") != "" {
			options.BeforeConsume = func(r state.Result) {
				if r.Status == state.Succeeded {
					barrier("before_agent_tool_commit", r)
				}
			}
		}
		file, err := agent.Run(t.Context(), options)
		fmt.Println(file)
		if e("EXPECT_UNKNOWN") != "" {
			if !errors.Is(err, agent.ErrHandoff) {
				t.Fatalf("want handoff: %v", err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unknown process role %q", role)
	}
}

type child struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
	log  bytes.Buffer
}

func startChild(t *testing.T, role, dir string, o *observer, settings map[string]string) *child {
	t.Helper()
	c := &child{cmd: exec.Command(os.Args[0], "-test.run=^TestProcessHelper$", "-test.v"), done: make(chan struct{})}
	c.cmd.Env = append(os.Environ(), "GAS_TEST_CHILD="+role, "GAS_TEST_DIR="+dir, "GAS_TEST_OBSERVE="+o.url, "GAS_TEST_IMAGE="+*shellImage)
	if *engineTests {
		c.cmd.Env = append(c.cmd.Env, "GAS_TEST_DOCKER=1")
	}
	for k, v := range settings {
		c.cmd.Env = append(c.cmd.Env, "GAS_TEST_"+k+"="+v)
	}
	c.cmd.Stdout, c.cmd.Stderr = &c.log, &c.log
	if err := c.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { c.err = c.cmd.Wait(); close(c.done) }()
	t.Cleanup(func() { c.kill(t) })
	return c
}
func (c *child) kill(t *testing.T) {
	t.Helper()
	select {
	case <-c.done:
		return
	default:
	}
	if err := c.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Error(err)
	}
	<-c.done
}
func (c *child) pass(t *testing.T) {
	t.Helper()
	select {
	case <-c.done:
		if c.err != nil {
			t.Fatalf("child failed: %v\n%s", c.err, c.log.String())
		}
	case <-time.After(45 * time.Second):
		c.kill(t)
		t.Fatalf("child timeout\n%s", c.log.String())
	}
}

func (c *child) failWith(t *testing.T, message string) {
	t.Helper()
	select {
	case <-c.done:
		if c.err == nil || !strings.Contains(c.log.String(), message) {
			t.Fatalf("expected child failure containing %q: %v\n%s", message, c.err, c.log.String())
		}
	case <-time.After(45 * time.Second):
		t.Fatal("child did not stop")
	}
}
func service(t *testing.T, dir string, o *observer, listen, readyName string, fault bool, slots ...int) (string, *child) {
	t.Helper()
	file := filepath.Join(dir, readyName)
	settings := map[string]string{"READY": file, "LISTEN": listen}
	if fault {
		settings["BARRIER"] = "1"
	}
	if len(slots) != 0 {
		settings["SLOTS"] = strconv.Itoa(slots[0])
	}
	c := startChild(t, "service", dir, o, settings)
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	for {
		if data, err := os.ReadFile(file); err == nil && len(data) > 0 {
			return string(data), c
		}
		select {
		case <-c.done:
			t.Fatalf("service failed: %v\n%s", c.err, c.log.String())
		case <-timer.C:
			t.Fatal("service ready timeout")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func newCase(t *testing.T, name string) string {
	t.Helper()
	if *evidenceDir == "" {
		return t.TempDir()
	}
	dir := filepath.Join(*evidenceDir, name)
	if err := os.MkdirAll(*evidenceDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func waitBarrier(t *testing.T, o *observer, c *child, kind string) state.Result {
	t.Helper()
	select {
	case s := <-o.events:
		if s.Kind != kind || s.Result.Status != state.Succeeded {
			t.Fatalf("unexpected barrier %+v", s)
		}
		return s.Result
	case <-c.done:
		t.Fatalf("child ended before barrier: %v\n%s", c.err, c.log.String())
	case <-time.After(90 * time.Second):
		t.Fatal("barrier did not fire")
	}
	return state.Result{}
}

func assertStartupStopped(t *testing.T, o *observer, r state.Result) {
	t.Helper()
	if !*engineTests {
		select {
		case observed := <-o.events:
			if observed.Kind != "startup_stop" || observed.Result.WorkspaceID != r.WorkspaceID {
				t.Fatalf("unexpected startup stop: %+v", observed)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("startup stop fence was not observed")
		}
		return
	}
	api := engineClient(t)
	info, err := api.ContainerInspect(t.Context(), "gas-"+r.WorkspaceID+"-exec")
	if err != nil {
		t.Fatal(err)
	}
	if info.State == nil || info.State.Running || info.State.Restarting {
		t.Fatalf("business container remained active after startup fence: %+v", info.State)
	}
}

func queryLedger(t *testing.T, dir string, pending, toolResults int) {
	t.Helper()
	db, err := sql.Open("sqlite", state.URI(filepath.Join(dir, "agent", "migration", "agent.db"), "mode=ro"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var a, b int
	if err := db.QueryRow("SELECT (SELECT count(*) FROM pending),(SELECT count(*) FROM completed WHERE execution IS NOT NULL)").Scan(&a, &b); err != nil {
		t.Fatal(err)
	}
	if a != pending || b != toolResults {
		t.Fatalf("pending=%d recorded executions=%d", a, b)
	}
}

func checkEffect(t *testing.T, dir string, r state.Result) {
	t.Helper()
	if !*engineTests {
		validateCandidate(t, filepath.Join(dir, "component-volumes", r.WorkspaceID, "attempts", r.RequestID, "candidate.db"))
		return
	}
	api := engineClient(t)
	rr, _, err := api.CopyFromContainer(t.Context(), "gas-"+r.WorkspaceID+"-exec", "/workspace/attempts/"+r.RequestID+"/candidate.db")
	if err != nil {
		t.Fatal(err)
	}
	defer rr.Close()
	tarReader := tar.NewReader(rr)
	header, err := tarReader.Next()
	if err != nil || header.Typeflag != tar.TypeReg {
		t.Fatalf("candidate archive: %v", err)
	}
	data, err := io.ReadAll(io.LimitReader(tarReader, state.MaxBackup))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "observed-candidate.db")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	validateCandidate(t, path)
}
func validateCandidate(t *testing.T, path string) {
	t.Helper()
	db, err := sql.Open("sqlite", state.URI(path, "mode=ro&immutable=1"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var version, n int
	if err := db.QueryRow("SELECT user_version,(SELECT count(*) FROM tasks JOIN statuses ON status_id=statuses.id) FROM pragma_user_version").Scan(&version, &n); err != nil {
		t.Fatal(err)
	}
	if version != 2 || n != 10 {
		t.Fatalf("committed effect not observed: version=%d count=%d", version, n)
	}
}

func engineClient(t *testing.T) *client.Client {
	t.Helper()
	api, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { api.Close() })
	return api
}

func dispatchCount(t *testing.T, o *observer, r state.Result, since time.Time) (string, int) {
	t.Helper()
	if !*engineTests {
		o.mu.Lock()
		defer o.mu.Unlock()
		n := 0
		for _, x := range o.launches {
			if x.WorkspaceID == r.WorkspaceID {
				n++
			}
		}
		return "parent observed SQLite CLI process starts", n
	}
	api := engineClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	msgs, errs := api.Events(ctx, events.ListOptions{
		Since: since.UTC().Format(time.RFC3339Nano), Until: time.Now().Add(time.Second).UTC().Format(time.RFC3339Nano),
		Filters: filters.NewArgs(filters.Arg("container", "gas-"+r.WorkspaceID+"-exec"), filters.Arg("event", "exec_start")),
	})
	n := 0
	for {
		select {
		case e := <-msgs:
			if strings.HasPrefix(string(e.Action), "exec_start") {
				n++
				if e.Actor.Attributes["execID"] != r.ExecID {
					t.Errorf("unexpected exec_start: %+v", e)
				}
			}
		case err := <-errs:
			if err != io.EOF {
				t.Fatalf("Engine events: %v", err)
			}
			return "Docker Engine exec_start events for business container", n
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func writeEvidence(t *testing.T, dir, kind, layer string, r state.Result, count int) {
	t.Helper()
	if count != 1 {
		t.Fatalf("%s count=%d", layer, count)
	}
	data, err := json.MarshalIndent(map[string]any{"fault_window": kind, "dispatch_layer": layer, "count": count, "observation": r}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "evidence.json"), append(data, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	t.Logf("%s: request=%s status=%s %s=%d", kind, r.RequestID, r.Status, layer, count)
}

func TestFixedNormalMigration(t *testing.T) {
	if !*engineTests {
		if _, err := exec.LookPath("sqlite3"); err != nil {
			t.Skip("SQLite CLI unavailable for component child")
		}
	}
	dir := newCase(t, "fixed-normal")
	o := observe(t)
	since := time.Now().Add(-time.Second)
	endpoint, _ := service(t, dir, o, "127.0.0.1:0", "ready", false)
	startChild(t, "agent", dir, o, map[string]string{"ENDPOINT": endpoint, "MODE": "fixed"}).pass(t)
	queryLedger(t, dir, 0, 1)
	taskDir := filepath.Join(dir, "agent", "migration")
	v, err := agent.VerifyTask(taskDir)
	if err != nil || !v.Passed || v.Rows != 10 || v.States != 4 {
		t.Fatalf("%+v %v", v, err)
	}
	report, err := agent.ReadReport(filepath.Join(taskDir, "delivery", "report.json"))
	if err != nil || report.Execution.Status != state.Succeeded || report.AgentResumedAt != "" {
		t.Fatalf("%+v %v", report, err)
	}
	layer, count := dispatchCount(t, o, report.Execution, since)
	writeEvidence(t, dir, "none", layer, report.Execution, count)
	t.Chdir(taskDir)
	relative, err := agent.VerifyTask(".")
	if err != nil || relative != v {
		t.Fatalf("verify task in current directory: %+v %v", relative, err)
	}
}

func TestFaultWindows(t *testing.T) {
	if !*engineTests {
		if _, err := exec.LookPath("sqlite3"); err != nil {
			t.Skip("SQLite CLI unavailable for component child")
		}
	}
	runAgentExit := func(t *testing.T, caseName, mode string) {
		dir := newCase(t, caseName)
		since := time.Now().Add(-time.Second)
		o := observe(t)
		endpoint, _ := service(t, dir, o, "127.0.0.1:0", "ready", false)
		second := startChild(t, "service", dir, o, map[string]string{"LISTEN": "127.0.0.1:0", "READY": filepath.Join(dir, "unexpected-ready")})
		second.failWith(t, "already owned by another process")
		first := startChild(t, "agent", dir, o, map[string]string{"ENDPOINT": endpoint, "MODE": mode, "BARRIER": "1"})
		before := waitBarrier(t, o, first, "before_agent_tool_commit")
		c, err := agent.NewClient(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.Get(t.Context(), before.WorkspaceID, before.RequestID)
		if err != nil || got.Status != state.Succeeded || got.FinishedAt == "" || got.ExitCode == nil || *got.ExitCode != 0 || got.Stdout == "" {
			t.Fatalf("%+v %v", got, err)
		}
		queryLedger(t, dir, 1, 0)
		first.kill(t)
		startChild(t, "agent", dir, o, map[string]string{"RESUME": "1"}).pass(t)
		queryLedger(t, dir, 0, 1)
		startChild(t, "agent", dir, o, map[string]string{"RESUME": "1"}).pass(t)
		queryLedger(t, dir, 0, 1)
		file := filepath.Join(dir, "agent", "migration", "delivery", "report.json")
		report, err := agent.ReadReport(file)
		if err != nil || !report.Verification.Passed || report.Execution.RequestID != got.RequestID ||
			report.AgentResumedAt == "" || report.Execution.ExitCode == nil || *report.Execution.ExitCode != 0 ||
			report.Execution.Stdout != got.Stdout || report.Execution.FinishedAt != got.FinishedAt {
			t.Fatalf("%+v %v", report, err)
		}
		layer, count := dispatchCount(t, o, got, since)
		writeEvidence(t, dir, "before_agent_tool_commit", layer, got, count)
		t.Log(file)
	}
	t.Run("agent_exit", func(t *testing.T) {
		mode := "fixed"
		if *liveModel {
			mode = "model"
		}
		runAgentExit(t, "agent-exit", mode)
	})
	t.Run("scripted_agent_exit", func(t *testing.T) {
		if *liveModel {
			t.Skip("real model run selected")
		}
		calls := fakeModel(t, false)
		runAgentExit(t, "scripted-agent-exit", "model")
		if calls.Load() != 3 {
			t.Fatalf("model turns: %d", calls.Load())
		}
	})
	t.Run("service_exit", func(t *testing.T) {
		dir := newCase(t, "service-exit")
		since := time.Now().Add(-time.Second)
		o := observe(t)
		endpoint, s := service(t, dir, o, "127.0.0.1:0", "ready", true)
		a := startChild(t, "agent", dir, o, map[string]string{"ENDPOINT": endpoint, "MODE": "fixed"})
		before := waitBarrier(t, o, s, "before_terminal_commit")
		c, err := agent.NewClient(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		old, err := c.Get(t.Context(), before.WorkspaceID, before.RequestID)
		if err != nil || old.Status != state.Dispatching || old.FinishedAt != "" || old.ExecID != before.ExecID {
			t.Fatalf("%+v %v", old, err)
		}
		checkEffect(t, dir, before)
		s.kill(t)
		// Leave the original Agent alive. It must observe the recovered result and stop.
		restarted, _ := service(t, dir, o, strings.TrimPrefix(endpoint, "http://"), "restarted", false)
		if restarted != endpoint {
			t.Fatalf("endpoint changed: %s", restarted)
		}
		assertStartupStopped(t, o, before)
		a.failWith(t, "handoff generated")
		startChild(t, "agent", dir, o, map[string]string{"RESUME": "1", "EXPECT_UNKNOWN": "1"}).pass(t)
		queryLedger(t, dir, 1, 0)
		got, err := c.Get(t.Context(), before.WorkspaceID, before.RequestID)
		if err != nil || got.Status != state.Unknown || got.ExitCode != nil || got.ExecID != before.ExecID {
			t.Fatalf("%+v %v", got, err)
		}
		input := state.Input{Argv: []string{server.MigrationCommand, before.RequestID}, Stdin: []byte(migration.FixedSQL)}
		if err := input.Normalize(); err != nil {
			t.Fatal(err)
		}
		same, err := c.Submit(t.Context(), before.WorkspaceID, before.RequestID, input)
		if err != nil || same.Status != state.Unknown {
			t.Fatalf("%+v %v", same, err)
		}
		_, err = c.Submit(t.Context(), before.WorkspaceID, "fresh-id", input)
		var remote *agent.HTTPError
		if !errors.As(err, &remote) || remote.Code != 409 {
			t.Fatalf("expected pause: %v", err)
		}
		taskDir := filepath.Join(dir, "agent", "migration")
		if _, err := os.Stat(filepath.Join(taskDir, "delivery")); !os.IsNotExist(err) {
			t.Fatal("unexpected delivery")
		}
		handoff := filepath.Join(taskDir, "handoff.json")
		content, err := os.ReadFile(handoff)
		if err != nil || !bytes.Contains(content, []byte(before.RequestID)) || !bytes.Contains(content, []byte("not_verified")) {
			t.Fatalf("invalid handoff: %s %v", content, err)
		}
		layer, count := dispatchCount(t, o, got, since)
		writeEvidence(t, dir, "before_terminal_commit", layer, got, count)
		t.Log(handoff)
	})
}
