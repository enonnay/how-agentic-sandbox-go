package dockerexec

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/docker/docker/api/types/container"

	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

type execState struct {
	ID          string
	ContainerID string
	Running     bool
	Pid         int
	ExitCode    *int
}

type attached struct {
	net.Conn
	reader *bufio.Reader
}

type rejected struct{ status int }

func (r rejected) Error() string {
	return fmt.Sprintf("Engine rejected exec start with HTTP %d", r.status)
}

// Use the SDK dialer and negotiated API version. The explicit, single write
// bounds the upgrade and exposes pre-upgrade rejection separately from a lost reply.
func (e *Engine) exchange(ctx context.Context, method, route string, body io.Reader, upgrade bool) (net.Conn, *bufio.Reader, *http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://docker/v"+e.api.ClientVersion()+route, body)
	if err != nil {
		return nil, nil, nil, err
	}
	if upgrade {
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "tcp")
		req.Header.Set("Content-Type", "application/json")
	}
	conn, err := e.api.Dialer()(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	if err = req.Write(conn); err != nil {
		conn.Close()
		return nil, nil, nil, err
	}
	buf := bufio.NewReader(conn)
	resp, err := http.ReadResponse(buf, req)
	if err != nil {
		conn.Close()
		return nil, nil, nil, err
	}
	return conn, buf, resp, nil
}
func (e *Engine) attach(ctx context.Context, id string) (attached, error) {
	conn, buf, resp, err := e.exchange(ctx, "POST", "/exec/"+id+"/start", strings.NewReader(`{"Detach":false,"Tty":false}`), true)
	if err != nil {
		return attached{}, err
	}
	if resp.StatusCode == 101 {
		_ = conn.SetDeadline(time.Time{})
		return attached{conn, buf}, nil
	}
	conn.Close()
	// These rejections precede the attached start path. A conflict or a transport
	// error can describe a launch for which there is no trustworthy reply.
	if resp.StatusCode == 400 || resp.StatusCode == 404 {
		return attached{}, rejected{resp.StatusCode}
	}
	return attached{}, fmt.Errorf("exec start HTTP %d", resp.StatusCode)
}
func (e *Engine) inspect(ctx context.Context, id, containerID string) (execState, error) {
	conn, _, resp, err := e.exchange(ctx, "GET", "/exec/"+id+"/json", nil, false)
	if err != nil {
		return execState{}, err
	}
	defer conn.Close()
	if resp.StatusCode != 200 {
		return execState{}, fmt.Errorf("inspect HTTP %d", resp.StatusCode)
	}
	var x execState
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&x); err != nil {
		return x, err
	}
	if x.ID != id || x.ContainerID != containerID {
		return x, errors.New("exec inspect identity mismatch")
	}
	return x, nil
}

type limited struct {
	buf       bytes.Buffer
	max       int
	truncated bool
}

func (b *limited) Write(p []byte) (int, error) {
	n := len(p)
	left := b.max - b.buf.Len()
	if n > left {
		b.truncated = true
		p = p[:left]
	}
	_, _ = b.buf.Write(p)
	return n, nil
}
func (b *limited) String() string { return b.buf.String() }
func (b *limited) Bytes() []byte  { return b.buf.Bytes() }

func demux(stdout, stderr io.Writer, src io.Reader) error {
	var h [8]byte
	for {
		if _, err := io.ReadFull(src, h[:]); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		var dst io.Writer
		switch h[0] {
		case 1:
			dst = stdout
		case 2:
			dst = stderr
		default:
			return fmt.Errorf("unexpected Docker stream %d", h[0])
		}
		n := int64(binary.BigEndian.Uint32(h[4:]))
		if _, err := io.CopyN(dst, src, n); err != nil {
			return err
		}
	}
}

func decide(x execState) (state.Result, bool) {
	if x.Running || x.ExitCode == nil {
		return state.Result{}, false
	}
	if x.Pid <= 0 {
		return state.Result{Status: state.Failed, Stage: "start", Detail: "Engine recorded a start failure without a process PID"}, true
	}
	status := state.Succeeded
	if *x.ExitCode != 0 {
		status = state.Failed
	}
	return state.Result{Status: status, ExitCode: x.ExitCode}, true
}

func atDeadline(x execState, inspectErr error, stop func() error) state.Result {
	if inspectErr != nil {
		return state.Result{Status: state.Unknown, Stage: "deadline_inspect", Detail: inspectErr.Error()}
	}
	if r, ok := decide(x); ok {
		return r
	}
	r := state.Result{Status: state.Unknown, Stage: "deadline", DeadlineAt: state.Now()}
	if !x.Running || x.Pid <= 0 {
		r.Detail = "no confirmed running process or exit before deadline stop"
		return r
	}
	if err := stop(); err != nil {
		r.Stage, r.Detail = "deadline_stop", err.Error()
		return r
	}
	r.Status, r.StoppedAt = state.TimedOut, state.Now()
	r.Detail = "running exec observed before stop, container stopped"
	return r
}

func (e *Engine) run(ctx context.Context, containerID string, i state.Input, idSaved func(string) error, startSaved func() error, stdoutLimit int) (state.Result, []byte) {
	prepare, cancel := context.WithTimeout(ctx, 10*time.Second)
	created, err := e.api.ContainerExecCreate(prepare, containerID, container.ExecOptions{
		AttachStdin: len(i.Stdin) > 0, AttachStdout: true, AttachStderr: true, WorkingDir: workdir(i.Workdir), Cmd: i.Argv,
	})
	cancel()
	if err != nil || created.ID == "" {
		return state.Result{Status: state.Failed, Stage: "create_exec", Detail: fmt.Sprint(err)}, nil
	}
	if err := idSaved(created.ID); err != nil {
		return state.Result{Status: state.Failed, Stage: "record_exec", Detail: err.Error()}, nil
	}
	deadline := time.Now().Add(time.Duration(i.TimeoutMS) * time.Millisecond)
	start, cancel := context.WithDeadline(ctx, deadline)
	stream, err := e.attach(start, created.ID)
	cancel()
	if err != nil {
		status := state.Unknown
		if errors.As(err, new(rejected)) {
			status = state.Failed
		}
		return state.Result{Status: status, Stage: "start", Detail: err.Error()}, nil
	}
	defer stream.Close()
	stdout, stderr := &limited{max: stdoutLimit}, &limited{max: 8 << 10}
	read := make(chan error, 1)
	go func() { read <- demux(stdout, stderr, stream.reader) }()
	written := make(chan error, 1)
	if len(i.Stdin) > 0 {
		go func() {
			half, ok := stream.Conn.(interface{ CloseWrite() error })
			if !ok {
				written <- errors.New("Docker transport lacks stdin half-close")
				return
			}
			_, err := io.Copy(stream.Conn, bytes.NewReader(i.Stdin))
			written <- errors.Join(err, half.CloseWrite())
		}()
	} else {
		written <- nil
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	var readErr, writeErr error
	var drained, sent, started bool
	inspectOnce := func() (execState, error) {
		probe, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		return e.inspect(probe, created.ID, containerID)
	}
	recordStart := func(x execState) error {
		if started || x.Pid <= 0 {
			return nil
		}
		started = true
		return startSaved()
	}
	var result state.Result
monitor:
	for {
		select {
		case readErr = <-read:
			drained = true
		case writeErr = <-written:
			sent = true
		case <-ticker.C:
		case <-timer.C:
		case <-ctx.Done():
			result = state.Result{Status: state.Unknown, Stage: "observe", Detail: ctx.Err().Error()}
			break monitor
		}
		x, err := inspectOnce()
		if err == nil {
			if err := recordStart(x); err != nil {
				result = state.Result{Status: state.Unknown, Stage: "record_start", Detail: err.Error()}
				break
			}
			if r, ok := decide(x); ok {
				result = r
				break
			}
		}
		if !time.Now().Before(deadline) {
			result = atDeadline(x, err, func() error {
				stop, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				return e.stop(stop, containerID)
			})
			break
		}
	}
	// An exit code and output capture have independent evidence.
	if !drained {
		select {
		case readErr = <-read:
			drained = true
		case <-time.After(2 * time.Second):
			stream.Close()
			readErr = <-read
		}
	}
	if !sent {
		stream.Close()
		writeErr = <-written
	}
	result.OutputComplete = drained && readErr == nil && writeErr == nil && result.Status != state.Unknown && result.Status != state.TimedOut
	if writeErr != nil && result.Status == state.Succeeded {
		result.Status, result.Stage, result.Detail = state.Unknown, "stdin", writeErr.Error()
		result.ExitCode = nil
	} else if err := errors.Join(readErr, writeErr); err != nil && result.Detail == "" {
		result.Detail = err.Error()
	}
	result.StdoutTruncated, result.StderrTruncated = stdout.truncated, stderr.truncated
	result.Stderr = strings.ToValidUTF8(stderr.String(), "�")
	return result, stdout.Bytes()
}
