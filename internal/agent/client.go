package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

type Client struct {
	base string
	http *http.Client
}
type HTTPError struct {
	Code int
	Body string
}

func (e *HTTPError) Error() string { return fmt.Sprintf("sandbox HTTP %d: %s", e.Code, e.Body) }

func NewClient(address string) (*Client, error) {
	u, err := url.Parse(address)
	if err != nil || u.Scheme != "http" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("sandbox URL must be an http loopback origin")
	}
	if ip := net.ParseIP(u.Hostname()); ip == nil || !ip.IsLoopback() {
		return nil, errors.New("sandbox URL requires a numeric loopback address")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	h := &http.Client{Timeout: 75 * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Client{base: strings.TrimRight(address, "/"), http: h}, nil
}

func (c *Client) call(ctx context.Context, method, path, id string, input any, max int64) ([]byte, error) {
	var body []byte
	if input != nil {
		var err error
		body, err = json.Marshal(input)
		if err != nil {
			return nil, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if id != "" {
		req.Header.Set("Idempotency-Key", id)
	}
	response, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	b, err := io.ReadAll(io.LimitReader(response.Body, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > max {
		return nil, errors.New("sandbox response exceeded size limit")
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, &HTTPError{response.StatusCode, string(b)}
	}
	return b, nil
}
func (c *Client) Create(ctx context.Context, source state.Source) (state.Workspace, error) {
	data, err := c.call(ctx, "POST", "/v1/workspaces", "", source, 64<<10)
	ws := state.Workspace{}
	if err == nil {
		err = json.Unmarshal(data, &ws)
	}
	if err == nil && (!state.ValidID(ws.ID) || ws.SourceHash != source.SHA256 || ws.State != "ready") {
		err = errors.New("workspace creation response mismatch")
	}
	return ws, err
}

func executionPath(ws string) string { return "/v1/workspaces/" + ws + "/executions" }

func (c *Client) Get(ctx context.Context, ws, id string) (state.Result, error) {
	b, err := c.call(ctx, "GET", executionPath(ws)+"/"+id, "", nil, 256<<10)
	r := state.Result{}
	if err == nil {
		err = json.Unmarshal(b, &r)
	}
	return r, err
}
func (c *Client) Submit(ctx context.Context, ws, id string, i state.Input) (state.Result, error) {
	b, err := c.call(ctx, "POST", executionPath(ws), id, i, 256<<10)
	r := state.Result{}
	if err == nil {
		err = json.Unmarshal(b, &r)
	}
	return r, err
}

func (c *Client) Resolve(ctx context.Context, ws, id string, input state.Input) (state.Result, error) {
	return c.resolve(ctx, ws, id, input, nil)
}

// canSubmit guards each POST independently of the context used for status lookups.
func (c *Client) resolve(ctx context.Context, ws, id string, input state.Input, canSubmit func() error) (state.Result, error) {
	frozen, err := json.Marshal(input)
	if err != nil {
		return state.Result{}, err
	}
	var last state.Result
	backoff := 100 * time.Millisecond
	for {
		delay := 75 * time.Millisecond
		r, err := c.Get(ctx, ws, id)
		var remote *HTTPError
		if errors.As(err, &remote) && remote.Code == 404 {
			if canSubmit != nil {
				if err := canSubmit(); err != nil {
					return last, err
				}
			}
			r, err = c.Submit(ctx, ws, id, input)
		}
		if err == nil {
			if r.RequestID != id || r.WorkspaceID != ws || r.StdinHash != state.Digest(input.Stdin) || r.PayloadHash != state.Digest(frozen) {
				return last, errors.New("execution identity or payload mismatch")
			}
			last = r
			if r.Terminal() {
				return r, nil
			}
		} else if errors.As(err, &remote) {
			switch {
			case remote.Code == http.StatusTooManyRequests:
				delay = backoff/2 + rand.N(backoff/2)
				backoff = min(backoff*2, time.Second)
			case remote.Code >= 400 && remote.Code < 500:
				return last, err
			}
		}
		select {
		case <-ctx.Done():
			return last, errors.Join(ctx.Err(), err)
		case <-time.After(delay):
		}
	}
}

func (c *Client) Backup(ctx context.Context, ws, id string) ([]byte, error) {
	return c.call(ctx, "GET", "/v1/workspaces/"+ws+"/attempts/"+id+"/backup", "", nil, state.MaxBackup)
}
