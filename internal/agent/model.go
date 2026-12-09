package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/migration"
)

type Function struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}
type Call struct {
	ID       string   `json:"id"`
	Type     string   `json:"type"`
	Function Function `json:"function"`
}
type Message struct {
	Role       string  `json:"role"`
	Content    *string `json:"content,omitempty"`
	Calls      []Call  `json:"tool_calls,omitempty"`
	ToolCallID string  `json:"tool_call_id,omitempty"`
}

const systemPrompt = `You are migrating a synthetic, local SQLite fixture.
Call probe_source first to see source status values. The source is user_version=1 with
tasks(id INTEGER PRIMARY KEY, title TEXT NOT NULL, status_text TEXT NOT NULL, created_at TEXT NOT NULL).
Produce SQL for statuses(id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE)
and tasks(id INTEGER PRIMARY KEY, title TEXT NOT NULL, status_id INTEGER NOT NULL REFERENCES statuses(id), created_at TEXT NOT NULL).
Preserve every original row, title, timestamp and task ID. Normalize ASCII statuses by trimming ASCII spaces, lowercasing and replacing '-' with '_'. Empty normalized status is an error.
Enable foreign keys before starting a transaction. Use a single transaction for data/schema changes and PRAGMA user_version=2.
Call apply_sql with SQL only. SQL runs against a fresh copy of the sealed source every time. Call verify_delivery after a successful application.
Tool calls and results may be persisted and resumed. Follow status and verification results. Do not request any external data.`

const toolSpec = `[
 {"type":"function","function":{"name":"probe_source","description":"Read grouped source status strings and counts","parameters":{"type":"object","properties":{},"additionalProperties":false}}},
 {"type":"function","function":{"name":"apply_sql","description":"Apply SQL to a fresh isolated SQLite copy","parameters":{"type":"object","properties":{"sql":{"type":"string"}},"required":["sql"],"additionalProperties":false}}},
 {"type":"function","function":{"name":"verify_delivery","description":"Export and independently verify the latest successful migration","parameters":{"type":"object","properties":{},"additionalProperties":false}}}
]`

type Next func(context.Context, []Message) (Message, error)

func callMessage(id, name, args string) Message {
	return Message{Role: "assistant", Calls: []Call{{ID: id, Type: "function", Function: Function{Name: name, Arguments: args}}}}
}

func fixedNext(mode string) Next {
	return func(_ context.Context, messages []Message) (Message, error) {
		if len(messages) == 1 && mode == "scripted" {
			return callMessage("probe-1", "probe_source", "{}"), nil
		}
		for _, msg := range messages {
			if msg.Role == "assistant" && len(msg.Calls) > 0 && msg.Calls[0].Function.Name == "apply_sql" {
				return callMessage("verify-1", "verify_delivery", "{}"), nil
			}
		}
		args, _ := json.Marshal(map[string]string{"sql": migration.FixedSQL})
		return callMessage("apply-1", "apply_sql", string(args)), nil
	}
}

func modelConfig() (string, string, string, error) {
	base, key, model := strings.TrimRight(os.Getenv("SANDBOX_MODEL_BASE_URL"), "/"), os.Getenv("SANDBOX_MODEL_API_KEY"), os.Getenv("SANDBOX_MODEL_NAME")
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1" || u.Hostname() == "::1"))) ||
		key == "" || model == "" {
		return "", "", "", errors.New("set SANDBOX_MODEL_BASE_URL, SANDBOX_MODEL_API_KEY and SANDBOX_MODEL_NAME; use HTTPS or a local HTTP endpoint")
	}
	return base, key, model, nil
}

func modelNext(ctx context.Context, messages []Message) (Message, error) {
	base, key, model, err := modelConfig()
	if err != nil {
		return Message{}, err
	}
	body, err := json.Marshal(map[string]any{
		"model": model, "messages": messages, "tools": json.RawMessage(toolSpec), "tool_choice": "required",
	})
	if err != nil {
		return Message{}, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", base+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return Message{}, err
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	h := &http.Client{Timeout: 60 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := h.Do(req)
	if err != nil {
		return Message{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return Message{}, fmt.Errorf("model HTTP %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 1<<20+1))
	if err != nil {
		return Message{}, err
	}
	if len(data) > 1<<20 {
		return Message{}, errors.New("model response exceeded 1 MiB")
	}
	var reply struct {
		Choices []struct {
			Message Message `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(data, &reply); err != nil {
		return Message{}, err
	}
	if len(reply.Choices) != 1 {
		return Message{}, errors.New("expected one model choice")
	}
	return reply.Choices[0].Message, nil
}

func checkMessage(m Message) error {
	if m.Role != "assistant" || len(m.Calls) < 1 || len(m.Calls) > 4 || m.ToolCallID != "" {
		return errors.New("expected an assistant message containing 1..4 tool calls")
	}
	seen := map[string]bool{}
	for _, c := range m.Calls {
		if c.ID == "" || len(c.ID) > 128 || c.Type != "function" || len(c.Function.Arguments) > 256<<10 || seen[c.ID] {
			return errors.New("invalid assistant tool call")
		}
		seen[c.ID] = true
	}
	return nil
}
