package dockerexec

import (
	"bytes"
	"errors"
	"testing"

	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

func TestDeadlineEvidence(t *testing.T) {
	success := 0
	for _, tc := range []struct {
		name                string
		observation         execState
		inspectErr, stopErr error
		want                string
		called              bool
	}{
		{"natural exit", execState{Pid: 5, ExitCode: &success}, nil, nil, state.Succeeded, false},
		{"never launched", execState{}, nil, nil, state.Unknown, false},
		{"confirmed stop", execState{Running: true, Pid: 5}, nil, nil, state.TimedOut, true},
		{"lost stop", execState{Running: true, Pid: 5}, nil, errors.New("connection lost"), state.Unknown, true},
		{"cannot inspect", execState{}, errors.New("unavailable"), nil, state.Unknown, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			r := atDeadline(tc.observation, tc.inspectErr, func() error { called = true; return tc.stopErr })
			if r.Status != tc.want || called != tc.called || (r.ExitCode != nil) != (tc.want == state.Succeeded) ||
				(r.StoppedAt != "") != (tc.want == state.TimedOut) {
				t.Fatalf("%+v stop called=%t", r, called)
			}
		})
	}
}

func TestDemuxPreservesStreamsAndRejectsPartialFrame(t *testing.T) {
	src := []byte{1, 0, 0, 0, 0, 0, 0, 3, 'a', 'b', 'c', 2, 0, 0, 0, 0, 0, 0, 1, 'z'}
	out := &limited{max: 2}
	var stderr bytes.Buffer
	if err := demux(out, &stderr, bytes.NewReader(src)); err != nil || out.String() != "ab" || !out.truncated || stderr.String() != "z" {
		t.Fatalf("%q %q %v", out.String(), stderr.String(), err)
	}
	if err := demux(out, &stderr, bytes.NewReader(src[:len(src)-1])); err == nil {
		t.Fatal("accepted a truncated frame")
	}
}
