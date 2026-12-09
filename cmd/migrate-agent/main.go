package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/agent"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		if errors.Is(err, agent.ErrHandoff) {
			log.Print(err)
			os.Exit(2)
		}
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: migrate-agent run|resume|verify [flags]")
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	switch args[0] {
	case "run", "resume":
		resume := args[0] == "resume"
		defaultEndpoint := "http://127.0.0.1:8090"
		if resume {
			defaultEndpoint = ""
		}
		endpoint := flags.String("sandbox", defaultEndpoint, "sandboxd loopback origin")
		root := flags.String("data", "run/agent", "agent state directory")
		id := flags.String("task", "", "task identifier (generated for run)")
		mode := flags.String("mode", "fixed", "initial mode: fixed, scripted, model")
		var maxCalls, deadlineSeconds *int
		if !resume {
			maxCalls = flags.Int("max-calls", agent.DefaultMaxCalls, "maximum model requests for a new task")
			deadlineSeconds = flags.Int("deadline-seconds", int(agent.DefaultDeadline/time.Second), "time from task creation to its admission deadline")
		}
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if *id == "" && !resume {
			*id = state.NewID()
		}
		fmt.Printf("task_id=%s\n", *id)
		options := agent.Options{Root: *root, ID: *id, Endpoint: *endpoint, Mode: *mode, Resume: resume}
		if !resume {
			if *maxCalls < 1 || *deadlineSeconds < 1 || int64(*deadlineSeconds) > int64(math.MaxInt64)/int64(time.Second) {
				return errors.New("max-calls and deadline-seconds must be positive and fit the supported range")
			}
			options.MaxCalls, options.Deadline = *maxCalls, time.Duration(*deadlineSeconds)*time.Second
		}
		path, err := agent.Run(ctx, options)
		if path != "" {
			fmt.Println(path)
		}
		return err
	case "verify":
		dir := flags.String("task-dir", "", "directory containing source.db and delivery/")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if *dir == "" {
			return errors.New("-task-dir is required")
		}
		v, err := agent.VerifyTask(*dir)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(v)
	default:
		return errors.New("usage: migrate-agent run|resume|verify [flags]")
	}
}
