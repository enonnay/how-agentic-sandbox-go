package dockerexec

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/api/types/volume"
	"github.com/docker/docker/client"
	"github.com/docker/docker/errdefs"

	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

const Image = "go-agent-sandbox:0.1"
const businessUser = "10001:10001"
const ownerLabel = "io.go-agent-sandbox.workspace"

type Engine struct {
	api   *client.Client
	image string
}

func Open(ctx context.Context, image string) (*Engine, error) {
	api, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, err
	}
	ping, err := api.Ping(ctx)
	if err != nil {
		api.Close()
		return nil, fmt.Errorf("Docker Engine: %w", err)
	}
	if ping.OSType != "linux" {
		api.Close()
		return nil, fmt.Errorf("Linux Docker Engine required, found %q", ping.OSType)
	}
	api.NegotiateAPIVersionPing(ping)
	img, err := api.ImageInspect(ctx, image)
	if err != nil {
		api.Close()
		return nil, fmt.Errorf("Docker image %s: %w", image, err)
	}
	return &Engine{api: api, image: img.ID}, nil
}
func (e *Engine) Close() error { return e.api.Close() }

func name(id, role string) string { return "gas-" + id + "-" + role }

func (e *Engine) container(ctx context.Context, id, role string) (container.InspectResponse, error) {
	info, err := e.api.ContainerInspect(ctx, name(id, role))
	if err == nil && (info.Config == nil || info.Config.Labels[ownerLabel] != id || info.Config.Labels["io.go-agent-sandbox.role"] != role) {
		return info, errors.New("container ownership mismatch")
	}
	return info, err
}

func (e *Engine) createContainer(ctx context.Context, ws, role, user string, volumes []mount.Mount) (string, error) {
	pids := int64(64)
	config := &container.Config{
		Image: e.image, User: user, WorkingDir: "/workspace",
		Entrypoint: []string{"/bin/sleep", "infinity"},
		Env:        []string{"HOME=/tmp", "TMPDIR=/tmp"},
		Labels:     map[string]string{ownerLabel: ws, "io.go-agent-sandbox.role": role},
	}
	host := &container.HostConfig{
		NetworkMode: "none", ReadonlyRootfs: true,
		CapDrop: []string{"ALL"}, SecurityOpt: []string{"no-new-privileges:true"},
		Mounts:    volumes,
		Tmpfs:     map[string]string{"/tmp": "rw,nosuid,nodev,noexec,size=112m,mode=1777"},
		Resources: container.Resources{Memory: 256 << 20, MemorySwap: 256 << 20, PidsLimit: &pids, NanoCPUs: 1_000_000_000},
		LogConfig: container.LogConfig{Type: "none"},
	}
	if user == "0:0" {
		host.CapAdd = []string{"CHOWN"}
	}
	response, err := e.api.ContainerCreate(ctx, config, host, nil, nil, name(ws, role))
	if err != nil {
		return "", err
	}
	if err := e.api.ContainerStart(ctx, response.ID, container.StartOptions{}); err != nil {
		return "", err
	}
	return response.ID, nil
}

func vol(ws, role, target string, ro bool) mount.Mount {
	return mount.Mount{Type: mount.TypeVolume, Source: name(ws, role), Target: target, ReadOnly: ro, VolumeOptions: &mount.VolumeOptions{NoCopy: true}}
}

func (e *Engine) Create(ctx context.Context, ws state.Workspace, source []byte) error {
	for _, role := range []string{"source", "work"} {
		v, err := e.api.VolumeCreate(ctx, volume.CreateOptions{Name: name(ws.ID, role), Driver: "local", Labels: map[string]string{ownerLabel: ws.ID}})
		if err != nil {
			return err
		}
		if v.Labels[ownerLabel] != ws.ID {
			return errors.New("volume ownership mismatch")
		}
	}
	work := vol(ws.ID, "work", "/workspace", false)
	initID, err := e.createContainer(ctx, ws.ID, "init", "0:0", []mount.Mount{vol(ws.ID, "source", "/source", false), work})
	if err != nil {
		return err
	}
	r, out := e.run(ctx, initID, state.Input{Argv: []string{"/bin/sh", "-ec", "umask 022; cat > /source/source.db; chmod 0444 /source/source.db; chmod 0770 /workspace; chown 10001:10001 /workspace; sha256sum /source/source.db"}, Workdir: ".", TimeoutMS: 20000, Stdin: source}, noID, noStart, 512)
	if r.Status != state.Succeeded || !r.OutputComplete || !strings.HasPrefix(string(out), ws.SourceHash+"  /source/source.db") {
		return fmt.Errorf("source initialization failed: %s %s", r.Detail, r.Stderr)
	}
	if err := e.removeContainer(ctx, ws.ID, "init"); err != nil {
		return err
	}
	_, err = e.createContainer(ctx, ws.ID, "exec", businessUser, []mount.Mount{vol(ws.ID, "source", "/source", true), work})
	return err
}

func noID(string) error { return nil }
func noStart() error    { return nil }

func (e *Engine) Execute(r state.Result, i state.Input, rememberID func(string) error, rememberStart func() error) state.Result {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	info, err := e.container(ctx, r.WorkspaceID, "exec")
	if err == nil && info.State != nil && !info.State.Running {
		// A previous, confirmed timeout may have stopped this container.
		err = e.api.ContainerStart(ctx, info.ID, container.StartOptions{})
	}
	cancel()
	if err != nil {
		return state.Result{Status: state.Failed, Stage: "create_exec", Detail: err.Error()}
	}
	i.Argv = append([]string{"/usr/local/bin/run-in-workdir", i.Workdir}, i.Argv...)
	i.Workdir = "."
	result, out := e.run(context.Background(), info.ID, i, rememberID, rememberStart, 16<<10)
	result.Stdout = strings.ToValidUTF8(string(out), "�")
	return result
}

func (e *Engine) stop(ctx context.Context, id string) error {
	immediate := 0
	stopErr := e.api.ContainerStop(ctx, id, container.StopOptions{Timeout: &immediate})
	info, err := e.api.ContainerInspect(ctx, id)
	if err != nil {
		return errors.Join(stopErr, err)
	}
	if info.State == nil || info.State.Running || info.State.Restarting {
		return errors.Join(stopErr, errors.New("container stop unconfirmed"))
	}
	return nil
}
func (e *Engine) Stop(ctx context.Context, ws state.Workspace) error {
	info, err := e.container(ctx, ws.ID, "exec")
	if err != nil {
		return err
	}
	return e.stop(ctx, info.ID)
}

func (e *Engine) removeContainer(ctx context.Context, ws, role string) error {
	info, err := e.container(ctx, ws, role)
	if errdefs.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	err = e.api.ContainerRemove(ctx, info.ID, container.RemoveOptions{Force: true})
	if errdefs.IsNotFound(err) {
		return nil
	}
	return err
}

func (e *Engine) Delete(ctx context.Context, ws state.Workspace) error {
	for _, role := range []string{"export", "exec", "init"} {
		if err := e.removeContainer(ctx, ws.ID, role); err != nil {
			return err
		}
	}
	for _, role := range []string{"work", "source"} {
		id := name(ws.ID, role)
		v, err := e.api.VolumeInspect(ctx, id)
		if errdefs.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		if v.Labels[ownerLabel] != ws.ID {
			return errors.New("volume ownership mismatch")
		}
		if err := e.api.VolumeRemove(ctx, id, false); err != nil && !errdefs.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (e *Engine) Backup(ctx context.Context, ws state.Workspace, id string) ([]byte, error) {
	info, err := e.container(ctx, ws.ID, "exec")
	if err != nil {
		return nil, err
	}
	if err := e.stop(ctx, info.ID); err != nil {
		return nil, err
	}
	if !state.ValidID(id) {
		return nil, state.ErrMissing
	}
	if err := e.removeContainer(ctx, ws.ID, "export"); err != nil {
		return nil, err
	}
	helper, err := e.createContainer(ctx, ws.ID, "export", businessUser, []mount.Mount{vol(ws.ID, "work", "/workspace", true)})
	if err != nil {
		return nil, err
	}
	defer func() {
		end, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = e.removeContainer(end, ws.ID, "export")
	}()
	r, out := e.run(ctx, helper, state.Input{Argv: []string{"/usr/local/bin/export-backup", id}, Workdir: ".", TimeoutMS: 20000}, noID, noStart, state.MaxBackup)
	if r.Status != state.Succeeded || !r.OutputComplete || r.StdoutTruncated || len(out) == 0 {
		return nil, fmt.Errorf("backup failed: %s %s", r.Detail, r.Stderr)
	}
	return out, nil
}

func workdir(p string) string { return path.Join("/workspace", p) }
