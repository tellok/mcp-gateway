package gateway

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/docker/mcp-gateway/pkg/catalog"
	"github.com/docker/mcp-gateway/pkg/policy"
	"github.com/docker/mcp-gateway/pkg/remoteurl"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestRemoteProbeSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		var times []time.Duration
		runRemoteProbes(ctx, remoteRetryMin, func(probe context.Context) error {
			if d, ok := probe.Deadline(); !ok || time.Until(d) != 10*time.Second {
				t.Fatal("missing timeout")
			}
			times = append(times, time.Since(start))
			start = time.Now()
			if len(times) == 8 {
				return nil
			}
			if len(times) == 10 {
				cancel()
			}
			return errors.New("offline")
		})
		for i, want := range []time.Duration{5, 5, 10, 20, 40, 80, 120, 120, 30, 5} {
			if times[i] != want*time.Second {
				t.Fatalf("delay %d: %v", i, times)
			}
		}
	})
}

func TestRemoteToolRecovery(t *testing.T) {
	t.Setenv(remoteurl.AllowInsecureRemoteURLEnv, "1")
	var online atomic.Bool
	var calls atomic.Int32
	upstream := mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, &mcp.ServerOptions{PageSize: 1})
	add := func(name, desc string) {
		upstream.AddTool(&mcp.Tool{Name: name, Description: desc, InputSchema: map[string]any{"type": "object"}}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			calls.Add(1)
			return &mcp.CallToolResult{}, nil
		})
	}
	add("a", "old")
	add("blocked", "policy")
	add("hidden", "allowlist")
	add("z", "last page")
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upstream }, nil)
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !online.Load() {
			http.Error(w, "offline", 503)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer host.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	g := NewGateway(Config{}, nil)
	g.remoteCtx = ctx
	g.remoteWatches = map[string]remoteWatch{}
	g.mcpServer = mcp.NewServer(&mcp.Implementation{Name: "gateway", Version: "1"}, nil)
	pc := newMockPolicyClient()
	pc.deny("device", "dev__blocked", policy.ActionLoad, "test")
	g.policyClient = pc
	cfg := Configuration{serverNames: []string{"device"}, servers: map[string]catalog.Server{"device": {Prefix: "dev", Remote: catalog.Remote{URL: host.URL, Transport: "http"}}}}
	cfg.tools.ServerTools = map[string][]string{"device": {"a", "blocked", "z", "new"}}
	if err := g.ReloadConfiguration(ctx, cfg, nil, nil); err != nil {
		t.Fatal(err)
	}
	if len(g.GetToolRegistrations()) != 0 {
		t.Fatal("offline server registered tools")
	}
	online.Store(true)
	for len(g.GetToolRegistrations()) == 0 {
		select {
		case <-ctx.Done():
			t.Fatal("did not recover")
		case <-time.After(20 * time.Millisecond):
		}
	}
	ct, st := mcp.NewInMemoryTransports()
	ss, err := g.mcpServer.Connect(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ss.Close()
	session, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	check := func(expected map[string]string) {
		t.Helper()
		listed, err := session.ListTools(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		regs := g.GetToolRegistrations()
		if len(listed.Tools) != len(expected) || len(regs) != len(expected) {
			t.Fatalf("unexpected registrations %v", regs)
		}
		for _, tool := range listed.Tools {
			if desc, ok := expected[tool.Name]; !ok || desc != tool.Description || regs[tool.Name].Tool.Description != desc {
				t.Fatalf("unexpected tool %+v", tool)
			}
		}
	}
	first := map[string]string{"dev__a": "old", "dev__z": "last page"}
	check(first)
	sc, _, _ := cfg.Find("device")
	online.Store(false)
	if err := g.probeRemoteTools(ctx, cfg, sc); err == nil {
		t.Fatal("offline probe succeeded")
	}
	check(first)
	if err := g.ReloadConfiguration(ctx, cfg, nil, nil); err != nil {
		t.Fatal(err)
	}
	check(first)
	online.Store(true)
	upstream.RemoveTools("z")
	add("a", "changed")
	add("new", "added")
	if err := g.probeRemoteTools(ctx, cfg, sc); err != nil {
		t.Fatal(err)
	}
	check(map[string]string{"dev__a": "changed", "dev__new": "added"})
	upstream.RemoveTools("a", "new", "blocked", "hidden")
	if err := g.probeRemoteTools(ctx, cfg, sc); err != nil {
		t.Fatal(err)
	}
	check(nil)
	if err := g.ReloadConfiguration(ctx, Configuration{servers: cfg.servers}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if len(g.remoteWatches) != 0 {
		t.Fatal("disabled provider still being watched")
	}
	if calls.Load() != 0 {
		t.Fatal("probe called a business tool")
	}
}

func TestRemoteProbeDiscardAfterDisable(t *testing.T) {
	g := NewGateway(Config{}, nil)
	g.mcpServer = mcp.NewServer(&mcp.Implementation{Name: "gateway", Version: "1"}, nil)
	cfg := Configuration{serverNames: []string{"device"}, servers: map[string]catalog.Server{"device": {Remote: catalog.Remote{URL: "https://example.invalid/mcp"}}}}
	g.configuration = cfg
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	sc, _, _ := cfg.Find("device")
	g.remoteWatches = map[string]remoteWatch{"device": {server: sc, stop: stop}}
	caps := &Capabilities{Tools: g.registerListedTools(ctx, cfg, sc, []*mcp.Tool{{Name: "test", InputSchema: map[string]any{"type": "object"}}})}
	done := make(chan error, 1)
	go func() {
		<-ctx.Done()
		done <- g.syncRemoteTools(ctx, "device", caps)
	}()
	if err := g.ReloadConfiguration(t.Context(), Configuration{servers: cfg.servers}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) || len(g.GetToolRegistrations()) != 0 {
		t.Fatalf("late response from disabled server: %v", err)
	}
}

func TestRemoteProbeRejectCollision(t *testing.T) {
	g := NewGateway(Config{}, nil)
	g.mcpServer = mcp.NewServer(&mcp.Implementation{Name: "gateway", Version: "1"}, nil)
	for _, name := range []string{"first", "second"} {
		sc := &catalog.ServerConfig{Name: name}
		caps := &Capabilities{Tools: g.registerListedTools(t.Context(), Configuration{}, sc, []*mcp.Tool{{Name: "shared", InputSchema: map[string]any{"type": "object"}}})}
		err := g.syncRemoteTools(t.Context(), name, caps)
		if (err == nil) != (name == "first") {
			t.Fatalf("collision gate: %s %v", name, err)
		}
	}
	if g.GetToolRegistrations()["shared"].ServerName != "first" {
		t.Fatal("another source replaced the tool")
	}
}
