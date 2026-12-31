package gateway

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/docker/mcp-gateway/pkg/catalog"
	"github.com/docker/mcp-gateway/pkg/log"
	mcpclient "github.com/docker/mcp-gateway/pkg/mcp"
)

const (
	remoteProbeInterval = 30 * time.Second
	remoteProbeTimeout  = 10 * time.Second
	remoteRetryMin      = 5 * time.Second
	remoteRetryMax      = 2 * time.Minute
)

type remoteWatch struct {
	stop   context.CancelFunc
	server *catalog.ServerConfig
}

// On a reload, retain tools only for the same endpoint and credentials.
// Reapply both the new allowlist and the load policy (in reloadConfiguration).
func (g *Gateway) lastRemoteTools(cfg Configuration, sc *catalog.ServerConfig) []ToolRegistration {
	g.capabilitiesMu.RLock()
	defer g.capabilitiesMu.RUnlock()
	w, ok := g.remoteWatches[sc.Name]
	current := g.serverCapabilities[sc.Name]
	if !ok || current == nil || !reflect.DeepEqual(w.server, sc) {
		return nil
	}
	prefix := prefixToolName(g.getToolNamePrefix(sc), "")
	var tools []ToolRegistration
	for _, n := range current.ToolNames {
		r, ok := g.toolRegistrations[n]
		if ok && r.ServerName == sc.Name && isToolEnabled(cfg, sc.Name, sc.Spec.Image, strings.TrimPrefix(n, prefix), g.ToolNames) {
			tools = append(tools, r)
		}
	}
	return tools
}

// One worker per active remote. Cancel under capabilitiesMu so an old
// configuration cannot publish an in-flight response after removal/reload.
func (g *Gateway) watchRemoteLocked(cfg Configuration, name string) {
	if g.remoteCtx == nil {
		return
	}
	if w, ok := g.remoteWatches[name]; ok {
		w.stop()
		delete(g.remoteWatches, name)
	}
	sc, _, _ := cfg.Find(name)
	if sc == nil || !sc.IsRemote() {
		return
	}
	// Only immutable metadata for this source is needed by the policy gate.
	snapshot := Configuration{
		servers:                   map[string]catalog.Server{name: sc.Spec},
		workingSet:                cfg.workingSet,
		serverCatalogs:            map[string]string{name: cfg.serverCatalogs[name]},
		serverSourceTypeOverrides: map[string]string{name: cfg.serverSourceTypeOverrides[name]},
	}
	if names, ok := cfg.tools.ServerTools[name]; ok {
		snapshot.tools.ServerTools = map[string][]string{name: names}
	}
	ctx, stop := context.WithCancel(g.remoteCtx)
	g.remoteWatches[name] = remoteWatch{stop: stop, server: sc}
	delay := remoteProbeInterval
	if current := g.serverCapabilities[name]; current == nil || len(current.ToolNames) == 0 {
		delay = remoteRetryMin
	}
	go runRemoteProbes(ctx, delay, func(ctx context.Context) error {
		return g.probeRemoteTools(ctx, snapshot, sc)
	})
}

func runRemoteProbes(ctx context.Context, delay time.Duration, probe func(context.Context) error) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	retry := remoteRetryMin
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			attempt, cancel := context.WithTimeout(ctx, remoteProbeTimeout)
			err := probe(attempt)
			cancel()
			if ctx.Err() != nil {
				return
			}
			delay = remoteProbeInterval
			if err != nil {
				delay = retry
				retry = min(2*retry, remoteRetryMax)
			} else {
				retry = remoteRetryMin
			}
			timer.Reset(delay)
		}
	}
}

// Use a fresh discovery session, independent of cached user sessions that
// may have expired while the remote was offline. Never invoke tools here.
func (g *Gateway) probeRemoteTools(ctx context.Context, cfg Configuration, sc *catalog.ServerConfig) error {
	client := mcpclient.NewRemoteDiscoveryClient(sc, remoteProbeTimeout)
	if err := client.Initialize(ctx, nil, false, nil, nil, nil); err != nil {
		return err
	}
	defer client.Session().Close()
	tools, err := listToolPages(ctx, client.Session())
	if err != nil {
		return err
	}
	caps := &Capabilities{Tools: g.registerListedTools(ctx, cfg, sc, tools)}
	valid := filterInvalidCapabilities(caps)
	if len(valid.Tools) != len(caps.Tools) {
		return fmt.Errorf("invalid tool definition")
	}
	allowed, err := g.evaluateToolPolicy(ctx, cfg, valid, "remote tool")
	if err != nil {
		return err
	}
	return g.syncRemoteTools(ctx, sc.Name, allowed)
}

func listToolPages(ctx context.Context, session *mcp.ClientSession) ([]*mcp.Tool, error) {
	var tools []*mcp.Tool
	cursor := ""
	seen := map[string]bool{}
	for range 1024 {
		if seen[cursor] {
			return nil, fmt.Errorf("repeated tools/list cursor")
		}
		seen[cursor] = true
		page, err := session.ListTools(ctx, &mcp.ListToolsParams{Cursor: cursor})
		if err != nil {
			return nil, err
		}
		if page == nil || page.Tools == nil {
			return nil, fmt.Errorf("invalid tools/list response")
		}
		for _, tool := range page.Tools {
			if tool == nil || tool.Name == "" {
				return nil, fmt.Errorf("invalid tools/list entry")
			}
		}
		tools = append(tools, page.Tools...)
		cursor = page.NextCursor
		if cursor == "" {
			return tools, nil
		}
	}
	return nil, fmt.Errorf("tools/list exceeded 1024 pages")
}

func (g *Gateway) syncRemoteTools(ctx context.Context, name string, caps *Capabilities) error {
	g.capabilitiesMu.Lock()
	defer g.capabilitiesMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	existing := maps.Clone(g.toolRegistrations)
	maps.DeleteFunc(existing, func(_ string, r ToolRegistration) bool { return r.ServerName == name })
	if err := validateExternalToolNameCollisions(caps.Tools, existing); err != nil {
		return err
	}
	current := g.serverCapabilities[name]
	if current == nil {
		current = &ServerCapabilities{}
	}
	names := caps.ToolNames()
	_, removed := diffStringSlices(current.ToolNames, names)
	changed := 0
	for _, r := range caps.Tools {
		if prev, ok := g.toolRegistrations[r.Tool.Name]; ok && reflect.DeepEqual(prev.Tool, r.Tool) {
			continue
		}
		g.mcpServer.AddTool(r.Tool, r.Handler)
		g.toolRegistrations[r.Tool.Name] = r
		changed++
	}
	if len(removed) > 0 {
		g.mcpServer.RemoveTools(removed...)
		for _, n := range removed {
			delete(g.toolRegistrations, n)
		}
	}
	// Leave prompts, resources and templates untouched.
	next := *current
	next.ToolNames = names
	g.serverCapabilities[name] = &next
	available := Capabilities{}
	if prev := g.serverAvailableCapabilities[name]; prev != nil {
		available = *prev
	}
	available.Tools = caps.Tools
	g.serverAvailableCapabilities[name] = &available
	if changed+len(removed) > 0 {
		log.Logf("Remote tools %q: added/updated %d, removed %d", name, changed, len(removed))
	}
	return nil
}
