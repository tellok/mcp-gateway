package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/docker/mcp-gateway/pkg/catalog"
	mcpclient "github.com/docker/mcp-gateway/pkg/mcp"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type skillsTestClient struct {
	mcpclient.Client
	session *mcp.ClientSession
}

func (c *skillsTestClient) Session() *mcp.ClientSession { return c.session }

func TestNativeSkillsGateway(t *testing.T) {
	t.Run("allowlist", func(t *testing.T) { testSkillsProviders(t, "allowed-a, allowed-b,legacy", 2) })
	t.Run("explicit empty", func(t *testing.T) { testSkillsProviders(t, "", 3) })
}

func testSkillsProviders(t *testing.T, names string, want int) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	g := NewGateway(Config{}, nil)
	g.configuration = Configuration{
		serverNames: []string{"allowed-a", "allowed-b", "not-selected", "legacy", "offline"},
		servers:     map[string]catalog.Server{},
	}
	opt := &mcp.ServerOptions{}
	mw := g.configureSkills(opt, names, true)
	g.mcpServer = mcp.NewServer(&mcp.Implementation{Name: "gateway", Version: "test"}, opt)
	g.mcpServer.AddReceivingMiddleware(mw)
	ct, st := mcp.NewInMemoryTransports()
	ss, err := g.mcpServer.Connect(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ss.Close()

	var breakPagination, injectInvalid atomic.Bool
	var bCalls atomic.Int32
	for _, name := range g.configuration.ServerNames() {
		g.configuration.servers[name] = catalog.Server{Image: "fake-image"}
		if name == "offline" {
			getter := &clientGetter{err: fmt.Errorf("offline")}
			getter.once.Do(func() {})
			g.clientPool.keptClients[clientKey{serverName: name, session: ss}] = keptClient{Getter: getter}
			continue
		}
		// The legacy source does not advertise the extension. It must never receive Skills requests.
		providerOptions := &mcp.ServerOptions{HasResources: true}
		if name != "legacy" {
			providerOptions.Capabilities = &mcp.ServerCapabilities{}
			providerOptions.Capabilities.AddExtension(skillsExtension, nil)
		}
		file := "test content " + name
		digest := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(file)))
		manifest := json.RawMessage(fmt.Sprintf(`{"uri":"skill://demo/SKILL.md","frontmatter":{"name":"demo","description":"A harmless demo"},"resources":[{"uri":"skill://demo/SKILL.md","digest":%q,"size":%d},{"uri":"skill://demo/examples/example.md","digest":%q,"size":%d}]}`, digest, len(file), digest, len(file)))
		if name == "allowed-a" {
			manifest = json.RawMessage(strings.Replace(string(manifest), `"frontmatter":{"name":"demo","description":"A harmless demo"}`, `"name":"demo","description":"A harmless demo"`, 1))
		}
		providerOptions.GatewaySkillsHandler = func(_ context.Context, method string, _ *mcp.ServerSession, p *mcp.GatewaySkillsParams) (*mcp.GatewaySkillsResult, error) {
			if name == "legacy" || (names != "" && name == "not-selected") {
				t.Error("ineligible upstream received a request")
			}
			if name == "allowed-b" {
				bCalls.Add(1)
			}
			if method == "skills/get" {
				if p.URI != "skill://demo/SKILL.md" {
					t.Error("upstream expected its own URI")
				}
				return &mcp.GatewaySkillsResult{"skill": manifest}, nil
			}
			if name == "allowed-b" && breakPagination.Load() {
				return &mcp.GatewaySkillsResult{"skills": json.RawMessage("[" + string(manifest) + "]"), "nextCursor": json.RawMessage(`"page-2"`)}, nil
			}
			if p == nil || p.Cursor == "" {
				return &mcp.GatewaySkillsResult{"skills": json.RawMessage(`[]`), "nextCursor": json.RawMessage(`"page-2"`)}, nil
			}
			if p.Cursor != "page-2" {
				t.Errorf("unexpected cursor %q", p.Cursor)
			}
			if injectInvalid.Load() && name == "allowed-a" {
				duplicate := strings.ReplaceAll(string(manifest), "demo", "duplicate")
				return &mcp.GatewaySkillsResult{"skills": json.RawMessage(`[{},` + duplicate + "," + duplicate + "," + string(manifest) + "]")}, nil
			}
			return &mcp.GatewaySkillsResult{"skills": json.RawMessage("[" + string(manifest) + "]")}, nil
		}
		provider := mcp.NewServer(&mcp.Implementation{Name: name, Version: "test"}, providerOptions)
		for _, uri := range []string{"skill://demo/SKILL.md", "skill://demo/examples/example.md"} {
			provider.AddResource(&mcp.Resource{URI: uri, Name: "fixture"}, func(_ context.Context, r *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
				return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: r.Params.URI, Text: file}}}, nil
			})
		}
		providerCT, providerST := mcp.NewInMemoryTransports()
		ps, err := provider.Connect(ctx, providerST, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ps.Close() })
		tool := mcp.NewClient(&mcp.Implementation{Name: "gateway", Version: "test"}, nil)
		session, err := tool.Connect(ctx, providerCT, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = session.Close() })
		getter := &clientGetter{client: &skillsTestClient{session: session}}
		getter.once.Do(func() {})
		g.clientPool.keptClients[clientKey{serverName: name, session: ss}] = keptClient{Getter: getter}
	}

	c := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "test"}, nil)
	session, err := c.Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	caps := session.InitializeResult().Capabilities
	if _, ok := caps.Extensions[skillsExtension]; !ok || caps.Resources == nil {
		t.Fatal("initialize did not advertise skill resources")
	}
	listed, err := session.GatewaySkillsList(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	type testFile struct{ URI, Digest string }
	var entries []struct {
		Frontmatter struct{ Name, Description string }
		URI         string
		Resources   []testFile
	}
	if err := json.Unmarshal((*listed)["skills"], &entries); err != nil || len(entries) != want {
		t.Fatalf("expected %d paginated sources: %v (%+v)", want, err, entries)
	}
	if entries[0].URI == entries[1].URI {
		t.Fatal("namespace collision")
	}
	if names != "" && listed.GetMeta()["docker.com/skillsPartial"] != nil {
		t.Fatal("healthy allowlist marked partial")
	}
	for i, entry := range entries {
		if entry.Frontmatter.Name != "demo" || entry.Frontmatter.Description != "A harmless demo" {
			t.Fatal("missing normalized metadata")
		}
		actual, err := session.GatewaySkillsGet(ctx, &mcp.GatewaySkillsParams{URI: entry.URI})
		if err != nil || (*actual)["skill"] == nil {
			t.Fatalf("skills/get: %v", err)
		}
		var got struct{ Frontmatter struct{ Name string } }
		if json.Unmarshal((*actual)["skill"], &got) != nil || got.Frontmatter.Name != "demo" {
			t.Fatal("get failed to normalize metadata")
		}
		for _, resource := range entry.Resources {
			result, err := session.ReadResource(ctx, &mcp.ReadResourceParams{URI: resource.URI})
			if err != nil {
				t.Fatal(err)
			}
			content := result.Contents[0]
			if content.URI != resource.URI || fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(content.Text))) != resource.Digest || content.Text != "test content "+g.configuration.serverNames[i] {
				t.Fatalf("resource source or digest mismatch: %+v", content)
			}
		}
	}
	if _, err := session.ReadResource(ctx, &mcp.ReadResourceParams{URI: entries[0].URI + "/unlisted"}); err == nil {
		t.Fatal("read accepted an unlisted artifact")
	}
	if names == "" {
		if listed.GetMeta()["docker.com/skillsPartial"] != true {
			t.Fatal("offline server not reported")
		}
		return
	}
	injectInvalid.Store(true)
	checkPartial := func(count int) {
		t.Helper()
		result, err := session.GatewaySkillsList(ctx, nil)
		if err != nil || result.GetMeta()["docker.com/skillsPartial"] != true {
			t.Fatalf("expected partial list, got %v, %v", result, err)
		}
		var got []struct{ URI string }
		if json.Unmarshal((*result)["skills"], &got) != nil || len(got) != count || got[0].URI != entries[0].URI {
			t.Fatalf("unexpected surviving skills: %v", got)
		}
	}
	checkPartial(2)
	breakPagination.Store(true)
	checkPartial(1)
	before := bCalls.Load()
	if _, err := session.GatewaySkillsGet(ctx, &mcp.GatewaySkillsParams{URI: entries[0].URI}); err != nil {
		t.Fatal(err)
	}
	if _, err := session.ReadResource(ctx, &mcp.ReadResourceParams{URI: entries[0].URI}); err != nil {
		t.Fatal(err)
	}
	if bCalls.Load() != before {
		t.Fatal("targeted lookup contacted unrelated provider")
	}
	if _, err := session.GatewaySkillsGet(ctx, &mcp.GatewaySkillsParams{URI: entries[1].URI}); err == nil {
		t.Fatal("incomplete provider exposed a skill")
	}
	injectInvalid.Store(false)
	breakPagination.Store(false)
	recovered, err := session.GatewaySkillsList(ctx, nil)
	if err != nil || recovered.GetMeta()["docker.com/skillsPartial"] != nil || string((*recovered)["skills"]) != string((*listed)["skills"]) {
		t.Fatalf("expected original list after recovery, got %v, %v", recovered, err)
	}
}

func TestNativeSkillsDefaultOff(t *testing.T) {
	opt := &mcp.ServerOptions{}
	if NewGateway(Config{}, nil).configureSkills(opt, "", false) != nil || opt.GatewaySkillsHandler != nil || opt.Capabilities != nil {
		t.Fatal("unset variable should leave Skills disabled")
	}
	if NewGateway(Config{}, nil).configureSkills(opt, " , ", true) != nil || opt.GatewaySkillsHandler != nil || opt.Capabilities != nil {
		t.Fatal("Skills extension must be opt-in")
	}
	if NewGateway(Config{WorkingSet: "test-profile"}, nil).configureSkills(opt, "", true) != nil {
		t.Fatal("Skills extension must not be activated in working-set mode")
	}
}

func TestNativeSkillsAuthenticatedHTTP(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	g := NewGateway(Config{}, nil)
	opt := &mcp.ServerOptions{}
	mw := g.configureSkills(opt, "allowed-but-not-active", true)
	g.mcpServer = mcp.NewServer(&mcp.Implementation{Name: "gateway", Version: "test"}, opt)
	g.mcpServer.AddReceivingMiddleware(mw)
	// An allowlist entry alone must not activate this catalog server.
	g.configuration.servers = map[string]catalog.Server{"allowed-but-not-active": {Image: "unused-placeholder"}}
	gateway := mcp.NewStreamableHTTPHandler(func(_ *http.Request) *mcp.Server { return g.mcpServer }, nil)
	host := httptest.NewServer(authenticationMiddleware("fixture-only-token", gateway))
	defer host.Close()
	client := mcp.NewClient(&mcp.Implementation{Name: "HTTP test", Version: "test"}, nil)
	endpoint := host.URL + "/mcp"
	if session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: endpoint}, nil); err == nil {
		_ = session.Close()
		t.Fatal("authentication unexpectedly allowed access without a token")
	}
	htt := &http.Client{Transport: testSkillsRoundTripper(func(req *http.Request) (*http.Response, error) {
		clone := req.Clone(req.Context())
		clone.Header.Set("Authorization", "Bearer fixture-only-token")
		return http.DefaultTransport.RoundTrip(clone)
	})}
	conn, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: endpoint, HTTPClient: htt}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	listed, err := conn.GatewaySkillsList(ctx, nil)
	if err != nil || string((*listed)["skills"]) != "[]" {
		t.Fatalf("list via authenticated HTTP: %v, %v", listed, err)
	}
}

type testSkillsRoundTripper func(*http.Request) (*http.Response, error)

func (rt testSkillsRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return rt(req) }
