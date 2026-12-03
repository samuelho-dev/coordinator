package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/samuelho-dev/coordinator/internal/coordinator"
	"github.com/samuelho-dev/coordinator/internal/wire"
)

func privateTempDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestInitializePrivateNoOverwrite(t *testing.T) {
	dir := filepath.Join(privateTempDir(t), "private")
	if err := initialize([]string{"--directory", dir, "--owner", "alice"}); err != nil {
		t.Fatal(err)
	}
	configBytes, err := os.ReadFile(filepath.Join(dir, "server.json"))
	if err != nil {
		t.Fatal(err)
	}
	token, err := os.ReadFile(filepath.Join(dir, "owner.token"))
	if err != nil {
		t.Fatal(err)
	}
	var cfg wire.InspectorConfig
	if err = json.Unmarshal(configBytes, &cfg); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(strings.TrimSpace(string(token))))
	if len(cfg.Principals) != 1 || cfg.Principals[0].TokenHash != hex.EncodeToString(sum[:]) {
		t.Fatal("credential hash mismatch")
	}
	if info, err := os.Stat(filepath.Join(dir, "owner.token")); err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("credential is not private")
	}
	if err := initialize([]string{"--directory", dir}); err == nil {
		t.Fatal("overwrote existing files")
	}
	after, err := os.ReadFile(filepath.Join(dir, "owner.token"))
	if err != nil || string(after) != string(token) {
		t.Fatal("existing credential changed")
	}
}
func TestExecutableResolution(t *testing.T) {
	path, err := executablePath()
	if err != nil || !canonicalPath(path) {
		t.Fatalf("invalid executable path: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		t.Fatal("executable does not exist")
	}
}
func TestStageConfigRejectsEscapingSymlink(t *testing.T) {
	root := privateTempDir(t)
	input := filepath.Join(root, "input")
	if err := os.Mkdir(input, 0700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(root, "secret")
	if err := os.WriteFile(outside, []byte("secret"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(input, "inspector.json")); err != nil {
		t.Fatal(err)
	}
	if err := stageConfig([]string{"--input", input, "--destination", filepath.Join(root, "dest")}); err == nil {
		t.Fatal("accepted escaping symlink")
	}
}

func TestMessagingSetup(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "default", true: "enabled"}[enabled], func(t *testing.T) {
			dir := filepath.Join(privateTempDir(t), "server")
			args := []string{"--directory", dir}
			if enabled {
				args = append(args, "--messaging")
			}
			if err := initialize(args); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(filepath.Join(dir, "server.json"))
			if err != nil {
				t.Fatal(err)
			}
			var cfg wire.InspectorConfig
			if err := json.Unmarshal(raw, &cfg); err != nil {
				t.Fatal(err)
			}
			if len(cfg.Principals) != 1 || cfg.Principals[0].Messaging != enabled {
				t.Fatalf("principal: %+v", cfg.Principals)
			}
			if err := initialize([]string{"--directory", dir, "--messaging"}); err == nil {
				t.Fatal("overwrote principal")
			}
			after, err := os.ReadFile(filepath.Join(dir, "server.json"))
			if err != nil || string(after) != string(raw) {
				t.Fatal("principal changed on overwrite")
			}
		})
	}
}

func unsetEnv(t *testing.T, key string) {
	t.Helper()
	value, present := os.LookupEnv(key)
	if err := os.Unsetenv(key); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if present {
			_ = os.Setenv(key, value)
		} else {
			_ = os.Unsetenv(key)
		}
	})
}

func TestConnectMessagingOptIn(t *testing.T) {
	sum := sha256.Sum256([]byte("test-token-1234567890"))
	reg, err := coordinator.NewRegistry(wire.InspectorConfig{Principals: []wire.InspectorPrincipal{{ID: "owner", Owner: "owner", TokenHash: hex.EncodeToString(sum[:])}}})
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()
	server := httptest.NewServer(coordinator.Handler(reg))
	defer server.Close()
	t.Setenv("COORDINATOR_API_TOKEN", "test-token-1234567890")
	unsetEnv(t, "COORDINATOR_API_URL")
	for _, enabled := range []bool{false, true} {
		dir := filepath.Join(privateTempDir(t), "client")
		config := filepath.Join(dir, "inspector.json")
		args := []string{"--endpoint", server.URL, "--config", config}
		if enabled {
			args = append(args, "--messaging")
		}
		if err := connect(context.Background(), args); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(config)
		if err != nil {
			t.Fatal(err)
		}
		var cfg wire.ConnectorConfig
		if err := json.Unmarshal(raw, &cfg); err != nil {
			t.Fatal(err)
		}
		if cfg.Messaging != enabled || cfg.InspectorURL != server.URL || cfg.TokenFile != filepath.Join(dir, "inspector.token") || cfg.APIToken != "" {
			t.Fatalf("config: %+v", cfg)
		}
		if err := connect(context.Background(), args); err == nil {
			t.Fatal("overwrote config")
		}
		after, err := os.ReadFile(config)
		if err != nil || string(after) != string(raw) {
			t.Fatal("config changed on overwrite")
		}
	}
}

func TestMessageInputAndFailedCalls(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "denied", http.StatusForbidden) }))
	defer server.Close()
	client, err := coordinator.NewClient(wire.ConnectorConfig{InspectorURL: server.URL, APIToken: "test-token-1234567890"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ action, body string }{
		{"send", `{"to":{"machineId":"x","harness":"pi","nativeSessionId":"y"},"text":"ok","unexpected":true}`},
		{"send", `{"text":"ok"} trailing`},
		{"reply", `{"replyId":"id","text":"ok"}`},
		{"get", `{"messageId":"id","extra":1}`},
		{"get", `{"messageId":"id"}`},
		{"other", `{}`},
	} {
		if err := message(context.Background(), client, tc.action, strings.NewReader(tc.body)); err == nil {
			t.Fatalf("accepted %s %s", tc.action, tc.body)
		}
	}
	if err := run(context.Background(), []string{"message", "send", "message body"}); err == nil {
		t.Fatal("accepted body in argv")
	}
}

func TestInstallMessagingRequiresOptIn(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("installer requires nonroot owner")
	}
	root := privateTempDir(t)
	config := filepath.Join(root, "inspector.json")
	unsetEnv(t, "COORDINATOR_API_URL")
	unsetEnv(t, "COORDINATOR_API_TOKEN")
	for _, enabled := range []bool{false, true} {
		cfg := wire.ConnectorConfig{InspectorURL: "http://127.0.0.1:8787", APIToken: "test-token-1234567890", Messaging: enabled}
		if err := os.WriteFile(config, jsonBytes(cfg), 0600); err != nil {
			t.Fatal(err)
		}
		dest := filepath.Join(root, map[bool]string{false: "disabled", true: "enabled"}[enabled])
		err := install([]string{"--target", "claude", "--destination", dest, "--config", config, "--messaging"})
		if !enabled {
			if err == nil {
				t.Fatal("installed without opt-in")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(dest, ".mcp.json"))
		if err != nil {
			t.Fatal(err)
		}
		var parsed struct {
			MCPServers map[string]struct {
				Args []string          `json:"args"`
				Env  map[string]string `json:"env"`
			} `json:"mcpServers"`
		}
		if err := json.Unmarshal(data, &parsed); err != nil {
			t.Fatal(err)
		}
		server := parsed.MCPServers["coordinator"]
		if len(server.Args) != 1 || server.Args[0] != "claude-channel" || server.Env["COORDINATOR_CONNECTOR_CONFIG"] != config {
			t.Fatalf("bad channel config: %+v", server)
		}
		command, err := os.ReadFile(filepath.Join(dest, "commands", "list.md"))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(string(command), "---\ndescription: List visible sessions, their machines, and native metadata\nallowed-tools: mcp__plugin_coordinator_coordinator__session_list\n---\n") {
			t.Fatalf("bad coordinator command: %s", command)
		}
		for name, tool := range map[string]string{"inspect": "session_inspect", "send": "message_send", "reply": "message_reply", "get": "message_get"} {
			command, err := os.ReadFile(filepath.Join(dest, "commands", name+".md"))
			if err != nil || !strings.Contains(string(command), "\nallowed-tools: mcp__plugin_coordinator_coordinator__"+tool+"\n---\n") {
				t.Fatalf("bad %s command: %s %v", name, command, err)
			}
		}
	}
}

func TestInstallCodexSocketOptIn(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("installer requires nonroot owner")
	}
	root := privateTempDir(t)
	config := filepath.Join(root, "inspector.json")
	unsetEnv(t, "COORDINATOR_API_URL")
	unsetEnv(t, "COORDINATOR_API_TOKEN")
	cfg := wire.ConnectorConfig{InspectorURL: "http://127.0.0.1:8787", APIToken: "test-token-1234567890", Messaging: true}
	if err := os.WriteFile(config, jsonBytes(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(root, "codex.sock")
	for _, args := range [][]string{
		{"--target", "claude", "--messaging", "--codex-socket", socket},
		{"--target", "codex", "--codex-socket", socket},
		{"--target", "codex", "--messaging", "--codex-socket", "relative.sock"},
	} {
		args = append(args, "--config", config, "--destination", filepath.Join(root, "invalid"))
		if err := install(args); err == nil {
			t.Fatal("accepted invalid socket opt-in")
		}
	}
	dest := filepath.Join(root, "codex")
	if err := install([]string{"--target", "codex", "--messaging", "--codex-socket", socket, "--config", config, "--destination", dest}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dest, "codex-config.json"))
	if err != nil {
		t.Fatal(err)
	}
	var installed wire.ConnectorConfig
	if err := json.Unmarshal(data, &installed); err != nil || installed.CodexSocket != socket {
		t.Fatalf("invalid installed config: %v", err)
	}
	if info, err := os.Stat(filepath.Join(dest, "codex-config.json")); err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("installed config is not private")
	}
	toml, err := os.ReadFile(filepath.Join(dest, "mcp.toml"))
	if err != nil || !strings.Contains(string(toml), `args = ["codex-mcp"]`) || !strings.Contains(string(toml), filepath.Join(dest, "codex-config.json")) {
		t.Fatal("missing codex MCP opt-in")
	}
	skill, err := os.ReadFile(filepath.Join(dest, "skills", "coordinator", "SKILL.md"))
	if err != nil || !strings.HasPrefix(string(skill), "---\nname: coordinator\n") {
		t.Fatalf("bad coordinator skill: %s %v", skill, err)
	}
	for _, section := range []string{"list", "inspect", "send", "reply", "get"} {
		if !strings.Contains(string(skill), "\n## "+section+"\n") {
			t.Fatalf("coordinator skill lacks %s", section)
		}
	}
}

var updateClaudePlugin = flag.Bool("update-claude-plugin", false, "rewrite integrations/claude from the installer")

func TestClaudeMarketplacePluginIsCurrent(t *testing.T) {
	root := filepath.Join("..", "..", "integrations", "claude")
	want := claudeMarketplacePlugin()
	if *updateClaudePlugin {
		if err := os.RemoveAll(root); err != nil {
			t.Fatal(err)
		}
		for name, data := range want {
			if err := os.MkdirAll(filepath.Dir(filepath.Join(root, name)), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, name), data, 0644); err != nil {
				t.Fatal(err)
			}
		}
	}
	got := 0
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		got++
		name, _ := filepath.Rel(root, path)
		data, err := os.ReadFile(path)
		if err != nil || string(data) != string(want[name]) {
			t.Errorf("integrations/claude/%s is stale; run go test ./cmd/coordinator -run TestClaudeMarketplacePluginIsCurrent -update-claude-plugin", name)
		}
		return nil
	})
	if err != nil || got != len(want) {
		t.Fatalf("integrations/claude has %d files, want %d: %v", got, len(want), err)
	}
	var market struct {
		Name    string `json:"name"`
		Plugins []struct {
			Name   string `json:"name"`
			Source string `json:"source"`
		} `json:"plugins"`
	}
	data, err := os.ReadFile(filepath.Join("..", "..", ".claude-plugin", "marketplace.json"))
	if err != nil || json.Unmarshal(data, &market) != nil || market.Name != "coordinator" || len(market.Plugins) != 1 || market.Plugins[0].Name != "coordinator" || market.Plugins[0].Source != "./integrations/claude" {
		t.Fatalf("bad marketplace: %s %v", data, err)
	}
}
