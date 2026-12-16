// Copyright 2026 Synadia Communications Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ntf

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/conf"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"

	"github.com/synadia-io/orbit.go/ntf/api"
	"github.com/synadia-io/orbit.go/ntf/backend"
)

func TestPlanInstanceTemplateDataAdvertiseHost(t *testing.T) {
	id := "abcdef0123456789abcdef0123456789"

	tests := []struct {
		name          string
		advertiseHost string
	}{
		{"copies advertise host", "myhost.example"},
		{"empty advertise host stays empty", ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := instanceSpec{
				Kind:          "server",
				Servers:       1,
				Description:   "test",
				MainTemplate:  serverConfigTemplate,
				AdvertiseHost: tt.advertiseHost,
			}

			plan, err := planInstance(spec, id, newFakePlacement(id), server.VERSION)
			if err != nil {
				t.Fatalf("planInstance: %v", err)
			}
			td := plan.nodes[0].TemplateData

			if td.AdvertiseHost != tt.advertiseHost {
				t.Fatalf("AdvertiseHost: got %q, want %q", td.AdvertiseHost, tt.advertiseHost)
			}
		})
	}
}

func TestRenderConfigClientAdvertise(t *testing.T) {
	newTD := func(t *testing.T) *templateData {
		t.Helper()
		td := defaultTemplateData()
		td.ServerName = "test"
		td.ClientPort = 14222
		td.StoreDir = t.TempDir()
		td.LogFile = filepath.Join(td.StoreDir, "server.log")
		return td
	}

	t.Run("emits client_advertise when AdvertiseHost set", func(t *testing.T) {
		td := newTD(t)
		td.AdvertiseHost = "myhost.example"

		out, err := renderConfig(td, serverConfigTemplate)
		if err != nil {
			t.Fatalf("renderConfig: %v", err)
		}

		want := `client_advertise: "myhost.example:14222"`
		if !strings.Contains(string(out), want) {
			t.Fatalf("rendered output missing %q\n---\n%s\n---", want, out)
		}

		cfgPath := filepath.Join(t.TempDir(), "test.cfg")
		if err := os.WriteFile(cfgPath, out, 0600); err != nil {
			t.Fatalf("write config: %v", err)
		}
		opts, err := server.ProcessConfigFile(cfgPath)
		if err != nil {
			t.Fatalf("ProcessConfigFile rejected rendered config: %v", err)
		}
		if opts.ClientAdvertise != "myhost.example:14222" {
			t.Fatalf("opts.ClientAdvertise = %q, want %q", opts.ClientAdvertise, "myhost.example:14222")
		}
	})

	t.Run("omits client_advertise when AdvertiseHost empty", func(t *testing.T) {
		td := newTD(t)

		out, err := renderConfig(td, serverConfigTemplate)
		if err != nil {
			t.Fatalf("renderConfig: %v", err)
		}

		if strings.Contains(string(out), "client_advertise:") {
			t.Fatalf("rendered output unexpectedly contains client_advertise:\n---\n%s\n---", out)
		}
	})
}

func TestEffectiveAdvertiseHost(t *testing.T) {
	tls := &api.TLSOptions{}
	tests := []struct {
		name       string
		configured string
		tls        *api.TLSOptions
		want       string
	}{
		{"configured advertise wins with tls", "myhost", tls, "myhost"},
		{"configured advertise wins without tls", "myhost", nil, "myhost"},
		{"tls without advertise defaults to localhost", "", tls, "localhost"},
		{"no tls and no advertise stays empty", "", nil, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := effectiveAdvertiseHost(tt.configured, tt.tls)
			if got != tt.want {
				t.Fatalf("effectiveAdvertiseHost(%q, tls=%v) = %q, want %q", tt.configured, tt.tls != nil, got, tt.want)
			}
		})
	}
}

// TestRenderTLSSnippetOmitsClientAdvertise pins that the managed TLS
// snippet no longer emits client_advertise — that directive is owned solely by
// the main template (driven by --advertise), so a snippet copy can't override
// the operator's value.
func TestRenderTLSSnippetOmitsClientAdvertise(t *testing.T) {
	files := &tlsInstanceFiles{
		caPath:     "/tls/ca.pem",
		serverCert: "/tls/server.crt",
		serverKey:  "/tls/server.key",
		mutual:     true,
	}

	got := string(renderTLSSnippet(files))

	if strings.Contains(got, "client_advertise") {
		t.Fatalf("managed TLS snippet must not emit client_advertise:\n%s", got)
	}
	for _, want := range []string{"tls {", `cert_file: "/tls/server.crt"`, "verify:    true"} {
		if !strings.Contains(got, want) {
			t.Fatalf("snippet missing %q:\n%s", want, got)
		}
	}
}

// TestValidateTLSSnippetRefs pins the actionable error when a snippet uses the
// .TLS.* paths without generated TLS, and that it stays quiet otherwise.
func TestValidateTLSSnippetRefs(t *testing.T) {
	wsTLS := map[string]string{"websocket": `tls { cert_file: "{{ .TLS.CertFile }}" }`}

	t.Run("rejects .TLS ref without generated TLS", func(t *testing.T) {
		err := validateTLSSnippetRefs(wsTLS, false)
		if err == nil {
			t.Fatal("expected error referencing .TLS without TLS")
		}
		if !strings.Contains(err.Error(), "WithGeneratedTLS") {
			t.Fatalf("error should name WithGeneratedTLS, got: %v", err)
		}
	})

	t.Run("allows .TLS ref when TLS is active", func(t *testing.T) {
		if err := validateTLSSnippetRefs(wsTLS, true); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("allows snippets that do not reference .TLS", func(t *testing.T) {
		plain := map[string]string{"websocket": `port: {{ .Ports.websocket }}`}
		if err := validateTLSSnippetRefs(plain, false); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

// TestRenderTLSSnippetHandshakeFirst pins that handshake_first is rendered
// into the tls block only when requested.
func TestRenderTLSSnippetHandshakeFirst(t *testing.T) {
	base := tlsInstanceFiles{
		caPath:     "/tls/ca.pem",
		serverCert: "/tls/server.crt",
		serverKey:  "/tls/server.key",
		mutual:     true,
	}

	render := func(files tlsInstanceFiles) string {
		return string(renderTLSSnippet(&files))
	}

	t.Run("present when set", func(t *testing.T) {
		files := base
		files.handshakeFirst = true
		if got := render(files); !strings.Contains(got, "handshake_first: true") {
			t.Fatalf("snippet missing handshake_first:\n%s", got)
		}
	})

	t.Run("absent when unset", func(t *testing.T) {
		if got := render(base); strings.Contains(got, "handshake_first") {
			t.Fatalf("snippet should not contain handshake_first:\n%s", got)
		}
	})
}

// TestRenderConfigClientAdvertiseWithTLS proves the operator's --advertise host
// is the single source of client_advertise even when the managed TLS snippet is
// included, and that an IPv6 advertise host renders as a valid bracketed
// host:port the NATS parser accepts.
func TestRenderConfigClientAdvertiseWithTLS(t *testing.T) {
	newTD := func() *templateData {
		td := defaultTemplateData()
		td.ServerName = "test"
		td.ClientPort = 14222
		td.StoreDir = t.TempDir()
		td.LogFile = filepath.Join(td.StoreDir, "server.log")
		td.TLSInclude = "snippets/_tls_managed.conf"
		return td
	}

	t.Run("advertise host is the only client_advertise even with managed TLS", func(t *testing.T) {
		td := newTD()
		td.AdvertiseHost = "myhost.example"

		out, err := renderConfig(td, serverConfigTemplate)
		if err != nil {
			t.Fatalf("renderConfig: %v", err)
		}
		got := string(out)

		if n := strings.Count(got, "client_advertise:"); n != 1 {
			t.Fatalf("want exactly one client_advertise, got %d:\n%s", n, got)
		}
		if !strings.Contains(got, `client_advertise: "myhost.example:14222"`) {
			t.Fatalf("rendered output missing advertise host:\n%s", got)
		}
	})

	t.Run("ipv6 advertise host is bracketed and parses", func(t *testing.T) {
		td := newTD()
		td.AdvertiseHost = "::1"

		out, err := renderConfig(td, serverConfigTemplate)
		if err != nil {
			t.Fatalf("renderConfig: %v", err)
		}
		if !strings.Contains(string(out), `client_advertise: "[::1]:14222"`) {
			t.Fatalf("ipv6 advertise host not bracketed:\n%s", out)
		}

		// Drop the managed-TLS include (its file/certs don't exist in this pure
		// render test) and confirm the parser accepts the bracketed value — a
		// bare "::1:14222" would be rejected.
		cfg := strings.ReplaceAll(string(out), `include "snippets/_tls_managed.conf"`, "")
		cfgPath := filepath.Join(t.TempDir(), "test.cfg")
		if err := os.WriteFile(cfgPath, []byte(cfg), 0600); err != nil {
			t.Fatalf("write config: %v", err)
		}
		opts, err := server.ProcessConfigFile(cfgPath)
		if err != nil {
			t.Fatalf("ProcessConfigFile rejected bracketed client_advertise: %v", err)
		}
		if opts.ClientAdvertise != "[::1]:14222" {
			t.Fatalf("opts.ClientAdvertise = %q, want %q", opts.ClientAdvertise, "[::1]:14222")
		}
	})
}

// renderJS renders the built-in template with JetStream enabled and the given
// snippet map, returning the rendered config text.
func renderJS(t *testing.T, jetStream bool, snippets map[string]string) string {
	t.Helper()
	td := defaultTemplateData()
	td.ServerName = "n1"
	td.ClientPort = 14222
	td.StoreDir = "/tmp/store"
	td.JetStream = jetStream
	for k := range snippets {
		// Mirror what renderSnippets records: the include path.
		td.Snippets[k] = "snippets/" + k + ".conf"
	}
	out, err := renderConfig(td, serverConfigTemplate)
	if err != nil {
		t.Fatalf("renderConfig: %v", err)
	}
	return string(out)
}

func TestRenderJetStreamSnippetIncludedInBlock(t *testing.T) {
	out := renderJS(t, true, map[string]string{"jetstream": "domain: HUB"})

	if !strings.Contains(out, `include "snippets/jetstream.conf"`) {
		t.Fatalf("rendered config missing jetstream include:\n---\n%s\n---", out)
	}

	// The include must sit inside the jetstream block: between "jetstream {"
	// and the next closing brace.
	start := strings.Index(out, "jetstream")
	if start < 0 {
		t.Fatalf("no jetstream block in output:\n%s", out)
	}
	block := out[start:]
	blockBody, _, found := strings.Cut(block, "}")
	if !found {
		t.Fatalf("jetstream block not closed:\n%s", block)
	}
	if !strings.Contains(blockBody, `include "snippets/jetstream.conf"`) {
		t.Fatalf("jetstream include is not inside the jetstream block:\n%s", blockBody)
	}
}

func TestRenderJetStreamNoSnippetHasNoInclude(t *testing.T) {
	out := renderJS(t, true, nil)
	if strings.Contains(out, "snippets/jetstream.conf") {
		t.Fatalf("unexpected jetstream include with no snippet:\n%s", out)
	}
	if !strings.Contains(out, `store_dir: "/tmp/store"`) {
		t.Fatalf("expected built-in store_dir to remain:\n%s", out)
	}
}

// TestRenderConfigQuotesNames renders the template with names the nats conf lexer
// reads as numbers when unquoted (digits, a size suffix, a digit) and parses the
// result with nats-server's own parser, so the quoting in the template holds.
func TestRenderConfigQuotesNames(t *testing.T) {
	td := defaultTemplateData()
	td.ServerName = "1k2abcde-n1"
	td.ClusterName = "C_1k2abcde"
	td.ClientPort = 14222
	td.ClusterPort = 14248
	td.GatewayPort = 14260
	td.StoreDir = "/tmp/1k2abcde/store"
	td.LogFile = "/tmp/1k2abcde/n1.log"
	td.JetStream = true
	td.Routes = []string{"127.0.0.1:14249"}
	td.Gateways = map[string][]string{"C_2m3abcde": {"127.0.0.1:14261"}}

	out, err := renderConfig(td, serverConfigTemplate)
	if err != nil {
		t.Fatalf("renderConfig: %v", err)
	}

	parsed, err := conf.Parse(string(out))
	if err != nil {
		t.Fatalf("nats-server conf parser rejected the rendered config: %v\n%s", err, out)
	}
	if got := parsed["server_name"]; got != td.ServerName {
		t.Errorf("server_name = %v, want %q", got, td.ServerName)
	}
	cluster, ok := parsed["cluster"].(map[string]any)
	if !ok {
		t.Fatalf("cluster block = %T, want a map", parsed["cluster"])
	}
	if got := cluster["name"]; got != td.ClusterName {
		t.Errorf("cluster name = %v, want %q", got, td.ClusterName)
	}
}

// TestRenderTLSSnippetTimeout pins that the tls timeout renders the
// configured value, falling back to the managed default of 2 when unset or
// non-positive.
func TestRenderTLSSnippetTimeout(t *testing.T) {
	base := tlsInstanceFiles{
		caPath:     "/tls/ca.pem",
		serverCert: "/tls/server.crt",
		serverKey:  "/tls/server.key",
		mutual:     true,
	}

	render := func(files tlsInstanceFiles) string {
		return string(renderTLSSnippet(&files))
	}

	t.Run("default when unset", func(t *testing.T) {
		if got := render(base); !strings.Contains(got, "timeout:   2") {
			t.Fatalf("snippet missing default timeout:\n%s", got)
		}
	})

	t.Run("fractional value", func(t *testing.T) {
		files := base
		files.timeoutSeconds = 0.5
		if got := render(files); !strings.Contains(got, "timeout:   0.5") {
			t.Fatalf("snippet missing timeout 0.5:\n%s", got)
		}
	})

	t.Run("sub-second value", func(t *testing.T) {
		files := base
		files.timeoutSeconds = 0.25
		if got := render(files); !strings.Contains(got, "timeout:   0.25") {
			t.Fatalf("snippet missing timeout 0.25:\n%s", got)
		}
	})

	t.Run("negative falls back to default", func(t *testing.T) {
		files := base
		files.timeoutSeconds = -1
		if got := render(files); !strings.Contains(got, "timeout:   2") {
			t.Fatalf("negative timeout should render default:\n%s", got)
		}
	})
}

func TestValidateSnippetKeysAllowsJetStream(t *testing.T) {
	if err := validateSnippetKeys(map[string]string{"jetstream": "domain: HUB"}); err != nil {
		t.Fatalf("jetstream should be an allowed snippet key, got: %v", err)
	}
}

func TestValidateJetStreamSnippet(t *testing.T) {
	// snippet present + JS off -> error
	if err := validateJetStreamSnippet(map[string]string{"jetstream": "domain: HUB"}, false); err == nil {
		t.Fatal("expected error when jetstream snippet set with JetStream disabled")
	}
	// empty snippet body + JS off -> still an error (key presence is what matters)
	if err := validateJetStreamSnippet(map[string]string{"jetstream": ""}, false); err == nil {
		t.Fatal("expected error for empty jetstream snippet with JetStream disabled")
	}
	// snippet present + JS on -> ok
	if err := validateJetStreamSnippet(map[string]string{"jetstream": "domain: HUB"}, true); err != nil {
		t.Fatalf("unexpected error with JetStream enabled: %v", err)
	}
	// no snippet + JS off -> ok
	if err := validateJetStreamSnippet(map[string]string{"accounts": "x"}, false); err != nil {
		t.Fatalf("unexpected error with no jetstream snippet: %v", err)
	}
	// nil snippets -> ok
	if err := validateJetStreamSnippet(nil, false); err != nil {
		t.Fatalf("unexpected error with nil snippets: %v", err)
	}
}

// mustRequest sends a request to the in-process management service and fails the
// test on a transport error or a Nats-Service-Error header, unmarshaling the body
// into resp when non-nil.
func mustRequest(t *testing.T, nc *nats.Conn, subject string, req any, resp any) {
	t.Helper()

	var payload []byte
	if req != nil {
		var err error
		payload, err = json.Marshal(req)
		if err != nil {
			t.Fatalf("marshal %s: %v", subject, err)
		}
	}

	msg, err := nc.Request(subject, payload, 30*time.Second)
	if err != nil {
		t.Fatalf("request %s: %v", subject, err)
	}
	if e := msg.Header.Get("Nats-Service-Error"); e != "" {
		t.Fatalf("request %s failed: %s", subject, e)
	}
	if resp != nil {
		if err := json.Unmarshal(msg.Data, resp); err != nil {
			t.Fatalf("unmarshal %s response: %v", subject, err)
		}
	}
}

// TestCreateRejectsOversizedRequests proves the sanity caps are enforced, so a
// typo cannot ask for more servers than the host can start.
// errorCodeFor sends a request expected to fail and returns the service error
// code, so a test can assert on the rejection rather than the happy path.
func errorCodeFor(t *testing.T, nc *nats.Conn, subject string, req any) string {
	t.Helper()

	payload, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	msg, err := nc.Request(subject, payload, 10*time.Second)
	if err != nil {
		t.Fatalf("request %s: %v", subject, err)
	}
	return msg.Header.Get("Nats-Service-Error-Code")
}

func TestCreateRejectsOversizedRequests(t *testing.T) {
	ms := startTestService(t)

	tests := []struct {
		name     string
		subject  string
		req      any
		want     string
		wantDesc string
	}{
		{
			"cluster over the server cap",
			"tester.create.cluster",
			api.CreateClusterRequest{Servers: maxServersPerCluster + 1},
			"001",
			fmt.Sprintf("Invalid request: servers: maximum: got %d, want %d", maxServersPerCluster+1, maxServersPerCluster),
		},
		{
			"super-cluster over the server cap",
			"tester.create.super-cluster",
			api.CreateSuperClusterRequest{Servers: maxServersPerCluster + 1, Clusters: 2},
			"001",
			fmt.Sprintf("Invalid request: servers: maximum: got %d, want %d", maxServersPerCluster+1, maxServersPerCluster),
		},
		{
			"super-cluster over the cluster cap",
			"tester.create.super-cluster",
			api.CreateSuperClusterRequest{Servers: 2, Clusters: maxClusters + 1},
			"001",
			fmt.Sprintf("Invalid request: clusters: maximum: got %d, want %d", maxClusters+1, maxClusters),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, desc := serviceError(t, ms.nc, tt.subject, tt.req)
			if code != tt.want {
				t.Errorf("error code = %q, want %q", code, tt.want)
			}
			if desc != tt.wantDesc {
				t.Errorf("error description = %q, want %q", desc, tt.wantDesc)
			}
		})
	}
}

func TestValidateListenerPortSet(t *testing.T) {
	tests := []struct {
		name     string
		snippets map[string]string
		current  map[string]int
		wantErr  bool
	}{
		{"both empty", nil, nil, false},
		{
			"unchanged set",
			map[string]string{"websocket": "port: {{ .ListenerPorts.websocket }}"},
			map[string]int{"websocket": 8080},
			false,
		},
		{
			"non-port-bearing snippets are ignored",
			map[string]string{"accounts": "A: {}"},
			nil,
			false,
		},
		{
			"listener dropped from the new payload",
			nil,
			map[string]int{"websocket": 8080},
			true,
		},
		{
			"listener added by the new payload",
			map[string]string{"mqtt": "port: {{ .ListenerPorts.mqtt }}"},
			nil,
			true,
		},
		{
			"listener swapped for another",
			map[string]string{"leafnode": "port: {{ .ListenerPorts.leafnode }}"},
			map[string]int{"websocket": 8080},
			true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateListenerPortSet(tt.snippets, tt.current)
			if tt.wantErr && err == nil {
				t.Fatal("expected an error, got none")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

// TestUpdateAndReloadServer covers the update/reload pair over the wire: an update
// stages a new on-disk config and a reload makes the running server read it back.
func TestUpdateAndReloadServer(t *testing.T) {
	ms := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.server", api.CreateServerRequest{}, &created)
	name := created.Servers[0].Name

	// The accounts snippet replaces the whole accounts block, so it has to carry
	// the users the rest of the template refers to (no_auth_user and
	// system_account) alongside whatever the update is adding.
	const accounts = `accounts {
	USERS1 { users = [ { user: "user1", pass: "password" } ] }
	EXTRA { users = [ { user: "extra", pass: "password" } ] }
	$SYS { users = [ { user: "system", pass: "password" } ] }
}`

	var updated api.UpdateServerResponse
	mustRequest(t, ms.nc, "tester.update.server", api.UpdateServerRequest{
		Name:     name,
		Snippets: map[string]string{"accounts": accounts},
	}, &updated)
	if !updated.Updated {
		t.Fatal("update reported no change")
	}

	// The staged config includes the snippet file; the running server only picks
	// it up on reload.
	snippet, err := os.ReadFile(filepath.Join(mustFindServer(t, ms, name).rootDir, "snippets", "accounts.conf"))
	if err != nil {
		t.Fatalf("read staged snippet: %v", err)
	}
	if !strings.Contains(string(snippet), "EXTRA") {
		t.Errorf("staged accounts snippet missing the new account:\n%s", snippet)
	}

	var reloaded api.ReloadServerResponse
	mustRequest(t, ms.nc, "tester.reload.server", api.ReloadServerRequest{Name: name}, &reloaded)
	if !reloaded.Reloaded {
		t.Fatal("reload reported no change")
	}
}

func TestUpdateAndReloadServerRejections(t *testing.T) {
	ms := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.server", api.CreateServerRequest{}, &created)
	name := created.Servers[0].Name

	tests := []struct {
		name    string
		subject string
		req     any
		want    string
	}{
		{
			"update without a name",
			"tester.update.server",
			api.UpdateServerRequest{},
			"001",
		},
		{
			"update an unknown server",
			"tester.update.server",
			api.UpdateServerRequest{Name: "no-such-server"},
			"001",
		},
		{
			"update with an unknown snippet key",
			"tester.update.server",
			api.UpdateServerRequest{Name: name, Snippets: map[string]string{"nonsense": "x"}},
			"007",
		},
		{
			"update adding a listener port",
			"tester.update.server",
			api.UpdateServerRequest{Name: name, Snippets: map[string]string{"websocket": "port: 0"}},
			"008",
		},
		{
			"update tls_timeout on a non-TLS server",
			"tester.update.server",
			api.UpdateServerRequest{Name: name, TLSTimeout: func() *float64 { v := 1.0; return &v }()},
			"007",
		},
		{
			"reload without a name",
			"tester.reload.server",
			api.ReloadServerRequest{},
			"001",
		},
		{
			"reload an unknown server",
			"tester.reload.server",
			api.ReloadServerRequest{Name: "no-such-server"},
			"001",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := errorCodeFor(t, ms.nc, tt.subject, tt.req); got != tt.want {
				t.Errorf("error code = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestUpdateTracedServer proves a server fronted by an agent can still be
// updated. The agent's port rides in the wire-facing port map, so validating the
// listener set against that map rejected every such update; the check reads the
// set the config was rendered with instead.
func TestUpdateTracedServer(t *testing.T) {
	ms := startTestService(t, withAgent(&fakeProvider{}))

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.server", api.CreateServerRequest{Trace: true}, &created)

	name := created.Servers[0].Name
	if created.Servers[0].Ports["trace"] == 0 {
		t.Fatal("traced server reported no trace port")
	}

	const accounts = `accounts {
	USERS1 { users = [ { user: "user1", pass: "password" } ] }
	EXTRA { users = [ { user: "extra", pass: "password" } ] }
	$SYS { users = [ { user: "system", pass: "password" } ] }
}`

	var updated api.UpdateServerResponse
	mustRequest(t, ms.nc, "tester.update.server", api.UpdateServerRequest{
		Name:     name,
		Snippets: map[string]string{"accounts": accounts},
	}, &updated)
	if !updated.Updated {
		t.Fatal("update reported no change")
	}

	// The listener-set invariant still holds for a traced server: the trace port
	// is excused, a genuinely new listener is not.
	got := errorCodeFor(t, ms.nc, "tester.update.server", api.UpdateServerRequest{
		Name:     name,
		Snippets: map[string]string{"accounts": accounts, "websocket": "port: 0"},
	})
	if got != "008" {
		t.Errorf("adding a listener to a traced server: error code = %q, want 008", got)
	}
}

// TestUpdateKeepsTLSTimeout proves an update without tls_timeout leaves the
// managed TLS snippet alone, so it does not undo an earlier timeout change.
func TestUpdateKeepsTLSTimeout(t *testing.T) {
	ms := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.server", api.CreateServerRequest{
		TLS: &api.TLSOptions{Mode: api.TLSModeServer},
	}, &created)
	name := created.Servers[0].Name

	timeout := 0.5
	var updated api.UpdateServerResponse
	mustRequest(t, ms.nc, "tester.update.server", api.UpdateServerRequest{
		Name:       name,
		TLSTimeout: &timeout,
	}, &updated)
	if !updated.Updated {
		t.Fatal("update with tls_timeout reported no change")
	}

	updated = api.UpdateServerResponse{}
	mustRequest(t, ms.nc, "tester.update.server", api.UpdateServerRequest{Name: name}, &updated)
	if !updated.Updated {
		t.Fatal("update without tls_timeout reported no change")
	}

	snippet, err := os.ReadFile(filepath.Join(mustFindServer(t, ms, name).rootDir, "snippets", "_tls_managed.conf"))
	if err != nil {
		t.Fatalf("read managed TLS snippet: %v", err)
	}
	if !strings.Contains(string(snippet), "timeout:   0.5") {
		t.Errorf("managed TLS snippet lost the first update's timeout:\n%s", snippet)
	}
}

// TestUpdateConfigRenderFailureWritesNothing proves an update whose config
// fails to render answers 009 and leaves the node's snippets as they were, so a
// later reload cannot apply half of the update.
func TestUpdateConfigRenderFailureWritesNothing(t *testing.T) {
	ms := startTestService(t)

	const before = "# top before the update\n"

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.server", api.CreateServerRequest{
		Snippets: map[string]string{"top": before},
	}, &created)
	name := created.Servers[0].Name

	payload, err := json.Marshal(api.UpdateServerRequest{
		Name:     name,
		Snippets: map[string]string{"top": "# top after the update\n"},
		Template: "{{ .NoSuchField }}",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	msg, err := ms.nc.Request("tester.update.server", payload, 30*time.Second)
	if err != nil {
		t.Fatalf("request: %v", err)
	}

	code := msg.Header.Get("Nats-Service-Error-Code")
	desc := msg.Header.Get("Nats-Service-Error")
	if code != "009" || !strings.HasPrefix(desc, "config render failed: ") {
		t.Errorf("answered %q %q, want 009 config render failed", code, desc)
	}

	snippet, err := os.ReadFile(filepath.Join(mustFindServer(t, ms, name).rootDir, "snippets", "top.conf"))
	if err != nil {
		t.Fatalf("read top snippet: %v", err)
	}
	if string(snippet) != before {
		t.Errorf("failed update rewrote the top snippet:\n%s", snippet)
	}
}

// TestReloadStoppedServerIsRejected proves reload refuses a server that is not
// running, rather than reporting a reload that cannot have happened.
func TestReloadStoppedServerIsRejected(t *testing.T) {
	ms := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.server", api.CreateServerRequest{}, &created)
	name := created.Servers[0].Name

	var stopped api.StopServerResponse
	mustRequest(t, ms.nc, "tester.stop.server", api.StopServerRequest{Name: name}, &stopped)

	got := errorCodeFor(t, ms.nc, "tester.reload.server", api.ReloadServerRequest{Name: name})
	if got != "002" {
		t.Errorf("error code = %q, want 002", got)
	}
}

// gatedNode holds the node calls named in ops until the test lets them go: each
// sends its call and node name on entered, then waits for a value on release,
// or for done, which closes when the test ends.
type gatedNode struct {
	backend.Node
	ops     []string
	entered chan string
	release chan struct{}
	done    chan struct{}
}

func (n *gatedNode) gate(op string) {
	if !slices.Contains(n.ops, op) {
		return
	}

	select {
	case n.entered <- op + " " + n.Name():
	case <-n.done:
		return
	}

	select {
	case <-n.release:
	case <-n.done:
	}
}

func (n *gatedNode) Start(ctx context.Context) error {
	n.gate("start")
	return n.Node.Start(ctx)
}

func (n *gatedNode) Stop(ctx context.Context) error {
	n.gate("stop")
	return n.Node.Stop(ctx)
}

func (n *gatedNode) Reload(ctx context.Context) error {
	n.gate("reload")
	return n.Node.Reload(ctx)
}

// mustFindServer returns the server of svc that reports name, searching every
// instance, and fails the test when none or more than one does.
func mustFindServer(t testing.TB, svc *Service, name string) *managedServer {
	t.Helper()

	ms, err := svc.findServerByName(name, "")
	if err != nil {
		t.Fatalf("find server %q: %v", name, err)
	}

	return ms
}

// gateNodes swaps the backend node of each server named in names for a
// gatedNode holding ops, and returns the channels the gated calls report on and
// wait for. The swap is safe because it is made before any request for the
// servers is sent: findServerByName, the status snapshot and each handler's
// lookup before cfgMu read the node without that lock, so swapping it while
// requests are in flight would race.
func gateNodes(t *testing.T, svc *Service, ops []string, names ...string) (chan string, chan struct{}) {
	t.Helper()

	entered := make(chan string)
	release := make(chan struct{})
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })

	for _, name := range names {
		ms := mustFindServer(t, svc, name)

		ms.cfgMu.Lock()
		ms.backendNode = &gatedNode{Node: ms.backendNode, ops: ops, entered: entered, release: release, done: done}
		ms.cfgMu.Unlock()
	}

	return entered, release
}

// requestAsync sends req to subject in a goroutine of its own and delivers the
// reply, or the transport error, on the returned channel.
func requestAsync(t *testing.T, nc *nats.Conn, subject string, req any) chan error {
	t.Helper()

	payload, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal %s: %v", subject, err)
	}

	res := make(chan error, 1)
	go func() {
		msg, err := nc.Request(subject, payload, 30*time.Second)
		if err == nil && msg.Header.Get("Nats-Service-Error") != "" {
			err = fmt.Errorf("%s: %s", msg.Header.Get("Nats-Service-Error-Code"), msg.Header.Get("Nats-Service-Error"))
		}
		res <- err
	}()

	return res
}

// TestDetachedRequestErrors proves a detachedRequest returns the errors micro's
// own request returns: Respond wraps a send failure in ErrRespond, formatting
// the cause as text, while Error returns it as it is.
func TestDetachedRequestErrors(t *testing.T) {
	ms := startTestService(t)

	noReply := &detachedRequest{nc: ms.nc}

	err := noReply.Respond([]byte("x"))
	if !errors.Is(err, micro.ErrRespond) || errors.Is(err, nats.ErrMsgNoReply) {
		t.Errorf("Respond without a reply = %v, want ErrRespond with the cause as text", err)
	}
	want := micro.ErrRespond.Error() + ": " + nats.ErrMsgNoReply.Error()
	if err != nil && err.Error() != want {
		t.Errorf("Respond without a reply = %q, want %q", err, want)
	}

	err = noReply.Error("001", "failed", nil)
	if err != nats.ErrMsgNoReply {
		t.Errorf("Error without a reply = %v, want %v", err, nats.ErrMsgNoReply)
	}

	err = noReply.RespondJSON(make(chan int))
	if err != micro.ErrMarshalResponse {
		t.Errorf("RespondJSON of an unencodable value = %v, want %v", err, micro.ErrMarshalResponse)
	}

	err = noReply.Error("", "failed", nil)
	if !errors.Is(err, micro.ErrArgRequired) {
		t.Errorf("Error without a code = %v, want ErrArgRequired", err)
	}

	err = noReply.Error("001", "", nil)
	if !errors.Is(err, micro.ErrArgRequired) {
		t.Errorf("Error without a description = %v, want ErrArgRequired", err)
	}

	nc, err := nats.Connect(ms.ClientURL())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	nc.Close()
	closed := &detachedRequest{nc: nc, reply: "reply"}

	err = closed.Respond([]byte("x"))
	if !errors.Is(err, micro.ErrRespond) || errors.Is(err, nats.ErrConnectionClosed) {
		t.Errorf("Respond on a closed connection = %v, want ErrRespond with the cause as text", err)
	}

	err = closed.Error("001", "failed", nil)
	if err != nats.ErrConnectionClosed {
		t.Errorf("Error on a closed connection = %v, want %v", err, nats.ErrConnectionClosed)
	}
}

// TestStopServerNotQueuedBehindAnotherNode proves a stop of one node runs while a
// slow stop of another is still in progress, so a start of the first node sent
// once its stop answered finds it stopped and starts it. A stop queued behind
// the slow one would answer only after it, by when a start would have found the
// node running and answered 003, and the queued stop would leave it down.
func TestStopServerNotQueuedBehindAnotherNode(t *testing.T) {
	ms := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.cluster", api.CreateClusterRequest{Servers: 3}, &created)
	slow, other := created.Servers[0].Name, created.Servers[1].Name

	entered, release := gateNodes(t, ms, []string{"stop"}, slow)

	slowDone := requestAsync(t, ms.nc, "tester.stop.server", api.StopServerRequest{Name: slow})
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatalf("stop of %s never reached its node", slow)
	}

	// The stop of slow is held, so the stop of other answers only if it does
	// not wait behind it.
	payload, err := json.Marshal(api.StopServerRequest{Name: other})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	msg, err := ms.nc.Request("tester.stop.server", payload, 5*time.Second)
	if err != nil {
		t.Fatalf("stop of %s waited behind the held stop of %s: %v", other, slow, err)
	}
	if e := msg.Header.Get("Nats-Service-Error"); e != "" {
		t.Fatalf("stop of %s failed: %s", other, e)
	}

	var started api.StartServerResponse
	mustRequest(t, ms.nc, "tester.start.server", api.StartServerRequest{Name: other}, &started)
	if !started.Started {
		t.Fatalf("start of %s reported not started", other)
	}

	release <- struct{}{}
	err = <-slowDone
	if err != nil {
		t.Fatalf("stop of %s: %v", slow, err)
	}

	var status api.StatusResponse
	mustRequest(t, ms.nc, "tester.status", api.StatusRequest{InstanceID: created.ID}, &status)
	for _, srv := range status.Instances[0].Servers {
		switch srv.Name {
		case slow:
			if srv.Running {
				t.Errorf("server %s running, want stopped", slow)
			}
		case other:
			if !srv.Running {
				t.Errorf("server %s stopped, want running: its stop ran after its start", other)
			}
		}
	}
}

// TestNodeRequestsForDifferentNodesRunAtOnce proves the stop, start and reload
// endpoints each handle requests for different nodes at once: both requests of
// each pair reach their node before either is let go.
func TestNodeRequestsForDifferentNodesRunAtOnce(t *testing.T) {
	ms := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.cluster", api.CreateClusterRequest{Servers: 3}, &created)
	names := []string{created.Servers[0].Name, created.Servers[1].Name}

	entered, release := gateNodes(t, ms, []string{"stop", "start", "reload"}, names...)

	// Each phase leaves the nodes as the next needs them: stopped to start,
	// running to reload.
	phases := []struct {
		op  string
		req func(name string) any
	}{
		{op: "stop", req: func(name string) any { return api.StopServerRequest{Name: name} }},
		{op: "start", req: func(name string) any { return api.StartServerRequest{Name: name} }},
		{op: "reload", req: func(name string) any { return api.ReloadServerRequest{Name: name} }},
	}

	for _, phase := range phases {
		op := phase.op
		subject := "tester." + op + ".server"

		var replies []chan error
		for _, name := range names {
			replies = append(replies, requestAsync(t, ms.nc, subject, phase.req(name)))
		}

		var reached []string
		for range names {
			select {
			case call := <-entered:
				reached = append(reached, call)
			case <-time.After(10 * time.Second):
				t.Fatalf("%s: only %v reached their node while held; the requests ran one at a time", op, reached)
			}
		}

		for range names {
			release <- struct{}{}
		}
		for i, res := range replies {
			err := <-res
			if err != nil {
				t.Errorf("%s of %s: %v", op, names[i], err)
			}
		}
	}
}

// TestCreateSuperCluster proves every node of every cluster starts. Each node binds
// a route and a gateway port reserved before it existed, so this exercises the
// hand-off of those reservations: a node whose listener was released early would
// fail to bind and fail the create.
func TestCreateSuperCluster(t *testing.T) {
	ms := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.super-cluster", api.CreateSuperClusterRequest{Clusters: 2, Servers: 2}, &created)

	if len(created.Servers) != 4 {
		t.Fatalf("created %d servers, want 4", len(created.Servers))
	}

	clusters := map[string]int{}
	for _, srv := range created.Servers {
		if !srv.Running {
			t.Errorf("server %q is not running", srv.Name)
		}
		if srv.Port == 0 {
			t.Errorf("server %q reported no client port", srv.Name)
		}
		clusters[srv.Cluster]++
	}
	if len(clusters) != 2 {
		t.Errorf("servers span %d clusters, want 2: %v", len(clusters), clusters)
	}
	for name, n := range clusters {
		if n != 2 {
			t.Errorf("cluster %q has %d servers, want 2", name, n)
		}
	}
}

// TestListReportsClusterName proves list reports a cluster instance's cluster
// under the name the planner gave it, the cluster its servers are in, and no
// cluster for a single server or a super-cluster.
func TestListReportsClusterName(t *testing.T) {
	ms := startTestService(t)

	var cluster, single, super api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.cluster", api.CreateClusterRequest{Servers: 2}, &cluster)
	mustRequest(t, ms.nc, "tester.create.server", api.CreateServerRequest{}, &single)
	mustRequest(t, ms.nc, "tester.create.super-cluster", api.CreateSuperClusterRequest{Clusters: 2, Servers: 2}, &super)

	want := map[string]string{
		cluster.ID: "c1",
		single.ID:  "",
		super.ID:   "",
	}
	for _, srv := range cluster.Servers {
		if srv.Cluster != want[cluster.ID] {
			t.Errorf("cluster server %s is in cluster %q, want %q", srv.Name, srv.Cluster, want[cluster.ID])
		}
	}

	var list api.ListResponse
	mustRequest(t, ms.nc, "tester.list", nil, &list)
	if len(list.Instances) != len(want) {
		t.Fatalf("list has %d instances, want %d", len(list.Instances), len(want))
	}
	for _, inst := range list.Instances {
		wantCluster, ok := want[inst.ID]
		if !ok {
			t.Errorf("list has unknown instance %s", inst.ID)
			continue
		}
		if inst.Cluster != wantCluster {
			t.Errorf("%s instance %s lists cluster %q, want %q", inst.Kind, inst.ID, inst.Cluster, wantCluster)
		}
	}
}

// TestStatusReportsClientPort proves the status handler reports the client port
// (not the cluster/route port) so callers can build a usable connect URL.
func TestStatusReportsClientPort(t *testing.T) {
	ms := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.server", api.CreateServerRequest{}, &created)
	wantPort := created.Servers[0].Port
	if wantPort == 0 {
		t.Fatal("create response carried no client port")
	}

	var status api.StatusResponse
	mustRequest(t, ms.nc, "tester.status", api.StatusRequest{InstanceID: created.ID}, &status)
	if len(status.Instances) != 1 || len(status.Instances[0].Servers) != 1 {
		t.Fatalf("unexpected status shape: %+v", status)
	}
	if got := status.Instances[0].Servers[0].Port; got != wantPort {
		t.Fatalf("status Port = %d, want client port %d", got, wantPort)
	}
}

// TestStatusReportsBackend proves status reports, per instance, the in-process
// backend's name and its empty capabilities, and per server the version the
// node runs.
func TestStatusReportsBackend(t *testing.T) {
	ms := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.cluster", api.CreateClusterRequest{Servers: 3}, &created)

	var status api.StatusResponse
	mustRequest(t, ms.nc, "tester.status", api.StatusRequest{InstanceID: created.ID}, &status)
	if len(status.Instances) != 1 || len(status.Instances[0].Servers) != 3 {
		t.Fatalf("unexpected status shape: %+v", status)
	}

	inst := status.Instances[0]
	if inst.Backend != inProcessBackendName {
		t.Errorf("backend = %q, want %q", inst.Backend, inProcessBackendName)
	}
	if len(inst.Capabilities) != 0 {
		t.Errorf("capabilities = %v, want none", inst.Capabilities)
	}
	for _, srv := range inst.Servers {
		if srv.Version != server.VERSION {
			t.Errorf("server %q version = %q, want %q", srv.Name, srv.Version, server.VERSION)
		}
	}
}

// TestStopStartInstance covers the instance-level lifecycle: a stop shuts every
// node down while keeping the persisted client port queryable, and a start revives
// them. Both are idempotent.
func TestStopStartInstance(t *testing.T) {
	ms := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.cluster", api.CreateClusterRequest{Servers: 3}, &created)
	id := created.ID

	var stopped api.StopInstanceResponse
	mustRequest(t, ms.nc, "tester.stop.instance", api.StopInstanceRequest{InstanceID: id}, &stopped)
	if len(stopped.Servers) != 3 {
		t.Fatalf("stop reported %d servers, want 3", len(stopped.Servers))
	}
	for _, s := range stopped.Servers {
		if s.Running {
			t.Errorf("server %q still running after stop", s.Name)
		}
		if s.Error != "" {
			t.Errorf("server %q stop error: %s", s.Name, s.Error)
		}
	}

	// The client port survives a stop, so status can still report it.
	var afterStop api.StatusResponse
	mustRequest(t, ms.nc, "tester.status", api.StatusRequest{InstanceID: id}, &afterStop)
	for _, s := range afterStop.Instances[0].Servers {
		if s.Running {
			t.Errorf("status shows server %q running after stop", s.Name)
		}
		if s.Port == 0 {
			t.Errorf("status lost client port for stopped server %q", s.Name)
		}
	}

	var started api.StartInstanceResponse
	mustRequest(t, ms.nc, "tester.start.instance", api.StartInstanceRequest{InstanceID: id}, &started)
	for _, s := range started.Servers {
		if !s.Running {
			t.Errorf("server %q not running after start: %s", s.Name, s.Error)
		}
	}

	// Idempotent: starting an already-running instance reports all running, no error.
	var startedAgain api.StartInstanceResponse
	mustRequest(t, ms.nc, "tester.start.instance", api.StartInstanceRequest{InstanceID: id}, &startedAgain)
	for _, s := range startedAgain.Servers {
		if !s.Running || s.Error != "" {
			t.Errorf("second start of %q: running=%v err=%q", s.Name, s.Running, s.Error)
		}
	}
}

// TestStopInstanceNotFound proves an unknown instance ID is rejected rather than
// silently succeeding.
func TestStopInstanceNotFound(t *testing.T) {
	ms := startTestService(t)

	payload, err := json.Marshal(api.StopInstanceRequest{InstanceID: "does-not-exist"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	msg, err := ms.nc.Request("tester.stop.instance", payload, 10*time.Second)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if msg.Header.Get("Nats-Service-Error") == "" {
		t.Fatal("expected a service error for an unknown instance ID")
	}
}

// takePortHook sets beforeServerStart to bind the starting server's client port
// on the calls take selects, the way another program takes the port between the
// service releasing its reservation and the server binding it. It returns the
// number of servers started so far, and undoes everything when the test ends.
func takePortHook(t *testing.T, take func(call int) bool) *atomic.Int32 {
	t.Helper()

	return takeListenerHook(t, func(o *server.Options) int { return o.Port }, take)
}

// takeListenerHook sets beforeServerStart to bind the port that port picks
// from the starting server's options on the calls take selects, the way
// another program takes the port between the service releasing its
// reservation and the server binding it. It returns the number of servers
// started so far, and undoes everything when the test ends.
func takeListenerHook(t *testing.T, port func(*server.Options) int, take func(call int) bool) *atomic.Int32 {
	t.Helper()

	var calls atomic.Int32
	var mu sync.Mutex
	var held []net.Listener

	beforeServerStart = func(opts *server.Options) {
		call := int(calls.Add(1))
		if !take(call) {
			return
		}

		p := port(opts)
		ln, err := net.Listen("tcp", net.JoinHostPort("0.0.0.0", strconv.Itoa(p)))
		if err != nil {
			t.Errorf("hook could not take port %d: %v", p, err)
			return
		}

		mu.Lock()
		held = append(held, ln)
		mu.Unlock()
	}

	t.Cleanup(func() {
		beforeServerStart = nil

		mu.Lock()
		defer mu.Unlock()
		for _, ln := range held {
			ln.Close()
		}
	})

	return &calls
}

// trackedPorts reports how many ports the service's allocator holds reserved.
func trackedPorts(svc *Service) int {
	svc.ports.mu.Lock()
	defer svc.ports.mu.Unlock()

	return len(svc.ports.inUse)
}

// lockedBuffer is a bytes.Buffer safe to write from the service's handlers while
// a test reads it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// TestCreateFailsWhenPortStaysTaken takes the client port of every attempt's
// server before it binds. The failed bind is a fatal error in nats-server, which
// used to exit the whole process. The create must instead fail with an error
// response after its retries, leave nothing reserved or registered, and the
// service must keep answering requests.
func TestCreateFailsWhenPortStaysTaken(t *testing.T) {
	logs := &lockedBuffer{}
	ms := startTestService(t, func(o *Options) {
		o.Logger = slog.New(slog.NewTextHandler(logs, nil))
	})
	calls := takePortHook(t, func(int) bool { return true })

	payload, err := json.Marshal(api.CreateServerRequest{})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	msg, err := ms.nc.Request("tester.create.server", payload, 30*time.Second)
	if err != nil {
		t.Fatalf("request: %v", err)
	}

	code := msg.Header.Get("Nats-Service-Error-Code")
	if code != "003" {
		t.Fatalf("error code = %q, want 003", code)
	}
	desc := msg.Header.Get("Nats-Service-Error")
	if !strings.Contains(desc, ErrServerListen.Error()) {
		t.Errorf("error %q does not report the listen failure", desc)
	}
	started := calls.Load()
	if started != createAttempts {
		t.Errorf("started %d servers, want one per attempt (%d)", started, createAttempts)
	}
	reserved := trackedPorts(ms)
	if reserved != 0 {
		t.Errorf("%d ports still reserved after the failed create", reserved)
	}
	if !regexp.MustCompile(`level=ERROR msg="Server reported a fatal error" instance=\S+ server=n1 `).MatchString(logs.String()) {
		t.Errorf("service log does not report the fatal error:\n%s", logs.String())
	}

	var list api.ListResponse
	mustRequest(t, ms.nc, "tester.list", nil, &list)
	if len(list.Instances) != 0 {
		t.Errorf("failed create left %d instances registered", len(list.Instances))
	}

	beforeServerStart = nil

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.server", api.CreateServerRequest{}, &created)
	if len(created.Servers) != 1 || !created.Servers[0].Running {
		t.Fatalf("create after the failure did not start a server: %+v", created.Servers)
	}
}

// TestCreateRetriesAfterPortTaken takes a server's client port once per create
// and proves each create kind retries with fresh ports and succeeds. For clusters
// the port is taken from a later node, so the retry also has to shut down the
// nodes the failed attempt started and release their ports.
func TestCreateRetriesAfterPortTaken(t *testing.T) {
	tests := []struct {
		name    string
		subject string
		req     any
		// take is the start call whose client port is taken.
		take int
		// servers is the number of servers the create starts.
		servers int
		// ports is the number of ports each server reserves.
		ports int
	}{
		{"server", "tester.create.server", api.CreateServerRequest{}, 1, 1, 1},
		{"cluster", "tester.create.cluster", api.CreateClusterRequest{Servers: 3}, 2, 3, 2},
		{"super-cluster", "tester.create.super-cluster", api.CreateSuperClusterRequest{Clusters: 2, Servers: 2}, 3, 4, 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ms := startTestService(t)
			calls := takePortHook(t, func(call int) bool { return call == tt.take })

			var created api.CreateResponse
			mustRequest(t, ms.nc, tt.subject, tt.req, &created)

			if len(created.Servers) != tt.servers {
				t.Fatalf("created %d servers, want %d", len(created.Servers), tt.servers)
			}
			for _, srv := range created.Servers {
				if !srv.Running {
					t.Errorf("server %q is not running", srv.Name)
				}
			}
			started := int(calls.Load())
			if started != tt.take+tt.servers {
				t.Errorf("started %d servers, want %d across both attempts", started, tt.take+tt.servers)
			}
			reserved := trackedPorts(ms)
			if reserved != tt.servers*tt.ports {
				t.Errorf("%d ports reserved, want %d: the failed attempt's ports were not released", reserved, tt.servers*tt.ports)
			}

			var list api.ListResponse
			mustRequest(t, ms.nc, "tester.list", nil, &list)
			if len(list.Instances) != 1 {
				t.Errorf("%d instances registered, want 1", len(list.Instances))
			}
		})
	}
}

// dupTemplate renders every server it is used for with the server_name dup, so
// two instances created with it hold two servers of that name.
const dupTemplate = `server_name: "dup"
port: {{ .ClientPort }}
`

// serverRunning reports whether the server of instance id that reports name
// is running, as the status endpoint has it.
func serverRunning(t *testing.T, nc *nats.Conn, id string, name string) bool {
	t.Helper()

	var status api.StatusResponse
	mustRequest(t, nc, "tester.status", api.StatusRequest{InstanceID: id}, &status)
	if len(status.Instances) != 1 {
		t.Fatalf("status of %s reported %d instances, want 1", id, len(status.Instances))
	}
	for _, srv := range status.Instances[0].Servers {
		if srv.Name == name {
			return srv.Running
		}
	}
	t.Fatalf("status of %s has no server %q", id, name)

	return false
}

// TestServerRequestsWithNameInTwoInstances proves a server name two instances
// both hold is refused as ambiguous by stop, start, update and reload, naming
// both instances, that instance_id picks the one server of that instance, and
// that an unknown instance_id is refused with 404.
func TestServerRequestsWithNameInTwoInstances(t *testing.T) {
	ms := startTestService(t)

	var a, b api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.server", api.CreateServerRequest{Template: dupTemplate}, &a)
	mustRequest(t, ms.nc, "tester.create.server", api.CreateServerRequest{Template: dupTemplate}, &b)

	bare := []struct {
		subject string
		req     any
	}{
		{"tester.stop.server", api.StopServerRequest{Name: "dup"}},
		{"tester.start.server", api.StartServerRequest{Name: "dup"}},
		{"tester.update.server", api.UpdateServerRequest{Name: "dup"}},
		{"tester.reload.server", api.ReloadServerRequest{Name: "dup"}},
	}
	for _, tt := range bare {
		code, msg := serviceError(t, ms.nc, tt.subject, tt.req)
		if code != "023" {
			t.Errorf("%s of a bare repeated name: code %q (%s), want 023", tt.subject, code, msg)
		}
		if !strings.Contains(msg, a.ID) || !strings.Contains(msg, b.ID) {
			t.Errorf("%s of a bare repeated name: message %q does not name both %s and %s", tt.subject, msg, a.ID, b.ID)
		}
	}

	_, err := ms.findServerByName("dup", "")
	if !errors.Is(err, errServerNameAmbiguous) {
		t.Errorf("findServerByName of a repeated name = %v, want %v", err, errServerNameAmbiguous)
	}

	var stopped api.StopServerResponse
	mustRequest(t, ms.nc, "tester.stop.server", api.StopServerRequest{Name: "dup", InstanceID: a.ID}, &stopped)
	if !stopped.Shutdown {
		t.Fatal("stop with instance_id reported no shutdown")
	}
	if serverRunning(t, ms.nc, a.ID, "dup") {
		t.Errorf("server dup of %s running after its stop", a.ID)
	}
	if !serverRunning(t, ms.nc, b.ID, "dup") {
		t.Errorf("server dup of %s stopped by the stop of %s's", b.ID, a.ID)
	}

	var started api.StartServerResponse
	mustRequest(t, ms.nc, "tester.start.server", api.StartServerRequest{Name: "dup", InstanceID: a.ID}, &started)
	if !started.Started {
		t.Fatal("start with instance_id reported not started")
	}
	if !serverRunning(t, ms.nc, a.ID, "dup") {
		t.Errorf("server dup of %s stopped after its start", a.ID)
	}

	var updated api.UpdateServerResponse
	mustRequest(t, ms.nc, "tester.update.server", api.UpdateServerRequest{
		Name:       "dup",
		InstanceID: b.ID,
		Template:   dupTemplate,
		Snippets: map[string]string{"accounts": `accounts {
	USERS1 { users = [ { user: "user1", pass: "password" } ] }
	$SYS { users = [ { user: "system", pass: "password" } ] }
}`},
	}, &updated)
	if !updated.Updated {
		t.Fatal("update with instance_id reported no change")
	}
	for _, tt := range []struct {
		id     string
		staged bool
	}{{a.ID, false}, {b.ID, true}} {
		srv, err := ms.findServerByName("dup", tt.id)
		if err != nil {
			t.Fatalf("findServerByName dup in %s: %v", tt.id, err)
		}
		_, err = os.Stat(filepath.Join(srv.rootDir, "snippets", "accounts.conf"))
		if staged := err == nil; staged != tt.staged {
			t.Errorf("accounts snippet staged on dup of %s = %t, want %t", tt.id, staged, tt.staged)
		}
	}

	var reloaded api.ReloadServerResponse
	mustRequest(t, ms.nc, "tester.reload.server", api.ReloadServerRequest{Name: "dup", InstanceID: b.ID}, &reloaded)
	if !reloaded.Reloaded {
		t.Fatal("reload with instance_id reported no reload")
	}

	unknown := []struct {
		subject string
		req     any
	}{
		{"tester.stop.server", api.StopServerRequest{Name: "dup", InstanceID: "no-such-instance"}},
		{"tester.start.server", api.StartServerRequest{Name: "dup", InstanceID: "no-such-instance"}},
		{"tester.update.server", api.UpdateServerRequest{Name: "dup", InstanceID: "no-such-instance"}},
		{"tester.reload.server", api.ReloadServerRequest{Name: "dup", InstanceID: "no-such-instance"}},
	}
	for _, tt := range unknown {
		code, msg := serviceError(t, ms.nc, tt.subject, tt.req)
		if code != "404" || msg != "Instance not found" {
			t.Errorf("%s with an unknown instance_id: %q %q, want 404 Instance not found", tt.subject, code, msg)
		}
	}

	// A name the instance does not hold is not found there, though another
	// instance holds it.
	var c api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.server", api.CreateServerRequest{}, &c)
	code, msg := serviceError(t, ms.nc, "tester.stop.server", api.StopServerRequest{Name: "dup", InstanceID: c.ID})
	if code != "001" || msg != "Server not found" {
		t.Errorf("stop of a name another instance holds: %q %q, want 001 Server not found", code, msg)
	}
}

// TestDefaultNamedClustersInTwoInstances proves two clusters created at once
// with the default names both hold cluster c1 of servers n1 and n2, that a
// bare n1 is refused as ambiguous naming both instances, and that a stop of n1
// with instance_id stops that instance's n1 alone.
func TestDefaultNamedClustersInTwoInstances(t *testing.T) {
	ms := startTestService(t)

	var a, b api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.cluster", api.CreateClusterRequest{Servers: 2}, &a)
	mustRequest(t, ms.nc, "tester.create.cluster", api.CreateClusterRequest{Servers: 2}, &b)

	for _, inst := range []api.CreateResponse{a, b} {
		var names []string
		for _, srv := range inst.Servers {
			names = append(names, srv.Cluster+"/"+srv.Name)
		}
		if !slices.Equal(names, []string{"c1/n1", "c1/n2"}) {
			t.Fatalf("instance %s servers %v, want c1/n1 and c1/n2", inst.ID, names)
		}
	}

	code, msg := serviceError(t, ms.nc, "tester.stop.server", api.StopServerRequest{Name: "n1"})
	if code != "023" {
		t.Errorf("stop of a bare n1: code %q (%s), want 023", code, msg)
	}
	if !strings.Contains(msg, a.ID) || !strings.Contains(msg, b.ID) {
		t.Errorf("stop of a bare n1: message %q does not name both %s and %s", msg, a.ID, b.ID)
	}

	running := func(want map[string]map[string]bool) {
		t.Helper()
		for id, servers := range want {
			for name, up := range servers {
				if got := serverRunning(t, ms.nc, id, name); got != up {
					t.Errorf("server %s of %s running = %t, want %t", name, id, got, up)
				}
			}
		}
	}

	var stopped api.StopServerResponse
	mustRequest(t, ms.nc, "tester.stop.server", api.StopServerRequest{Name: "n1", InstanceID: a.ID}, &stopped)
	if !stopped.Shutdown {
		t.Fatalf("stop of n1 in %s reported no shutdown", a.ID)
	}
	running(map[string]map[string]bool{
		a.ID: {"n1": false, "n2": true},
		b.ID: {"n1": true, "n2": true},
	})

	stopped = api.StopServerResponse{}
	mustRequest(t, ms.nc, "tester.stop.server", api.StopServerRequest{Name: "n1", InstanceID: b.ID}, &stopped)
	if !stopped.Shutdown {
		t.Fatalf("stop of n1 in %s reported no shutdown", b.ID)
	}
	running(map[string]map[string]bool{
		a.ID: {"n1": false, "n2": true},
		b.ID: {"n1": false, "n2": true},
	})
}

// renamedNode reports name as its server name in Status and passes every other
// call to the node it wraps, so a test can give two servers of one instance the
// same live name without rendering it into their configs.
type renamedNode struct {
	backend.Node
	name string
}

func (n *renamedNode) Status(ctx context.Context) (backend.NodeStatus, error) {
	st, err := n.Node.Status(ctx)
	if err != nil {
		return st, err
	}
	st.ServerName = n.name

	return st, nil
}

// TestServerRequestRefusesNameRepeatedInInstance proves a name two servers of
// one instance both report is refused as ambiguous, with and without
// instance_id, rather than the first of them taken.
func TestServerRequestRefusesNameRepeatedInInstance(t *testing.T) {
	ms := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, ms.nc, "tester.create.cluster", api.CreateClusterRequest{Servers: 3}, &created)

	// The swap is made before any request for the servers is sent, as
	// gateNodes makes its own.
	for _, srv := range created.Servers[:2] {
		node := mustFindServer(t, ms, srv.Name)
		node.cfgMu.Lock()
		node.backendNode = &renamedNode{Node: node.backendNode, name: "twin"}
		node.cfgMu.Unlock()
	}

	for _, id := range []string{"", created.ID} {
		code, msg := serviceError(t, ms.nc, "tester.stop.server", api.StopServerRequest{Name: "twin", InstanceID: id})
		if code != "023" {
			t.Errorf("stop of twin with instance_id %q: code %q (%s), want 023", id, code, msg)
		}
		if !strings.Contains(msg, created.ID) {
			t.Errorf("stop of twin with instance_id %q: message %q does not name %s", id, msg, created.ID)
		}

		_, err := ms.findServerByName("twin", id)
		if !errors.Is(err, errServerNameAmbiguous) {
			t.Errorf("findServerByName of twin with instance_id %q = %v, want %v", id, err, errServerNameAmbiguous)
		}
	}

	var status api.StatusResponse
	mustRequest(t, ms.nc, "tester.status", api.StatusRequest{InstanceID: created.ID}, &status)
	for _, srv := range status.Instances[0].Servers {
		if !srv.Running {
			t.Errorf("server %q stopped by a refused stop", srv.Name)
		}
	}
}
