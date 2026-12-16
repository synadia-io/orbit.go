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
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/synadia-io/orbit.go/ntf/api"
	"github.com/synadia-io/orbit.go/ntf/events"
)

// TestMonitoringRefusal proves a create asking for no monitoring is never
// refused, an unknown scheme is refused with 001, https without generated
// tls, a tls snippet or a custom template with 002, a custom template that
// does not reference its scheme's port variable with 007 naming the variable
// and the scheme, and, for https on generated TLS, a template without
// .TLSInclude with 007.
func TestMonitoringRefusal(t *testing.T) {
	tlsSnippet := map[string]string{"tls": "tls { cert_file: x, key_file: y }"}

	tests := []struct {
		name         string
		monitoring   string
		generatedTLS bool
		snippets     map[string]string
		template     string
		want         string
		wantMsg      string
	}{
		{"none", "", false, nil, "", "", ""},
		{"none with a template", "", false, nil, "port: {{ .ClientPort }}", "", ""},
		{"http", api.MonitoringHTTP, false, nil, "", "", ""},
		{"unknown scheme", "ftp", false, nil, "", "001", ""},
		{"https with generated tls", api.MonitoringHTTPS, true, nil, "", "", ""},
		{"https with a tls snippet", api.MonitoringHTTPS, false, tlsSnippet, "", "", ""},
		{"https without tls", api.MonitoringHTTPS, false, nil, "", "002", ""},
		{"https with an empty tls snippet", api.MonitoringHTTPS, false, map[string]string{"tls": ""}, "", "002", ""},
		{"http template with its port", api.MonitoringHTTP, false, nil, "http_port: {{ .HTTPPort }}", "", ""},
		{"http template without its port", api.MonitoringHTTP, false, nil, "port: {{ .ClientPort }}", "007", ""},
		{"http template with the https port", api.MonitoringHTTP, false, nil, "https_port: {{ .HTTPSPort }}", "007", ""},
		{"https template with its port", api.MonitoringHTTPS, false, nil, "https_port: {{ .HTTPSPort }}", "", ""},
		{"https template without its port", api.MonitoringHTTPS, false, nil, "http_port: {{ .HTTPPort }}", "007", "WithTemplate must reference .HTTPSPort when monitoring is https"},
		{"https generated-tls template without TLSInclude", api.MonitoringHTTPS, true, nil, "https_port: {{ .HTTPSPort }}", "007", "{{.TLSInclude}}"},
		{"https generated-tls template with TLSInclude", api.MonitoringHTTPS, true, nil, "https_port: {{ .HTTPSPort }}\n{{ if .TLSInclude }}include \"{{ .TLSInclude }}\"{{ end }}", "", ""},
		{"http generated-tls template without TLSInclude", api.MonitoringHTTP, true, nil, "http_port: {{ .HTTPPort }}", "", ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := monitoringRefusal(tt.monitoring, tt.generatedTLS, tt.snippets, tt.template)
			if tt.want == "" {
				if got != nil {
					t.Fatalf("refused with %s: %v", got.Code, got)
				}
				return
			}
			if got == nil {
				t.Fatalf("accepted, want %s", tt.want)
			}
			if got.Code != tt.want {
				t.Errorf("refused with %s (%v), want %s", got.Code, got, tt.want)
			}
			if tt.wantMsg != "" && !strings.Contains(got.Error(), tt.wantMsg) {
				t.Errorf("refusal %q, want it to contain %q", got.Error(), tt.wantMsg)
			}
		})
	}
}

// TestMonitoringOf proves the scheme is read back from the port the template
// data holds.
func TestMonitoringOf(t *testing.T) {
	tests := []struct {
		td   templateData
		want string
		port int
	}{
		{templateData{}, "", 0},
		{templateData{HTTPPort: 8222}, api.MonitoringHTTP, 8222},
		{templateData{HTTPSPort: 8222}, api.MonitoringHTTPS, 8222},
	}
	for _, tt := range tests {
		got, port := monitoringOf(&tt.td)
		if got != tt.want || port != tt.port {
			t.Errorf("monitoringOf(%+v) = %q, %d, want %q, %d", tt.td, got, port, tt.want, tt.port)
		}
	}
}

// TestWithMonitoringPort proves the monitoring port is added under its
// scheme's name, into a new map when there is none, and that ports are left
// as they are without monitoring.
func TestWithMonitoringPort(t *testing.T) {
	got := withMonitoringPort(nil, &templateData{})
	if got != nil {
		t.Errorf("no monitoring gave %v, want nil", got)
	}

	got = withMonitoringPort(nil, &templateData{HTTPPort: 8222})
	if !maps.Equal(got, map[string]int{"http": 8222}) {
		t.Errorf("http gave %v", got)
	}

	got = withMonitoringPort(map[string]int{"websocket": 9000}, &templateData{HTTPSPort: 8223})
	if !maps.Equal(got, map[string]int{"websocket": 9000, "https": 8223}) {
		t.Errorf("https with a websocket port gave %v", got)
	}
}

// monitorBase returns the base URL of srv's monitoring endpoint over scheme
// on localhost, failing the test when srv reports no port for it.
func monitorBase(t *testing.T, srv *api.ManagedServer, scheme string) string {
	t.Helper()

	port, ok := srv.Ports[scheme]
	if !ok || port == 0 {
		t.Fatalf("server %s reports no %s port: %v", srv.Name, scheme, srv.Ports)
	}
	return fmt.Sprintf("%s://localhost:%d", scheme, port)
}

// varzServerName GETs /varz from the monitoring endpoint at base with client
// and returns the server_name it reports.
func varzServerName(t *testing.T, client *http.Client, base string) string {
	t.Helper()

	resp, err := client.Get(base + "/varz")
	if err != nil {
		t.Fatalf("GET %s/varz: %v", base, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s/varz answered %s", base, resp.Status)
	}

	var varz struct {
		ServerName string `json:"server_name"`
	}
	err = json.NewDecoder(resp.Body).Decode(&varz)
	if err != nil {
		t.Fatalf("decode %s/varz: %v", base, err)
	}
	return varz.ServerName
}

// TestCreateServesHTTPMonitoring proves every kind of create with http
// monitoring reports a port of its own for every server under
// Ports["http"], and that each answers /varz as that server.
func TestCreateServesHTTPMonitoring(t *testing.T) {
	tests := []struct {
		name    string
		subject string
		req     any
		servers int
	}{
		{"server", "tester.create.server", api.CreateServerRequest{Monitoring: api.MonitoringHTTP}, 1},
		{"cluster", "tester.create.cluster", api.CreateClusterRequest{Servers: 3, Monitoring: api.MonitoringHTTP}, 3},
		{"super-cluster", "tester.create.super-cluster", api.CreateSuperClusterRequest{Clusters: 2, Servers: 2, Monitoring: api.MonitoringHTTP}, 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := startTestService(t)

			var created api.CreateResponse
			mustRequest(t, svc.nc, tt.subject, tt.req, &created)

			if len(created.Servers) != tt.servers {
				t.Fatalf("created %d servers, want %d", len(created.Servers), tt.servers)
			}

			client := &http.Client{Timeout: 10 * time.Second}
			seen := map[int]string{}
			for _, srv := range created.Servers {
				if _, ok := srv.Ports[api.MonitoringHTTPS]; ok {
					t.Errorf("server %s reports an https port with http monitoring: %v", srv.Name, srv.Ports)
				}

				port := srv.Ports[api.MonitoringHTTP]
				if other, ok := seen[port]; ok {
					t.Errorf("servers %s and %s share monitoring port %d", other, srv.Name, port)
				}
				seen[port] = srv.Name

				got := varzServerName(t, client, monitorBase(t, srv, api.MonitoringHTTP))
				if got != srv.Name {
					t.Errorf("monitoring port of %s answers as %q", srv.Name, got)
				}
			}
		})
	}
}

// TestCreateWithoutMonitoringReservesNoPort proves a create without
// monitoring reports neither monitoring port.
func TestCreateWithoutMonitoringReservesNoPort(t *testing.T) {
	svc := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, svc.nc, "tester.create.cluster", api.CreateClusterRequest{Servers: 2}, &created)

	for _, srv := range created.Servers {
		for _, scheme := range []string{api.MonitoringHTTP, api.MonitoringHTTPS} {
			if _, ok := srv.Ports[scheme]; ok {
				t.Errorf("server %s reports an %s port without monitoring: %v", srv.Name, scheme, srv.Ports)
			}
		}
	}
}

// TestCreateRefusesMonitoring proves every kind of create refuses an unknown
// scheme with 001, https without TLS with 002, and a custom template that
// does not reference the port with 007, and starts nothing: no instance is
// left registered and no port is left reserved.
func TestCreateRefusesMonitoring(t *testing.T) {
	svc := startTestService(t)

	const noPortTemplate = "server_name: \"{{ .ServerName }}\"\nport: {{ .ClientPort }}\n"

	kinds := []struct {
		subject string
		req     func(monitoring, template string) any
	}{
		{"tester.create.server", func(m, tmpl string) any {
			return api.CreateServerRequest{Monitoring: m, Template: tmpl}
		}},
		{"tester.create.cluster", func(m, tmpl string) any {
			return api.CreateClusterRequest{Servers: 2, Monitoring: m, Template: tmpl}
		}},
		{"tester.create.super-cluster", func(m, tmpl string) any {
			return api.CreateSuperClusterRequest{Servers: 2, Clusters: 2, Monitoring: m, Template: tmpl}
		}},
	}

	tests := []struct {
		name       string
		monitoring string
		template   string
		want       string
		wantDesc   string
	}{
		{"unknown scheme", "ftp", "", "001", "monitoring"},
		{"https without tls", api.MonitoringHTTPS, "", "002", "https monitoring needs TLS"},
		{"template without the port", api.MonitoringHTTP, noPortTemplate, "007", ".HTTPPort"},
	}

	for _, kind := range kinds {
		for _, tt := range tests {
			t.Run(kind.subject+"/"+tt.name, func(t *testing.T) {
				code, desc, _ := createError(t, svc.nc, kind.subject, kind.req(tt.monitoring, tt.template))
				if code != tt.want {
					t.Fatalf("answered %q %q, want %s", code, desc, tt.want)
				}
				if !strings.Contains(desc, tt.wantDesc) {
					t.Errorf("description %q does not mention %q", desc, tt.wantDesc)
				}
			})
		}
	}

	if ids := instanceIDs(t, svc); len(ids) != 0 {
		t.Errorf("refused creates left instances %v", ids)
	}
	if reserved := trackedPorts(svc); reserved != 0 {
		t.Errorf("refused creates left %d ports reserved", reserved)
	}
}

// TestCreateServesMonitoringFromCustomTemplate proves a custom template that
// renders .HTTPPort serves monitoring on the reserved port.
func TestCreateServesMonitoringFromCustomTemplate(t *testing.T) {
	svc := startTestService(t)

	const tmpl = "server_name: \"{{ .ServerName }}\"\nport: {{ .ClientPort }}\nhttp_port: {{ .HTTPPort }}\n"

	var created api.CreateResponse
	mustRequest(t, svc.nc, "tester.create.server", api.CreateServerRequest{Template: tmpl, Monitoring: api.MonitoringHTTP}, &created)

	srv := created.Servers[0]
	got := varzServerName(t, &http.Client{Timeout: 10 * time.Second}, monitorBase(t, srv, api.MonitoringHTTP))
	if got != srv.Name {
		t.Errorf("monitoring port answers as %q, want %q", got, srv.Name)
	}
}

// TestCreateServesHTTPSMonitoring proves https monitoring with generated TLS
// answers /varz over TLS on every server, verified with the generated CA, in
// both TLS modes, and answers plain HTTP on that port with 400 Bad Request.
// nats-server serves monitoring without client authentication, so under
// mutual TLS the CA alone is enough, and the issued client certificate is
// accepted too.
func TestCreateServesHTTPSMonitoring(t *testing.T) {
	for _, mode := range []api.TLSMode{api.TLSModeServer, api.TLSModeMutual} {
		t.Run(string(mode), func(t *testing.T) {
			svc := startTestService(t)

			var created api.CreateResponse
			mustRequest(t, svc.nc, "tester.create.cluster", api.CreateClusterRequest{
				Servers:    2,
				Monitoring: api.MonitoringHTTPS,
				TLS:        &api.TLSOptions{Mode: mode},
			}, &created)

			withCert, err := waitTLSConfig(created.TLS, defaultTLSSANs, "localhost")
			if err != nil {
				t.Fatalf("tls config: %v", err)
			}
			if mode == api.TLSModeMutual && len(withCert.Certificates) != 1 {
				t.Fatalf("the mutual TLS config offers %d client certificates, want 1", len(withCert.Certificates))
			}
			offeringCert := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: withCert}}

			caOnlyConfig := withCert.Clone()
			caOnlyConfig.Certificates = nil
			caOnly := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: caOnlyConfig}}

			plain := &http.Client{Timeout: 5 * time.Second}

			for _, srv := range created.Servers {
				if _, ok := srv.Ports[api.MonitoringHTTP]; ok {
					t.Errorf("server %s reports an http port with https monitoring: %v", srv.Name, srv.Ports)
				}

				base := monitorBase(t, srv, api.MonitoringHTTPS)
				if got := varzServerName(t, caOnly, base); got != srv.Name {
					t.Errorf("https monitoring of %s answers as %q with the CA alone", srv.Name, got)
				}
				if mode == api.TLSModeMutual {
					if got := varzServerName(t, offeringCert, base); got != srv.Name {
						t.Errorf("https monitoring of %s answers as %q with the client certificate", srv.Name, got)
					}
				}

				httpBase := "http://" + strings.TrimPrefix(base, "https://")
				resp, err := plain.Get(httpBase + "/varz")
				if err != nil {
					t.Errorf("plain http on the https monitoring port of %s: %v", srv.Name, err)
					continue
				}
				resp.Body.Close()
				if resp.StatusCode != http.StatusBadRequest {
					t.Errorf("plain http on the https monitoring port of %s answered %s, want 400", srv.Name, resp.Status)
				}
			}
		})
	}
}

// TestCreateRetriesAfterLosingMonitoringPort proves a create whose monitoring
// port is taken before its server binds it runs again with fresh ports, as it
// does for every other listener, and serves monitoring on the port it reports.
func TestCreateRetriesAfterLosingMonitoringPort(t *testing.T) {
	tests := []struct {
		scheme string
		req    api.CreateServerRequest
		// port picks the monitoring port the hook takes from the options.
		port func(*server.Options) int
	}{
		{
			api.MonitoringHTTP,
			api.CreateServerRequest{Monitoring: api.MonitoringHTTP},
			func(o *server.Options) int { return o.HTTPPort },
		},
		{
			api.MonitoringHTTPS,
			api.CreateServerRequest{Monitoring: api.MonitoringHTTPS, TLS: &api.TLSOptions{Mode: api.TLSModeServer}},
			func(o *server.Options) int { return o.HTTPSPort },
		},
	}

	for _, tt := range tests {
		t.Run(tt.scheme, func(t *testing.T) {
			svc := startTestService(t)
			calls := takeListenerHook(t, tt.port, func(call int) bool { return call == 1 })

			var created api.CreateResponse
			mustRequest(t, svc.nc, "tester.create.server", tt.req, &created)

			if len(created.Servers) != 1 {
				t.Fatalf("created %d servers, want 1", len(created.Servers))
			}
			started := calls.Load()
			if started != 2 {
				t.Errorf("started %d servers, want 2 across both attempts", started)
			}

			client := &http.Client{Timeout: 10 * time.Second}
			if tt.scheme == api.MonitoringHTTPS {
				cfg, err := waitTLSConfig(created.TLS, defaultTLSSANs, "localhost")
				if err != nil {
					t.Fatalf("tls config: %v", err)
				}
				client.Transport = &http.Transport{TLSClientConfig: cfg}
			}

			srv := created.Servers[0]
			if got := varzServerName(t, client, monitorBase(t, srv, tt.scheme)); got != srv.Name {
				t.Errorf("the reported %s monitoring port answers as %q, want %q", tt.scheme, got, srv.Name)
			}
		})
	}
}

// TestMonitoringPortSurvivesLifecycle proves a server's monitoring port stays
// the same through stop, start, update and reload, that status reports it,
// and that an update whose custom template does not reference it is refused
// with 007.
func TestMonitoringPortSurvivesLifecycle(t *testing.T) {
	svc := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, svc.nc, "tester.create.cluster", api.CreateClusterRequest{Servers: 2, Monitoring: api.MonitoringHTTP}, &created)

	srv := created.Servers[0]
	base := monitorBase(t, srv, api.MonitoringHTTP)
	client := &http.Client{Timeout: 5 * time.Second}

	mustRequest(t, svc.nc, "tester.stop.server", api.StopServerRequest{Name: srv.Name, InstanceID: created.ID}, nil)
	resp, err := client.Get(base + "/varz")
	if err == nil {
		resp.Body.Close()
		t.Error("monitoring answered on a stopped server")
	}

	mustRequest(t, svc.nc, "tester.start.server", api.StartServerRequest{Name: srv.Name, InstanceID: created.ID}, nil)
	if got := varzServerName(t, client, base); got != srv.Name {
		t.Errorf("after start the monitoring port answers as %q", got)
	}

	mustRequest(t, svc.nc, "tester.update.server", api.UpdateServerRequest{Name: srv.Name, InstanceID: created.ID}, nil)
	mustRequest(t, svc.nc, "tester.reload.server", api.ReloadServerRequest{Name: srv.Name, InstanceID: created.ID}, nil)
	if got := varzServerName(t, client, base); got != srv.Name {
		t.Errorf("after update and reload the monitoring port answers as %q", got)
	}

	code, desc, _ := createError(t, svc.nc, "tester.update.server", api.UpdateServerRequest{
		Name:       srv.Name,
		InstanceID: created.ID,
		Template:   "server_name: \"{{ .ServerName }}\"\nport: {{ .ClientPort }}\n",
	})
	if code != "007" || !strings.Contains(desc, ".HTTPPort") {
		t.Errorf("update with a template without .HTTPPort answered %q %q, want 007 naming it", code, desc)
	}

	var status api.StatusResponse
	mustRequest(t, svc.nc, "tester.status", api.StatusRequest{InstanceID: created.ID}, &status)
	if len(status.Instances) != 1 {
		t.Fatalf("status has %d instances, want 1", len(status.Instances))
	}
	createdPorts := map[string]int{}
	for _, srv := range created.Servers {
		createdPorts[srv.Name] = srv.Ports[api.MonitoringHTTP]
	}
	if len(status.Instances[0].Servers) != len(created.Servers) {
		t.Errorf("status has %d servers, created %d", len(status.Instances[0].Servers), len(created.Servers))
	}
	for _, got := range status.Instances[0].Servers {
		want, ok := createdPorts[got.Name]
		if !ok {
			t.Errorf("status reports %s, which was not created", got.Name)
			continue
		}
		port := got.Ports[api.MonitoringHTTP]
		if port == 0 || want == 0 {
			t.Errorf("%s has no monitoring port: status %d, created %d", got.Name, port, want)
			continue
		}
		if port != want {
			t.Errorf("status reports %s on monitoring port %d, created on %d", got.Name, port, want)
		}
	}
}

// TestUpdateKeepsTLSForHTTPSMonitoring proves an update of a server with
// https monitoring whose TLS comes from a tls snippet is refused with 002
// when it drops the snippet, which would leave https_port without TLS, and is
// taken when it keeps it, still serving https after a reload.
func TestUpdateKeepsTLSForHTTPSMonitoring(t *testing.T) {
	material, err := generateTLSMaterial(nil, false)
	if err != nil {
		t.Fatalf("generate TLS material: %v", err)
	}
	dir := t.TempDir()
	certFile := filepath.Join(dir, "server.pem")
	keyFile := filepath.Join(dir, "server-key.pem")
	err = os.WriteFile(certFile, material.ServerCertPEM, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	err = os.WriteFile(keyFile, material.ServerKeyPEM, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tlsSnippet := map[string]string{"tls": fmt.Sprintf("tls {\n\tcert_file: %q\n\tkey_file: %q\n}\n", filepath.ToSlash(certFile), filepath.ToSlash(keyFile))}

	svc := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, svc.nc, "tester.create.server", api.CreateServerRequest{Monitoring: api.MonitoringHTTPS, Snippets: tlsSnippet}, &created)
	srv := created.Servers[0]

	code, desc, _ := createError(t, svc.nc, "tester.update.server", api.UpdateServerRequest{Name: srv.Name, InstanceID: created.ID})
	if code != "002" || !strings.Contains(desc, "https monitoring needs TLS") {
		t.Errorf("update dropping the tls snippet answered %q %q, want 002", code, desc)
	}

	mustRequest(t, svc.nc, "tester.update.server", api.UpdateServerRequest{Name: srv.Name, InstanceID: created.ID, Snippets: tlsSnippet}, nil)
	mustRequest(t, svc.nc, "tester.reload.server", api.ReloadServerRequest{Name: srv.Name, InstanceID: created.ID}, nil)

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(material.CAPEM) {
		t.Fatal("no CA certificate in the generated material")
	}
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}}
	if got := varzServerName(t, client, monitorBase(t, srv, api.MonitoringHTTPS)); got != srv.Name {
		t.Errorf("after update and reload https monitoring answers as %q", got)
	}
}

// TestUpdateKeepsGeneratedTLSForHTTPSMonitoring proves an update of a server
// with https monitoring on generated TLS keeps serving https after a reload
// with the built-in template, and is refused with 007 when its custom
// template does not reference .TLSInclude, which would leave https_port
// without TLS.
func TestUpdateKeepsGeneratedTLSForHTTPSMonitoring(t *testing.T) {
	svc := startTestService(t)

	var created api.CreateResponse
	mustRequest(t, svc.nc, "tester.create.server", api.CreateServerRequest{
		Monitoring: api.MonitoringHTTPS,
		TLS:        &api.TLSOptions{Mode: api.TLSModeServer},
	}, &created)
	srv := created.Servers[0]
	base := monitorBase(t, srv, api.MonitoringHTTPS)

	tlsConfig, err := waitTLSConfig(created.TLS, defaultTLSSANs, "localhost")
	if err != nil {
		t.Fatalf("tls config: %v", err)
	}
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsConfig}}

	mustRequest(t, svc.nc, "tester.update.server", api.UpdateServerRequest{Name: srv.Name, InstanceID: created.ID}, nil)
	mustRequest(t, svc.nc, "tester.reload.server", api.ReloadServerRequest{Name: srv.Name, InstanceID: created.ID}, nil)
	if got := varzServerName(t, client, base); got != srv.Name {
		t.Errorf("after update and reload https monitoring answers as %q", got)
	}

	code, desc, _ := createError(t, svc.nc, "tester.update.server", api.UpdateServerRequest{
		Name:       srv.Name,
		InstanceID: created.ID,
		Template:   "server_name: \"{{ .ServerName }}\"\nport: {{ .ClientPort }}\nhttps_port: {{ .HTTPSPort }}\n",
	})
	if code != "007" || !strings.Contains(desc, "TLSInclude") {
		t.Errorf("update with a template without .TLSInclude answered %q %q, want 007 naming it", code, desc)
	}
}

// TestListAndCreatedEventReportMonitoring proves list and the created event
// report the scheme an instance was created with, and leave monitoring out
// of the JSON without it.
func TestListAndCreatedEventReportMonitoring(t *testing.T) {
	tests := []struct {
		name string
		req  api.CreateServerRequest
		want string
	}{
		{"none", api.CreateServerRequest{}, ""},
		{"http", api.CreateServerRequest{Monitoring: api.MonitoringHTTP}, api.MonitoringHTTP},
		{"https", api.CreateServerRequest{Monitoring: api.MonitoringHTTPS, TLS: &api.TLSOptions{Mode: api.TLSModeServer}}, api.MonitoringHTTPS},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := startTestService(t)

			var created api.CreateResponse
			mustRequest(t, svc.nc, "tester.create.server", tt.req, &created)

			var listData json.RawMessage
			mustRequest(t, svc.nc, "tester.list", nil, &listData)
			var list api.ListResponse
			err := json.Unmarshal(listData, &list)
			if err != nil {
				t.Fatalf("unmarshal list response: %v", err)
			}
			if len(list.Instances) != 1 {
				t.Fatalf("list = %+v, want one instance", list.Instances)
			}
			if got := list.Instances[0].Monitoring; got != tt.want {
				t.Errorf("list monitoring = %q, want %q", got, tt.want)
			}
			if strings.Contains(string(listData), `"monitoring":`) != (tt.want != "") {
				t.Errorf("list response %s, want monitoring present %t", listData, tt.want != "")
			}

			stored := storedEvents(t, svc.nc, DefaultGroup, created.ID)
			if len(stored) == 0 {
				t.Fatalf("no events stored for %s", created.ID)
			}
			inst, ok := stored[0].event.(*events.InstanceAction)
			if !ok || inst.Action != events.InstanceCreated {
				t.Fatalf("first event is %+v, want instance created", stored[0].event)
			}
			if inst.Monitoring != tt.want {
				t.Errorf("created monitoring = %q, want %q", inst.Monitoring, tt.want)
			}

			msg, err := eventsStream(t, svc.nc, DefaultGroup).GetMsg(t.Context(), stored[0].seq)
			if err != nil {
				t.Fatalf("get message %d: %v", stored[0].seq, err)
			}
			if strings.Contains(string(msg.Data), `"monitoring":`) != (tt.want != "") {
				t.Errorf("created stored %s, want monitoring present %t", msg.Data, tt.want != "")
			}
		})
	}
}
