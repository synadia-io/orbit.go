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
	"fmt"
	"strings"

	"github.com/synadia-io/orbit.go/ntf/api"
)

// monitoringTemplateRefs are the template variables that carry the port of
// each monitoring scheme. A custom template must reference the one of its
// instance's scheme, or the port is reserved and never served.
var monitoringTemplateRefs = map[string]string{
	api.MonitoringHTTP:  ".HTTPPort",
	api.MonitoringHTTPS: ".HTTPSPort",
}

// monitoringRefusal returns why a create or update of an instance with
// monitoring is refused, or nil when it is not. On update, generatedTLS is
// whether the node has generated TLS. An empty monitoring asks for none and
// is never refused. Otherwise the request is refused with 001 for a scheme
// other than http or https, which the request schemas already refuse; with
// 002 for https on an instance without TLS, that is with no generated tls, no
// tls snippet and no custom template, which is trusted to set TLS itself;
// with 007 for a custom template that does not reference the scheme's port
// variable, where an empty customTemplate is the built-in template, which
// references both; and with 007 for https on generated TLS with a custom
// template that does not reference .TLSInclude, which would serve https_port
// without TLS. A create never gets that far, as validateTLSRequest refuses
// such a template first, so it guards updates.
func monitoringRefusal(monitoring string, generatedTLS bool, snippets map[string]string, customTemplate string) *specError {
	if monitoring == "" {
		return nil
	}

	ref, ok := monitoringTemplateRefs[monitoring]
	if !ok {
		return &specError{Code: "001", Message: fmt.Sprintf("monitoring should be %q or %q, not %q", api.MonitoringHTTP, api.MonitoringHTTPS, monitoring)}
	}

	if monitoring == api.MonitoringHTTPS && !generatedTLS && snippets["tls"] == "" && customTemplate == "" {
		return &specError{Code: "002", Message: "https monitoring needs TLS: generated tls, a tls snippet or a template that sets it"}
	}

	if customTemplate != "" && !strings.Contains(customTemplate, ref) {
		return refuse("007", fmt.Errorf("WithTemplate must reference %s when monitoring is %s", ref, monitoring))
	}

	if monitoring == api.MonitoringHTTPS && generatedTLS && customTemplate != "" && !strings.Contains(customTemplate, "TLSInclude") {
		return &specError{Code: "007", Message: "WithTemplate must reference {{.TLSInclude}} when monitoring is https with generated TLS"}
	}

	return nil
}

// monitoringOf returns the monitoring scheme td was planned with and its
// port, or empty and zero when it has none.
func monitoringOf(td *templateData) (string, int) {
	switch {
	case td.HTTPPort != 0:
		return api.MonitoringHTTP, td.HTTPPort
	case td.HTTPSPort != 0:
		return api.MonitoringHTTPS, td.HTTPSPort
	}
	return "", 0
}

// withMonitoringPort returns ports with td's monitoring port added under its
// scheme's name. It adds to ports in place, and makes a new map when ports is
// nil, so it must never be given a template data's own Ports, which update
// validates the listener set against. Without monitoring it returns ports as
// it is.
func withMonitoringPort(ports map[string]int, td *templateData) map[string]int {
	scheme, port := monitoringOf(td)
	if scheme == "" {
		return ports
	}

	if ports == nil {
		ports = map[string]int{}
	}
	ports[scheme] = port

	return ports
}
