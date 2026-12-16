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
	"errors"
	"fmt"
	"log/slog"
	"net"
	"testing"
)

// TestFatalGuardClassifiesMonitorFailures proves a failure to bind the
// monitoring listener, which nats-server reports with the listen error
// flattened into text, is recorded as ErrServerListen, and any other failure
// to start monitoring as ErrServerFatal.
func TestFatalGuardClassifiesMonitorFailures(t *testing.T) {
	newGuard := func() *fatalGuard {
		return &fatalGuard{Logger: discardLogger{}, name: "n1", log: slog.New(slog.DiscardHandler)}
	}

	t.Run("listen", func(t *testing.T) {
		g := newGuard()
		listenErr := &net.OpError{Op: "listen", Net: "tcp", Err: errors.New("bind: address already in use")}
		g.Fatalf("Can't start monitoring: %v", fmt.Errorf("can't listen to the monitor port: %v", listenErr))

		if err := g.fatal(); !errors.Is(err, ErrServerListen) {
			t.Errorf("fatal() = %v, want ErrServerListen", err)
		}
	})

	t.Run("other", func(t *testing.T) {
		g := newGuard()
		g.Fatalf("Can't start monitoring: %v", errors.New("TLS cert and key required for HTTPS"))

		err := g.fatal()
		if !errors.Is(err, ErrServerFatal) {
			t.Errorf("fatal() = %v, want ErrServerFatal", err)
		}
		if errors.Is(err, ErrServerListen) {
			t.Errorf("fatal() = %v, want it not to be ErrServerListen", err)
		}
	})
}
