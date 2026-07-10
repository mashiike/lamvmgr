package lamvmgr

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms"
	"go.uber.org/mock/gomock"
)

func TestApp_callProbe(t *testing.T) {
	t.Parallel()

	newProbeApp := func(t *testing.T, handler http.HandlerFunc) (*App, *httptest.Server) {
		t.Helper()
		backend := httptest.NewTLSServer(handler)
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "test-token"},
		}, nil)
		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.transport = backend.Client().Transport
		return app, backend
	}

	probeCfg := func() *LifecycleConfig {
		probe := "/ping"
		return &LifecycleConfig{Probe: &probe, AuthTokenTTL: durationPtr(15 * time.Minute)}
	}

	t.Run("decodes a Healthy response with no time_of_last_update", func(t *testing.T) {
		t.Parallel()
		app, backend := newProbeApp(t, func(w http.ResponseWriter, r *http.Request) {
			if got := r.URL.Path; got != "/ping" {
				t.Errorf("path = %q, want %q", got, "/ping")
			}
			if got := r.Header.Get(headerProxyAuth); got != "test-token" {
				t.Errorf("%s = %q, want %q", headerProxyAuth, got, "test-token")
			}
			_, _ = w.Write([]byte(`{"status":"Healthy"}`))
		})
		defer backend.Close()

		resp, err := app.callProbe(context.Background(), "vm-1", backend.Listener.Addr().String(), probeCfg())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.Status != probeStatusHealthy {
			t.Errorf("Status = %q, want %q", resp.Status, probeStatusHealthy)
		}
		if resp.TimeOfLastUpdate != nil {
			t.Errorf("TimeOfLastUpdate = %v, want nil", resp.TimeOfLastUpdate)
		}
	})

	t.Run("decodes a HealthyBusy response with time_of_last_update", func(t *testing.T) {
		t.Parallel()
		app, backend := newProbeApp(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"status":"HealthyBusy","time_of_last_update":1700000000}`))
		})
		defer backend.Close()

		resp, err := app.callProbe(context.Background(), "vm-1", backend.Listener.Addr().String(), probeCfg())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.Status != probeStatusHealthyBusy {
			t.Errorf("Status = %q, want %q", resp.Status, probeStatusHealthyBusy)
		}
		if resp.TimeOfLastUpdate == nil || *resp.TimeOfLastUpdate != 1700000000 {
			t.Errorf("TimeOfLastUpdate = %v, want 1700000000", resp.TimeOfLastUpdate)
		}
	})

	t.Run("non-200 status is an error", func(t *testing.T) {
		t.Parallel()
		app, backend := newProbeApp(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("boom"))
		})
		defer backend.Close()

		if _, err := app.callProbe(context.Background(), "vm-1", backend.Listener.Addr().String(), probeCfg()); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("malformed JSON body is an error", func(t *testing.T) {
		t.Parallel()
		app, backend := newProbeApp(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("not json"))
		})
		defer backend.Close()

		if _, err := app.callProbe(context.Background(), "vm-1", backend.Listener.Addr().String(), probeCfg()); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("unknown status is an error", func(t *testing.T) {
		t.Parallel()
		app, backend := newProbeApp(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"status":"Bogus"}`))
		})
		defer backend.Close()

		if _, err := app.callProbe(context.Background(), "vm-1", backend.Listener.Addr().String(), probeCfg()); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("empty status is an error", func(t *testing.T) {
		t.Parallel()
		app, backend := newProbeApp(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{}`))
		})
		defer backend.Close()

		if _, err := app.callProbe(context.Background(), "vm-1", backend.Listener.Addr().String(), probeCfg()); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}
