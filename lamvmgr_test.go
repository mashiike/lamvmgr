package lamvmgr

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms/types"
	"github.com/oklog/ulid/v2"
	"go.uber.org/mock/gomock"
)

func durationPtr(d time.Duration) *time.Duration { return &d }

// cancelOnWriteRecorder wraps httptest.ResponseRecorder to call cancel as
// soon as anything is written to the response body, simulating a client
// disconnecting right as ServeHTTP finishes writing its response — before
// ServeHTTP moves on to its post-response suspend/terminate call.
type cancelOnWriteRecorder struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
}

func (w *cancelOnWriteRecorder) Write(b []byte) (int, error) {
	n, err := w.ResponseRecorder.Write(b)
	w.cancel()
	return n, err
}

// newTestApp builds an App for tests via NewApp, filling in
// AuthTokenTTL/IdleTimeout/ProbeInterval/SuspendMax with the same values
// kong's CLI defaults would (15m/2m/1m/0) whenever opts leaves them unset.
// NewApp requires all but ProbeInterval to be non-nil
// (see its own doc comment and the TestNewApp_errorsWithout* tests), but
// kong's default: tags only apply via CLI parsing, not to an AppOptions
// built directly like this. Tests that care about specific values still set
// them explicitly in opts.
//
// schedulerClient is always nil: no test in this file reaches it. ledger is
// a fresh, permissive MockenvLedger (AnyTimes() on every method): Get
// returns a plausible envStateRunning record with a bound microvm and
// endpoint, so the ordinary proxy path has something to acquire;
// CreateBinding/SetState/TransitionState all succeed as no-ops. NewApp
// requires a non-nil ledger (see its own doc comment), and no test in this
// file cares about ledger-tracking behavior by default unless it overwrites
// app.ledger itself. app.prober is likewise a fresh, permissive
// MockprobeScheduler (AnyTimes() on Start/Stop).
func newTestApp(t *testing.T, client LambdaMicrovmClient, opts AppOptions) *App {
	t.Helper()
	if opts.AuthTokenTTL == nil {
		opts.AuthTokenTTL = durationPtr(15 * time.Minute)
	}
	if opts.IdleTimeout == nil {
		opts.IdleTimeout = durationPtr(2 * time.Minute)
	}
	if opts.SuspendMax == nil {
		opts.SuspendMax = durationPtr(0)
	}
	if opts.ProbeInterval == 0 {
		opts.ProbeInterval = time.Minute
	}
	ledger := NewMockenvLedger(gomock.NewController(t))
	ledger.EXPECT().Get(gomock.Any(), gomock.Any()).Return(envRecord{State: envStateRunning, Version: "test-version", MicrovmID: "vm-1", Endpoint: "vm-1.example.com"}, true, nil).AnyTimes()
	ledger.EXPECT().CreateBinding(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	ledger.EXPECT().SetState(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	ledger.EXPECT().TransitionState(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	app, err := NewApp(opts, client, nil, ledger)
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	prober := NewMockprobeScheduler(gomock.NewController(t))
	prober.EXPECT().Start(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	prober.EXPECT().Stop(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	app.prober = prober
	return app
}

// assertGenericNotFoundResponse checks that w carries respondError's
// generic 404 contract: a body of exactly "not found (error id: <ULID>)\n"
// and an X-Error-Id header matching the ID embedded in that body. Two
// different failure reasons producing byte-identical responses (aside from
// the ID) is the property under test — see respondError's doc comment.
func assertGenericNotFoundResponse(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()

	id := w.Header().Get(headerErrorID)
	if _, err := ulid.ParseStrict(id); err != nil {
		t.Errorf("X-Error-Id header = %q, not a valid ULID: %v", id, err)
	}

	want := fmt.Sprintf("not found (error id: %s)\n", id)
	if got := w.Body.String(); got != want {
		t.Errorf("body = %q, want %q", got, want)
	}
}

func TestApp_buildRequest(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	client := NewMockLambdaMicrovmClient(ctrl)
	app := newTestApp(t, client, AppOptions{Listen: ":0", DomainSuffix: "example.com"})

	t.Run("returns ridge.NewRequest's result as-is for an HTTP-shaped event", func(t *testing.T) {
		t.Parallel()
		event := []byte(`{"httpMethod":"GET","path":"/hello","headers":{},"requestContext":{}}`)
		req, err := app.buildRequest(event)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if req.Method != "GET" {
			t.Errorf("Method = %q, want %q", req.Method, "GET")
		}
		if req.URL.Path != "/hello" {
			t.Errorf("URL.Path = %q, want %q", req.URL.Path, "/hello")
		}
	})

	t.Run("falls back to a synthetic internal probe request for a non-HTTP-shaped event", func(t *testing.T) {
		t.Parallel()
		event := []byte(`{"source":"aws.scheduler","detail-type":"Scheduled Event","detail":{"image":"api"}}`)
		req, err := app.buildRequest(event)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if req.Method != http.MethodPost {
			t.Errorf("Method = %q, want %q", req.Method, http.MethodPost)
		}
		if req.URL == nil || req.URL.Path != internalProbePath {
			t.Errorf("URL.Path = %v, want %q", req.URL, internalProbePath)
		}
		if req.Host != app.opts.DomainSuffix {
			t.Errorf("Host = %q, want %q", req.Host, app.opts.DomainSuffix)
		}
		if got := req.Header.Get(headerInternalToken); got != app.internalToken {
			t.Errorf("%s header = %q, want %q", headerInternalToken, got, app.internalToken)
		}
		body, err := io.ReadAll(req.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		if string(body) != string(event) {
			t.Errorf("Body = %q, want raw event %q", body, event)
		}
	})

	t.Run("synthetic internal probe request's path is prefixed with opts.Prefix", func(t *testing.T) {
		t.Parallel()
		prefixedApp := newTestApp(t, client, AppOptions{Listen: ":0", DomainSuffix: "example.com", Prefix: "/foo"})
		event := []byte(`{"source":"aws.scheduler","detail-type":"Scheduled Event","detail":{"image":"api"}}`)
		req, err := prefixedApp.buildRequest(event)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		wantPath := "/foo" + internalProbePath
		if req.URL == nil || req.URL.Path != wantPath {
			t.Errorf("URL.Path = %v, want %q", req.URL, wantPath)
		}
	})
}

func TestResolveImageName(t *testing.T) {
	t.Parallel()

	t.Run("extracts the image name from the Host header", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "api.example.com"
		name, err := resolveImageName(r, "example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if name != "api" {
			t.Errorf("name = %q, want %q", name, "api")
		}
	})

	t.Run("prefers X-Forwarded-Host", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "ignored.example.com"
		r.Header.Set("X-Forwarded-Host", "api.example.com")
		name, err := resolveImageName(r, "example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if name != "api" {
			t.Errorf("name = %q, want %q", name, "api")
		}
	})

	t.Run("strips the port", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "api.example.com:8080"
		name, err := resolveImageName(r, "example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if name != "api" {
			t.Errorf("name = %q, want %q", name, "api")
		}
	})

	t.Run("host not matching domain_suffix is an error", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "api.other.com"
		if _, err := resolveImageName(r, "example.com"); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("empty image name portion is an error", func(t *testing.T) {
		t.Parallel()
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = ".example.com"
		if _, err := resolveImageName(r, "example.com"); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestApp_waitForRunning(t *testing.T) {
	t.Parallel()

	t.Run("succeeds immediately when already RUNNING", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-1.example.com"),
		}, nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		endpoint, err := app.waitForRunning(context.Background(), "vm-1")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endpoint != "vm-1.example.com" {
			t.Errorf("endpoint = %q, want %q", endpoint, "vm-1.example.com")
		}
	})

	t.Run("succeeds after transitioning from PENDING to RUNNING", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		gomock.InOrder(
			client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
				State: types.MicrovmStatePending,
			}, nil),
			client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
				State:    types.MicrovmStateRunning,
				Endpoint: aws.String("vm-1.example.com"),
			}, nil),
		)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.pollInterval = time.Millisecond
		endpoint, err := app.waitForRunning(context.Background(), "vm-1")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endpoint != "vm-1.example.com" {
			t.Errorf("endpoint = %q, want %q", endpoint, "vm-1.example.com")
		}
	})

	t.Run("succeeds after transitioning from SUSPENDED to RUNNING (tolerated as transient, see waitForRunning's doc comment)", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		gomock.InOrder(
			client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
				State: types.MicrovmStateSuspended,
			}, nil),
			client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
				State:    types.MicrovmStateRunning,
				Endpoint: aws.String("vm-1.example.com"),
			}, nil),
		)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.pollInterval = time.Millisecond
		endpoint, err := app.waitForRunning(context.Background(), "vm-1")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endpoint != "vm-1.example.com" {
			t.Errorf("endpoint = %q, want %q", endpoint, "vm-1.example.com")
		}
	})

	t.Run("unexpected state is an error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateTerminated,
		}, nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		if _, err := app.waitForRunning(context.Background(), "vm-1"); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("propagates a GetMicrovm error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(nil, errors.New("boom"))

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		if _, err := app.waitForRunning(context.Background(), "vm-1"); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("stops when ctx is canceled", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStatePending,
		}, nil).AnyTimes()

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.pollInterval = time.Hour
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if _, err := app.waitForRunning(ctx, "vm-1"); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

// acquireTestCfg returns a LifecycleConfig with the fields NewApp/
// acquireMicrovm assume non-nil (see .claude/rules/tests.md's nil
// dereference panic note), suitable for passing directly to acquireMicrovm/
// driveResume/driveClaimForProvision without going through NewApp/ApplyTags.
func acquireTestCfg() *LifecycleConfig {
	return &LifecycleConfig{
		AuthTokenTTL: durationPtr(15 * time.Minute),
		IdleTimeout:  durationPtr(2 * time.Minute),
		SuspendMax:   durationPtr(0),
	}
}

func TestApp_acquireMicrovm(t *testing.T) {
	t.Parallel()

	const name = "api"

	t.Run("running: rideshares the bound microvm", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Endpoint: "vm-1.example.com"}, true, nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		endpoint, microvmID, err := app.acquireMicrovm(context.Background(), name, acquireTestCfg())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endpoint != "vm-1.example.com" || microvmID != "vm-1" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-1.example.com", "vm-1")
		}
	})

	t.Run("not bound: returns errEnvNotBound", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{}, false, nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.acquireMicrovm(context.Background(), name, acquireTestCfg()); !errors.Is(err, errEnvNotBound) {
			t.Fatalf("err = %v, want errEnvNotBound", err)
		}
	})

	t.Run("Get error is propagated", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{}, false, errors.New("boom"))

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.acquireMicrovm(context.Background(), name, acquireTestCfg()); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("terminating: returns errEnvGone without touching AWS", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateTerminating}, true, nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.acquireMicrovm(context.Background(), name, acquireTestCfg()); !errors.Is(err, errEnvGone) {
			t.Fatalf("err = %v, want errEnvGone", err)
		}
	})

	t.Run("lost with OnVMLossGone: returns errEnvGone without attempting to reprovision", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateLost, OnVMLoss: OnVMLossGone}, true, nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.acquireMicrovm(context.Background(), name, acquireTestCfg()); !errors.Is(err, errEnvGone) {
			t.Fatalf("err = %v, want errEnvGone", err)
		}
	})

	t.Run("unrecognized state returns an error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: "bogus"}, true, nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.acquireMicrovm(context.Background(), name, acquireTestCfg()); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("suspended: dispatches to driveResume, retrying past a lost claim until the record turns running", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		gomock.InOrder(
			ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateSuspended, Version: "v1", MicrovmID: "vm-1"}, true, nil),
			ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Endpoint: "vm-1.example.com"}, true, nil),
		)
		ledger.EXPECT().ResumeBinding(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(errEnvRecordClaimLost)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		app.pollInterval = time.Millisecond
		endpoint, microvmID, err := app.acquireMicrovm(context.Background(), name, acquireTestCfg())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endpoint != "vm-1.example.com" || microvmID != "vm-1" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-1.example.com", "vm-1")
		}
	})

	t.Run("lost with OnVMLossReprovision: dispatches to driveClaimForProvision, retrying past a lost claim until the record turns running", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		gomock.InOrder(
			ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateLost, OnVMLoss: OnVMLossReprovision, Version: "v1"}, true, nil),
			ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Endpoint: "vm-1.example.com"}, true, nil),
		)
		ledger.EXPECT().ClaimForProvision(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(errEnvRecordClaimLost)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		app.pollInterval = time.Millisecond
		endpoint, microvmID, err := app.acquireMicrovm(context.Background(), name, acquireTestCfg())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endpoint != "vm-1.example.com" || microvmID != "vm-1" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-1.example.com", "vm-1")
		}
	})

	t.Run("resuming with a still-live TransitionDeadline: waits for the driver instead of racing it", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		gomock.InOrder(
			ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateResuming, TransitionDeadline: time.Now().Add(time.Hour).Unix()}, true, nil),
			ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Endpoint: "vm-1.example.com"}, true, nil),
		)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		app.pollInterval = time.Millisecond
		endpoint, microvmID, err := app.acquireMicrovm(context.Background(), name, acquireTestCfg())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endpoint != "vm-1.example.com" || microvmID != "vm-1" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-1.example.com", "vm-1")
		}
	})

	t.Run("provisioning with a still-live TransitionDeadline: waits for the driver instead of racing it", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		gomock.InOrder(
			ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateProvisioning, TransitionDeadline: time.Now().Add(time.Hour).Unix()}, true, nil),
			ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Endpoint: "vm-1.example.com"}, true, nil),
		)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		app.pollInterval = time.Millisecond
		endpoint, microvmID, err := app.acquireMicrovm(context.Background(), name, acquireTestCfg())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endpoint != "vm-1.example.com" || microvmID != "vm-1" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-1.example.com", "vm-1")
		}
	})

	t.Run("resuming with an elapsed TransitionDeadline: stale-takeover via driveResume", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		gomock.InOrder(
			ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateResuming, Version: "v1", TransitionDeadline: time.Now().Add(-time.Second).Unix()}, true, nil),
			ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Endpoint: "vm-1.example.com"}, true, nil),
		)
		ledger.EXPECT().ResumeBinding(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(errEnvRecordClaimLost)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		app.pollInterval = time.Millisecond
		endpoint, microvmID, err := app.acquireMicrovm(context.Background(), name, acquireTestCfg())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endpoint != "vm-1.example.com" || microvmID != "vm-1" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-1.example.com", "vm-1")
		}
	})

	t.Run("provisioning with an elapsed TransitionDeadline: stale-takeover via driveClaimForProvision", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		gomock.InOrder(
			ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateProvisioning, Version: "v1", TransitionDeadline: 0}, true, nil),
			ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Endpoint: "vm-1.example.com"}, true, nil),
		)
		ledger.EXPECT().ClaimForProvision(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(errEnvRecordClaimLost)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		app.pollInterval = time.Millisecond
		endpoint, microvmID, err := app.acquireMicrovm(context.Background(), name, acquireTestCfg())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endpoint != "vm-1.example.com" || microvmID != "vm-1" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-1.example.com", "vm-1")
		}
	})

	t.Run("wait-for-wake respects ctx cancellation", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateResuming, TransitionDeadline: time.Now().Add(time.Hour).Unix()}, true, nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		app.pollInterval = time.Hour

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, err := app.acquireMicrovm(ctx, name, acquireTestCfg()); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})

	t.Run("wait-for-wake gives up with errAcquireTimeout once acquireDeadline has already elapsed", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), name).Return(envRecord{State: envStateResuming, TransitionDeadline: time.Now().Add(time.Hour).Unix()}, true, nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		app.acquireDeadline = -time.Second
		if _, _, err := app.acquireMicrovm(context.Background(), name, acquireTestCfg()); !errors.Is(err, errAcquireTimeout) {
			t.Fatalf("err = %v, want errAcquireTimeout", err)
		}
	})
}

func TestApp_driveResume(t *testing.T) {
	t.Parallel()

	const name = "api"
	rec := envRecord{Version: "v1", MicrovmID: "vm-1"}

	t.Run("claim lost returns errRetryAcquire without calling ResumeMicrovm", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ResumeBinding(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(errEnvRecordClaimLost)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.driveResume(context.Background(), name, rec); !errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want errRetryAcquire", err)
		}
	})

	t.Run("a non-claim-lost ResumeBinding error is wrapped and returned, not errRetryAcquire", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ResumeBinding(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(errors.New("boom"))

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		_, _, err := app.driveResume(context.Background(), name, rec)
		if err == nil || errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want a wrapped non-retry error", err)
		}
	})

	t.Run("ResumeMicrovm failure marks the env lost (without terminating) and returns errRetryAcquire", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ResumeMicrovm(gomock.Any(), &lambdamicrovms.ResumeMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(nil, errors.New("boom"))

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ResumeBinding(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().MarkLost(gomock.Any(), name, "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.driveResume(context.Background(), name, rec); !errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want errRetryAcquire", err)
		}
	})

	t.Run("ResumeMicrovm failure still marks the env lost when the caller's own ctx is already canceled", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ResumeMicrovm(gomock.Any(), &lambdamicrovms.ResumeMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(nil, errors.New("boom"))

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ResumeBinding(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().MarkLost(gomock.Any(), name, "vm-1").DoAndReturn(func(ctx context.Context, _, _ string) error {
			if ctx.Err() != nil {
				t.Errorf("MarkLost's ctx.Err() = %v, want nil: markLostBestEffort must use a context.WithoutCancel of the caller's ctx", ctx.Err())
			}
			return nil
		})

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, err := app.driveResume(ctx, name, rec); !errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want errRetryAcquire", err)
		}
	})

	t.Run("waitForRunning failure terminates the microvm, tolerates a lost MarkLost claim, and returns errRetryAcquire", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ResumeMicrovm(gomock.Any(), &lambdamicrovms.ResumeMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.ResumeMicrovmOutput{}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateTerminated,
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ResumeBinding(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().MarkLost(gomock.Any(), name, "vm-1").Return(errEnvRecordClaimLost)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.driveResume(context.Background(), name, rec); !errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want errRetryAcquire", err)
		}
	})

	t.Run("SetState failure after reaching running is a real error, not errRetryAcquire", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ResumeMicrovm(gomock.Any(), &lambdamicrovms.ResumeMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.ResumeMicrovmOutput{}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-1.example.com"),
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ResumeBinding(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), name, envStateRunning, "vm-1", "vm-1.example.com").Return(errors.New("boom"))

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		_, _, err := app.driveResume(context.Background(), name, rec)
		if err == nil || errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want a wrapped non-retry error", err)
		}
	})

	t.Run("startProbing failure is a real error, not errRetryAcquire", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ResumeMicrovm(gomock.Any(), &lambdamicrovms.ResumeMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.ResumeMicrovmOutput{}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-1.example.com"),
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ResumeBinding(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), name, envStateRunning, "vm-1", "vm-1.example.com").Return(nil)

		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Start(gomock.Any(), name).Return(errors.New("boom"))

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		app.prober = prober
		_, _, err := app.driveResume(context.Background(), name, rec)
		if err == nil || errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want a wrapped non-retry error", err)
		}
	})

	t.Run("happy path resumes the microvm, sets it running, starts probing, and returns its endpoint", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ResumeMicrovm(gomock.Any(), &lambdamicrovms.ResumeMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.ResumeMicrovmOutput{}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-1.example.com"),
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ResumeBinding(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), name, envStateRunning, "vm-1", "vm-1.example.com").Return(nil)

		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Start(gomock.Any(), name).Return(nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		app.prober = prober
		endpoint, microvmID, err := app.driveResume(context.Background(), name, rec)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endpoint != "vm-1.example.com" || microvmID != "vm-1" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-1.example.com", "vm-1")
		}
	})
}

func TestApp_driveClaimForProvision(t *testing.T) {
	t.Parallel()

	const name = "api"
	rec := envRecord{Version: "v1", LaunchSpec: launchSpec{ImageArn: "arn:aws:lambda:us-east-1:123456789012:microvm-image/api", ExecutionRoleArn: aws.String("arn:aws:iam::123456789012:role/microvm-exec")}}

	t.Run("claim lost returns errRetryAcquire without calling RunMicrovm", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ClaimForProvision(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(errEnvRecordClaimLost)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.driveClaimForProvision(context.Background(), name, rec, acquireTestCfg()); !errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want errRetryAcquire", err)
		}
	})

	t.Run("a non-claim-lost ClaimForProvision error is wrapped and returned, not errRetryAcquire", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ClaimForProvision(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(errors.New("boom"))

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		_, _, err := app.driveClaimForProvision(context.Background(), name, rec, acquireTestCfg())
		if err == nil || errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want a wrapped non-retry error", err)
		}
	})

	t.Run("RunMicrovm failure marks the env lost with no microvm id and returns errRetryAcquire", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(nil, errors.New("boom"))

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ClaimForProvision(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().MarkLost(gomock.Any(), name, "").Return(nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.driveClaimForProvision(context.Background(), name, rec, acquireTestCfg()); !errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want errRetryAcquire", err)
		}
	})

	t.Run("RunMicrovm failure after a stale-takeover marks the env lost with the previous claimant's leftover microvm id, not empty", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(nil, errors.New("boom"))

		// ClaimForProvision never writes MicrovmID, so a stale-takeover of a
		// previous claimant's own SetState(provisioning, "vm-stale", "")
		// leaves it in the ledger untouched by the claim itself.
		staleRec := rec
		staleRec.MicrovmID = "vm-stale"

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ClaimForProvision(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().MarkLost(gomock.Any(), name, "vm-stale").Return(nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.driveClaimForProvision(context.Background(), name, staleRec, acquireTestCfg()); !errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want errRetryAcquire", err)
		}
	})

	t.Run("SetState(provisioning) failure terminates the just-created microvm and returns a real error, not errRetryAcquire", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{MicrovmId: aws.String("vm-new")}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-new")}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ClaimForProvision(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), name, envStateProvisioning, "vm-new", "").Return(errors.New("boom"))

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		_, _, err := app.driveClaimForProvision(context.Background(), name, rec, acquireTestCfg())
		if err == nil || errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want a wrapped non-retry error", err)
		}
	})

	t.Run("waitForRunning failure terminates the microvm, marks it lost, and returns errRetryAcquire", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{MicrovmId: aws.String("vm-new")}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-new")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateTerminated,
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-new")}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ClaimForProvision(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), name, envStateProvisioning, "vm-new", "").Return(nil)
		ledger.EXPECT().MarkLost(gomock.Any(), name, "vm-new").Return(nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.driveClaimForProvision(context.Background(), name, rec, acquireTestCfg()); !errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want errRetryAcquire", err)
		}
	})

	t.Run("SetState(running) failure after reaching running is a real error, not errRetryAcquire", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{MicrovmId: aws.String("vm-new")}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-new")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-new.example.com"),
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ClaimForProvision(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), name, envStateProvisioning, "vm-new", "").Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), name, envStateRunning, "vm-new", "vm-new.example.com").Return(errors.New("boom"))

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		_, _, err := app.driveClaimForProvision(context.Background(), name, rec, acquireTestCfg())
		if err == nil || errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want a wrapped non-retry error", err)
		}
	})

	t.Run("startProbing failure is a real error, not errRetryAcquire", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{MicrovmId: aws.String("vm-new")}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-new")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-new.example.com"),
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ClaimForProvision(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), name, envStateProvisioning, "vm-new", "").Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), name, envStateRunning, "vm-new", "vm-new.example.com").Return(nil)

		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Start(gomock.Any(), name).Return(errors.New("boom"))

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		app.prober = prober
		_, _, err := app.driveClaimForProvision(context.Background(), name, rec, acquireTestCfg())
		if err == nil || errors.Is(err, errRetryAcquire) {
			t.Fatalf("err = %v, want a wrapped non-retry error", err)
		}
	})

	t.Run("happy path launches rec.LaunchSpec (not cfg) via RunMicrovm, sets it running, starts probing, and returns its endpoint", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().RunMicrovm(gomock.Any(), &lambdamicrovms.RunMicrovmInput{
			ImageIdentifier:  aws.String(rec.LaunchSpec.ImageArn),
			ExecutionRoleArn: rec.LaunchSpec.ExecutionRoleArn,
			IdlePolicy:       defaultTestIdlePolicy(),
		}).Return(&lambdamicrovms.RunMicrovmOutput{MicrovmId: aws.String("vm-new")}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-new")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-new.example.com"),
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().ClaimForProvision(gomock.Any(), name, "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), name, envStateProvisioning, "vm-new", "").Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), name, envStateRunning, "vm-new", "vm-new.example.com").Return(nil)

		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Start(gomock.Any(), name).Return(nil)

		cfg := acquireTestCfg()
		cfg.ExecutionRoleArn = aws.String("arn:aws:iam::123456789012:role/wrong-role")

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		app.prober = prober
		endpoint, microvmID, err := app.driveClaimForProvision(context.Background(), name, rec, cfg)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endpoint != "vm-new.example.com" || microvmID != "vm-new" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-new.example.com", "vm-new")
		}
	})
}

func TestApp_startProbing(t *testing.T) {
	t.Parallel()

	const name = "api"

	t.Run("starts probing successfully", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Start(gomock.Any(), name).Return(nil)

		app := &App{prober: prober}
		if err := app.startProbing(context.Background(), name); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("wraps a probe start failure", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Start(gomock.Any(), name).Return(errors.New("boom"))

		app := &App{prober: prober}
		if err := app.startProbing(context.Background(), name); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

// defaultTestIdlePolicy is the *types.IdlePolicy buildIdlePolicy produces
// for a LifecycleConfig relying on newTestApp's/acquireTestCfg's defaults
// (IdleTimeout 2m): MaxIdleDurationSeconds = 120 + 60 = 180,
// SuspendedDurationSeconds = 60.
func defaultTestIdlePolicy() *types.IdlePolicy {
	return &types.IdlePolicy{
		AutoResumeEnabled:        aws.Bool(false),
		MaxIdleDurationSeconds:   aws.Int32(180),
		SuspendedDurationSeconds: aws.Int32(60),
	}
}

func TestApp_ServeHTTP(t *testing.T) {
	t.Run("returns 404 when host resolution fails", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})

		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "api.other.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusNotFound {
			t.Errorf("status = %d, want %d", w.Code, http.StatusNotFound)
		}
		assertGenericNotFoundResponse(t, w)
	})

	t.Run("returns 404 when the environment's image is not found", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{}, nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})

		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusNotFound {
			t.Errorf("status = %d, want %d", w.Code, http.StatusNotFound)
		}
		assertGenericNotFoundResponse(t, w)
	})

	t.Run("returns 502 when lifecycle config resolution fails for a reason other than not-found", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(nil, errors.New("boom"))

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})

		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusBadGateway {
			t.Errorf("status = %d, want %d", w.Code, http.StatusBadGateway)
		}
	})

	t.Run("returns 404 when the environment is not bound", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "api").Return(envRecord{}, false, nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})
		app.ledger = ledger

		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusNotFound {
			t.Errorf("status = %d, want %d", w.Code, http.StatusNotFound)
		}
		assertGenericNotFoundResponse(t, w)
	})

	t.Run("returns 410 when the environment's microvm is gone", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "api").Return(envRecord{State: envStateLost, OnVMLoss: OnVMLossGone}, true, nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})
		app.ledger = ledger

		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusGone {
			t.Errorf("status = %d, want %d", w.Code, http.StatusGone)
		}
	})

	t.Run("returns 503 when acquiring the microvm times out", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "api").Return(envRecord{State: envStateResuming, TransitionDeadline: time.Now().Add(time.Hour).Unix()}, true, nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})
		app.ledger = ledger
		app.acquireDeadline = -time.Second

		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("status = %d, want %d", w.Code, http.StatusServiceUnavailable)
		}
	})

	t.Run("returns 502 for any other acquireMicrovm error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "api").Return(envRecord{}, false, errors.New("boom"))

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})
		app.ledger = ledger

		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusBadGateway {
			t.Errorf("status = %d, want %d", w.Code, http.StatusBadGateway)
		}
	})

	t.Run("happy path: proxies to the bound running microvm and records last access", func(t *testing.T) {
		t.Parallel()

		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if got := r.Header.Get("X-aws-proxy-auth"); got != "test-token" {
				t.Errorf("X-aws-proxy-auth = %q, want %q", got, "test-token")
			}
			w.Header().Set("X-Backend", "ok")
			w.WriteHeader(http.StatusTeapot)
			_, _ = w.Write([]byte("backend-response"))
		}))
		defer backend.Close()
		endpoint := backend.Listener.Addr().String()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), &lambdamicrovms.CreateMicrovmAuthTokenInput{
			MicrovmIdentifier:   aws.String("vm-1"),
			AllowedPorts:        []types.PortSpecification{&types.PortSpecificationMemberAllPorts{}},
			ExpirationInMinutes: aws.Int32(15),
		}).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "test-token"},
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "api").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Endpoint: endpoint}, true, nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})
		app.ledger = ledger
		app.transport = backend.Client().Transport

		r := httptest.NewRequest(http.MethodGet, "/hello", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusTeapot {
			t.Errorf("status = %d, want %d", w.Code, http.StatusTeapot)
		}
		if w.Body.String() != "backend-response" {
			t.Errorf("body = %q, want %q", w.Body.String(), "backend-response")
		}
		if got := w.Header().Get("X-Backend"); got != "ok" {
			t.Errorf("X-Backend header = %q, want %q", got, "ok")
		}
	})

	t.Run("returns 502 when creating the auth token fails", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(nil, errors.New("boom"))
		// No TerminateMicrovm expectation: envStateRunning is a persistent
		// shared binding state, not a per-request exclusive claim, so a
		// createAuthToken failure must not tear the microvm down.

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "api").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Endpoint: "vm-1.example.com"}, true, nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})
		app.ledger = ledger

		r := httptest.NewRequest(http.MethodGet, "/hello", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusBadGateway {
			t.Errorf("status = %d, want %d", w.Code, http.StatusBadGateway)
		}
	})

	t.Run("returns 502 when the microvm endpoint is invalid", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "test-token"},
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "api").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Endpoint: "http://\x7f"}, true, nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})
		app.ledger = ledger

		r := httptest.NewRequest(http.MethodGet, "/hello", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusBadGateway {
			t.Errorf("status = %d, want %d", w.Code, http.StatusBadGateway)
		}
	})

	t.Run("bare domain suffix host: a valid token on /internal/probe dispatches to the probe handler", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateTerminated,
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "api").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1"}, true, nil)
		ledger.EXPECT().MarkLost(gomock.Any(), "api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "api").Return(nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com", ResourceTagPrefix: "lamvmgr:"})
		app.prober = prober
		app.ledger = ledger

		r := httptest.NewRequest(http.MethodPost, internalProbePath, strings.NewReader(`{"name":"api"}`))
		r.Host = "example.com"
		r.Header.Set(headerInternalToken, app.internalToken)
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusOK {
			t.Errorf("status = %d, want %d", w.Code, http.StatusOK)
		}
	})

	t.Run("bare domain suffix host: a valid token on /internal/probe with GET is a 404 without touching any microvm", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})

		r := httptest.NewRequest(http.MethodGet, internalProbePath, strings.NewReader(`{"name":"api"}`))
		r.Host = "example.com"
		r.Header.Set(headerInternalToken, app.internalToken)
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusNotFound {
			t.Errorf("status = %d, want %d", w.Code, http.StatusNotFound)
		}
		assertGenericNotFoundResponse(t, w)
	})

	t.Run("bare domain suffix host: a missing token on /internal/probe is a 404 without touching any microvm", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})

		r := httptest.NewRequest(http.MethodPost, internalProbePath, strings.NewReader(`{"name":"api"}`))
		r.Host = "example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusNotFound {
			t.Errorf("status = %d, want %d", w.Code, http.StatusNotFound)
		}
		assertGenericNotFoundResponse(t, w)
	})

	t.Run("bare domain suffix host: a wrong token on /internal/probe is a 404 without touching any microvm", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})

		r := httptest.NewRequest(http.MethodPost, internalProbePath, strings.NewReader(`{"name":"api"}`))
		r.Host = "example.com"
		r.Header.Set(headerInternalToken, "wrong-token")
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusNotFound {
			t.Errorf("status = %d, want %d", w.Code, http.StatusNotFound)
		}
		assertGenericNotFoundResponse(t, w)
	})

	t.Run("bare domain suffix host: any other path is a 404 without touching any microvm", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})

		r := httptest.NewRequest(http.MethodPost, "/other", nil)
		r.Host = "example.com"
		r.Header.Set(headerInternalToken, app.internalToken)
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusNotFound {
			t.Errorf("status = %d, want %d", w.Code, http.StatusNotFound)
		}
		assertGenericNotFoundResponse(t, w)
	})

	t.Run("image host at path /internal/probe is proxied normally, not treated as the internal api", func(t *testing.T) {
		t.Parallel()

		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if got := r.Header.Get("X-aws-proxy-auth"); got != "test-token" {
				t.Errorf("X-aws-proxy-auth = %q, want %q", got, "test-token")
			}
			w.Header().Set("X-Backend", "ok")
			w.WriteHeader(http.StatusTeapot)
			_, _ = w.Write([]byte("backend-response"))
		}))
		defer backend.Close()
		endpoint := backend.Listener.Addr().String()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "test-token"},
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "api").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Endpoint: endpoint}, true, nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})
		app.ledger = ledger
		app.transport = backend.Client().Transport

		r := httptest.NewRequest(http.MethodGet, internalProbePath, nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusTeapot {
			t.Errorf("status = %d, want %d", w.Code, http.StatusTeapot)
		}
		if w.Body.String() != "backend-response" {
			t.Errorf("body = %q, want %q", w.Body.String(), "backend-response")
		}
		if got := w.Header().Get("X-Backend"); got != "ok" {
			t.Errorf("X-Backend header = %q, want %q", got, "ok")
		}
	})
}

func TestApp_handleProbeTick(t *testing.T) {
	t.Parallel()

	t.Run("dispatches a well-formed probe tick to runProbeTick and writes 200", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateTerminated,
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "api").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1"}, true, nil)
		ledger.EXPECT().MarkLost(gomock.Any(), "api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "api").Return(nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com", ResourceTagPrefix: "lamvmgr:"})
		app.prober = prober
		app.ledger = ledger

		r := httptest.NewRequest(http.MethodPost, internalProbePath, strings.NewReader(`{"name":"api"}`))
		w := httptest.NewRecorder()
		app.handleProbeTick(w, r)

		if w.Code != http.StatusOK {
			t.Errorf("status = %d, want %d", w.Code, http.StatusOK)
		}
	})

	t.Run("ignores an unrecognized invocation (no name) and writes 400", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		app := newTestApp(t, client, AppOptions{})

		r := httptest.NewRequest(http.MethodPost, internalProbePath, strings.NewReader(`{"source":"aws.scheduler"}`))
		w := httptest.NewRecorder()
		app.handleProbeTick(w, r)

		if w.Code != http.StatusBadRequest {
			t.Errorf("status = %d, want %d", w.Code, http.StatusBadRequest)
		}
	})

	t.Run("malformed JSON body writes 400", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		app := newTestApp(t, client, AppOptions{})

		r := httptest.NewRequest(http.MethodPost, internalProbePath, strings.NewReader(`not json`))
		w := httptest.NewRecorder()
		app.handleProbeTick(w, r)

		if w.Code != http.StatusBadRequest {
			t.Errorf("status = %d, want %d", w.Code, http.StatusBadRequest)
		}
	})

	t.Run("empty name writes 400", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		app := newTestApp(t, client, AppOptions{})

		r := httptest.NewRequest(http.MethodPost, internalProbePath, strings.NewReader(`{"name":""}`))
		w := httptest.NewRecorder()
		app.handleProbeTick(w, r)

		if w.Code != http.StatusBadRequest {
			t.Errorf("status = %d, want %d", w.Code, http.StatusBadRequest)
		}
	})
}

func TestImageConfigCache_Get(t *testing.T) {
	t.Parallel()

	t.Run("returns the cached value without refetching within ttl", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:api")},
			},
		}, nil).Times(1)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:idle-timeout": "30m"},
		}, nil).Times(1)

		base := &LifecycleConfig{AuthTokenTTL: durationPtr(15 * time.Minute)}
		cache := newImageConfigCache(client, base, "lamvmgr:", time.Hour, time.Hour)

		cfg1, arn1, err := cache.Get(context.Background(), "api")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if arn1 != "arn:api" {
			t.Errorf("imageArn = %q, want %q", arn1, "arn:api")
		}
		if cfg1.IdleTimeout == nil || *cfg1.IdleTimeout != 30*time.Minute {
			t.Errorf("IdleTimeout = %v, want 30m", cfg1.IdleTimeout)
		}
		if cfg1.AuthTokenTTL != base.AuthTokenTTL {
			t.Error("AuthTokenTTL should fall back to base")
		}

		cfg2, arn2, err := cache.Get(context.Background(), "api")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg2 != cfg1 || arn2 != arn1 {
			t.Error("expected cached values to be reused")
		}
	})

	t.Run("refetches once ttl has expired", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:api")},
			},
		}, nil).Times(2)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{},
		}, nil).Times(2)

		base := &LifecycleConfig{AuthTokenTTL: durationPtr(15 * time.Minute)}
		cache := newImageConfigCache(client, base, "lamvmgr:", 0, 0)

		if _, _, err := cache.Get(context.Background(), "api"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if _, _, err := cache.Get(context.Background(), "api"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("returns ErrImageNotFound when the image doesn't exist", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{}, nil)

		cache := newImageConfigCache(client, &LifecycleConfig{}, "lamvmgr:", time.Hour, time.Hour)
		_, _, err := cache.Get(context.Background(), "missing")
		if !errors.Is(err, ErrImageNotFound) {
			t.Fatalf("error = %v, want ErrImageNotFound", err)
		}
	})

	t.Run("ErrImageNotFound is also cached within notFoundTTL and not refetched", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{}, nil).Times(1)

		cache := newImageConfigCache(client, &LifecycleConfig{}, "lamvmgr:", time.Hour, time.Hour)
		_, _, err1 := cache.Get(context.Background(), "missing")
		if !errors.Is(err1, ErrImageNotFound) {
			t.Fatalf("error = %v, want ErrImageNotFound", err1)
		}
		_, _, err2 := cache.Get(context.Background(), "missing")
		if !errors.Is(err2, ErrImageNotFound) {
			t.Fatalf("error = %v, want ErrImageNotFound", err2)
		}
	})

	t.Run("a transient resolution error is not cached and is retried on the next Get", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		transientErr := errors.New("throttling exception")
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(nil, transientErr).Times(1)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:api")},
			},
		}, nil).Times(1)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{},
		}, nil).Times(1)

		cache := newImageConfigCache(client, &LifecycleConfig{}, "lamvmgr:", time.Hour, time.Hour)
		_, _, err1 := cache.Get(context.Background(), "api")
		if !errors.Is(err1, transientErr) {
			t.Fatalf("error = %v, want wrapped %v", err1, transientErr)
		}
		cfg2, arn2, err2 := cache.Get(context.Background(), "api")
		if err2 != nil {
			t.Fatalf("unexpected error: %v", err2)
		}
		if arn2 != "arn:api" {
			t.Errorf("imageArn = %q, want %q", arn2, "arn:api")
		}
		if cfg2 == nil {
			t.Error("expected a resolved config")
		}
	})

	t.Run("evicts an arbitrary entry once maxEntries is reached", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{}, nil).AnyTimes()

		cache := newImageConfigCache(client, &LifecycleConfig{}, "lamvmgr:", time.Hour, time.Hour)
		cache.maxEntries = 2

		for _, name := range []string{"one", "two", "three"} {
			if _, _, err := cache.Get(context.Background(), name); !errors.Is(err, ErrImageNotFound) {
				t.Fatalf("error = %v, want ErrImageNotFound", err)
			}
		}

		cache.mu.Lock()
		got := len(cache.entries)
		cache.mu.Unlock()
		if got > 2 {
			t.Errorf("len(entries) = %d, want <= 2", got)
		}
	})

	t.Run("clamps negative idle_timeout and suspend_max tag overrides to 0", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:api")},
			},
		}, nil).Times(1)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{
				"lamvmgr:idle-timeout": "-5m",
				"lamvmgr:suspend-max":  "-5m",
			},
		}, nil).Times(1)

		base := &LifecycleConfig{
			IdleTimeout:  durationPtr(2 * time.Minute),
			SuspendMax:   durationPtr(0),
			AuthTokenTTL: durationPtr(15 * time.Minute),
		}
		cache := newImageConfigCache(client, base, "lamvmgr:", time.Hour, time.Hour)

		cfg, _, err := cache.Get(context.Background(), "api")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.IdleTimeout == nil || *cfg.IdleTimeout != 0 {
			t.Errorf("IdleTimeout = %v, want 0", cfg.IdleTimeout)
		}
		if cfg.SuspendMax == nil || *cfg.SuspendMax != 0 {
			t.Errorf("SuspendMax = %v, want 0", cfg.SuspendMax)
		}
	})

	t.Run("clamps a negative base default (not from an AWS tag) to 0 too", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:api")},
			},
		}, nil).Times(1)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{},
		}, nil).Times(1)

		base := &LifecycleConfig{
			IdleTimeout:  durationPtr(-2 * time.Minute),
			AuthTokenTTL: durationPtr(15 * time.Minute),
		}
		cache := newImageConfigCache(client, base, "lamvmgr:", time.Hour, time.Hour)

		cfg, _, err := cache.Get(context.Background(), "api")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.IdleTimeout == nil || *cfg.IdleTimeout != 0 {
			t.Errorf("IdleTimeout = %v, want 0", cfg.IdleTimeout)
		}
		if *base.IdleTimeout != -2*time.Minute {
			t.Errorf("base.IdleTimeout was mutated: %v, want unchanged -2m", *base.IdleTimeout)
		}
	})
}

// TestImageConfigCache_Get_NotFoundTTL covers notFoundTTL as a TTL
// independent of ttl: an ErrImageNotFound result ages out on its own
// schedule, while a resolved result keeps aging out on ttl regardless of
// how notFoundTTL compares to it.
func TestImageConfigCache_Get_NotFoundTTL(t *testing.T) {
	t.Parallel()

	t.Run("NotFound is not re-resolved within notFoundTTL", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{}, nil).Times(1)

		now := time.Unix(0, 0)
		cache := newImageConfigCache(client, &LifecycleConfig{}, "lamvmgr:", time.Hour, 10*time.Second)
		cache.now = func() time.Time { return now }

		if _, _, err := cache.Get(context.Background(), "missing"); !errors.Is(err, ErrImageNotFound) {
			t.Fatalf("error = %v, want ErrImageNotFound", err)
		}

		now = now.Add(5 * time.Second)
		if _, _, err := cache.Get(context.Background(), "missing"); !errors.Is(err, ErrImageNotFound) {
			t.Fatalf("error = %v, want ErrImageNotFound", err)
		}
	})

	t.Run("NotFound is re-resolved once notFoundTTL has elapsed, picking up the image once it exists", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{}, nil).Times(1)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:api")},
			},
		}, nil).Times(1)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{},
		}, nil).Times(1)

		now := time.Unix(0, 0)
		cache := newImageConfigCache(client, &LifecycleConfig{}, "lamvmgr:", time.Hour, 10*time.Second)
		cache.now = func() time.Time { return now }

		if _, _, err := cache.Get(context.Background(), "api"); !errors.Is(err, ErrImageNotFound) {
			t.Fatalf("error = %v, want ErrImageNotFound", err)
		}

		now = now.Add(11 * time.Second)
		cfg, imageArn, err := cache.Get(context.Background(), "api")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if imageArn != "arn:api" {
			t.Errorf("imageArn = %q, want %q", imageArn, "arn:api")
		}
		if cfg == nil {
			t.Error("expected a resolved config")
		}
	})

	t.Run("a resolved config is not re-resolved past notFoundTTL, only past ttl", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:api")},
			},
		}, nil).Times(1)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{},
		}, nil).Times(1)

		now := time.Unix(0, 0)
		cache := newImageConfigCache(client, &LifecycleConfig{}, "lamvmgr:", 10*time.Second, 2*time.Second)
		cache.now = func() time.Time { return now }

		cfg1, arn1, err := cache.Get(context.Background(), "api")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		now = now.Add(3 * time.Second)
		cfg2, arn2, err := cache.Get(context.Background(), "api")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg2 != cfg1 || arn2 != arn1 {
			t.Error("expected the resolved config to still be cached past notFoundTTL")
		}
	})
}

func TestBuildIdlePolicy(t *testing.T) {
	t.Parallel()

	t.Run("always returns a non-nil policy with AutoResumeEnabled false", func(t *testing.T) {
		t.Parallel()
		policy := buildIdlePolicy(context.Background(), &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(0)})
		if policy == nil {
			t.Fatal("policy should not be nil")
		}
		if aws.ToBool(policy.AutoResumeEnabled) {
			t.Error("AutoResumeEnabled should be false")
		}
	})

	t.Run("MaxIdleDurationSeconds is IdleTimeout plus the 60s safety margin", func(t *testing.T) {
		t.Parallel()
		policy := buildIdlePolicy(context.Background(), &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(0)})
		if got := aws.ToInt32(policy.MaxIdleDurationSeconds); got != 180 {
			t.Errorf("MaxIdleDurationSeconds = %d, want 180 (120s + 60s)", got)
		}
	})

	t.Run("IdleTimeout zero still gets the 60s safety margin", func(t *testing.T) {
		t.Parallel()
		policy := buildIdlePolicy(context.Background(), &LifecycleConfig{IdleTimeout: durationPtr(0), SuspendMax: durationPtr(0)})
		if got := aws.ToInt32(policy.MaxIdleDurationSeconds); got != 60 {
			t.Errorf("MaxIdleDurationSeconds = %d, want 60", got)
		}
	})

	t.Run("SuspendedDurationSeconds is fixed at 60 regardless of IdleTimeout when SuspendMax is 0", func(t *testing.T) {
		t.Parallel()
		policy := buildIdlePolicy(context.Background(), &LifecycleConfig{IdleTimeout: durationPtr(45 * time.Minute), SuspendMax: durationPtr(0)})
		if got := aws.ToInt32(policy.SuspendedDurationSeconds); got != 60 {
			t.Errorf("SuspendedDurationSeconds = %d, want 60", got)
		}
	})

	t.Run("SuspendedDurationSeconds is SuspendMax when it exceeds the 60s floor", func(t *testing.T) {
		t.Parallel()
		policy := buildIdlePolicy(context.Background(), &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(30 * time.Minute)})
		if got := aws.ToInt32(policy.SuspendedDurationSeconds); got != 1800 {
			t.Errorf("SuspendedDurationSeconds = %d, want 1800 (30m)", got)
		}
	})

	t.Run("SuspendedDurationSeconds is floored at 60s when SuspendMax is smaller", func(t *testing.T) {
		t.Parallel()
		policy := buildIdlePolicy(context.Background(), &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(10 * time.Second)})
		if got := aws.ToInt32(policy.SuspendedDurationSeconds); got != 60 {
			t.Errorf("SuspendedDurationSeconds = %d, want 60 (floored)", got)
		}
	})

	t.Run("sub-second IdleTimeout is rounded, not truncated", func(t *testing.T) {
		t.Parallel()
		policy := buildIdlePolicy(context.Background(), &LifecycleConfig{IdleTimeout: durationPtr(900 * time.Millisecond), SuspendMax: durationPtr(0)})
		if got := aws.ToInt32(policy.MaxIdleDurationSeconds); got != 61 {
			t.Errorf("MaxIdleDurationSeconds = %d, want 61 (0.9s + 60s = 60.9s rounded)", got)
		}
	})
}

func TestApp_createAuthToken(t *testing.T) {
	t.Parallel()

	newAppForTest := func(t *testing.T, client LambdaMicrovmClient) *App {
		t.Helper()
		return newTestApp(t, client, AppOptions{Listen: ":0"})
	}

	t.Run("in-range value is converted to minutes and sent to the API", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), &lambdamicrovms.CreateMicrovmAuthTokenInput{
			MicrovmIdentifier:   aws.String("vm-1"),
			AllowedPorts:        []types.PortSpecification{&types.PortSpecificationMemberAllPorts{}},
			ExpirationInMinutes: aws.Int32(1),
		}).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "tok"},
		}, nil)

		app := newAppForTest(t, client)
		token, err := app.createAuthToken(context.Background(), "vm-1", &LifecycleConfig{AuthTokenTTL: durationPtr(minAuthTokenTTL)})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if token != "tok" {
			t.Errorf("token = %q, want %q", token, "tok")
		}
	})

	t.Run("exactly 60 minutes is allowed", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "tok"},
		}, nil)

		app := newAppForTest(t, client)
		if _, err := app.createAuthToken(context.Background(), "vm-1", &LifecycleConfig{AuthTokenTTL: durationPtr(60 * time.Minute)}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("less than 1 minute is an error (no API call)", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)

		app := newAppForTest(t, client)
		if _, err := app.createAuthToken(context.Background(), "vm-1", &LifecycleConfig{AuthTokenTTL: durationPtr(30 * time.Second)}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("more than 60 minutes is not checked locally, AWS's rejection is wrapped", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		awsErr := errors.New("ExpirationInMinutes must be between 1 and 60")
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), &lambdamicrovms.CreateMicrovmAuthTokenInput{
			MicrovmIdentifier:   aws.String("vm-1"),
			AllowedPorts:        []types.PortSpecification{&types.PortSpecificationMemberAllPorts{}},
			ExpirationInMinutes: aws.Int32(61),
		}).Return(nil, awsErr)

		app := newAppForTest(t, client)
		_, err := app.createAuthToken(context.Background(), "vm-1", &LifecycleConfig{AuthTokenTTL: durationPtr(61 * time.Minute)})
		if !errors.Is(err, awsErr) {
			t.Fatalf("expected wrapped AWS error, got %v", err)
		}
	})

	t.Run("response missing the header key is an error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{},
		}, nil)

		app := newAppForTest(t, client)
		if _, err := app.createAuthToken(context.Background(), "vm-1", &LifecycleConfig{AuthTokenTTL: durationPtr(minAuthTokenTTL)}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestNewApp_errorsWithoutAuthTokenTTL(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	client := NewMockLambdaMicrovmClient(ctrl)
	if _, err := NewApp(AppOptions{Listen: ":0"}, client, nil, nil); err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestNewApp_errorsWithoutIdleTimeout(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	client := NewMockLambdaMicrovmClient(ctrl)
	_, err := NewApp(AppOptions{
		Listen:          ":0",
		LifecycleConfig: LifecycleConfig{AuthTokenTTL: durationPtr(15 * time.Minute)},
		ProbeInterval:   time.Minute,
	}, client, nil, nil)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

// TestNewApp_acceptsZeroIdleTimeout documents that NewApp treats IdleTimeout
// 0 (terminate on the first Healthy observation, the oneshot-equivalent
// configuration — see LifecycleConfig.IdleTimeout's own doc comment) as a
// valid, non-nil value: only nilness is rejected.
func TestNewApp_acceptsZeroIdleTimeout(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	client := NewMockLambdaMicrovmClient(ctrl)
	if _, err := NewApp(AppOptions{
		Listen: ":0",
		LifecycleConfig: LifecycleConfig{
			AuthTokenTTL: durationPtr(15 * time.Minute),
			IdleTimeout:  durationPtr(0),
			SuspendMax:   durationPtr(0),
		},
		ProbeInterval: time.Minute,
	}, client, nil, NewMockenvLedger(ctrl)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNewApp_errorsWithoutSuspendMax(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	client := NewMockLambdaMicrovmClient(ctrl)
	_, err := NewApp(AppOptions{
		Listen: ":0",
		LifecycleConfig: LifecycleConfig{
			AuthTokenTTL: durationPtr(15 * time.Minute),
			IdleTimeout:  durationPtr(2 * time.Minute),
		},
		ProbeInterval: time.Minute,
	}, client, nil, NewMockenvLedger(ctrl))
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestNewApp_errorsWithInvalidProbeInterval(t *testing.T) {
	t.Parallel()

	// A sub-minute or non-whole-minute ProbeInterval (e.g. 90*time.Second) is
	// not tested here as an error case: NewApp accepts any positive value —
	// see normalizeEventBridgeProbeInterval, which Run applies lazily only
	// when actually constructing eventBridgeProbeScheduler on Lambda runtime.
	cases := []struct {
		name     string
		interval time.Duration
	}{
		{"zero", 0},
		{"negative", -time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			client := NewMockLambdaMicrovmClient(ctrl)
			_, err := NewApp(AppOptions{
				Listen: ":0",
				LifecycleConfig: LifecycleConfig{
					AuthTokenTTL: durationPtr(15 * time.Minute),
					IdleTimeout:  durationPtr(2 * time.Minute),
				},
				ProbeInterval: tc.interval,
			}, client, nil, nil)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

// TestNewApp_acceptsSubMinuteProbeInterval documents that NewApp itself
// imposes no whole-minute (or 15s-floor) constraint on ProbeInterval — that
// constraint is eventBridgeProbeScheduler's alone, applied lazily by Run via
// normalizeEventBridgeProbeInterval only when actually running on Lambda.
func TestNewApp_acceptsSubMinuteProbeInterval(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	client := NewMockLambdaMicrovmClient(ctrl)
	if _, err := NewApp(AppOptions{
		Listen: ":0",
		LifecycleConfig: LifecycleConfig{
			AuthTokenTTL: durationPtr(15 * time.Minute),
			IdleTimeout:  durationPtr(2 * time.Minute),
			SuspendMax:   durationPtr(0),
		},
		ProbeInterval: time.Second,
	}, client, nil, NewMockenvLedger(ctrl)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNewApp_errorsWithoutLedger(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	client := NewMockLambdaMicrovmClient(ctrl)
	_, err := NewApp(AppOptions{
		Listen: ":0",
		LifecycleConfig: LifecycleConfig{
			AuthTokenTTL: durationPtr(15 * time.Minute),
			IdleTimeout:  durationPtr(2 * time.Minute),
		},
		ProbeInterval: time.Minute,
	}, client, nil, nil)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

// TestNewApp_wiresConfigCacheTTLsIntoImageConfigCache guards against
// ConfigCacheTTL and NotFoundCacheTTL, two adjacent same-typed
// time.Duration arguments in the newImageConfigCache call inside NewApp,
// being swapped: such a swap would still compile and would not be caught by
// any test that doesn't check app.configs' fields directly.
func TestNewApp_wiresConfigCacheTTLsIntoImageConfigCache(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	client := NewMockLambdaMicrovmClient(ctrl)
	app := newTestApp(t, client, AppOptions{
		ConfigCacheTTL:   7 * time.Minute,
		NotFoundCacheTTL: 13 * time.Second,
	})

	if app.configs.ttl != 7*time.Minute {
		t.Errorf("configs.ttl = %v, want %v", app.configs.ttl, 7*time.Minute)
	}
	if app.configs.notFoundTTL != 13*time.Second {
		t.Errorf("configs.notFoundTTL = %v, want %v", app.configs.notFoundTTL, 13*time.Second)
	}
}
