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
// AuthTokenTTL/IdleTimeout/ProbeInterval/DrainHeadroom/SuspendMax with the
// same values kong's CLI defaults would (15m/2m/1m/10m/0) whenever opts
// leaves them unset. NewApp requires all but ProbeInterval to be non-nil
// (see its own doc comment and the TestNewApp_errorsWithout* tests), but
// kong's default: tags only apply via CLI parsing, not to an AppOptions
// built directly like this. Tests that care about specific values still set
// them explicitly in opts.
//
// opts.Trigger similarly defaults to TriggerHTTP here rather than kong's
// TriggerNone: most tests in this file exercise the proxy pipeline and
// would otherwise all need to opt in individually. Tests exercising the
// Trigger gate itself set opts.Trigger explicitly to override this.
//
// schedulerClient is always nil: no test in this file configures Probe in a
// way that reaches it. ledger is a fresh, permissive MockvmLedger (AnyTimes()
// on every method, reporting no vms at all — zero in-flight, no idle or
// suspended candidates — and accepting every Register/SetState/Delete/
// ClaimForTermination/TransitionState call, with Get returning a plausible
// vmStateActive record so finishProbeLessRequest's claimAndTerminate and
// idle-transition paths both have something to claim): NewApp requires a non-nil
// ledger (see its own doc comment), and no test in this file cares about
// ledger-tracking behavior by default, so every test gets an effectively
// unlimited MaxConcurrency, no MicroVM Selection Tier 1 candidates, and a
// no-op ledger unless it overwrites app.ledger itself. app.prober is likewise a fresh, permissive
// MockprobeScheduler (AnyTimes() on Start/Stop): a positive IdleTimeout —
// the default here — makes startProbingIfConfigured call it regardless of
// whether cfg.Probe is set (see its own doc comment), so every test needs
// one unless it overwrites app.prober itself.
func newTestApp(t *testing.T, client LambdaMicrovmClient, opts AppOptions) *App {
	t.Helper()
	if opts.AuthTokenTTL == nil {
		opts.AuthTokenTTL = durationPtr(15 * time.Minute)
	}
	if opts.IdleTimeout == nil {
		opts.IdleTimeout = durationPtr(2 * time.Minute)
	}
	if opts.DrainHeadroom == nil {
		opts.DrainHeadroom = durationPtr(10 * time.Minute)
	}
	if opts.SuspendMax == nil {
		opts.SuspendMax = durationPtr(0)
	}
	if opts.ProbeInterval == 0 {
		opts.ProbeInterval = time.Minute
	}
	if opts.Trigger == nil {
		trigger := TriggerHTTP
		opts.Trigger = &trigger
	}
	if opts.MaxConcurrency == 0 {
		opts.MaxConcurrency = 10000
	}
	ledger := NewMockvmLedger(gomock.NewController(t))
	ledger.EXPECT().List(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	ledger.EXPECT().Register(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	ledger.EXPECT().SetState(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	ledger.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).Return(vmRecord{State: vmStateActive, Version: "test-version"}, true, nil).AnyTimes()
	ledger.EXPECT().ClaimForTermination(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	ledger.EXPECT().TransitionState(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	ledger.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	app, err := NewApp(opts, client, nil, ledger)
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	prober := NewMockprobeScheduler(gomock.NewController(t))
	prober.EXPECT().Start(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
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

func TestApp_acquireMicrovm(t *testing.T) {
	t.Parallel()

	const imageArn = "arn:aws:lambda:us-east-1:123456789012:microvm-image/api"
	maxConcurrency := int32(1)

	t.Run("returns errMaxConcurrencyExceeded without launching a microvm once the image is at its in-flight limit", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		// No RunMicrovm expectation: gomock fails the test if
		// acquireMicrovm calls either after seeing the limit is reached.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().List(gomock.Any(), imageArn).Return([]vmRecord{{State: vmStateActive}}, nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		_, _, err := app.acquireMicrovm(context.Background(), "api", imageArn, &LifecycleConfig{MaxConcurrency: maxConcurrency, IdleTimeout: durationPtr(2 * time.Minute)})
		if !errors.Is(err, errMaxConcurrencyExceeded) {
			t.Fatalf("err = %v, want errMaxConcurrencyExceeded", err)
		}
	})

	t.Run("propagates a List error without launching a microvm", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		// No RunMicrovm expectation: gomock fails the test if
		// acquireMicrovm calls it after List fails.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().List(gomock.Any(), imageArn).Return(nil, errors.New("boom"))

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.acquireMicrovm(context.Background(), "api", imageArn, &LifecycleConfig{MaxConcurrency: maxConcurrency, IdleTimeout: durationPtr(2 * time.Minute)}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("fresh launch: registers the microvm right after RunMicrovm, before polling for running", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().List(gomock.Any(), imageArn).Return(nil, nil)

		gomock.InOrder(
			client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{
				MicrovmId: aws.String("vm-new"),
			}, nil),
			ledger.EXPECT().Register(gomock.Any(), imageArn, "vm-new", gomock.Any()).Return(nil),
			client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{
				MicrovmIdentifier: aws.String("vm-new"),
			}).Return(&lambdamicrovms.GetMicrovmOutput{
				State:    types.MicrovmStateRunning,
				Endpoint: aws.String("vm-new.example.com"),
			}, nil),
			ledger.EXPECT().SetState(gomock.Any(), imageArn, "vm-new", vmStateActive, "vm-new.example.com", gomock.Any()).Return(nil),
		)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		endpoint, microvmID, err := app.acquireMicrovm(context.Background(), "api", imageArn, &LifecycleConfig{MaxConcurrency: maxConcurrency, IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(0)})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if microvmID != "vm-new" || endpoint != "vm-new.example.com" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-new.example.com", "vm-new")
		}
	})

	t.Run("fresh launch: terminates the microvm and returns an error when Register fails", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{
			MicrovmId: aws.String("vm-new"),
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{
			MicrovmIdentifier: aws.String("vm-new"),
		}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)
		// No GetMicrovm expectation: gomock fails the test if acquireMicrovm
		// still waits for the microvm to become running once it can never be
		// tracked in the ledger.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().List(gomock.Any(), imageArn).Return(nil, nil)
		ledger.EXPECT().Register(gomock.Any(), imageArn, "vm-new", gomock.Any()).Return(errors.New("boom"))
		// No SetState/Delete expectation: no ledger record was ever created for
		// this microvm.

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.acquireMicrovm(context.Background(), "api", imageArn, &LifecycleConfig{MaxConcurrency: maxConcurrency, IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(0)}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("fresh launch: claims and terminates the microvm when waitForRunning fails", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{
			MicrovmId: aws.String("vm-new"),
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{
			MicrovmIdentifier: aws.String("vm-new"),
		}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateTerminated,
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{
			MicrovmIdentifier: aws.String("vm-new"),
		}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().List(gomock.Any(), imageArn).Return(nil, nil)
		ledger.EXPECT().Register(gomock.Any(), imageArn, "vm-new", gomock.Any()).Return(nil)
		ledger.EXPECT().Get(gomock.Any(), imageArn, "vm-new").Return(vmRecord{State: vmStateProvisioning, Version: "v1"}, true, nil)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), imageArn, "vm-new", vmStateProvisioning, "v1").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), imageArn, "vm-new").Return(nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.acquireMicrovm(context.Background(), "api", imageArn, &LifecycleConfig{MaxConcurrency: maxConcurrency, IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(0)}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("fresh launch: sets vmStateActive and returns an error when SetState fails", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{
			MicrovmId: aws.String("vm-new"),
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{
			MicrovmIdentifier: aws.String("vm-new"),
		}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-new.example.com"),
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{
			MicrovmIdentifier: aws.String("vm-new"),
		}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().List(gomock.Any(), imageArn).Return(nil, nil)
		ledger.EXPECT().Register(gomock.Any(), imageArn, "vm-new", gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), imageArn, "vm-new", vmStateActive, "vm-new.example.com", gomock.Any()).Return(errors.New("boom"))
		ledger.EXPECT().Get(gomock.Any(), imageArn, "vm-new").Return(vmRecord{State: vmStateProvisioning, Version: "v1"}, true, nil)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), imageArn, "vm-new", vmStateProvisioning, "v1").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), imageArn, "vm-new").Return(nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		if _, _, err := app.acquireMicrovm(context.Background(), "api", imageArn, &LifecycleConfig{MaxConcurrency: maxConcurrency, IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(0)}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("fresh launch: claims and terminates the microvm when starting the prober fails", func(t *testing.T) {
		t.Parallel()
		probe := "/ping"
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{
			MicrovmId: aws.String("vm-new"),
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{
			MicrovmIdentifier: aws.String("vm-new"),
		}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-new.example.com"),
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{
			MicrovmIdentifier: aws.String("vm-new"),
		}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().List(gomock.Any(), imageArn).Return(nil, nil)
		ledger.EXPECT().Register(gomock.Any(), imageArn, "vm-new", gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), imageArn, "vm-new", vmStateActive, "vm-new.example.com", gomock.Any()).Return(nil)
		ledger.EXPECT().Get(gomock.Any(), imageArn, "vm-new").Return(vmRecord{State: vmStateActive, Version: "v2"}, true, nil)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), imageArn, "vm-new", vmStateActive, "v2").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), imageArn, "vm-new").Return(nil)

		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Start(gomock.Any(), "api", "vm-new").Return(errors.New("boom"))
		prober.EXPECT().Stop(gomock.Any(), "vm-new").Return(nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		app.prober = prober
		if _, _, err := app.acquireMicrovm(context.Background(), "api", imageArn, &LifecycleConfig{MaxConcurrency: maxConcurrency, IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(0), Probe: &probe}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("SuspendMax 0: never reuses a suspended one (MicroVM Selection Tier 2 skipped), always launches a fresh microvm", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{
			MicrovmId: aws.String("vm-new"),
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{
			MicrovmIdentifier: aws.String("vm-new"),
		}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-new.example.com"),
		}, nil)
		// No ResumeMicrovm expectation: gomock fails the test if
		// acquireMicrovm still tries to reuse a suspended microvm.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().List(gomock.Any(), imageArn).Return(nil, nil)
		ledger.EXPECT().Register(gomock.Any(), imageArn, "vm-new", gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), imageArn, "vm-new", vmStateActive, "vm-new.example.com", gomock.Any()).Return(nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		endpoint, microvmID, err := app.acquireMicrovm(context.Background(), "api", imageArn, &LifecycleConfig{MaxConcurrency: maxConcurrency, IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(0)})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if microvmID != "vm-new" || endpoint != "vm-new.example.com" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-new.example.com", "vm-new")
		}
	})

	t.Run("a terminating record neither counts toward in-flight nor is offered as a microvm selection tier 1/2 candidate", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{
			MicrovmId: aws.String("vm-new"),
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{
			MicrovmIdentifier: aws.String("vm-new"),
		}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-new.example.com"),
		}, nil)
		// No ResumeMicrovm expectation: gomock fails the test if the
		// terminating record is ever offered to microvm selection tier 2 as
		// a suspended candidate.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().List(gomock.Any(), imageArn).Return([]vmRecord{{State: vmStateTerminating, Version: "v1"}}, nil)
		// No AcquireIdle/AcquireSuspended expectation: gomock fails the test
		// if the terminating record is ever offered to microvm selection
		// tier 1/2 as an idle/suspended candidate.
		ledger.EXPECT().Register(gomock.Any(), imageArn, "vm-new", gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), imageArn, "vm-new", vmStateActive, "vm-new.example.com", gomock.Any()).Return(nil)

		app := newTestApp(t, client, AppOptions{Listen: ":0"})
		app.ledger = ledger
		// MaxConcurrency 1 with only a terminating record present: if
		// terminating counted toward in-flight, this would return
		// errMaxConcurrencyExceeded instead of falling through to a fresh
		// launch.
		endpoint, microvmID, err := app.acquireMicrovm(context.Background(), "api", imageArn, &LifecycleConfig{MaxConcurrency: maxConcurrency, IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(10 * time.Minute)})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if microvmID != "vm-new" || endpoint != "vm-new.example.com" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-new.example.com", "vm-new")
		}
	})
}

func TestApp_acquireIdleMicrovm(t *testing.T) {
	t.Parallel()

	const imageArn = "arn:aws:lambda:us-east-1:123456789012:microvm-image/api"
	drainHeadroom := 10 * time.Minute
	maxLifetime := microvmMaxLifetimeSeconds * time.Second

	t.Run("IdleTimeout zero: ignores idle candidates, falls back to fresh", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		rec := vmRecord{SK: vmSK("vm-1"), CreatedAt: now, Version: "v1"}
		ledger := NewMockvmLedger(gomock.NewController(t))
		// No AcquireIdle expectation: gomock fails the test if
		// acquireIdleMicrovm still tries to claim a candidate.

		app := &App{ledger: ledger}
		_, _, ok, err := app.acquireIdleMicrovm(context.Background(), imageArn, &LifecycleConfig{IdleTimeout: durationPtr(0), DrainHeadroom: &drainHeadroom}, []vmRecord{rec})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ok {
			t.Error("ok = true, want false")
		}
	})

	t.Run("no idle candidates: falls back to fresh", func(t *testing.T) {
		t.Parallel()
		ledger := NewMockvmLedger(gomock.NewController(t))

		app := &App{ledger: ledger}
		_, _, ok, err := app.acquireIdleMicrovm(context.Background(), imageArn, &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), DrainHeadroom: &drainHeadroom}, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ok {
			t.Error("ok = true, want false")
		}
	})

	t.Run("picks the candidate with the least remaining lifetime first", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		older := vmRecord{SK: vmSK("vm-older"), Endpoint: "vm-older.example.com", CreatedAt: now.Add(-7 * time.Hour), Version: "v2"}
		newer := vmRecord{SK: vmSK("vm-newer"), Endpoint: "vm-newer.example.com", CreatedAt: now.Add(-time.Hour), Version: "v5"}

		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().AcquireIdle(gomock.Any(), imageArn, "vm-older", "v2", gomock.Any()).Return(nil)
		// No AcquireIdle expectation for vm-newer: gomock fails the test if
		// acquireIdleMicrovm tries the newer (longer remaining lifetime)
		// candidate before the older one succeeds.

		app := &App{ledger: ledger}
		endpoint, microvmID, ok, err := app.acquireIdleMicrovm(context.Background(), imageArn, &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), DrainHeadroom: &drainHeadroom}, []vmRecord{newer, older})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !ok {
			t.Fatal("ok = false, want true")
		}
		if microvmID != "vm-older" || endpoint != "vm-older.example.com" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-older.example.com", "vm-older")
		}
	})

	t.Run("excludes candidates with remaining lifetime below drain headroom", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		tooOld := vmRecord{SK: vmSK("vm-too-old"), CreatedAt: now.Add(-(maxLifetime - 5*time.Minute)), Version: "v1"}
		ok := vmRecord{SK: vmSK("vm-ok"), Endpoint: "vm-ok.example.com", CreatedAt: now.Add(-time.Hour), Version: "v3"}

		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().AcquireIdle(gomock.Any(), imageArn, "vm-ok", "v3", gomock.Any()).Return(nil)
		// No AcquireIdle expectation for vm-too-old: gomock fails the test if
		// acquireIdleMicrovm tries to reuse a microvm below drain headroom.

		app := &App{ledger: ledger}
		endpoint, microvmID, acquired, err := app.acquireIdleMicrovm(context.Background(), imageArn, &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), DrainHeadroom: &drainHeadroom}, []vmRecord{tooOld, ok})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !acquired {
			t.Fatal("ok = false, want true")
		}
		if microvmID != "vm-ok" || endpoint != "vm-ok.example.com" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-ok.example.com", "vm-ok")
		}
	})

	t.Run("falls through to the next candidate when AcquireIdle reports errVMRecordClaimLost", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		first := vmRecord{SK: vmSK("vm-first"), CreatedAt: now.Add(-7 * time.Hour), Version: "v1"}
		second := vmRecord{SK: vmSK("vm-second"), Endpoint: "vm-second.example.com", CreatedAt: now.Add(-time.Hour), Version: "v4"}

		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		gomock.InOrder(
			ledger.EXPECT().AcquireIdle(gomock.Any(), imageArn, "vm-first", "v1", gomock.Any()).Return(errVMRecordClaimLost),
			ledger.EXPECT().AcquireIdle(gomock.Any(), imageArn, "vm-second", "v4", gomock.Any()).Return(nil),
		)

		app := &App{ledger: ledger}
		endpoint, microvmID, ok, err := app.acquireIdleMicrovm(context.Background(), imageArn, &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), DrainHeadroom: &drainHeadroom}, []vmRecord{first, second})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !ok {
			t.Fatal("ok = false, want true")
		}
		if microvmID != "vm-second" || endpoint != "vm-second.example.com" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-second.example.com", "vm-second")
		}
	})

	t.Run("every candidate claimed by a concurrent caller: falls back to fresh", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		rec := vmRecord{SK: vmSK("vm-1"), CreatedAt: now, Version: "v1"}

		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().AcquireIdle(gomock.Any(), imageArn, "vm-1", "v1", gomock.Any()).Return(errVMRecordClaimLost)

		app := &App{ledger: ledger}
		_, _, ok, err := app.acquireIdleMicrovm(context.Background(), imageArn, &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), DrainHeadroom: &drainHeadroom}, []vmRecord{rec})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ok {
			t.Error("ok = true, want false")
		}
	})

	t.Run("propagates a non-claim-lost AcquireIdle error", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		rec := vmRecord{SK: vmSK("vm-1"), CreatedAt: now, Version: "v1"}

		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().AcquireIdle(gomock.Any(), imageArn, "vm-1", "v1", gomock.Any()).Return(errors.New("boom"))

		app := &App{ledger: ledger}
		if _, _, _, err := app.acquireIdleMicrovm(context.Background(), imageArn, &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), DrainHeadroom: &drainHeadroom}, []vmRecord{rec}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestApp_acquireSuspendedMicrovm(t *testing.T) {
	t.Parallel()

	const imageArn = "arn:aws:lambda:us-east-1:123456789012:microvm-image/api"
	const imageName = "api"
	drainHeadroom := 10 * time.Minute
	maxLifetime := microvmMaxLifetimeSeconds * time.Second

	t.Run("SuspendMax zero: ignores suspended candidates, falls back to fresh", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		rec := vmRecord{SK: vmSK("vm-1"), CreatedAt: now, Version: "v1"}
		ledger := NewMockvmLedger(gomock.NewController(t))
		// No AcquireSuspended expectation: gomock fails the test if
		// acquireSuspendedMicrovm still tries to claim a candidate.

		app := &App{ledger: ledger}
		_, _, ok, err := app.acquireSuspendedMicrovm(context.Background(), imageName, imageArn, &LifecycleConfig{SuspendMax: durationPtr(0), DrainHeadroom: &drainHeadroom}, []vmRecord{rec})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ok {
			t.Error("ok = true, want false")
		}
	})

	t.Run("no suspended candidates: falls back to fresh", func(t *testing.T) {
		t.Parallel()
		ledger := NewMockvmLedger(gomock.NewController(t))

		app := &App{ledger: ledger}
		_, _, ok, err := app.acquireSuspendedMicrovm(context.Background(), imageName, imageArn, &LifecycleConfig{SuspendMax: durationPtr(30 * time.Minute), DrainHeadroom: &drainHeadroom}, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ok {
			t.Error("ok = true, want false")
		}
	})

	t.Run("picks the candidate with the least remaining lifetime first, and resumes it", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		older := vmRecord{SK: vmSK("vm-older"), Endpoint: "vm-older.example.com", CreatedAt: now.Add(-7 * time.Hour), Version: "v2"}
		newer := vmRecord{SK: vmSK("vm-newer"), Endpoint: "vm-newer.example.com", CreatedAt: now.Add(-time.Hour), Version: "v5"}

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ResumeMicrovm(gomock.Any(), &lambdamicrovms.ResumeMicrovmInput{MicrovmIdentifier: aws.String("vm-older")}).Return(&lambdamicrovms.ResumeMicrovmOutput{}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-older")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-older.example.com"),
		}, nil)
		// No ResumeMicrovm/GetMicrovm expectation for vm-newer: gomock fails
		// the test if acquireSuspendedMicrovm tries the newer (longer
		// remaining lifetime) candidate before the older one succeeds.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().AcquireSuspended(gomock.Any(), imageArn, "vm-older", "v2", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), imageArn, "vm-older", vmStateActive, "vm-older.example.com", gomock.Any()).Return(nil)

		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Start(gomock.Any(), imageName, "vm-older").Return(nil)

		app := &App{ledger: ledger, client: client, prober: prober, pollInterval: time.Millisecond}
		endpoint, microvmID, ok, err := app.acquireSuspendedMicrovm(context.Background(), imageName, imageArn, &LifecycleConfig{SuspendMax: durationPtr(30 * time.Minute), DrainHeadroom: &drainHeadroom, IdleTimeout: durationPtr(2 * time.Minute)}, []vmRecord{newer, older})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !ok {
			t.Fatal("ok = false, want true")
		}
		if microvmID != "vm-older" || endpoint != "vm-older.example.com" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-older.example.com", "vm-older")
		}
	})

	t.Run("excludes candidates with remaining lifetime below drain headroom", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		tooOld := vmRecord{SK: vmSK("vm-too-old"), CreatedAt: now.Add(-(maxLifetime - 5*time.Minute)), Version: "v1"}
		ok := vmRecord{SK: vmSK("vm-ok"), Endpoint: "vm-ok.example.com", CreatedAt: now.Add(-time.Hour), Version: "v3"}

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ResumeMicrovm(gomock.Any(), &lambdamicrovms.ResumeMicrovmInput{MicrovmIdentifier: aws.String("vm-ok")}).Return(&lambdamicrovms.ResumeMicrovmOutput{}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-ok")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-ok.example.com"),
		}, nil)
		// No ResumeMicrovm/GetMicrovm expectation for vm-too-old: gomock fails
		// the test if acquireSuspendedMicrovm tries to reuse a microvm below
		// drain headroom.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().AcquireSuspended(gomock.Any(), imageArn, "vm-ok", "v3", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), imageArn, "vm-ok", vmStateActive, "vm-ok.example.com", gomock.Any()).Return(nil)

		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Start(gomock.Any(), imageName, "vm-ok").Return(nil)

		app := &App{ledger: ledger, client: client, prober: prober, pollInterval: time.Millisecond}
		endpoint, microvmID, acquired, err := app.acquireSuspendedMicrovm(context.Background(), imageName, imageArn, &LifecycleConfig{SuspendMax: durationPtr(30 * time.Minute), DrainHeadroom: &drainHeadroom, IdleTimeout: durationPtr(2 * time.Minute)}, []vmRecord{tooOld, ok})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !acquired {
			t.Fatal("ok = false, want true")
		}
		if microvmID != "vm-ok" || endpoint != "vm-ok.example.com" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-ok.example.com", "vm-ok")
		}
	})

	t.Run("falls through to the next candidate when AcquireSuspended reports errVMRecordClaimLost", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		first := vmRecord{SK: vmSK("vm-first"), CreatedAt: now.Add(-7 * time.Hour), Version: "v1"}
		second := vmRecord{SK: vmSK("vm-second"), Endpoint: "vm-second.example.com", CreatedAt: now.Add(-time.Hour), Version: "v4"}

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ResumeMicrovm(gomock.Any(), &lambdamicrovms.ResumeMicrovmInput{MicrovmIdentifier: aws.String("vm-second")}).Return(&lambdamicrovms.ResumeMicrovmOutput{}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-second")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-second.example.com"),
		}, nil)

		ledger := NewMockvmLedger(ctrl)
		gomock.InOrder(
			ledger.EXPECT().AcquireSuspended(gomock.Any(), imageArn, "vm-first", "v1", gomock.Any(), gomock.Any()).Return(errVMRecordClaimLost),
			ledger.EXPECT().AcquireSuspended(gomock.Any(), imageArn, "vm-second", "v4", gomock.Any(), gomock.Any()).Return(nil),
		)
		ledger.EXPECT().SetState(gomock.Any(), imageArn, "vm-second", vmStateActive, "vm-second.example.com", gomock.Any()).Return(nil)

		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Start(gomock.Any(), imageName, "vm-second").Return(nil)

		app := &App{ledger: ledger, client: client, prober: prober, pollInterval: time.Millisecond}
		endpoint, microvmID, ok, err := app.acquireSuspendedMicrovm(context.Background(), imageName, imageArn, &LifecycleConfig{SuspendMax: durationPtr(30 * time.Minute), DrainHeadroom: &drainHeadroom, IdleTimeout: durationPtr(2 * time.Minute)}, []vmRecord{first, second})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !ok {
			t.Fatal("ok = false, want true")
		}
		if microvmID != "vm-second" || endpoint != "vm-second.example.com" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-second.example.com", "vm-second")
		}
	})

	t.Run("falls through to the next candidate when resume fails, dropping the stale ledger record", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		first := vmRecord{SK: vmSK("vm-first"), CreatedAt: now.Add(-7 * time.Hour), Version: "v1"}
		second := vmRecord{SK: vmSK("vm-second"), Endpoint: "vm-second.example.com", CreatedAt: now.Add(-time.Hour), Version: "v4"}

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ResumeMicrovm(gomock.Any(), &lambdamicrovms.ResumeMicrovmInput{MicrovmIdentifier: aws.String("vm-first")}).Return(nil, errors.New("native already reclaimed it"))
		client.EXPECT().ResumeMicrovm(gomock.Any(), &lambdamicrovms.ResumeMicrovmInput{MicrovmIdentifier: aws.String("vm-second")}).Return(&lambdamicrovms.ResumeMicrovmOutput{}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-second")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-second.example.com"),
		}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().AcquireSuspended(gomock.Any(), imageArn, "vm-first", "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), imageArn, "vm-first").Return(nil)
		ledger.EXPECT().AcquireSuspended(gomock.Any(), imageArn, "vm-second", "v4", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), imageArn, "vm-second", vmStateActive, "vm-second.example.com", gomock.Any()).Return(nil)

		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Start(gomock.Any(), imageName, "vm-second").Return(nil)

		app := &App{ledger: ledger, client: client, prober: prober, pollInterval: time.Millisecond}
		endpoint, microvmID, ok, err := app.acquireSuspendedMicrovm(context.Background(), imageName, imageArn, &LifecycleConfig{SuspendMax: durationPtr(30 * time.Minute), DrainHeadroom: &drainHeadroom, IdleTimeout: durationPtr(2 * time.Minute)}, []vmRecord{first, second})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !ok {
			t.Fatal("ok = false, want true")
		}
		if microvmID != "vm-second" || endpoint != "vm-second.example.com" {
			t.Errorf("got (%q, %q), want (%q, %q)", endpoint, microvmID, "vm-second.example.com", "vm-second")
		}
	})

	t.Run("every candidate either claimed by a concurrent caller or failing resume: falls back to fresh", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		rec := vmRecord{SK: vmSK("vm-1"), CreatedAt: now, Version: "v1"}

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ResumeMicrovm(gomock.Any(), &lambdamicrovms.ResumeMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(nil, errors.New("native already reclaimed it"))

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().AcquireSuspended(gomock.Any(), imageArn, "vm-1", "v1", gomock.Any(), gomock.Any()).Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), imageArn, "vm-1").Return(nil)

		app := &App{ledger: ledger, client: client, pollInterval: time.Millisecond}
		_, _, ok, err := app.acquireSuspendedMicrovm(context.Background(), imageName, imageArn, &LifecycleConfig{SuspendMax: durationPtr(30 * time.Minute), DrainHeadroom: &drainHeadroom}, []vmRecord{rec})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ok {
			t.Error("ok = true, want false")
		}
	})

	t.Run("propagates a non-claim-lost AcquireSuspended error", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		rec := vmRecord{SK: vmSK("vm-1"), CreatedAt: now, Version: "v1"}

		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().AcquireSuspended(gomock.Any(), imageArn, "vm-1", "v1", gomock.Any(), gomock.Any()).Return(errors.New("boom"))

		app := &App{ledger: ledger}
		if _, _, _, err := app.acquireSuspendedMicrovm(context.Background(), imageName, imageArn, &LifecycleConfig{SuspendMax: durationPtr(30 * time.Minute), DrainHeadroom: &drainHeadroom}, []vmRecord{rec}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestApp_startProbingIfConfigured(t *testing.T) {
	t.Parallel()

	const imageName = "api"
	const microvmID = "vm-1"
	probe := "/ping"

	t.Run("probe-configured かつ idle-timeout 0 でも tick を張る", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Start(gomock.Any(), imageName, microvmID).Return(nil)

		app := &App{prober: prober, probeInterval: time.Minute}
		if err := app.startProbingIfConfigured(context.Background(), imageName, microvmID, &LifecycleConfig{Probe: &probe, IdleTimeout: durationPtr(0)}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("probe-less かつ idle-timeout 0 は no-op で tick を張らない", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		prober := NewMockprobeScheduler(ctrl)
		// No Start expectation: gomock fails the test if
		// startProbingIfConfigured still starts a tick for a probe-less,
		// zero-idle-timeout image.

		app := &App{prober: prober, probeInterval: time.Minute}
		if err := app.startProbingIfConfigured(context.Background(), imageName, microvmID, &LifecycleConfig{IdleTimeout: durationPtr(0)}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

// defaultTestIdlePolicy is the *types.IdlePolicy buildIdlePolicy produces
// for a LifecycleConfig relying on newTestApp's defaults (IdleTimeout 2m):
// MaxIdleDurationSeconds = 120 + 60 = 180, SuspendedDurationSeconds = 60.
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

	t.Run("returns 404 when the image is not found", func(t *testing.T) {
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

	t.Run("returns 404 when the image's trigger is none", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:api")},
			},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{},
		}, nil)

		trigger := TriggerNone
		app := newTestApp(t, client, AppOptions{
			DomainSuffix:    "example.com",
			LifecycleConfig: LifecycleConfig{Trigger: &trigger},
		})

		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusNotFound {
			t.Errorf("status = %d, want %d", w.Code, http.StatusNotFound)
		}
		assertGenericNotFoundResponse(t, w)
	})

	t.Run("returns 502 when RunMicrovm fails", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:api")},
			},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{},
		}, nil)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(nil, errors.New("boom"))

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})

		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusBadGateway {
			t.Errorf("status = %d, want %d", w.Code, http.StatusBadGateway)
		}
	})

	t.Run("passes LifecycleConfig's ExecutionRoleArn through to RunMicrovm", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:api")},
			},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{},
		}, nil)
		client.EXPECT().RunMicrovm(gomock.Any(), &lambdamicrovms.RunMicrovmInput{
			ImageIdentifier:  aws.String("arn:api"),
			ExecutionRoleArn: aws.String("arn:aws:iam::123456789012:role/microvm-exec"),
			IdlePolicy:       defaultTestIdlePolicy(),
		}).Return(nil, errors.New("boom"))

		app := newTestApp(t, client, AppOptions{
			DomainSuffix: "example.com",
			LifecycleConfig: LifecycleConfig{
				ExecutionRoleArn: aws.String("arn:aws:iam::123456789012:role/microvm-exec"),
			},
		})

		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusBadGateway {
			t.Errorf("status = %d, want %d", w.Code, http.StatusBadGateway)
		}
	})

	t.Run("happy path: the full flow from RunMicrovm to proxying works", func(t *testing.T) {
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
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:aws:lambda:us-east-1:123456789012:microvm-image/api")},
			},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{},
		}, nil)
		client.EXPECT().RunMicrovm(gomock.Any(), &lambdamicrovms.RunMicrovmInput{
			ImageIdentifier: aws.String("arn:aws:lambda:us-east-1:123456789012:microvm-image/api"),
			IdlePolicy:      defaultTestIdlePolicy(),
		}).Return(&lambdamicrovms.RunMicrovmOutput{
			MicrovmId: aws.String("vm-1"),
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(endpoint),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), &lambdamicrovms.CreateMicrovmAuthTokenInput{
			MicrovmIdentifier:   aws.String("vm-1"),
			AllowedPorts:        []types.PortSpecification{&types.PortSpecificationMemberAllPorts{}},
			ExpirationInMinutes: aws.Int32(15),
		}).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "test-token"},
		}, nil)
		// No TerminateMicrovm expectation: with the default positive
		// IdleTimeout, a probe-less microvm goes idle-standby (see
		// finishProbeLessRequest) instead of terminating right after
		// proxying.

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})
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

	t.Run("probe-less: backend unreachable terminates the microvm instead of marking it idle", func(t *testing.T) {
		t.Parallel()

		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		endpoint := backend.Listener.Addr().String()
		backend.Close()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:aws:lambda:us-east-1:123456789012:microvm-image/api")},
			},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{},
		}, nil)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{
			MicrovmId: aws.String("vm-1"),
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(endpoint),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "test-token"},
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{
			MicrovmIdentifier: aws.String("vm-1"),
		}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().List(gomock.Any(), gomock.Any()).Return(nil, nil)
		ledger.EXPECT().Register(gomock.Any(), gomock.Any(), "vm-1", gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), gomock.Any(), "vm-1", vmStateActive, endpoint, gomock.Any()).Return(nil)
		ledger.EXPECT().Get(gomock.Any(), gomock.Any(), "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), gomock.Any(), "vm-1", vmStateActive, "v1").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), gomock.Any(), "vm-1").Return(nil)
		// No SetState(..., vmStateIdle, ...) expectation: gomock fails the
		// test if the failed backend is handed back to MicroVM Selection
		// Tier 1 placement instead of being terminated.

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

	t.Run("client disconnects right after the response finishes: terminate still runs with a live ctx", func(t *testing.T) {
		t.Parallel()

		// IdleTimeout 0 forces the oneshot (immediate-terminate) path — see
		// finishProbeLessRequest — so this test still exercises the
		// TerminateMicrovm call whose ctx it asserts on, rather than the
		// default idle-standby disposition.
		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusTeapot)
			_, _ = w.Write([]byte("backend-response"))
		}))
		defer backend.Close()
		endpoint := backend.Listener.Addr().String()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:aws:lambda:us-east-1:123456789012:microvm-image/api")},
			},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{},
		}, nil)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{
			MicrovmId: aws.String("vm-1"),
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(endpoint),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "test-token"},
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{
			MicrovmIdentifier: aws.String("vm-1"),
		}).DoAndReturn(func(ctx context.Context, _ *lambdamicrovms.TerminateMicrovmInput, _ ...func(*lambdamicrovms.Options)) (*lambdamicrovms.TerminateMicrovmOutput, error) {
			if err := ctx.Err(); err != nil {
				t.Errorf("TerminateMicrovm ctx.Err() = %v, want nil", err)
			}
			return &lambdamicrovms.TerminateMicrovmOutput{}, nil
		})

		app := newTestApp(t, client, AppOptions{
			DomainSuffix:    "example.com",
			LifecycleConfig: LifecycleConfig{IdleTimeout: durationPtr(0)},
		})
		app.transport = backend.Client().Transport

		reqCtx, cancel := context.WithCancel(context.Background())
		r := httptest.NewRequest(http.MethodGet, "/hello", nil).WithContext(reqCtx)
		r.Host = "api.example.com"
		w := &cancelOnWriteRecorder{ResponseRecorder: httptest.NewRecorder(), cancel: cancel}
		app.ServeHTTP(w, r)

		if w.Code != http.StatusTeapot {
			t.Errorf("status = %d, want %d", w.Code, http.StatusTeapot)
		}
		if w.Body.String() != "backend-response" {
			t.Errorf("body = %q, want %q", w.Body.String(), "backend-response")
		}
	})

	t.Run("probe configured: starts probing instead of suspending after proxying", func(t *testing.T) {
		t.Parallel()

		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer backend.Close()
		endpoint := backend.Listener.Addr().String()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:aws:lambda:us-east-1:123456789012:microvm-image/api")},
			},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:probe": "/ping"},
		}, nil)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{
			MicrovmId: aws.String("vm-1"),
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(endpoint),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "test-token"},
		}, nil)

		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Start(gomock.Any(), "api", "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{
			DomainSuffix:      "example.com",
			ResourceTagPrefix: "lamvmgr:",
		})
		app.prober = prober
		app.transport = backend.Client().Transport

		r := httptest.NewRequest(http.MethodGet, "/hello", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusOK {
			t.Errorf("status = %d, want %d", w.Code, http.StatusOK)
		}
	})

	t.Run("unknown lifecycle tag (e.g. the removed lamvmgr:strategy) is ignored, still launches a fresh microvm", func(t *testing.T) {
		t.Parallel()

		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer backend.Close()
		endpoint := backend.Listener.Addr().String()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:aws:lambda:us-east-1:123456789012:microvm-image/api")},
			},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:strategy": "pool"},
		}, nil)
		// No ResumeMicrovm expectation: gomock fails the test if
		// ServeHTTP still tries to reuse a suspended microvm.
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{
			MicrovmId: aws.String("vm-new"),
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{
			MicrovmIdentifier: aws.String("vm-new"),
		}).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(endpoint),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), &lambdamicrovms.CreateMicrovmAuthTokenInput{
			MicrovmIdentifier:   aws.String("vm-new"),
			AllowedPorts:        []types.PortSpecification{&types.PortSpecificationMemberAllPorts{}},
			ExpirationInMinutes: aws.Int32(15),
		}).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "test-token"},
		}, nil)
		// No TerminateMicrovm expectation: with the default positive
		// IdleTimeout, a probe-less microvm goes idle-standby (see
		// finishProbeLessRequest) instead of terminating right after
		// proxying.

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com", ResourceTagPrefix: "lamvmgr:"})
		app.transport = backend.Client().Transport

		r := httptest.NewRequest(http.MethodGet, "/hello", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusOK {
			t.Errorf("status = %d, want %d", w.Code, http.StatusOK)
		}
	})

	t.Run("returns 429 when the image is at its MaxConcurrency limit", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:aws:lambda:us-east-1:123456789012:microvm-image/api")},
			},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:max-concurrency": "1"},
		}, nil)
		// No RunMicrovm expectation: gomock fails the test if
		// ServeHTTP tries to acquire a microvm past the limit.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().List(gomock.Any(), "arn:aws:lambda:us-east-1:123456789012:microvm-image/api").Return([]vmRecord{{State: vmStateActive}}, nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com", ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger

		r := httptest.NewRequest(http.MethodGet, "/hello", nil)
		r.Host = "api.example.com"
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)

		if w.Code != http.StatusTooManyRequests {
			t.Errorf("status = %d, want %d", w.Code, http.StatusTooManyRequests)
		}
		if !strings.Contains(w.Body.String(), "too many requests") {
			t.Errorf("body = %q, want it to contain %q", w.Body.String(), "too many requests")
		}
	})

	t.Run("probe-less: terminates the microvm on AWS's side, not just the vm record, when createAuthToken fails after acquiring", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:aws:lambda:us-east-1:123456789012:microvm-image/api")},
			},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{},
		}, nil)
		client.EXPECT().RunMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.RunMicrovmOutput{
			MicrovmId: aws.String("vm-1"),
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String("vm-1.example.com"),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(nil, errors.New("boom"))
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{
			MicrovmIdentifier: aws.String("vm-1"),
		}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().List(gomock.Any(), "arn:aws:lambda:us-east-1:123456789012:microvm-image/api").Return(nil, nil)
		ledger.EXPECT().Register(gomock.Any(), "arn:aws:lambda:us-east-1:123456789012:microvm-image/api", "vm-1", gomock.Any()).Return(nil)
		ledger.EXPECT().SetState(gomock.Any(), "arn:aws:lambda:us-east-1:123456789012:microvm-image/api", "vm-1", vmStateActive, "vm-1.example.com", gomock.Any()).Return(nil)
		ledger.EXPECT().Get(gomock.Any(), "arn:aws:lambda:us-east-1:123456789012:microvm-image/api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:aws:lambda:us-east-1:123456789012:microvm-image/api", "vm-1", vmStateActive, "v1").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:aws:lambda:us-east-1:123456789012:microvm-image/api", "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com", ResourceTagPrefix: "lamvmgr:"})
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
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:probe": "/ping"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateTerminated,
		}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com", ResourceTagPrefix: "lamvmgr:"})
		app.prober = prober
		app.ledger = ledger

		r := httptest.NewRequest(http.MethodPost, internalProbePath, strings.NewReader(`{"image_name":"api","microvm_id":"vm-1"}`))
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

		r := httptest.NewRequest(http.MethodGet, internalProbePath, strings.NewReader(`{"image_name":"api","microvm_id":"vm-1"}`))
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

		r := httptest.NewRequest(http.MethodPost, internalProbePath, strings.NewReader(`{"image_name":"api","microvm_id":"vm-1"}`))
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

		r := httptest.NewRequest(http.MethodPost, internalProbePath, strings.NewReader(`{"image_name":"api","microvm_id":"vm-1"}`))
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
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:aws:lambda:us-east-1:123456789012:microvm-image/api")},
			},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{},
		}, nil)
		client.EXPECT().RunMicrovm(gomock.Any(), &lambdamicrovms.RunMicrovmInput{
			ImageIdentifier: aws.String("arn:aws:lambda:us-east-1:123456789012:microvm-image/api"),
			IdlePolicy:      defaultTestIdlePolicy(),
		}).Return(&lambdamicrovms.RunMicrovmOutput{
			MicrovmId: aws.String("vm-1"),
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(endpoint),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "test-token"},
		}, nil)
		// No TerminateMicrovm expectation: with the default positive
		// IdleTimeout, a probe-less microvm goes idle-standby (see
		// finishProbeLessRequest) instead of terminating right after
		// proxying.

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com"})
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

func TestApp_finishProbeLessRequest(t *testing.T) {
	t.Parallel()

	t.Run("vm record missing: returns without calling TerminateMicrovm", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		// No TerminateMicrovm expectation: gomock fails the test if
		// finishProbeLessRequest tries to terminate a microvm whose vm
		// record no longer exists.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{}, false, nil)

		app := &App{client: client, ledger: ledger}
		app.finishProbeLessRequest(context.Background(), "arn:api", "vm-1", &LifecycleConfig{IdleTimeout: durationPtr(0)}, false)
	})

	t.Run("one-shot: ledger.Get failure falls back to unconditional terminate and delete", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{
			MicrovmIdentifier: aws.String("vm-1"),
		}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{}, false, errors.New("boom"))
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)

		app := &App{client: client, ledger: ledger}
		app.finishProbeLessRequest(context.Background(), "arn:api", "vm-1", &LifecycleConfig{IdleTimeout: durationPtr(0)}, false)
	})

	t.Run("one-shot: ledger.Get failure fallback still deletes the record even when TerminateMicrovm fails", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{
			MicrovmIdentifier: aws.String("vm-1"),
		}).Return(nil, errors.New("terminate boom"))

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{}, false, errors.New("get boom"))
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)

		app := &App{client: client, ledger: ledger}
		app.finishProbeLessRequest(context.Background(), "arn:api", "vm-1", &LifecycleConfig{IdleTimeout: durationPtr(0)}, false)
	})

	t.Run("lifecycle-managed backendFailed: ledger.Get failure logs and returns, relying on the next tick's stale-active auto-release", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		// No TerminateMicrovm expectation: gomock fails the test if
		// finishProbeLessRequest falls back to an unconditional terminate for
		// a lifecycle-managed image, whose tick already backstops this case.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{}, false, errors.New("boom"))
		// No Delete expectation: same reasoning as above.

		app := &App{client: client, ledger: ledger}
		app.finishProbeLessRequest(context.Background(), "arn:api", "vm-1", &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute)}, true)
	})

	t.Run("idle standby: active record transitions to idle via TransitionState", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateIdle, "v1", gomock.Any()).Return(nil)

		app := &App{client: client, ledger: ledger}
		app.finishProbeLessRequest(context.Background(), "arn:api", "vm-1", &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute)}, false)
	})

	t.Run("idle standby: record already terminating is left untouched (not revived)", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		// No TransitionState/SetState expectation: gomock fails the test if
		// finishProbeLessRequest revives a record a concurrent tick has
		// already claimed for termination.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateTerminating, Version: "v1"}, true, nil)

		app := &App{client: client, ledger: ledger}
		app.finishProbeLessRequest(context.Background(), "arn:api", "vm-1", &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute)}, false)
	})

	t.Run("idle standby: TransitionState losing the claim race is tolerated", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateIdle, "v1", gomock.Any()).Return(errVMRecordClaimLost)

		app := &App{client: client, ledger: ledger}
		app.finishProbeLessRequest(context.Background(), "arn:api", "vm-1", &LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute)}, false)
	})
}

func TestApp_handleProbeTick(t *testing.T) {
	t.Parallel()

	t.Run("dispatches a well-formed probe tick to runProbeTick and writes 200", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:probe": "/ping"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateTerminated,
		}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{DomainSuffix: "example.com", ResourceTagPrefix: "lamvmgr:"})
		app.prober = prober
		app.ledger = ledger

		r := httptest.NewRequest(http.MethodPost, internalProbePath, strings.NewReader(`{"image_name":"api","microvm_id":"vm-1"}`))
		w := httptest.NewRecorder()
		app.handleProbeTick(w, r)

		if w.Code != http.StatusOK {
			t.Errorf("status = %d, want %d", w.Code, http.StatusOK)
		}
	})

	t.Run("ignores an unrecognized invocation (no microvm_id) and writes 400", func(t *testing.T) {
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

	t.Run("empty image_name writes 400", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		app := newTestApp(t, client, AppOptions{})

		r := httptest.NewRequest(http.MethodPost, internalProbePath, strings.NewReader(`{"microvm_id":"vm-1"}`))
		w := httptest.NewRecorder()
		app.handleProbeTick(w, r)

		if w.Code != http.StatusBadRequest {
			t.Errorf("status = %d, want %d", w.Code, http.StatusBadRequest)
		}
	})
}

func TestIdleTimeoutBelowProbeInterval(t *testing.T) {
	t.Parallel()

	t.Run("zero IdleTimeout is not below (oneshot, quantization doesn't apply)", func(t *testing.T) {
		t.Parallel()
		if idleTimeoutBelowProbeInterval(&LifecycleConfig{IdleTimeout: durationPtr(0)}, time.Minute) {
			t.Error("got true, want false")
		}
	})

	t.Run("IdleTimeout equal to probeInterval is not below", func(t *testing.T) {
		t.Parallel()
		if idleTimeoutBelowProbeInterval(&LifecycleConfig{IdleTimeout: durationPtr(time.Minute)}, time.Minute) {
			t.Error("got true, want false")
		}
	})

	t.Run("IdleTimeout above probeInterval is not below", func(t *testing.T) {
		t.Parallel()
		if idleTimeoutBelowProbeInterval(&LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute)}, time.Minute) {
			t.Error("got true, want false")
		}
	})

	t.Run("positive IdleTimeout smaller than probeInterval is below", func(t *testing.T) {
		t.Parallel()
		if !idleTimeoutBelowProbeInterval(&LifecycleConfig{IdleTimeout: durationPtr(30 * time.Second)}, time.Minute) {
			t.Error("got false, want true")
		}
	})
}

func TestResolveTrigger(t *testing.T) {
	t.Parallel()

	t.Run("nil falls back to none", func(t *testing.T) {
		t.Parallel()
		if got := resolveTrigger(context.Background(), &LifecycleConfig{}); got != TriggerNone {
			t.Errorf("got %q, want %q", got, TriggerNone)
		}
	})

	t.Run("none is used as-is", func(t *testing.T) {
		t.Parallel()
		trigger := TriggerNone
		if got := resolveTrigger(context.Background(), &LifecycleConfig{Trigger: &trigger}); got != TriggerNone {
			t.Errorf("got %q, want %q", got, TriggerNone)
		}
	})

	t.Run("http is used as-is", func(t *testing.T) {
		t.Parallel()
		trigger := TriggerHTTP
		if got := resolveTrigger(context.Background(), &LifecycleConfig{Trigger: &trigger}); got != TriggerHTTP {
			t.Errorf("got %q, want %q", got, TriggerHTTP)
		}
	})

	t.Run("an invalid value (e.g. a mistyped AWS tag override) falls back to none", func(t *testing.T) {
		t.Parallel()
		trigger := "bogus"
		if got := resolveTrigger(context.Background(), &LifecycleConfig{Trigger: &trigger}); got != TriggerNone {
			t.Errorf("got %q, want %q", got, TriggerNone)
		}
	})
}

func TestResolveMaxConcurrency(t *testing.T) {
	t.Parallel()

	t.Run("a positive value is used as-is", func(t *testing.T) {
		t.Parallel()
		if got := resolveMaxConcurrency(context.Background(), &LifecycleConfig{MaxConcurrency: 10000}); got != 10000 {
			t.Errorf("got %d, want 10000", got)
		}
	})

	t.Run("the zero value (e.g. a LifecycleConfig built without kong's CLI default) falls back to 1", func(t *testing.T) {
		t.Parallel()
		if got := resolveMaxConcurrency(context.Background(), &LifecycleConfig{}); got != 1 {
			t.Errorf("got %d, want 1", got)
		}
	})

	t.Run("a negative value (e.g. a mistyped AWS tag override) falls back to 1", func(t *testing.T) {
		t.Parallel()
		if got := resolveMaxConcurrency(context.Background(), &LifecycleConfig{MaxConcurrency: -5}); got != 1 {
			t.Errorf("got %d, want 1", got)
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
			Tags: map[string]string{"lamvmgr:probe": "/ping"},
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
		if cfg1.Probe == nil || *cfg1.Probe != "/ping" {
			t.Errorf("Probe = %v, want /ping", cfg1.Probe)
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

	t.Run("clamps negative idle_timeout, drain_headroom, and suspend_max tag overrides to 0", func(t *testing.T) {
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
				"lamvmgr:idle-timeout":   "-5m",
				"lamvmgr:drain-headroom": "-5m",
				"lamvmgr:suspend-max":    "-5m",
			},
		}, nil).Times(1)

		base := &LifecycleConfig{
			IdleTimeout:   durationPtr(2 * time.Minute),
			DrainHeadroom: durationPtr(10 * time.Minute),
			SuspendMax:    durationPtr(0),
			AuthTokenTTL:  durationPtr(15 * time.Minute),
		}
		cache := newImageConfigCache(client, base, "lamvmgr:", time.Hour, time.Hour)

		cfg, _, err := cache.Get(context.Background(), "api")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.IdleTimeout == nil || *cfg.IdleTimeout != 0 {
			t.Errorf("IdleTimeout = %v, want 0", cfg.IdleTimeout)
		}
		if cfg.DrainHeadroom == nil || *cfg.DrainHeadroom != 0 {
			t.Errorf("DrainHeadroom = %v, want 0", cfg.DrainHeadroom)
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
		policy := buildIdlePolicy(&LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(0)})
		if policy == nil {
			t.Fatal("policy should not be nil")
		}
		if aws.ToBool(policy.AutoResumeEnabled) {
			t.Error("AutoResumeEnabled should be false")
		}
	})

	t.Run("MaxIdleDurationSeconds is IdleTimeout plus the 60s safety margin", func(t *testing.T) {
		t.Parallel()
		policy := buildIdlePolicy(&LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(0)})
		if got := aws.ToInt32(policy.MaxIdleDurationSeconds); got != 180 {
			t.Errorf("MaxIdleDurationSeconds = %d, want 180 (120s + 60s)", got)
		}
	})

	t.Run("IdleTimeout zero still gets the 60s safety margin", func(t *testing.T) {
		t.Parallel()
		policy := buildIdlePolicy(&LifecycleConfig{IdleTimeout: durationPtr(0), SuspendMax: durationPtr(0)})
		if got := aws.ToInt32(policy.MaxIdleDurationSeconds); got != 60 {
			t.Errorf("MaxIdleDurationSeconds = %d, want 60", got)
		}
	})

	t.Run("SuspendedDurationSeconds is fixed at 60 regardless of IdleTimeout when SuspendMax is 0", func(t *testing.T) {
		t.Parallel()
		policy := buildIdlePolicy(&LifecycleConfig{IdleTimeout: durationPtr(45 * time.Minute), SuspendMax: durationPtr(0)})
		if got := aws.ToInt32(policy.SuspendedDurationSeconds); got != 60 {
			t.Errorf("SuspendedDurationSeconds = %d, want 60", got)
		}
	})

	t.Run("SuspendedDurationSeconds is SuspendMax when it exceeds the 60s floor", func(t *testing.T) {
		t.Parallel()
		policy := buildIdlePolicy(&LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(30 * time.Minute)})
		if got := aws.ToInt32(policy.SuspendedDurationSeconds); got != 1800 {
			t.Errorf("SuspendedDurationSeconds = %d, want 1800 (30m)", got)
		}
	})

	t.Run("SuspendedDurationSeconds is floored at 60s when SuspendMax is smaller", func(t *testing.T) {
		t.Parallel()
		policy := buildIdlePolicy(&LifecycleConfig{IdleTimeout: durationPtr(2 * time.Minute), SuspendMax: durationPtr(10 * time.Second)})
		if got := aws.ToInt32(policy.SuspendedDurationSeconds); got != 60 {
			t.Errorf("SuspendedDurationSeconds = %d, want 60 (floored)", got)
		}
	})

	t.Run("sub-second IdleTimeout is rounded, not truncated", func(t *testing.T) {
		t.Parallel()
		policy := buildIdlePolicy(&LifecycleConfig{IdleTimeout: durationPtr(900 * time.Millisecond), SuspendMax: durationPtr(0)})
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
			AuthTokenTTL:  durationPtr(15 * time.Minute),
			IdleTimeout:   durationPtr(0),
			DrainHeadroom: durationPtr(10 * time.Minute),
			SuspendMax:    durationPtr(0),
		},
		ProbeInterval: time.Minute,
	}, client, nil, NewMockvmLedger(ctrl)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNewApp_errorsWithoutDrainHeadroom(t *testing.T) {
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
	}, client, nil, NewMockvmLedger(ctrl))
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestNewApp_errorsWithoutSuspendMax(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	client := NewMockLambdaMicrovmClient(ctrl)
	_, err := NewApp(AppOptions{
		Listen: ":0",
		LifecycleConfig: LifecycleConfig{
			AuthTokenTTL:  durationPtr(15 * time.Minute),
			IdleTimeout:   durationPtr(2 * time.Minute),
			DrainHeadroom: durationPtr(10 * time.Minute),
		},
		ProbeInterval: time.Minute,
	}, client, nil, NewMockvmLedger(ctrl))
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
			AuthTokenTTL:  durationPtr(15 * time.Minute),
			IdleTimeout:   durationPtr(2 * time.Minute),
			DrainHeadroom: durationPtr(10 * time.Minute),
			SuspendMax:    durationPtr(0),
		},
		ProbeInterval: time.Second,
	}, client, nil, NewMockvmLedger(ctrl)); err != nil {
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
