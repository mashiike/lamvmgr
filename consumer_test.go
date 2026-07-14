package lamvmgr

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms/types"
	"go.uber.org/mock/gomock"
)

func TestApp_RunProbeTick(t *testing.T) {
	t.Parallel()

	t.Run("microvm no longer RUNNING: stops probing as gone, never calls the probe endpoint", func(t *testing.T) {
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

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("microvm observed SUSPENDED: always left alone, regardless of ledger state, never terminated", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:probe": "/ping", "lamvmgr:suspend-max": "30m"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateSuspended,
		}, nil)
		// No TerminateMicrovm expectation: gomock fails the test if this call
		// terminates a suspended microvm, whether or not it's reflected in the
		// ledger — native's own SuspendedDurationSeconds is the only recovery
		// path now.

		ledger := NewMockvmLedger(ctrl)
		// No Get/Delete expectation: gomock fails the test if this call
		// consults or mutates the ledger at all for a SUSPENDED observation.

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stopped {
			t.Error("stopped = true, want false")
		}
	})

	t.Run("microvm observed in a transient state: neither reconciled nor evaluated for idle-timeout this tick", func(t *testing.T) {
		t.Parallel()

		cases := []struct {
			name  string
			state types.MicrovmState
		}{
			{"PENDING", types.MicrovmStatePending},
			{"SUSPENDING", types.MicrovmStateSuspending},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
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
					State: tc.state,
				}, nil)
				// No TerminateMicrovm expectation, and no probe endpoint call
				// (callProbe would require a mocked HTTP server): gomock fails
				// the test if a transient state is acted on or evaluated.

				ledger := NewMockvmLedger(ctrl)
				// No Get/TransitionState/ClaimForTermination/ClaimIdleForSuspend/
				// Delete expectation: gomock fails the test if this call
				// consults or mutates the ledger at all for a transient
				// observation.

				app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
				app.ledger = ledger

				stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if stopped {
					t.Error("stopped = true, want false")
				}
			})
		}
	})

	t.Run("microvm no longer exists at all: reconciles the same as terminated, without an extra AWS error surfacing", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(nil, &types.ResourceNotFoundException{Message: aws.String("gone")})

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("probe-less, idle-timeout=0 (one-shot escape hatch): returns immediately, never checks the microvm's live state or the ledger", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:idle-timeout": "0s"},
		}, nil)

		ledger := NewMockvmLedger(ctrl)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("terminating: retried TerminateMicrovm succeeds, deletes the record and stops probing", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateTerminating, Version: "v1"}, true, nil)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateTerminating, "v1").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		// No probe endpoint call and no ledger Get/TransitionState beyond the
		// one above: gomock fails the test if a vmStateTerminating record
		// ever reaches idle-timeout evaluation.
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("terminating: retried TerminateMicrovm fails, leaves the record in place and returns an error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(nil, errors.New("terminate boom"))

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateTerminating, Version: "v1"}, true, nil)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateTerminating, "v1").Return(nil)
		// No Delete/prober.Stop expectation: gomock fails the test if a
		// failed retry still drops the record or tears down the schedule —
		// it must stay in vmStateTerminating for the next tick to retry.

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if stopped {
			t.Error("stopped = true, want false")
		}
	})

	t.Run("terminating: retried TerminateMicrovm reports the microvm already gone, treated as success", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(nil, &types.ResourceNotFoundException{Message: aws.String("gone")})

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateTerminating, Version: "v1"}, true, nil)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateTerminating, "v1").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("terminating: a Healthy probe observation never reaches updateIdleState, so the record cannot be revived to idle", func(t *testing.T) {
		t.Parallel()
		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"status":"Healthy"}`))
		}))
		defer backend.Close()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:probe": "/ping", "lamvmgr:idle-timeout": "1h"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(backend.Listener.Addr().String()),
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)
		// No CreateMicrovmAuthToken expectation: gomock fails the test if the
		// probe endpoint is ever called for a vmStateTerminating record —
		// the terminating intercept must return before the probe-driven
		// dispatch, regardless of what the probe would have reported.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateTerminating, Version: "v1"}, true, nil)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateTerminating, "v1").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		// No TransitionState expectation: gomock fails the test if
		// updateIdleState ever runs against this record and revives it to
		// active/idle.
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober
		app.transport = backend.Client().Transport

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("probe-driven image, no vm record: stops tracking without calling the probe endpoint", func(t *testing.T) {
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
			State: types.MicrovmStateRunning,
		}, nil)
		// No CreateMicrovmAuthToken expectation: gomock fails the test if the
		// terminating intercept's !ok record falls through to
		// runProbeDrivenTick's probe call instead of stopping the tick here.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{}, false, nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("probe-less tick: no vm record, stops tracking without calling the probe endpoint", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		// No CreateMicrovmAuthToken expectation: gomock fails the test if a
		// probe-less tick calls the MicroVM at all.

		ledger := NewMockvmLedger(ctrl)
		// Get is called once, by runProbeTick's own terminating intercept
		// (ahead of the probe-less dispatch): a missing record stops the
		// tick there, so runProbeLessTick's own Get is never reached.
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{}, false, nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("probe-less tick: active state (still serving its request), does nothing", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, LastActivity: time.Now()}, true, nil).Times(2)
		// No ClaimForTermination/TerminateMicrovm expectation: gomock
		// fails the test if an active (in-flight) microvm is terminated.

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stopped {
			t.Error("stopped = true, want false")
		}
	})

	t.Run("probe-less tick: staleなactiveを回収する", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateActive,
			LastActivity: time.Now().Add(-(autoReleaseTimeout + time.Minute)),
			Version:      "v1",
		}, true, nil).Times(2)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateActive, "v1").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("probe-less tick: 未超過のactiveは放置する", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		// No ClaimForTermination/TerminateMicrovm expectation: gomock fails the
		// test if an active record within autoReleaseTimeout is reclaimed.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateActive,
			LastActivity: time.Now().Add(-(autoReleaseTimeout / 2)),
			Version:      "v1",
		}, true, nil).Times(2)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stopped {
			t.Error("stopped = true, want false")
		}
	})

	t.Run("probe-less tick: staleなactiveのclaim競合時はbackoffする", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		// No TerminateMicrovm expectation: gomock fails the test if this call
		// terminates a microvm a concurrent claimant already moved on from.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateActive,
			LastActivity: time.Now().Add(-(autoReleaseTimeout + time.Minute)),
			Version:      "v1",
		}, true, nil).Times(2)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateActive, "v1").Return(errVMRecordClaimLost)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stopped {
			t.Error("stopped = true, want false")
		}
	})

	t.Run("probe-less tick: idle within idle-timeout and drain headroom, does nothing", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:idle-timeout": "1h"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Now(),
			CreatedAt:    time.Now(),
		}, true, nil).Times(2)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stopped {
			t.Error("stopped = true, want false")
		}
	})

	t.Run("probe-less tick: idle past idle-timeout, claims and terminates", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:idle-timeout": "1s"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Now().Add(-time.Hour),
			CreatedAt:    time.Now(),
			Version:      "v4",
		}, true, nil).Times(2)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateIdle, "v4").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("probe-less tick: idle past idle-timeout with suspend-max configured, claims and suspends instead of terminating", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:idle-timeout": "1s", "lamvmgr:suspend-max": "30m"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		client.EXPECT().SuspendMicrovm(gomock.Any(), &lambdamicrovms.SuspendMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.SuspendMicrovmOutput{}, nil)
		// No TerminateMicrovm expectation: gomock fails the test if this call
		// terminates instead of suspending a suspend-max-configured microvm.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Now().Add(-time.Hour),
			CreatedAt:    time.Now(),
			Version:      "v4",
		}, true, nil).Times(2)
		ledger.EXPECT().ClaimIdleForSuspend(gomock.Any(), "arn:api", "vm-1", "v4", gomock.Any()).Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("probe-less tick: idle with insufficient remaining lifetime, terminates even though suspend-max is configured", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:idle-timeout": "1h", "lamvmgr:suspend-max": "30m"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)
		// No SuspendMicrovm expectation: gomock fails the test if this call
		// suspends a microvm whose remaining lifetime is below drain headroom
		// (the early-retirement leg always terminates, regardless of
		// suspend-max — see retireIdle's doc comment).

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Now(),
			CreatedAt:    time.Now().Add(-(microvmMaxLifetimeSeconds*time.Second - 5*time.Minute)),
			Version:      "v4",
		}, true, nil).Times(2)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateIdle, "v4").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("probe-less tick: idle claim lost to a concurrent microvm selection tier 1 acquire while attempting to suspend, backs off", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:idle-timeout": "1s", "lamvmgr:suspend-max": "30m"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		// No SuspendMicrovm/TerminateMicrovm expectation: gomock fails the
		// test if this call acts on a microvm a concurrent MicroVM
		// Selection Tier 1 acquire already claimed.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Now().Add(-time.Hour),
			CreatedAt:    time.Now(),
			Version:      "v4",
		}, true, nil).Times(2)
		ledger.EXPECT().ClaimIdleForSuspend(gomock.Any(), "arn:api", "vm-1", "v4", gomock.Any()).Return(errVMRecordClaimLost)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stopped {
			t.Error("stopped = true, want false")
		}
	})

	t.Run("probe-less tick: idle claim lost to a concurrent microvm selection tier 1 acquire, backs off without terminating", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:idle-timeout": "1s"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		// No TerminateMicrovm expectation: gomock fails the test if this call
		// terminates a microvm a concurrent MicroVM Selection Tier 1 acquire
		// already claimed.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Now().Add(-time.Hour),
			CreatedAt:    time.Now(),
			Version:      "v4",
		}, true, nil).Times(2)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateIdle, "v4").Return(errVMRecordClaimLost)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stopped {
			t.Error("stopped = true, want false")
		}
	})

	t.Run("HealthyBusy: sets active state, does not terminate", func(t *testing.T) {
		t.Parallel()
		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"status":"HealthyBusy"}`))
		}))
		defer backend.Close()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:probe": "/ping", "lamvmgr:idle-timeout": "1s"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(backend.Listener.Addr().String()),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "tok"},
		}, nil)

		ledger := NewMockvmLedger(ctrl)
		// Get is called twice: once by runProbeTick's own terminating
		// intercept (ahead of the probe-driven dispatch), once by
		// updateIdleState itself.
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil).Times(2)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateActive, "v1", gomock.Any()).Return(nil)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.transport = backend.Client().Transport

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stopped {
			t.Error("stopped = true, want false")
		}
	})

	t.Run("Healthy, idle just started: tracks idle but does not terminate yet", func(t *testing.T) {
		t.Parallel()
		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"status":"Healthy"}`))
		}))
		defer backend.Close()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:probe": "/ping", "lamvmgr:idle-timeout": "1h"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(backend.Listener.Addr().String()),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "tok"},
		}, nil)

		ledger := NewMockvmLedger(ctrl)
		// The first Get is runProbeTick's own terminating intercept, ahead of
		// the probe-driven dispatch; the second is updateIdleState's.
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil).Times(2)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateIdle, "v1", gomock.Any()).Return(nil)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateIdle, LastActivity: time.Now(), CreatedAt: time.Now(), Version: "v2"}, true, nil)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.transport = backend.Client().Transport

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stopped {
			t.Error("stopped = true, want false")
		}
	})

	t.Run("Healthy: transitions to idle in the ledger even though it doesn't terminate yet", func(t *testing.T) {
		t.Parallel()
		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"status":"Healthy"}`))
		}))
		defer backend.Close()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:probe": "/ping", "lamvmgr:idle-timeout": "1h"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(backend.Listener.Addr().String()),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "tok"},
		}, nil)

		ledger := NewMockvmLedger(ctrl)
		// The first Get is runProbeTick's own terminating intercept, ahead of
		// the probe-driven dispatch; the second is updateIdleState's.
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil).Times(2)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateIdle, "v1", gomock.Any()).Return(nil)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateIdle, LastActivity: time.Now(), CreatedAt: time.Now(), Version: "v2"}, true, nil)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.transport = backend.Client().Transport

		if _, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("HealthyBusy: does not transition to idle in the ledger", func(t *testing.T) {
		t.Parallel()
		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"status":"HealthyBusy"}`))
		}))
		defer backend.Close()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:probe": "/ping", "lamvmgr:idle-timeout": "1s"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(backend.Listener.Addr().String()),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "tok"},
		}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil).Times(2)
		// Only a TransitionState(..., vmStateActive, ...) expectation: gomock
		// fails the test if runProbeTick instead transitions this microvm to
		// idle while it's still busy.
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateActive, "v1", gomock.Any()).Return(nil)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.transport = backend.Client().Transport

		if _, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("Healthy, idle exceeded IdleTimeout: terminates and stops probing", func(t *testing.T) {
		t.Parallel()
		lastUpdate := time.Now().Add(-2 * time.Hour).Unix()
		body, err := json.Marshal(probeResponse{Status: probeStatusHealthy, TimeOfLastUpdate: &lastUpdate})
		if err != nil {
			t.Fatalf("marshal probe response: %v", err)
		}
		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(body)
		}))
		defer backend.Close()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:probe": "/ping", "lamvmgr:idle-timeout": "1h"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(backend.Listener.Addr().String()),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "tok"},
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		// The first Get is runProbeTick's own terminating intercept, ahead of
		// the probe-driven dispatch; the second is updateIdleState's.
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil).Times(2)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateIdle, "v1", time.Unix(lastUpdate, 0)).Return(nil)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Unix(lastUpdate, 0),
			CreatedAt:    time.Now(),
			Version:      "v3",
		}, true, nil)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateIdle, "v3").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober
		app.transport = backend.Client().Transport

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("probe-less tick: idleのclaim成功後にTerminateMicrovmが失敗するとerrorを返す", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:idle-timeout": "1s"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(nil, errors.New("boom"))

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Now().Add(-time.Hour),
			CreatedAt:    time.Now(),
			Version:      "v4",
		}, true, nil).Times(2)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateIdle, "v4").Return(nil)
		// No Delete/prober.Stop expectation: gomock fails the test if this
		// call drops the record or stops the prober despite TerminateMicrovm
		// having failed — the record must stay in vmStateTerminating for a
		// later tick to retry.
		prober := NewMockprobeScheduler(ctrl)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober

		if _, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("probe-less tick: idleのclaim・Terminate成功後にprober.Stopが失敗するとerrorを返す", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:idle-timeout": "1s"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Now().Add(-time.Hour),
			CreatedAt:    time.Now(),
			Version:      "v4",
		}, true, nil).Times(2)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateIdle, "v4").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(errors.New("boom"))

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober

		if _, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("probe-less tick: idleのclaim・Terminate成功後にDeleteが失敗してもprober.Stopは呼ばれstopped=trueを返す", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:idle-timeout": "1s"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Now().Add(-time.Hour),
			CreatedAt:    time.Now(),
			Version:      "v4",
		}, true, nil).Times(2)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateIdle, "v4").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(errors.New("boom"))
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("probe-less tick: idleのclaim成功後にSuspendMicrovmが失敗するとerrorを返す", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:idle-timeout": "1s", "lamvmgr:suspend-max": "30m"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		client.EXPECT().SuspendMicrovm(gomock.Any(), &lambdamicrovms.SuspendMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(nil, errors.New("boom"))
		// No TerminateMicrovm expectation: gomock fails the test if this call
		// falls back to terminating instead of surfacing the suspend failure.

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Now().Add(-time.Hour),
			CreatedAt:    time.Now(),
			Version:      "v4",
		}, true, nil).Times(2)
		ledger.EXPECT().ClaimIdleForSuspend(gomock.Any(), "arn:api", "vm-1", "v4", gomock.Any()).Return(nil)
		// No prober.Stop expectation: gomock fails the test if this call
		// stops the prober despite SuspendMicrovm having failed, which would
		// leave a live microvm untracked.
		prober := NewMockprobeScheduler(ctrl)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober

		if _, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("probe-less tick: idleのclaim・Suspend成功後にprober.Stopが失敗するとerrorを返す", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:idle-timeout": "1s", "lamvmgr:suspend-max": "30m"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		client.EXPECT().SuspendMicrovm(gomock.Any(), &lambdamicrovms.SuspendMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.SuspendMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Now().Add(-time.Hour),
			CreatedAt:    time.Now(),
			Version:      "v4",
		}, true, nil).Times(2)
		ledger.EXPECT().ClaimIdleForSuspend(gomock.Any(), "arn:api", "vm-1", "v4", gomock.Any()).Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(errors.New("boom"))

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober

		if _, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("Healthy, IdleTimeout zero: terminates on the very first Healthy observation", func(t *testing.T) {
		t.Parallel()
		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"status":"Healthy"}`))
		}))
		defer backend.Close()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:probe": "/ping", "lamvmgr:idle-timeout": "0s"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(backend.Listener.Addr().String()),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "tok"},
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)

		ledger := NewMockvmLedger(ctrl)
		// The first Get is runProbeTick's own terminating intercept, ahead of
		// the probe-driven dispatch; the second is updateIdleState's.
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil).Times(2)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateIdle, "v1", gomock.Any()).Return(nil)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateIdle, LastActivity: time.Now(), CreatedAt: time.Now(), Version: "v7"}, true, nil)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateIdle, "v7").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober
		app.transport = backend.Client().Transport

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("probe-driven tick: idle-timeout=0 は suspend-max>0 でも terminate される(one-shot)", func(t *testing.T) {
		t.Parallel()
		backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"status":"Healthy"}`))
		}))
		defer backend.Close()

		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"lamvmgr:probe": "/ping", "lamvmgr:idle-timeout": "0s", "lamvmgr:suspend-max": "30m"},
		}, nil)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State:    types.MicrovmStateRunning,
			Endpoint: aws.String(backend.Listener.Addr().String()),
		}, nil)
		client.EXPECT().CreateMicrovmAuthToken(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.CreateMicrovmAuthTokenOutput{
			AuthToken: map[string]string{"X-aws-proxy-auth": "tok"},
		}, nil)
		client.EXPECT().TerminateMicrovm(gomock.Any(), &lambdamicrovms.TerminateMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.TerminateMicrovmOutput{}, nil)
		// No SuspendMicrovm expectation: gomock fails the test if idle-timeout=0
		// (one-shot) falls back to suspending instead of terminating just
		// because suspend-max is also configured.

		ledger := NewMockvmLedger(ctrl)
		// The first Get is runProbeTick's own terminating intercept, ahead of
		// the probe-driven dispatch; the second is updateIdleState's.
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil).Times(2)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateIdle, "v1", gomock.Any()).Return(nil)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateIdle, LastActivity: time.Now(), CreatedAt: time.Now(), Version: "v7"}, true, nil)
		ledger.EXPECT().ClaimForTermination(gomock.Any(), "arn:api", "vm-1", vmStateIdle, "v7").Return(nil)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		// No ClaimIdleForSuspend expectation: gomock fails the test if this call
		// suspends instead of terminating a one-shot (idle-timeout=0) microvm.
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{ResourceTagPrefix: "lamvmgr:"})
		app.ledger = ledger
		app.prober = prober
		app.transport = backend.Client().Transport

		stopped, err := app.runProbeTick(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})
}

func TestApp_updateIdleState(t *testing.T) {
	t.Parallel()

	now := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)

	t.Run("record no longer exists: returns a zero vmRecord without transitioning", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{}, false, nil)
		// No TransitionState expectation: gomock fails the test if
		// updateIdleState tries to transition a record that no longer exists.

		app := &App{ledger: ledger}
		rec, err := app.updateIdleState(context.Background(), "arn:api", "vm-1", probeResponse{Status: probeStatusHealthy}, now)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if rec.State == vmStateIdle {
			t.Errorf("State = %q, want anything but %q", rec.State, vmStateIdle)
		}
	})

	t.Run("record already terminating: returns a zero vmRecord without transitioning", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateTerminating, Version: "v1"}, true, nil)
		// No TransitionState expectation: gomock fails the test if
		// updateIdleState revives a record a concurrent tick has already
		// claimed for termination (see the guard's own doc comment).

		app := &App{ledger: ledger}
		rec, err := app.updateIdleState(context.Background(), "arn:api", "vm-1", probeResponse{Status: probeStatusHealthy}, now)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if rec.State == vmStateIdle {
			t.Errorf("State = %q, want anything but %q", rec.State, vmStateIdle)
		}
	})

	t.Run("HealthyBusy sets active state and returns a zero vmRecord", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateActive, "v1", now).Return(nil)

		app := &App{ledger: ledger}
		rec, err := app.updateIdleState(context.Background(), "arn:api", "vm-1", probeResponse{Status: probeStatusHealthyBusy}, now)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if rec.State == vmStateIdle {
			t.Errorf("State = %q, want anything but %q", rec.State, vmStateIdle)
		}
	})

	t.Run("HealthyBusy tolerates a TransitionState failure (DynamoDB TTL cleans it up eventually)", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateActive, "v1", now).Return(errors.New("boom"))

		app := &App{ledger: ledger}
		rec, err := app.updateIdleState(context.Background(), "arn:api", "vm-1", probeResponse{Status: probeStatusHealthyBusy}, now)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if rec.State == vmStateIdle {
			t.Errorf("State = %q, want anything but %q", rec.State, vmStateIdle)
		}
	})

	t.Run("HealthyBusy: transition claim lost to a concurrent claimant, still succeeds without error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateIdle, Version: "v1"}, true, nil)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateIdle, vmStateActive, "v1", now).Return(errVMRecordClaimLost)

		app := &App{ledger: ledger}
		rec, err := app.updateIdleState(context.Background(), "arn:api", "vm-1", probeResponse{Status: probeStatusHealthyBusy}, now)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if rec.State == vmStateIdle {
			t.Errorf("State = %q, want anything but %q", rec.State, vmStateIdle)
		}
	})

	t.Run("Healthy: transition into idle claim lost to a concurrent claimant, returns a zero vmRecord without error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateIdle, "v1", now).Return(errVMRecordClaimLost)
		// No further Get expectation: gomock fails the test if updateIdleState
		// re-reads the record after abandoning a lost claim.

		app := &App{ledger: ledger}
		rec, err := app.updateIdleState(context.Background(), "arn:api", "vm-1", probeResponse{Status: probeStatusHealthy}, now)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if rec.State == vmStateIdle {
			t.Errorf("State = %q, want anything but %q", rec.State, vmStateIdle)
		}
	})

	t.Run("Healthy with TimeOfLastUpdate passes it as the idle candidate and returns the ledger's record", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		unixTS := now.Add(-time.Hour).Unix()
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateIdle, "v1", time.Unix(unixTS, 0)).Return(nil)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateIdle, LastActivity: time.Unix(unixTS, 0), Version: "v2"}, true, nil)

		app := &App{ledger: ledger}
		rec, err := app.updateIdleState(context.Background(), "arn:api", "vm-1", probeResponse{Status: probeStatusHealthy, TimeOfLastUpdate: &unixTS}, now)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !rec.LastActivity.Equal(time.Unix(unixTS, 0)) {
			t.Errorf("LastActivity = %v, want %v", rec.LastActivity, time.Unix(unixTS, 0))
		}
	})

	t.Run("Healthy without TimeOfLastUpdate passes now as the idle candidate", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateIdle, "v1", now).Return(nil)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateIdle, LastActivity: now, Version: "v2"}, true, nil)

		app := &App{ledger: ledger}
		rec, err := app.updateIdleState(context.Background(), "arn:api", "vm-1", probeResponse{Status: probeStatusHealthy}, now)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !rec.LastActivity.Equal(now) {
			t.Errorf("LastActivity = %v, want %v", rec.LastActivity, now)
		}
	})

	t.Run("propagates a TransitionState error on the Healthy path", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{State: vmStateActive, Version: "v1"}, true, nil)
		ledger.EXPECT().TransitionState(gomock.Any(), "arn:api", "vm-1", vmStateActive, vmStateIdle, "v1", now).Return(errVMRecordConflict)

		app := &App{ledger: ledger}
		if _, err := app.updateIdleState(context.Background(), "arn:api", "vm-1", probeResponse{Status: probeStatusHealthy}, now); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestApp_stopProbing(t *testing.T) {
	t.Parallel()

	t.Run("deletes the vm record, then stops the prober", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := &App{ledger: ledger, prober: prober}
		if err := app.stopProbing(context.Background(), "arn:api", "vm-1"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("tolerates a Delete failure and still stops the prober (DynamoDB TTL cleans it up eventually)", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(errors.New("boom"))
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := &App{ledger: ledger, prober: prober}
		if err := app.stopProbing(context.Background(), "arn:api", "vm-1"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

func TestIdleShouldTerminate(t *testing.T) {
	t.Parallel()

	now := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)
	idleTimeout := time.Hour
	drainHeadroom := 10 * time.Minute
	cfg := &LifecycleConfig{IdleTimeout: &idleTimeout, DrainHeadroom: &drainHeadroom}

	cases := []struct {
		name string
		rec  vmRecord
		want bool
	}{
		{
			name: "not idle: never a termination candidate regardless of timers",
			rec: vmRecord{
				State:        vmStateActive,
				LastActivity: now.Add(-2 * idleTimeout),
				CreatedAt:    now.Add(-7 * time.Hour),
			},
			want: false,
		},
		{
			name: "idle, within idle-timeout and drain headroom: not yet",
			rec: vmRecord{
				State:        vmStateIdle,
				LastActivity: now.Add(-idleTimeout / 2),
				CreatedAt:    now,
			},
			want: false,
		},
		{
			name: "idle, idle-timeout reached: terminate",
			rec: vmRecord{
				State:        vmStateIdle,
				LastActivity: now.Add(-idleTimeout),
				CreatedAt:    now,
			},
			want: true,
		},
		{
			name: "idle, within idle-timeout but remaining lifetime below drain headroom: terminate early",
			rec: vmRecord{
				State:        vmStateIdle,
				LastActivity: now,
				CreatedAt:    now.Add(-(microvmMaxLifetimeSeconds*time.Second - drainHeadroom/2)),
			},
			want: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := idleShouldTerminate(tc.rec, cfg, now); got != tc.want {
				t.Errorf("idleShouldTerminate() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestLifecycleManaged(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		probe *string
		idle  time.Duration
		want  bool
	}{
		{"probe set, idle-timeout 0: managed (probe drives idle detection)", aws.String("/ping"), 0, true},
		{"probe set, idle-timeout positive: managed", aws.String("/ping"), time.Minute, true},
		{"probe-less, idle-timeout positive: managed", nil, time.Minute, true},
		{"probe-less, idle-timeout 0: one-shot escape hatch, not managed", nil, 0, false},
		{"probe-less, idle-timeout negative: not managed", nil, -time.Second, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := &LifecycleConfig{Probe: tc.probe, IdleTimeout: durationPtr(tc.idle)}
			if got := lifecycleManaged(cfg); got != tc.want {
				t.Errorf("lifecycleManaged() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestApp_runProbeTickWithSubTicks(t *testing.T) {
	t.Run("stoppedを受けたサブティックで即座にループを抜ける", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)

		runningCall := client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		terminatedCall := client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateTerminated,
		}, nil)
		gomock.InOrder(runningCall, terminatedCall)

		ledger := NewMockvmLedger(ctrl)
		// Get is called twice on the first (RUNNING) sub-tick: once by
		// runProbeTick's own terminating intercept, once by runProbeLessTick
		// itself.
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Now(),
			CreatedAt:    time.Now(),
		}, true, nil).Times(2)
		ledger.EXPECT().Delete(gomock.Any(), "arn:api", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "vm-1").Return(nil)

		app := newTestApp(t, client, AppOptions{ConfigCacheTTL: time.Hour})
		app.ledger = ledger
		app.prober = prober
		app.probeSubTickInterval = time.Millisecond

		app.runProbeTickWithSubTicks(context.Background(), probeTick{ImageName: "api", MicrovmID: "vm-1"})
	})

	t.Run("ctxがキャンセルされたらサブティックのループに入らず即returnする", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).DoAndReturn(
			func(context.Context, *lambdamicrovms.GetMicrovmInput, ...func(*lambdamicrovms.Options)) (*lambdamicrovms.GetMicrovmOutput, error) {
				cancel()
				return &lambdamicrovms.GetMicrovmOutput{State: types.MicrovmStateRunning}, nil
			},
		)

		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "arn:api", "vm-1").Return(vmRecord{
			State:        vmStateIdle,
			LastActivity: time.Now(),
			CreatedAt:    time.Now(),
		}, true, nil).Times(2)

		app := newTestApp(t, client, AppOptions{ConfigCacheTTL: time.Hour})
		app.ledger = ledger
		app.probeSubTickInterval = time.Millisecond

		app.runProbeTickWithSubTicks(ctx, probeTick{ImageName: "api", MicrovmID: "vm-1"})
	})
}
