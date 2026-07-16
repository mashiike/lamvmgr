package lamvmgr

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms/types"
	"go.uber.org/mock/gomock"
)

func TestApp_RunProbeTick(t *testing.T) {
	t.Parallel()

	t.Run("no env record: stops probing without ever calling the microvm", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{}, false, nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "preview-42").Return(nil)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{Name: "preview-42"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("provisioning/resuming/lost/terminating: left alone, never calls the microvm or the ledger beyond Get", func(t *testing.T) {
		t.Parallel()

		for _, state := range []string{envStateProvisioning, envStateResuming, envStateLost, envStateTerminating} {
			t.Run(state, func(t *testing.T) {
				t.Parallel()
				ctrl := gomock.NewController(t)
				client := NewMockLambdaMicrovmClient(ctrl)

				ledger := NewMockenvLedger(ctrl)
				ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{State: state, MicrovmID: "vm-1", Version: "v1"}, true, nil)

				app := newTestApp(t, client, AppOptions{})
				app.ledger = ledger

				stopped, err := app.runProbeTick(context.Background(), probeTick{Name: "preview-42"})
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if stopped {
					t.Error("stopped = true, want false")
				}
			})
		}
	})

	t.Run("running + microvm no longer exists at all: marks the env lost and stops probing", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(nil, &types.ResourceNotFoundException{Message: aws.String("gone")})

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Version: "v1"}, true, nil)
		ledger.EXPECT().MarkLost(gomock.Any(), "preview-42", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "preview-42").Return(nil)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{Name: "preview-42"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("running + microvm observed TERMINATED: marks the env lost and stops probing", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateTerminated,
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Version: "v1"}, true, nil)
		ledger.EXPECT().MarkLost(gomock.Any(), "preview-42", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "preview-42").Return(nil)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{Name: "preview-42"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("a concurrent claim already reconciling the same loss is not an error, and does not stop the winner's own schedule", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateTerminated,
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Version: "v1"}, true, nil)
		ledger.EXPECT().MarkLost(gomock.Any(), "preview-42", "vm-1").Return(errEnvRecordClaimLost)
		// The schedule is keyed by name, not by the dead MicrovmID: since a
		// concurrent claimant already won and reprovisioned, calling Stop
		// here would tear down that winner's own live schedule instead of
		// leaving nothing behind. prober.Stop must not be called.
		prober := NewMockprobeScheduler(ctrl)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{Name: "preview-42"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("a transient MarkLost error is tolerated, and does not stop probing an unresolved record", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateTerminated,
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Version: "v1"}, true, nil)
		ledger.EXPECT().MarkLost(gomock.Any(), "preview-42", "vm-1").Return(errors.New("boom"))
		// MarkLost's failure means the record's state is unknown/unchanged --
		// it might still be envStateRunning, still pointing at vm-1. Calling
		// Stop here would orphan it: nothing else ever starts a new
		// schedule for a binding that stays RUNNING. prober.Stop must not
		// be called.
		prober := NewMockprobeScheduler(ctrl)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{Name: "preview-42"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("running + microvm observed SUSPENDED: reconciles the ledger to suspended and stops probing", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateSuspended,
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Version: "v1"}, true, nil)
		ledger.EXPECT().TransitionState(gomock.Any(), "preview-42", envStateRunning, envStateSuspended, "v1", gomock.Any()).Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "preview-42").Return(nil)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{Name: "preview-42"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("running + microvm observed SUSPENDED, but a concurrent resume already won the race: backs off without error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateSuspended,
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Version: "v1"}, true, nil)
		ledger.EXPECT().TransitionState(gomock.Any(), "preview-42", envStateRunning, envStateSuspended, "v1", gomock.Any()).Return(errEnvRecordClaimLost)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger

		stopped, err := app.runProbeTick(context.Background(), probeTick{Name: "preview-42"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stopped {
			t.Error("stopped = true, want false")
		}
	})

	t.Run("suspended + microvm observed SUSPENDED: already consistent, still retries stopping the schedule", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateSuspended,
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{State: envStateSuspended, MicrovmID: "vm-1", Version: "v1"}, true, nil)
		// A previous reconcileNativeSuspend's own prober.Stop call may have
		// failed even though its TransitionState succeeded; nothing else
		// ever retries tearing the schedule down for an already-suspended
		// binding, so this tick must.
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "preview-42").Return(nil)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger
		app.prober = prober

		stopped, err := app.runProbeTick(context.Background(), probeTick{Name: "preview-42"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !stopped {
			t.Error("stopped = false, want true")
		}
	})

	t.Run("running + microvm observed RUNNING: consistent, nothing to do", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Version: "v1"}, true, nil)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger

		stopped, err := app.runProbeTick(context.Background(), probeTick{Name: "preview-42"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stopped {
			t.Error("stopped = true, want false")
		}
	})

	t.Run("running + microvm observed in a transient state: neither reconciled nor evaluated this tick", func(t *testing.T) {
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
				client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmOutput{
					State: tc.state,
				}, nil)

				ledger := NewMockenvLedger(ctrl)
				ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Version: "v1"}, true, nil)

				app := newTestApp(t, client, AppOptions{})
				app.ledger = ledger

				stopped, err := app.runProbeTick(context.Background(), probeTick{Name: "preview-42"})
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if stopped {
					t.Error("stopped = true, want false")
				}
			})
		}
	})

	t.Run("GetMicrovm error other than not-found is propagated", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().GetMicrovm(gomock.Any(), gomock.Any()).Return(nil, errors.New("boom"))

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Version: "v1"}, true, nil)

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger

		if _, err := app.runProbeTick(context.Background(), probeTick{Name: "preview-42"}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("ledger Get error is propagated", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{}, false, errors.New("boom"))

		app := newTestApp(t, client, AppOptions{})
		app.ledger = ledger

		if _, err := app.runProbeTick(context.Background(), probeTick{Name: "preview-42"}); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestApp_runProbeTickWithSubTicks(t *testing.T) {
	t.Run("stoppedを受けたサブティックで即座にループを抜ける", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)

		runningCall := client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateRunning,
		}, nil)
		terminatedCall := client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).Return(&lambdamicrovms.GetMicrovmOutput{
			State: types.MicrovmStateTerminated,
		}, nil)
		gomock.InOrder(runningCall, terminatedCall)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Version: "v1"}, true, nil).Times(2)
		ledger.EXPECT().MarkLost(gomock.Any(), "preview-42", "vm-1").Return(nil)
		prober := NewMockprobeScheduler(ctrl)
		prober.EXPECT().Stop(gomock.Any(), "preview-42").Return(nil)

		app := newTestApp(t, client, AppOptions{ConfigCacheTTL: time.Hour})
		app.ledger = ledger
		app.prober = prober
		app.probeSubTickInterval = time.Millisecond

		app.runProbeTickWithSubTicks(context.Background(), probeTick{Name: "preview-42"})
	})

	t.Run("ctxがキャンセルされたらサブティックのループに入らず即returnする", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		client.EXPECT().GetMicrovm(gomock.Any(), &lambdamicrovms.GetMicrovmInput{MicrovmIdentifier: aws.String("vm-1")}).DoAndReturn(
			func(context.Context, *lambdamicrovms.GetMicrovmInput, ...func(*lambdamicrovms.Options)) (*lambdamicrovms.GetMicrovmOutput, error) {
				cancel()
				return &lambdamicrovms.GetMicrovmOutput{State: types.MicrovmStateRunning}, nil
			},
		)

		ledger := NewMockenvLedger(ctrl)
		ledger.EXPECT().Get(gomock.Any(), "preview-42").Return(envRecord{State: envStateRunning, MicrovmID: "vm-1", Version: "v1"}, true, nil)

		app := newTestApp(t, client, AppOptions{ConfigCacheTTL: time.Hour})
		app.ledger = ledger
		app.probeSubTickInterval = time.Millisecond

		app.runProbeTickWithSubTicks(ctx, probeTick{Name: "preview-42"})
	})
}
