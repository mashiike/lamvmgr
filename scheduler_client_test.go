package lamvmgr

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/lambdacontext"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"go.uber.org/mock/gomock"
)

// lambdaCtx returns a context carrying a lambdacontext.LambdaContext with
// the given invoked-function ARN, matching what ridge propagates from a
// real Lambda invocation (see lamvmgr.go's Run doc comment).
func lambdaCtx(functionArn string) context.Context {
	return lambdacontext.NewContext(context.Background(), &lambdacontext.LambdaContext{InvokedFunctionArn: functionArn})
}

func TestScheduleName(t *testing.T) {
	t.Parallel()

	t.Run("is deterministic for the same name", func(t *testing.T) {
		t.Parallel()
		if scheduleName("preview-42") != scheduleName("preview-42") {
			t.Error("scheduleName(\"preview-42\") returned different values across calls")
		}
	})

	t.Run("differs across distinct names", func(t *testing.T) {
		t.Parallel()
		a, b := scheduleName("preview-42"), scheduleName("preview-43")
		if a == b {
			t.Errorf("scheduleName(%q) == scheduleName(%q) == %q, want different", "preview-42", "preview-43", a)
		}
	})

	t.Run("has the expected prefix and fits well within EventBridge Scheduler's 64-char Name limit regardless of name length", func(t *testing.T) {
		t.Parallel()
		longName := "a-binding-name-that-uses-the-full-64-character-image-name-budg"
		got := scheduleName(longName)
		if !strings.HasPrefix(got, "lamvmgr-probe-") {
			t.Errorf("scheduleName(%q) = %q, want prefix %q", longName, got, "lamvmgr-probe-")
		}
		if len(got) > 64 {
			t.Errorf("len(scheduleName(%q)) = %d, want <= 64 (EventBridge Scheduler's Name limit)", longName, len(got))
		}
	})
}

func TestEventBridgeProbeScheduler_Start(t *testing.T) {
	t.Parallel()

	t.Run("no existing schedule: creates one, enabled, with a fixed-length safety-net EndDate", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockSchedulerClient(ctrl)
		client.EXPECT().GetSchedule(gomock.Any(), &scheduler.GetScheduleInput{
			Name:      aws.String(scheduleName("preview-42")),
			GroupName: aws.String("lamvmgr"),
		}).Return(nil, &types.ResourceNotFoundException{})
		client.EXPECT().CreateSchedule(gomock.Any(), &scheduler.CreateScheduleInput{
			Name:                  aws.String(scheduleName("preview-42")),
			GroupName:             aws.String("lamvmgr"),
			ScheduleExpression:    aws.String("rate(1 minute)"),
			FlexibleTimeWindow:    &types.FlexibleTimeWindow{Mode: types.FlexibleTimeWindowModeOff},
			ActionAfterCompletion: types.ActionAfterCompletionDelete,
			EndDate:               aws.Time(time.Unix(1000, 0).Add(8 * time.Hour)),
			State:                 types.ScheduleStateEnabled,
			Target: &types.Target{
				Arn:     aws.String("arn:aws:lambda:us-east-1:123456789012:function:my-func"),
				RoleArn: aws.String("arn:aws:iam::123456789012:role/scheduler"),
				Input:   aws.String(`{"name":"preview-42"}`),
			},
		}).Return(&scheduler.CreateScheduleOutput{}, nil)

		s := newEventBridgeProbeScheduler(client, "lamvmgr", "arn:aws:iam::123456789012:role/scheduler", time.Minute, 8*time.Hour)
		s.now = func() time.Time { return time.Unix(1000, 0) }

		ctx := lambdaCtx("arn:aws:lambda:us-east-1:123456789012:function:my-func")
		if err := s.Start(ctx, "preview-42"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("existing ENABLED schedule: no-op", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockSchedulerClient(ctrl)
		client.EXPECT().GetSchedule(gomock.Any(), gomock.Any()).Return(&scheduler.GetScheduleOutput{
			State: types.ScheduleStateEnabled,
		}, nil)
		// No CreateSchedule EXPECT: must not be called.

		s := newEventBridgeProbeScheduler(client, "lamvmgr", "arn:role", time.Minute, 8*time.Hour)
		ctx := lambdaCtx("arn:aws:lambda:us-east-1:123456789012:function:my-func")
		if err := s.Start(ctx, "preview-42"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("a concurrent create for the same binding name is tolerated", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockSchedulerClient(ctrl)
		client.EXPECT().GetSchedule(gomock.Any(), gomock.Any()).Return(nil, &types.ResourceNotFoundException{})
		client.EXPECT().CreateSchedule(gomock.Any(), gomock.Any()).Return(nil, &types.ConflictException{})

		s := newEventBridgeProbeScheduler(client, "lamvmgr", "arn:role", time.Minute, 8*time.Hour)
		ctx := lambdaCtx("arn:aws:lambda:us-east-1:123456789012:function:my-func")
		if err := s.Start(ctx, "preview-42"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("without a lambda invocation context, returns an error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockSchedulerClient(ctrl) // no EXPECT: must not call the API

		s := newEventBridgeProbeScheduler(client, "lamvmgr", "arn:role", time.Minute, 8*time.Hour)
		if err := s.Start(context.Background(), "preview-42"); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestEventBridgeProbeScheduler_Stop(t *testing.T) {
	t.Parallel()

	t.Run("existing schedule: deletes it", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockSchedulerClient(ctrl)
		client.EXPECT().DeleteSchedule(gomock.Any(), &scheduler.DeleteScheduleInput{
			Name:      aws.String(scheduleName("preview-42")),
			GroupName: aws.String("lamvmgr"),
		}).Return(&scheduler.DeleteScheduleOutput{}, nil)

		s := newEventBridgeProbeScheduler(client, "lamvmgr", "arn:role", time.Minute, 8*time.Hour)
		if err := s.Stop(context.Background(), "preview-42"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("a missing schedule is not an error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockSchedulerClient(ctrl)
		client.EXPECT().DeleteSchedule(gomock.Any(), gomock.Any()).Return(nil, &types.ResourceNotFoundException{})

		s := newEventBridgeProbeScheduler(client, "lamvmgr", "arn:role", time.Minute, 8*time.Hour)
		if err := s.Stop(context.Background(), "preview-42"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

func TestEnsureScheduleGroup(t *testing.T) {
	t.Parallel()

	t.Run("group already exists: no-op", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockSchedulerClient(ctrl)
		client.EXPECT().GetScheduleGroup(gomock.Any(), &scheduler.GetScheduleGroupInput{
			Name: aws.String("lamvmgr"),
		}).Return(&scheduler.GetScheduleGroupOutput{}, nil)
		// No CreateScheduleGroup EXPECT: must not be called.

		if err := ensureScheduleGroup(context.Background(), client, "lamvmgr"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("group missing: creates it", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockSchedulerClient(ctrl)
		client.EXPECT().GetScheduleGroup(gomock.Any(), &scheduler.GetScheduleGroupInput{
			Name: aws.String("lamvmgr"),
		}).Return(nil, &types.ResourceNotFoundException{})
		client.EXPECT().CreateScheduleGroup(gomock.Any(), &scheduler.CreateScheduleGroupInput{
			Name: aws.String("lamvmgr"),
		}).Return(&scheduler.CreateScheduleGroupOutput{}, nil)

		if err := ensureScheduleGroup(context.Background(), client, "lamvmgr"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("a concurrent create for the same group name is tolerated", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockSchedulerClient(ctrl)
		client.EXPECT().GetScheduleGroup(gomock.Any(), gomock.Any()).Return(nil, &types.ResourceNotFoundException{})
		client.EXPECT().CreateScheduleGroup(gomock.Any(), gomock.Any()).Return(nil, &types.ConflictException{})

		if err := ensureScheduleGroup(context.Background(), client, "lamvmgr"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("GetScheduleGroup error other than NotFound is propagated", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockSchedulerClient(ctrl)
		client.EXPECT().GetScheduleGroup(gomock.Any(), gomock.Any()).Return(nil, errors.New("boom"))
		// No CreateScheduleGroup EXPECT: must not be called.

		if err := ensureScheduleGroup(context.Background(), client, "lamvmgr"); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("CreateScheduleGroup error other than Conflict is propagated", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockSchedulerClient(ctrl)
		client.EXPECT().GetScheduleGroup(gomock.Any(), gomock.Any()).Return(nil, &types.ResourceNotFoundException{})
		client.EXPECT().CreateScheduleGroup(gomock.Any(), gomock.Any()).Return(nil, errors.New("boom"))

		if err := ensureScheduleGroup(context.Background(), client, "lamvmgr"); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestVerifyScheduleGroupExists(t *testing.T) {
	t.Parallel()

	t.Run("group exists: no error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockSchedulerClient(ctrl)
		client.EXPECT().GetScheduleGroup(gomock.Any(), &scheduler.GetScheduleGroupInput{
			Name: aws.String("lamvmgr"),
		}).Return(&scheduler.GetScheduleGroupOutput{}, nil)

		if err := verifyScheduleGroupExists(context.Background(), client, "lamvmgr"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("group missing: error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockSchedulerClient(ctrl)
		client.EXPECT().GetScheduleGroup(gomock.Any(), gomock.Any()).Return(nil, &types.ResourceNotFoundException{})

		if err := verifyScheduleGroupExists(context.Background(), client, "lamvmgr"); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestRateExpression(t *testing.T) {
	t.Parallel()

	t.Run("singular minute", func(t *testing.T) {
		t.Parallel()
		if got := rateExpression(time.Minute); got != "rate(1 minute)" {
			t.Errorf("got %q, want %q", got, "rate(1 minute)")
		}
	})

	t.Run("plural minutes", func(t *testing.T) {
		t.Parallel()
		if got := rateExpression(5 * time.Minute); got != "rate(5 minutes)" {
			t.Errorf("got %q, want %q", got, "rate(5 minutes)")
		}
	})
}

func TestNormalizeEventBridgeProbeInterval(t *testing.T) {
	t.Parallel()

	t.Run("below the floor is rejected", func(t *testing.T) {
		t.Parallel()
		if _, err := normalizeEventBridgeProbeInterval(context.Background(), 10*time.Second); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	cases := []struct {
		name     string
		interval time.Duration
		want     time.Duration
	}{
		{"exactly the floor", 15 * time.Second, 15 * time.Second},
		{"exactly 20s", 20 * time.Second, 20 * time.Second},
		{"exactly 30s", 30 * time.Second, 30 * time.Second},
		{"between 15s and 20s rounds down to 15s", 17 * time.Second, 15 * time.Second},
		{"between 20s and 30s rounds down to 20s", 25 * time.Second, 20 * time.Second},
		{"between 30s and 1m rounds down to 30s", 45 * time.Second, 30 * time.Second},
		{"exactly one minute is unchanged", time.Minute, time.Minute},
		{"a whole number of minutes is unchanged", 5 * time.Minute, 5 * time.Minute},
		{"a sub-minute remainder above a minute is truncated", 4*time.Minute + 15*time.Second, 4 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := normalizeEventBridgeProbeInterval(context.Background(), tc.interval)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNewEventBridgeProbeScheduler_subMinuteIntervalUsesOneMinuteRate(t *testing.T) {
	t.Parallel()

	s := newEventBridgeProbeScheduler(nil, "lamvmgr", "arn:role", 15*time.Second, 8*time.Hour)
	if s.rateExpr != "rate(1 minute)" {
		t.Errorf("rateExpr = %q, want %q", s.rateExpr, "rate(1 minute)")
	}
}
