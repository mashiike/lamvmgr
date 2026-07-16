package lamvmgr

//go:generate go run go.uber.org/mock/mockgen -source=scheduler_client.go -destination=scheduler_client_mock_test.go -package=lamvmgr

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/aws/aws-lambda-go/lambdacontext"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/scheduler/types"
)

// SchedulerClient is the subset of *scheduler.Client that lamvmgr uses.
// *scheduler.Client satisfies it unmodified; tests substitute a generated
// mock (see the go:generate directive above).
type SchedulerClient interface {
	CreateSchedule(ctx context.Context, params *scheduler.CreateScheduleInput, optFns ...func(*scheduler.Options)) (*scheduler.CreateScheduleOutput, error)
	GetSchedule(ctx context.Context, params *scheduler.GetScheduleInput, optFns ...func(*scheduler.Options)) (*scheduler.GetScheduleOutput, error)
	DeleteSchedule(ctx context.Context, params *scheduler.DeleteScheduleInput, optFns ...func(*scheduler.Options)) (*scheduler.DeleteScheduleOutput, error)
	GetScheduleGroup(ctx context.Context, params *scheduler.GetScheduleGroupInput, optFns ...func(*scheduler.Options)) (*scheduler.GetScheduleGroupOutput, error)
	CreateScheduleGroup(ctx context.Context, params *scheduler.CreateScheduleGroupInput, optFns ...func(*scheduler.Options)) (*scheduler.CreateScheduleGroupOutput, error)
}

var _ SchedulerClient = (*scheduler.Client)(nil)

// eventBridgeProbeScheduler implements probeScheduler by managing one
// EventBridge Schedule per MicroVM, each invoking the currently-running
// Lambda function (resolved from ctx's lambdacontext at Start time — see
// docs/ja/design.md on ridge propagating the invocation ctx) with a
// probeTick JSON payload every rateExpr interval. When the effective probe
// interval (see normalizeEventBridgeProbeInterval) is sub-minute, rateExpr
// is always "rate(1 minute)" — EventBridge Scheduler has no finer unit —
// and each invocation instead probes multiple times internally (see
// App.runProbeTickWithSubTicks); this type has no part in that, it only
// ever creates whole-minute schedules.
type eventBridgeProbeScheduler struct {
	client      SchedulerClient
	groupName   string
	roleArn     string
	rateExpr    string
	maxLifetime time.Duration
	now         func() time.Time
}

// newEventBridgeProbeScheduler returns an eventBridgeProbeScheduler whose
// schedules invoke on a rate expression derived from interval and
// self-delete after maxLifetime, mirroring the platform's own absolute
// MicroVM lifetime cap so a schedule can never outlive every MicroVM it
// could possibly be probing.
//
// interval must already be normalized (see normalizeEventBridgeProbeInterval):
// a whole number of minutes, or a sub-minute value evenly dividing one
// minute. A sub-minute interval still produces a "rate(1 minute)" schedule —
// EventBridge Scheduler's rate() has no finer unit — since sub-minute
// probing happens via App.runProbeTickWithSubTicks looping within each
// invocation, not via a finer schedule.
func newEventBridgeProbeScheduler(client SchedulerClient, groupName, roleArn string, interval, maxLifetime time.Duration) *eventBridgeProbeScheduler {
	outerInterval := max(interval, time.Minute)
	return &eventBridgeProbeScheduler{
		client:      client,
		groupName:   groupName,
		roleArn:     roleArn,
		rateExpr:    rateExpression(outerInterval),
		maxLifetime: maxLifetime,
		now:         time.Now,
	}
}

// eventBridgeProbeIntervalFloor is the smallest probe interval
// normalizeEventBridgeProbeInterval will accept. Below it, achieving the
// requested cadence via App.runProbeTickWithSubTicks would mean looping more
// than 4 times per minute-long invocation, which isn't worth supporting.
const eventBridgeProbeIntervalFloor = 15 * time.Second

// eventBridgeSubMinuteIntervals are the only sub-minute probe intervals
// normalizeEventBridgeProbeInterval can return: the divisors of one minute
// that are at least eventBridgeProbeIntervalFloor, so splitting a
// "rate(1 minute)" schedule's invocation into sub-ticks (see
// App.runProbeTickWithSubTicks) always divides evenly.
var eventBridgeSubMinuteIntervals = []time.Duration{
	15 * time.Second,
	20 * time.Second,
	30 * time.Second,
}

// normalizeEventBridgeProbeInterval adjusts interval to a value
// eventBridgeProbeScheduler and App.runProbeTickWithSubTicks can drive,
// since EventBridge Scheduler's rate() expression supports whole minutes
// only (see rateExpression). It never rejects a value silently — every
// adjustment away from the requested interval is logged as a warning:
//
//   - Below eventBridgeProbeIntervalFloor: rejected outright with an error,
//     rather than adjusted, since it would demand too many sub-ticks per
//     minute to be worth supporting.
//   - From eventBridgeProbeIntervalFloor up to one minute: rounded down to
//     the nearest of eventBridgeSubMinuteIntervals.
//   - One minute or above: truncated to whole minutes, discarding any
//     sub-minute remainder.
func normalizeEventBridgeProbeInterval(ctx context.Context, interval time.Duration) (time.Duration, error) {
	if interval < eventBridgeProbeIntervalFloor {
		return 0, fmt.Errorf("probe interval must be at least %s, got %s", eventBridgeProbeIntervalFloor, interval)
	}
	if interval >= time.Minute {
		effective := interval.Truncate(time.Minute)
		if effective != interval {
			slog.WarnContext(ctx, "probe interval's sub-minute remainder is ignored by eventbridge scheduler's rate() expression", "requested", interval, "effective", effective)
		}
		return effective, nil
	}
	effective := eventBridgeSubMinuteIntervals[0]
	for _, candidate := range eventBridgeSubMinuteIntervals {
		if candidate <= interval {
			effective = candidate
		}
	}
	if effective != interval {
		slog.WarnContext(ctx, "probe interval adjusted down to nearest supported sub-minute value", "requested", interval, "effective", effective)
	}
	return effective, nil
}

// rateExpression converts interval into an EventBridge Scheduler rate()
// expression. interval is assumed to be a positive whole number of
// minutes — see newEventBridgeProbeScheduler, which never calls this with
// anything else.
func rateExpression(interval time.Duration) string {
	minutes := int64(interval / time.Minute)
	unit := "minutes"
	if minutes == 1 {
		unit = "minute"
	}
	return fmt.Sprintf("rate(%d %s)", minutes, unit)
}

// scheduleName returns the EventBridge Schedule name used for name's
// binding: a fixed-length hash of name, not name itself concatenated onto a
// prefix. A binding's name can be up to 64 characters (the same limit
// CreateMicrovmImage's own name enforces — see docs/ja/design.md's
// path-based routing notes), which is already EventBridge Scheduler's own
// Name limit, leaving no room for any prefix at all. Hashing keeps this
// well under the limit regardless of name's length, at the cost of the
// schedule name no longer being human-readable in the console. Truncated to
// 40 hex characters (160 bits): short enough to leave headroom under the
// 64-character limit alongside the "lamvmgr-probe-" prefix, long enough
// that a collision between two different bindings' schedules (which would
// make one silently steal or delete the other's ticks) is not a realistic
// risk.
func scheduleName(name string) string {
	sum := sha256.Sum256([]byte(name))
	return "lamvmgr-probe-" + hex.EncodeToString(sum[:])[:40]
}

// Start implements probeScheduler. It requires ctx to carry a Lambda
// invocation context (see lambdacontext.FromContext) since the schedule's
// target is the currently-invoked Lambda function itself. The schedule is
// keyed by name (the binding), not by any particular MicroVM ID: a binding
// that loses and reprovisions its MicroVM (see envLedger.MarkLost /
// ClaimForProvision) keeps the same schedule throughout, rather than
// leaving an orphaned schedule for the dead MicroVM ID behind — Start's own
// GetSchedule/create-if-missing check already makes a second Start for an
// already-scheduled name a no-op, exactly as intended across that
// transition.
func (s *eventBridgeProbeScheduler) Start(ctx context.Context, name string) error {
	lc, ok := lambdacontext.FromContext(ctx)
	if !ok {
		return errors.New("eventbridge probe scheduler: start requires a lambda invocation context")
	}

	payload, err := json.Marshal(probeTick{Name: name})
	if err != nil {
		return fmt.Errorf("marshal probe tick for %s: %w", name, err)
	}
	scheduleID := scheduleName(name)

	_, err = s.client.GetSchedule(ctx, &scheduler.GetScheduleInput{
		Name:      aws.String(scheduleID),
		GroupName: aws.String(s.groupName),
	})
	if err != nil {
		var notFound *types.ResourceNotFoundException
		if !errors.As(err, &notFound) {
			return fmt.Errorf("get schedule %s: %w", scheduleID, err)
		}
		return s.createSchedule(ctx, scheduleID, lc.InvokedFunctionArn, string(payload))
	}

	return nil
}

// createSchedule creates a fresh, enabled schedule invoking functionArn
// every s.rateExpr, self-deleting after s.maxLifetime — a safety net
// against an orphaned schedule outliving every MicroVM it could be
// probing.
func (s *eventBridgeProbeScheduler) createSchedule(ctx context.Context, name, functionArn, payload string) error {
	_, err := s.client.CreateSchedule(ctx, &scheduler.CreateScheduleInput{
		Name:                  aws.String(name),
		GroupName:             aws.String(s.groupName),
		ScheduleExpression:    aws.String(s.rateExpr),
		FlexibleTimeWindow:    &types.FlexibleTimeWindow{Mode: types.FlexibleTimeWindowModeOff},
		ActionAfterCompletion: types.ActionAfterCompletionDelete,
		EndDate:               aws.Time(s.now().Add(s.maxLifetime)),
		State:                 types.ScheduleStateEnabled,
		Target: &types.Target{
			Arn:     aws.String(functionArn),
			RoleArn: aws.String(s.roleArn),
			Input:   aws.String(payload),
		},
	})
	if err != nil {
		var conflict *types.ConflictException
		if errors.As(err, &conflict) {
			return nil
		}
		return fmt.Errorf("create schedule %s: %w", name, err)
	}
	return nil
}

// Stop implements probeScheduler by deleting name's schedule
// unconditionally, tolerating it already being gone. It deletes rather than
// disables: a disabled schedule never fires again, losing the tick that
// detects a native terminate. A binding later reprovisioned or resumed
// recreates a fresh schedule via startProbing.
func (s *eventBridgeProbeScheduler) Stop(ctx context.Context, name string) error {
	return s.deleteSchedule(ctx, scheduleName(name))
}

// deleteSchedule deletes name, tolerating it already being gone.
func (s *eventBridgeProbeScheduler) deleteSchedule(ctx context.Context, name string) error {
	_, err := s.client.DeleteSchedule(ctx, &scheduler.DeleteScheduleInput{
		Name:      aws.String(name),
		GroupName: aws.String(s.groupName),
	})
	if err != nil {
		var notFound *types.ResourceNotFoundException
		if errors.As(err, &notFound) {
			return nil
		}
		return fmt.Errorf("delete schedule %s: %w", name, err)
	}
	return nil
}

// StopAll implements probeScheduler. A no-op: schedules are AWS resources
// with their own lifecycle, not in-process goroutines to cancel.
func (s *eventBridgeProbeScheduler) StopAll() {}

// ensureScheduleGroup creates groupName in client if it doesn't already
// exist, tolerating the already-exists race from concurrent Lambda cold
// starts — the EventBridge Scheduler analog of ensureTable, called by
// CLI.Run only on Lambda runtime (see AutoEnsure).
func ensureScheduleGroup(ctx context.Context, client SchedulerClient, groupName string) error {
	_, err := client.GetScheduleGroup(ctx, &scheduler.GetScheduleGroupInput{Name: aws.String(groupName)})
	if err == nil {
		return nil
	}
	var notFound *types.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		return fmt.Errorf("get schedule group %s: %w", groupName, err)
	}
	if _, err := client.CreateScheduleGroup(ctx, &scheduler.CreateScheduleGroupInput{Name: aws.String(groupName)}); err != nil {
		var conflict *types.ConflictException
		if errors.As(err, &conflict) {
			return nil
		}
		return fmt.Errorf("create schedule group %s: %w", groupName, err)
	}
	return nil
}

// verifyScheduleGroupExists checks that groupName already exists in client,
// without creating or modifying it — the EventBridge Scheduler analog of
// verifyTableExists, called by CLI.Run only on Lambda runtime when
// AutoEnsure is false.
func verifyScheduleGroupExists(ctx context.Context, client SchedulerClient, groupName string) error {
	if _, err := client.GetScheduleGroup(ctx, &scheduler.GetScheduleGroupInput{Name: aws.String(groupName)}); err != nil {
		return fmt.Errorf("get schedule group %s: %w", groupName, err)
	}
	return nil
}
