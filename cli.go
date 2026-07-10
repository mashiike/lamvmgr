package lamvmgr

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"github.com/alecthomas/kong"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/fatih/color"
	"github.com/fujiwara/ridge"
	"github.com/fujiwara/sloghandler"
	"github.com/guregu/dynamo/v2"
)

// CLI defines the command-line interface.
type CLI struct {
	// Color enables ANSI color output in logs.
	Color bool `name:"color" help:"Enable color output." default:"true" env:"LAMVMGR_COLOR"`
	// LogFormat selects the log encoding: "text" or "json".
	LogFormat string `name:"log-format" help:"Log format (text or json)." default:"text" env:"LAMVMGR_LOG_FORMAT"`
	// LogLevel is the minimum level of logs to emit.
	LogLevel string `name:"log-level" help:"Log level (debug, info, warn, error)." default:"info" enum:"debug,info,warn,error" env:"LAMVMGR_LOG_LEVEL"`

	// AutoEnsure controls how Run brings up the AWS resources it depends on
	// at startup: DynamoDBTable, and — only on Lambda runtime, since
	// localProbeScheduler never touches EventBridge Scheduler — the
	// SchedulerGroupName schedule group. true (default) creates each
	// resource if needed (see ensureTable, ensureScheduleGroup); false
	// only verifies each already exists (see verifyTableExists,
	// verifyScheduleGroupExists), for deployments where they're managed by
	// IaC instead. Either way, Run fails if a resource doesn't end up
	// existing — see Run's own doc comment.
	AutoEnsure bool `name:"auto-ensure" negatable:"" help:"Create AWS resources lamvmgr depends on at startup (the DynamoDB table, and on Lambda runtime, the EventBridge Scheduler schedule group). Disable for IaC-managed deployments; existence is still verified either way." default:"true" env:"LAMVMGR_AUTO_ENSURE"`

	AppOptions

	// Version prints version information and exits.
	Version kong.VersionFlag `help:"Print version information and quit"`
}

// Run runs the App configured by cli's flags until ctx is canceled.
//
// SchedulerRoleArn is intentionally not validated here even though
// probe-driven idle detection needs it: whether any image will ever have
// Probe configured is per-image AWS tag data, unknowable at startup, so
// it's left to fail lazily at the point it's actually used (CreateSchedule
// rejects an empty role ARN with a clear error) — see AppOptions'  doc
// comment.
//
// DynamoDBTable is required: Run fails if it doesn't exist and can't be
// created (see AutoEnsure, ensureTable, verifyTableExists) —
// lamvmgr has no fallback path for probe-driven idle detection without it.
// On Lambda runtime, the SchedulerGroupName schedule group is equally
// required (see ensureScheduleGroup, verifyScheduleGroupExists); off Lambda,
// ridge.OnLambdaRuntime is false and localProbeScheduler never uses
// EventBridge Scheduler, so the group is left untouched.
func (cli *CLI) Run(ctx context.Context) error {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		return fmt.Errorf("load aws config: %w", err)
	}
	client := lambdamicrovms.NewFromConfig(awsCfg)
	schedulerClient := scheduler.NewFromConfig(awsCfg)
	db := dynamo.New(awsCfg)

	if cli.AutoEnsure {
		if err := ensureTable(ctx, db, cli.DynamoDBTable); err != nil {
			return fmt.Errorf("ensure dynamodb table: %w", err)
		}
		if ridge.OnLambdaRuntime() {
			if err := ensureScheduleGroup(ctx, schedulerClient, cli.SchedulerGroupName); err != nil {
				return fmt.Errorf("ensure scheduler group: %w", err)
			}
		}
	} else {
		if err := verifyTableExists(ctx, db, cli.DynamoDBTable); err != nil {
			return fmt.Errorf("verify dynamodb table: %w", err)
		}
		if ridge.OnLambdaRuntime() {
			if err := verifyScheduleGroupExists(ctx, schedulerClient, cli.SchedulerGroupName); err != nil {
				return fmt.Errorf("verify scheduler group: %w", err)
			}
		}
	}
	ledger := newDynamoVMLedger(db.Table(cli.DynamoDBTable))

	app, err := NewApp(cli.AppOptions, client, schedulerClient, ledger)
	if err != nil {
		return fmt.Errorf("new app: %w", err)
	}
	return app.Run(ctx)
}

// parseCLI parses the command-line arguments and returns the parsed CLI struct.
func parseCLI(args []string, opts ...kong.Option) (*CLI, *kong.Context, error) {
	var cli CLI

	baseOpts := []kong.Option{
		kong.Name("lamvmgr"),
		kong.Description("lamvmgr is a lifecycle manager for AWS Lambda MicroVMs."),
		kong.UsageOnError(),
		kong.Vars{"version": Version},
	}

	parser, err := kong.New(&cli, append(baseOpts, opts...)...)
	if err != nil {
		return nil, nil, err
	}

	kctx, err := parser.Parse(args)
	if err != nil {
		return nil, nil, err
	}

	return &cli, kctx, nil
}

// Run runs the lamvmgr application with the given context, command-line arguments, and output writers.
func Run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	cli, kctx, err := parseCLI(args,
		kong.Writers(stdout, stderr),
		kong.BindTo(ctx, (*context.Context)(nil)),
	)
	if err != nil {
		return reportFatal(stderr, err)
	}
	logger, err := newLogger(cli, stderr)
	if err != nil {
		return reportFatal(stderr, err)
	}
	slog.SetDefault(logger)
	slog.Debug("parsed CLI arguments", "args", args, "cli", cli)

	if err := kctx.Run(); err != nil {
		slog.Error(err.Error())
		return 1
	}
	return 0
}

// reportFatal logs err to stderr and returns the exit code Run should
// return for a fatal CLI error.
//
// It reports via slog rather than fmt.Fprintln because no configured
// logger exists yet at the call sites that use it (parseCLI/newLogger
// failures precede slog.SetDefault in Run) — slog.Handler.Handle write
// failures are, by design of the log/slog package, best-effort and not
// surfaced as an error to the caller.
func reportFatal(stderr io.Writer, err error) int {
	slog.New(slog.NewTextHandler(stderr, nil)).Error(err.Error())
	return 1
}

// newLogger builds the default logger from cli's flags, writing to w.
//
// Returns an error if cli.LogLevel is rejected by slog.LevelVar.UnmarshalText
// despite kong's enum tag having already validated it — kept as an error
// rather than assumed impossible, so a mismatch between the enum tag and
// slog's accepted level names surfaces as a normal startup failure.
func newLogger(cli *CLI, w io.Writer) (*slog.Logger, error) {
	color.NoColor = !cli.Color
	logLevel := new(slog.LevelVar)
	if err := logLevel.UnmarshalText([]byte(cli.LogLevel)); err != nil {
		return nil, fmt.Errorf("log level %q rejected despite kong enum validation: %w", cli.LogLevel, err)
	}

	var handler slog.Handler
	switch cli.LogFormat {
	case "json":
		handler = slog.NewJSONHandler(w, &slog.HandlerOptions{Level: logLevel})
	default:
		handler = sloghandler.NewLogHandler(w, &sloghandler.HandlerOptions{
			Color: cli.Color,
			HandlerOptions: slog.HandlerOptions{
				Level: logLevel,
			},
		})
	}
	return slog.New(handler), nil
}
