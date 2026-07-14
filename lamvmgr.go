// Package lamvmgr provides an application for managing AWS Lambda MicroVMs.
package lamvmgr

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms/types"
	"github.com/fujiwara/ridge"
	"github.com/oklog/ulid/v2"
)

// microvmRunningPollInterval is how often acquireMicrovm polls GetMicrovm
// while waiting for a newly started MicroVM to reach the RUNNING state.
const microvmRunningPollInterval = 500 * time.Millisecond

// minAuthTokenTTL guards against an AuthTokenTTL that rounds down to 0
// minutes once converted to CreateMicrovmAuthToken's ExpirationInMinutes.
// There is no corresponding max check: AWS itself caps ExpirationInMinutes
// at 60 minutes and rejects the request, so createAuthToken just wraps that
// error.
const minAuthTokenTTL = time.Minute

// headerProxyAuth is the header name CreateMicrovmAuthTokenOutput.AuthToken
// is keyed by, and the header ReverseProxy must set on requests forwarded to
// a MicroVM endpoint (see createAuthToken, ServeHTTP's Director).
const headerProxyAuth = "X-aws-proxy-auth"

// internalProbePath is the path ServeHTTP recognizes as lamvmgr's own
// probe-tick API (see buildRequest's invoke fallback, ServeHTTP's dispatch).
const internalProbePath = "/internal/probe"

// headerInternalToken is the header buildRequest's invoke fallback sets to
// App.internalToken, and ServeHTTP's dispatch checks against it.
const headerInternalToken = "X-Lamvmgr-Internal-Token"

// AppOptions holds NewApp's parameters. It is meant to be embedded directly
// into CLI so kong parses these fields as top-level flags.
type AppOptions struct {
	// DomainSuffix is the hostname suffix ServeHTTP strips from an incoming
	// request's Host to resolve the MicroVM image name, e.g. "example.com"
	// resolves "api.example.com" to image "api". Modeled after
	// fujiwara/lamux's domain-suffix convention.
	DomainSuffix string `name:"domain-suffix" required:"" help:"Hostname suffix stripped to resolve the MicroVM image name (e.g. example.com for <image>.example.com)." env:"LAMVMGR_DOMAIN_SUFFIX"`

	// LifecycleConfig holds lamvmgr's default per-field settings, embedded
	// so kong parses its fields as top-level --default-* flags (see each
	// field's own struct tag for its name/help text). Each image's own AWS
	// tags (see LifecycleConfig.ApplyTags) override these per field. Nil
	// (the zero value for these pointer fields) means no default is set,
	// except AuthTokenTTL which must always resolve to a value since
	// CreateMicrovmAuthToken requires an expiration.
	LifecycleConfig `embed:"" prefix:"default-" envprefix:"LAMVMGR_DEFAULT_"`

	// ResourceTagPrefix is prepended to each LifecycleConfig field's
	// lamvmgrtag name to form the AWS tag key read from a MicroVM image,
	// e.g. prefix "lamvmgr:" and lamvmgrtag "probe" reads tag
	// "lamvmgr:probe".
	ResourceTagPrefix string `name:"resource-tag-prefix" help:"Prefix prepended to LifecycleConfig field names to form the AWS tag keys read from a MicroVM image." default:"lamvmgr:" env:"LAMVMGR_RESOURCE_TAG_PREFIX"`

	// ConfigCacheTTL is how long a per-image LifecycleConfig, once resolved
	// from that image's AWS tags, is cached before being re-resolved.
	ConfigCacheTTL time.Duration `name:"config-cache-ttl" help:"How long to cache a per-image LifecycleConfig resolved from AWS tags before re-resolving it." default:"5m" env:"LAMVMGR_CONFIG_CACHE_TTL"`

	// NotFoundCacheTTL is how long an image name that was not found
	// (ErrImageNotFound) is cached before being re-resolved, independently of
	// ConfigCacheTTL.
	NotFoundCacheTTL time.Duration `name:"not-found-cache-ttl" help:"How long to cache an image name that was not found before re-resolving it." default:"10s" env:"LAMVMGR_NOT_FOUND_CACHE_TTL"`

	// ProbeInterval is how often runProbeTick fires for a MicroVM that has a
	// tick (cfg.Probe set, or a positive cfg.IdleTimeout). Fixed
	// application-wide (not per-image):
	// startProbingIfConfigured logs a warning when a resolved
	// LifecycleConfig's IdleTimeout is positive but smaller than
	// ProbeInterval (see idleTimeoutBelowProbeInterval), since idle detection
	// only advances once per tick. Must be positive; NewApp itself accepts
	// any positive value, but on Lambda runtime Run additionally normalizes
	// it (see normalizeEventBridgeProbeInterval) to what EventBridge
	// Scheduler's rate() expression can drive, since it has no unit finer
	// than a minute.
	ProbeInterval time.Duration `name:"probe-interval" help:"How often a probe-configured MicroVM is probed. On Lambda runtime, adjusted to the nearest value EventBridge Scheduler can drive (whole minutes, or one of 15s/20s/30s below a minute)." default:"1m" env:"LAMVMGR_PROBE_INTERVAL"`

	// SchedulerGroupName is the EventBridge Scheduler schedule group probe
	// schedules are created in.
	SchedulerGroupName string `name:"scheduler-group-name" help:"EventBridge Scheduler schedule group for probe schedules." default:"lamvmgr" env:"LAMVMGR_SCHEDULER_GROUP_NAME"`

	// SchedulerRoleArn is the IAM role EventBridge Scheduler assumes to
	// invoke this Lambda function for probe ticks. Required only on Lambda
	// runtime when at least one image has Probe configured; validated
	// lazily (by CreateSchedule itself) rather than required here, so
	// deployments that never use Probe don't need to set it.
	SchedulerRoleArn *string `name:"scheduler-role-arn" help:"IAM role ARN EventBridge Scheduler assumes to invoke this function for probe ticks." env:"LAMVMGR_SCHEDULER_ROLE_ARN"`

	// DynamoDBTable is the table lamvmgr's own per-MicroVM ledger records
	// live in (see vmRecord). CLI.Run ensures it exists (see ensureTable)
	// before starting the App.
	DynamoDBTable string `name:"dynamodb-table" help:"DynamoDB table for lamvmgr's own records (idle tracking)." default:"lamvmgr" env:"LAMVMGR_DYNAMODB_TABLE"`

	// Listen is the address ridge listens on when running outside Lambda.
	// Ignored on Lambda runtime. 仮: flag name/default are provisional.
	Listen string `name:"listen" help:"Address to listen on when running locally (non-Lambda)." default:":8080" env:"LAMVMGR_LISTEN"`

	// Prefix is the path prefix ridge matches/strips. 仮: flag name is
	// provisional.
	Prefix string `name:"prefix" help:"Path prefix for the HTTP handler." default:"" env:"LAMVMGR_PREFIX"`
}

// App is lamvmgr's main application.
type App struct {
	opts   AppOptions
	client LambdaMicrovmClient
	ridge  *ridge.Ridge

	configs *imageConfigCache

	schedulerClient SchedulerClient
	probeInterval   time.Duration

	// probeSubTickInterval is 0 unless Run is on Lambda runtime and
	// normalizeEventBridgeProbeInterval resolved probeInterval to a
	// sub-minute value, in which case it's that effective value: the
	// interval runProbeTickWithSubTicks sleeps between the extra probes it
	// runs within a single EventBridge-triggered invocation, to sample
	// faster than EventBridge Scheduler's whole-minute rate() floor allows.
	probeSubTickInterval time.Duration

	// ledger tracks every MicroVM's lifecycle state — the source of truth for
	// idle detection on both probe-configured and probe-less images (see
	// runProbeLessTick), for MicroVM Selection Tier 1/MicroVM Selection
	// Tier 2 placement's candidate search (see
	// acquireIdleMicrovm/acquireSuspendedMicrovm), and for enforcing
	// LifecycleConfig.MaxConcurrency — both derived from a single
	// vmLedger.List call in acquireMicrovm. NewApp requires it non-nil.
	ledger vmLedger

	// prober is nil until Run selects and constructs an implementation
	// (eventBridgeProbeScheduler on Lambda, reconcileScheduler otherwise) —
	// see Run's doc comment for why this can't happen in NewApp.
	//
	// On Lambda, tick delivery is still per-VM: startProbingIfConfigured
	// calls Start for any image with cfg.Probe set or a positive
	// cfg.IdleTimeout (skipped for the probe-less, IdleTimeout<=0 one-shot
	// case — see lifecycleManaged), and runProbeTick's reconcile/retire
	// paths call Stop once a MicroVM no longer needs one. Off Lambda,
	// reconcileScheduler makes Start/Stop no-ops: every ledger record is
	// swept every round regardless of who placed it, so there is no
	// per-VM tick to start or stop — lifecycleManaged's guard inside
	// runProbeTick itself is what keeps a one-shot image untouched instead.
	prober probeScheduler

	// pollInterval is waitForRunning's poll interval. It defaults to
	// microvmRunningPollInterval; tests shrink it to avoid waiting on a
	// real timer.
	pollInterval time.Duration

	// transport is the ReverseProxy's RoundTripper. Nil (the production
	// default) makes httputil.ReverseProxy fall back to
	// http.DefaultTransport; tests substitute a transport that trusts a
	// local httptest.Server's certificate.
	transport http.RoundTripper

	// internalToken authenticates buildRequest's synthetic invoke-fallback
	// request (see its doc comment) as having originated in this process,
	// rather than from an external caller forging a bare Host equal to
	// opts.DomainSuffix: NewApp generates it fresh from crypto/rand, and it
	// never appears in configuration or in the EventBridge Scheduler payload
	// that triggers the invocation, so only code running inside this process
	// can ever produce a request carrying it.
	internalToken string
}

// NewApp creates an App that resolves MicroVM images and their
// LifecycleConfig via client, and reverse-proxies requests to on-demand
// MicroVMs.
//
// It also creates the ridge.Ridge instance (shared by both local and Lambda
// runs via Run) with App itself as the Mux.
//
// schedulerClient backs probe-driven idle detection on Lambda (see
// probeScheduler, runProbeTick); it may be nil if no image will ever have
// Probe configured, since it's only touched lazily on that path. ledger must
// be non-nil — see App.ledger's own doc comment.
//
// Returns an error if ledger is nil, if opts.AuthTokenTTL, opts.IdleTimeout,
// opts.DrainHeadroom, or opts.SuspendMax is nil, if opts.ProbeInterval isn't
// positive, or if generating App.internalToken fails: createAuthToken relies
// on every LifecycleConfig it sees having a non-nil AuthTokenTTL, runProbeTick
// and buildIdlePolicy rely on a non-nil IdleTimeout (zero is a valid value —
// see LifecycleConfig.IdleTimeout's own doc comment) to ever terminate a
// probe-configured MicroVM, acquireMicrovm's MicroVM Selection Tier
// 1/MicroVM Selection Tier 2 placement rely on a non-nil DrainHeadroom to
// guard idle/suspended MicroVM reuse, buildIdlePolicy and MicroVM Selection
// Tier 2 placement rely on a non-nil SuspendMax (zero
// disables the suspend stage — see LifecycleConfig.SuspendMax's own doc
// comment), and a crypto/rand failure at startup is an unrecoverable
// environment fault. kong's default:"15m"/default:"2m"/default:"1m"/
// default:"10m"/default:"0" tags guarantee the first four for CLI-driven
// callers; callers constructing AppOptions directly must set them
// themselves.
//
// opts.ProbeInterval isn't required to be a whole number of minutes here:
// that constraint only applies to eventBridgeProbeScheduler (EventBridge
// Scheduler's rate() has no finer unit), so Run enforces it lazily — via
// normalizeEventBridgeProbeInterval — only when actually constructing that
// scheduler on Lambda runtime. reconcileScheduler has no such restriction.
func NewApp(opts AppOptions, client LambdaMicrovmClient, schedulerClient SchedulerClient, ledger vmLedger) (*App, error) {
	if opts.AuthTokenTTL == nil {
		return nil, errors.New("lamvmgr: AppOptions.AuthTokenTTL must be set")
	}
	if opts.IdleTimeout == nil {
		return nil, errors.New("lamvmgr: AppOptions.IdleTimeout must be set")
	}
	if opts.DrainHeadroom == nil {
		return nil, errors.New("lamvmgr: AppOptions.DrainHeadroom must be set")
	}
	if opts.SuspendMax == nil {
		return nil, errors.New("lamvmgr: AppOptions.SuspendMax must be set")
	}
	if opts.ProbeInterval <= 0 {
		return nil, fmt.Errorf("lamvmgr: AppOptions.ProbeInterval must be positive, got %s", opts.ProbeInterval)
	}
	if ledger == nil {
		return nil, errors.New("lamvmgr: ledger must be set")
	}
	internalToken, err := generateInternalToken()
	if err != nil {
		return nil, fmt.Errorf("lamvmgr: generate internal token: %w", err)
	}

	a := &App{
		opts:            opts,
		client:          client,
		schedulerClient: schedulerClient,
		ledger:          ledger,
		probeInterval:   opts.ProbeInterval,
		configs:         newImageConfigCache(client, &opts.LifecycleConfig, opts.ResourceTagPrefix, opts.ConfigCacheTTL, opts.NotFoundCacheTTL),
		pollInterval:    microvmRunningPollInterval,
		internalToken:   internalToken,
	}
	a.ridge = ridge.New(opts.Listen, opts.Prefix, a)
	a.ridge.RequestBuilder = a.buildRequest
	return a, nil
}

// generateInternalToken returns a fresh 32-byte value from crypto/rand,
// hex-encoded, for App.internalToken.
func generateInternalToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("read random bytes: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// buildRequest is ridge's RequestBuilder. It delegates to ridge.NewRequest,
// falling back to a synthetic POST to internalProbePath carrying the raw
// event as its body when the payload isn't shaped like an HTTP-triggered
// event: ridge.NewRequest returns an error whenever the resulting method or
// URL path would be empty (e.g. a bare Invoke from an EventBridge Scheduler
// target has no httpMethod/path), so any error from it is treated as that
// case here. The synthetic request's Host is opts.DomainSuffix and it
// carries headerInternalToken set to a.internalToken, which is what lets
// ServeHTTP's dispatch (see its own doc comment) recognize it as lamvmgr's
// own probe tick rather than a request an external caller could forge.
//
// The synthetic request's URL.Path is prefixed with opts.Prefix (trimmed of
// any trailing slash): ridge's Lambda handler dispatches through
// http.StripPrefix(opts.Prefix, ...) before this request ever reaches
// ServeHTTP, so without the prefix here a non-empty opts.Prefix would make
// ridge's own mux fail to route the synthetic request at all.
func (a *App) buildRequest(event json.RawMessage) (*http.Request, error) {
	req, err := ridge.NewRequest(event)
	if err == nil {
		return req, nil
	}
	synthetic := &http.Request{
		Method: http.MethodPost,
		Host:   a.opts.DomainSuffix,
		URL:    &url.URL{Path: strings.TrimSuffix(a.opts.Prefix, "/") + internalProbePath},
		Header: make(http.Header),
		Body:   io.NopCloser(bytes.NewReader(event)),
	}
	synthetic.Header.Set(headerInternalToken, a.internalToken)
	return synthetic, nil
}

// ServeHTTP first checks whether the request's effective Host (see
// requestHost) is bare opts.DomainSuffix with no image name in front of it —
// resolveImageName treats that as a dead namespace, since no image can ever
// have an empty name, so ServeHTTP claims it as lamvmgr's own internal API
// instead. That API currently has one route: a POST to internalProbePath
// carrying headerInternalToken equal to a.internalToken (see buildRequest's
// invoke fallback), dispatched to handleProbeTick. Any other path, method,
// or an incorrect/missing token gets the same generic 404 as an unresolvable
// image Host below (see respondError's doc comment) — an external caller
// can't distinguish "no such internal route" from "no such image".
//
// For every other Host, ServeHTTP resolves the target MicroVM image and its
// LifecycleConfig, then checks cfg.Trigger (see resolveTrigger): a
// non-TriggerHTTP image gets the same generic 404 as an unresolvable image
// name below, before ServeHTTP ever attempts to acquire a MicroVM for it.
// Otherwise it acquires a running MicroVM for the image, reverse-proxies the
// request to that MicroVM's endpoint, and — when cfg.Probe is unset, since
// idle is then judged by in-flight requests only — hands the MicroVM off to
// finishProbeLessRequest afterward (idle standby, immediate terminate for
// cfg.IdleTimeout 0, or immediate terminate if the proxy's ErrorHandler
// observed the backend itself fail — see its own inline doc below — rather
// than a client aborting the request). When cfg.Probe is set instead,
// acquireMicrovm has already started probe-driven idle detection (see
// probeScheduler, runProbeTick), which makes its own idle-timeout/terminate
// decision independently of this request, so a backend failure there is left
// for the next probe tick to observe rather than acted on here.
func (a *App) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	if requestHost(r) == a.opts.DomainSuffix {
		if r.URL.Path == internalProbePath && r.Method == http.MethodPost &&
			subtle.ConstantTimeCompare([]byte(r.Header.Get(headerInternalToken)), []byte(a.internalToken)) == 1 {
			a.handleProbeTick(w, r)
			return
		}
		a.respondError(ctx, w, http.StatusNotFound, "internal api: no matching route", fmt.Errorf("no matching internal api route for %s %s", r.Method, r.URL.Path), "method", r.Method, "path", r.URL.Path)
		return
	}

	slog.InfoContext(ctx, "access", "method", r.Method, "path", r.URL.Path, "remote_addr", r.RemoteAddr)

	imageName, err := resolveImageName(r, a.opts.DomainSuffix)
	if err != nil {
		// Deliberately 404, not 400: a distinct status for "malformed host"
		// vs. "well-formed host, no such image" (below) would let an
		// attacker probing arbitrary subdomains learn which image names
		// exist. Both cases now look identical from the outside.
		a.respondError(ctx, w, http.StatusNotFound, "resolve image name", err, "host", r.Host)
		return
	}

	cfg, imageArn, err := a.configs.Get(ctx, imageName)
	if err != nil {
		if errors.Is(err, ErrImageNotFound) {
			a.respondError(ctx, w, http.StatusNotFound, "image not found", err, "image", imageName)
			return
		}
		a.respondError(ctx, w, http.StatusBadGateway, "resolve lifecycle config", err, "image", imageName)
		return
	}

	if trigger := resolveTrigger(ctx, cfg); trigger != TriggerHTTP {
		a.respondError(ctx, w, http.StatusNotFound, "image not enabled for http trigger", fmt.Errorf("image %s trigger is %q, not http", imageName, trigger), "image", imageName)
		return
	}

	endpoint, microvmID, err := a.acquireMicrovm(ctx, imageName, imageArn, cfg)
	if err != nil {
		if errors.Is(err, errMaxConcurrencyExceeded) {
			a.respondError(ctx, w, http.StatusTooManyRequests, "max concurrency exceeded", err, "image", imageName)
			return
		}
		a.respondError(ctx, w, http.StatusBadGateway, "acquire microvm", err, "image", imageName)
		return
	}
	var served, backendFailed bool
	if cfg.Probe == nil {
		defer func() {
			cleanupCtx := context.WithoutCancel(ctx)
			if served {
				a.finishProbeLessRequest(cleanupCtx, imageArn, microvmID, cfg, backendFailed)
				return
			}
			a.terminateFailedAcquisition(cleanupCtx, imageArn, microvmID)
		}()
	}

	token, err := a.createAuthToken(ctx, microvmID, cfg)
	if err != nil {
		a.respondError(ctx, w, http.StatusBadGateway, "create auth token", err, "microvm_id", microvmID)
		return
	}

	target, err := parseMicrovmEndpoint(endpoint)
	if err != nil {
		a.respondError(ctx, w, http.StatusBadGateway, "invalid microvm endpoint", err, "endpoint", endpoint)
		return
	}

	proxy := &httputil.ReverseProxy{
		Director: func(req *http.Request) {
			req.URL.Scheme = target.Scheme
			req.URL.Host = target.Host
			req.Host = target.Host
			req.Header.Set(headerProxyAuth, token)
		},
		Transport: a.transport,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() != nil || errors.Is(err, context.Canceled) {
				return
			}
			backendFailed = true
			a.respondError(r.Context(), w, http.StatusBadGateway, "proxy to microvm backend failed", err, "microvm_id", microvmID)
		},
	}
	proxy.ServeHTTP(w, r)
	served = true
}

// finishProbeLessRequest is ServeHTTP's post-response disposition for a
// probe-less MicroVM (cfg.Probe unset), called once proxying has completed.
// cfg.IdleTimeout 0 (the oneshot-equivalent configuration — see
// LifecycleConfig.IdleTimeout's own doc comment) or backendFailed (the
// proxy's ErrorHandler observed the MicroVM itself fail — see ServeHTTP's own
// doc comment) terminates the MicroVM immediately, matching lamvmgr's
// pre-idle-standby behavior; a MicroVM whose backend just failed must not be
// handed back to MicroVM Selection Tier 1 placement (see acquireIdleMicrovm)
// for a future request to fail against again. That immediate termination
// goes through claimAndTerminate — the same claim-before-act path
// runProbeTick's terminate cases use — rather than an unconditional
// terminate-then-delete: a MicroVM whose TerminateMicrovm call fails must
// stay tracked in the ledger (as vmStateTerminating) instead of the record
// vanishing while the MicroVM keeps running untracked. Who retries depends
// on the image: for a lifecycle-managed image (the backendFailed case here)
// the next tick routes the record back into claimAndTerminate, but a
// one-shot image (IdleTimeout <= 0) has no tick at all — runProbeTick skips
// !lifecycleManaged records — so its terminating record just sits inert
// (never counted by MaxConcurrency, never a placement candidate) until the
// ledger TTL reclaims it, with the MicroVM itself reclaimed by the native
// IdlePolicy. That same tick-less gap means a one-shot image's ledger.Get
// call above failing outright leaves nothing to notice the record stuck at
// vmStateActive until the 8h TTL, still counted by MaxConcurrency long after
// the MicroVM itself is gone; since a one-shot image's active record has no
// concurrent claimant (placement only ever targets idle/suspended records),
// this case instead falls back to an unconditional terminateMicrovm plus
// deleteVMRecord, skipping claim-before-act altogether. A lifecycle-managed
// image's backendFailed case hitting the same Get failure has no such
// urgency — its next tick's stale-active auto-release is the backstop — so
// it just logs and returns as before. Otherwise the MicroVM is moved to
// vmStateIdle instead — but only from vmStateActive, and via TransitionState
// rather than SetState:
// SetState overwrites State unconditionally (see its own doc comment) and
// would revive a record a concurrent runProbeTick stale-active auto-release
// has already claimed into vmStateTerminating during this request's
// in-flight window (autoReleaseTimeout, consumer.go), handing an
// already-terminating MicroVM back out as a MicroVM Selection Tier 1
// placement candidate. TransitionState's own fromState/expectedVersion
// condition makes this a no-op instead once terminating.
//
// ctx is expected to already be a context.WithoutCancel of the original
// request context (see ServeHTTP's defer): a client disconnecting right
// after the response finishes must not cancel this disposition either way.
func (a *App) finishProbeLessRequest(ctx context.Context, imageArn, microvmID string, cfg *LifecycleConfig, backendFailed bool) {
	if *cfg.IdleTimeout <= 0 || backendFailed {
		rec, ok, err := a.ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			if *cfg.IdleTimeout <= 0 {
				a.terminateMicrovm(ctx, microvmID)
				a.deleteVMRecord(ctx, imageArn, microvmID)
			} else {
				slog.WarnContext(ctx, "get vm record for probe-less termination failed", "image_arn", imageArn, "microvm_id", microvmID, "error", err)
			}
			return
		}
		if !ok {
			return
		}
		if _, err := a.claimAndTerminate(ctx, imageArn, microvmID, rec, "probe-less request finished: terminated microvm"); err != nil {
			slog.WarnContext(ctx, "terminate microvm after probe-less request failed", "image_arn", imageArn, "microvm_id", microvmID, "error", err)
		}
		return
	}

	rec, ok, err := a.ledger.Get(ctx, imageArn, microvmID)
	if err != nil {
		slog.WarnContext(ctx, "get vm record for probe-less idle transition failed, relying on native idle policy and dynamodb ttl to clean it up", "image_arn", imageArn, "microvm_id", microvmID, "error", err)
		return
	}
	if !ok || rec.State != vmStateActive {
		return
	}
	if err := a.ledger.TransitionState(ctx, imageArn, microvmID, vmStateActive, vmStateIdle, rec.Version, time.Now()); err != nil && !errors.Is(err, errVMRecordClaimLost) {
		slog.WarnContext(ctx, "set microvm idle failed, relying on native idle policy and dynamodb ttl to clean it up", "image_arn", imageArn, "microvm_id", microvmID, "error", err)
	}
}

// resolveTrigger returns cfg.Trigger's effective value: TriggerNone if
// unset, or if set to anything other than TriggerNone/TriggerHTTP — an
// AWS-tag override can carry an arbitrary string, since only kong (CLI
// flags/env vars) enforces the enum constraint — in which case a warning is
// logged. Unlike resolveMaxConcurrency's fallback to a permissive default, an
// unrecognized Trigger must fail closed to TriggerNone: a typo in a per-image
// tag must not accidentally expose an image over HTTP.
func resolveTrigger(ctx context.Context, cfg *LifecycleConfig) string {
	if cfg.Trigger == nil {
		return TriggerNone
	}
	switch *cfg.Trigger {
	case TriggerNone, TriggerHTTP:
		return *cfg.Trigger
	default:
		slog.WarnContext(ctx, "invalid trigger, falling back to none", "trigger", *cfg.Trigger)
		return TriggerNone
	}
}

// resolveMaxConcurrency returns cfg.MaxConcurrency's effective value: 1 if
// it's less than 1, in which case a warning is logged. Unlike Trigger,
// MaxConcurrency isn't a pointer, so this also covers a LifecycleConfig
// built without going through kong's CLI default (its zero value, 0, is
// otherwise indistinguishable from a deliberate AWS-tag override of 0) —
// both are treated as the same misconfiguration.
func resolveMaxConcurrency(ctx context.Context, cfg *LifecycleConfig) int32 {
	if cfg.MaxConcurrency < 1 {
		slog.WarnContext(ctx, "invalid max_concurrency, falling back to 1", "max_concurrency", cfg.MaxConcurrency)
		return 1
	}
	return cfg.MaxConcurrency
}

// terminateMicrovm terminates microvmID, logging (rather than returning) any
// failure: by the time this is called, ServeHTTP has already written the
// response, so there is no client left to report the failure to. ServeHTTP
// passes a context.WithoutCancel of the request context for this reason: a
// client that disconnects right after the response must not cancel this
// call.
func (a *App) terminateMicrovm(ctx context.Context, microvmID string) {
	if _, err := a.client.TerminateMicrovm(ctx, &lambdamicrovms.TerminateMicrovmInput{
		MicrovmIdentifier: aws.String(microvmID),
	}); err != nil {
		slog.ErrorContext(ctx, "terminate microvm", "microvm_id", microvmID, "error", err)
		return
	}
	slog.InfoContext(ctx, "terminated microvm", "microvm_id", microvmID)
}

// deleteVMRecord removes microvmID's vmRecord for imageArn (see
// acquireMicrovm's Register/SetState calls), logging (rather than returning)
// any failure: a record that fails to delete is cleaned up by DynamoDB TTL
// instead (see vmLedger's own doc comment), with no other lasting effect
// beyond that TTL window.
func (a *App) deleteVMRecord(ctx context.Context, imageArn, microvmID string) {
	if err := a.ledger.Delete(ctx, imageArn, microvmID); err != nil {
		slog.WarnContext(ctx, "delete vm record failed", "image_arn", imageArn, "microvm_id", microvmID, "error", err)
	}
}

// terminateFailedAcquisition cleans up a MicroVM already
// Register/SetState-tracked in the ledger once something after acquisition
// fails before it can ever be handed to a request: acquireMicrovm's
// fresh-launch path (waitForRunning, SetState to vmStateActive, or
// startProbingIfConfigured failing), and ServeHTTP's own post-acquire,
// pre-proxy failures (createAuthToken, parseMicrovmEndpoint). Unlike
// deleteVMRecord, it routes through claimAndTerminate so the MicroVM is
// actually terminated on AWS's side too, not merely dropped from the ledger
// while continuing to run untracked (the same hole
// ClaimForTermination/vmStateTerminating closes for runProbeTick's own
// terminate path). Best-effort: any failure is only logged, since the
// caller already has its own acquisition error to return.
func (a *App) terminateFailedAcquisition(ctx context.Context, imageArn, microvmID string) {
	rec, ok, err := a.ledger.Get(ctx, imageArn, microvmID)
	if err != nil {
		slog.WarnContext(ctx, "get vm record for failed acquisition cleanup failed", "image_arn", imageArn, "microvm_id", microvmID, "error", err)
		return
	}
	if !ok {
		return
	}
	if _, err := a.claimAndTerminate(ctx, imageArn, microvmID, rec, "acquire microvm: terminated microvm after acquisition failure"); err != nil {
		slog.WarnContext(ctx, "terminate microvm after acquisition failure failed", "image_arn", imageArn, "microvm_id", microvmID, "error", err)
	}
}

// headerErrorID names the response header respondError sets to a fresh
// ULID, letting a client-reported ID be found in server logs without the
// response body needing to say anything specific.
const headerErrorID = "X-Error-Id"

// respondError logs err's real detail (with logArgs, keyed by a fresh ULID)
// and writes a status-derived generic message to w. The response body and
// header never vary by err's content — only by status — so two different
// failures that share a status code (e.g. malformed host vs. unknown image,
// both 404) can't be told apart by a client; the ULID lets an operator find
// the specific cause in logs (grep error_id=<id>).
func (a *App) respondError(ctx context.Context, w http.ResponseWriter, status int, logMsg string, err error, logArgs ...any) {
	id := ulid.Make().String()

	args := make([]any, 0, len(logArgs)+4)
	args = append(args, "error_id", id, "error", err)
	args = append(args, logArgs...)
	if status >= http.StatusInternalServerError {
		slog.ErrorContext(ctx, logMsg, args...)
	} else {
		slog.WarnContext(ctx, logMsg, args...)
	}

	message := "not found"
	switch {
	case status >= http.StatusInternalServerError:
		message = "bad gateway"
	case status == http.StatusTooManyRequests:
		message = "too many requests"
	}
	w.Header().Set(headerErrorID, id)
	http.Error(w, fmt.Sprintf("%s (error id: %s)", message, id), status)
}

// parseMicrovmEndpoint builds the target URL for endpoint, a value from
// RunMicrovmOutput.Endpoint. AWS's docs call it an "HTTPS endpoint URL" but
// don't specify whether the scheme is included, so this accepts either a
// bare host[:port] or an already-schemed URL rather than assuming one form
// (blindly prepending "https://" to an already-schemed value would produce
// an invalid double-scheme URL).
func parseMicrovmEndpoint(endpoint string) (*url.URL, error) {
	if !strings.Contains(endpoint, "://") {
		endpoint = "https://" + endpoint
	}
	return url.Parse(endpoint)
}

// requestHost returns r's effective Host, following fujiwara/lamux's
// Config.ExtractAliasAndFunctionName pattern: prefer X-Forwarded-Host over
// r.Host, then strip a port if present. Used by both resolveImageName and
// ServeHTTP's internal-API dispatch.
func requestHost(r *http.Request) string {
	host := r.Header.Get("X-Forwarded-Host")
	if host == "" {
		host = r.Host
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return host
}

// resolveImageName extracts the MicroVM image name from r's effective Host
// (see requestHost): the "."+domainSuffix suffix is required and trimmed.
// A bare host equal to domainSuffix itself — no image name before the
// suffix — is also an error here; ServeHTTP claims that dead namespace for
// its own internal API instead of ever reaching this function.
func resolveImageName(r *http.Request, domainSuffix string) (string, error) {
	host := requestHost(r)

	suffix := "." + domainSuffix
	if !strings.HasSuffix(host, suffix) {
		return "", fmt.Errorf("host %q does not have domain suffix %q", host, domainSuffix)
	}
	imageName := strings.TrimSuffix(host, suffix)
	if imageName == "" {
		return "", fmt.Errorf("host %q has no image name before domain suffix %q", host, domainSuffix)
	}
	return imageName, nil
}

// errMaxConcurrencyExceeded is returned by acquireMicrovm when imageArn
// already has cfg.MaxConcurrency (see resolveMaxConcurrency) active leases;
// ServeHTTP turns it into a 429.
var errMaxConcurrencyExceeded = errors.New("max concurrency exceeded")

// acquireMicrovm acquires a running MicroVM for imageArn (running imageName),
// trying MicroVM Selection Tier 1 placement first — reusing an
// already-running, currently idle MicroVM (see acquireIdleMicrovm) — then
// MicroVM Selection Tier 2 placement — resuming an already-suspended
// MicroVM (see acquireSuspendedMicrovm), for an image with a positive
// SuspendMax — before falling back to a fresh one via RunMicrovm.
// A freshly launched MicroVM begins ticking before this returns whenever it
// needs one (cfg.Probe set, or a positive cfg.IdleTimeout — see
// startProbingIfConfigured); acquireIdleMicrovm's MicroVM Selection Tier 1
// reuse never calls Start again for it. On Lambda, that's because the
// original launch's EventBridge Schedule is still live and untouched by
// reuse. Off Lambda, under reconcileScheduler, Start is a no-op regardless —
// every ledger record is swept every round independent of MicroVM Selection
// Tier — so there is no per-VM tick state to skip starting in the first
// place. A MicroVM Selection Tier 2-resumed MicroVM had its tick schedule
// deleted when it was suspended (Lambda) or simply stopped appearing
// reconcile-relevant while SUSPENDED (off Lambda), so
// acquireSuspendedMicrovm's resumeMicrovm starts probing again
// after the resume succeeds either way.
//
// Before doing any of that, this enforces cfg.MaxConcurrency (see
// resolveMaxConcurrency): if imageArn already has that many MicroVMs
// in-flight, it returns errMaxConcurrencyExceeded without acquiring anything.
// This gate sits ahead of MicroVM Selection Tier 1 placement as well as the
// fresh-launch path, since a MicroVM Selection Tier 1 idle-to-active claim
// also adds to in-flight. The in-flight count and both MicroVM Selection
// Tiers' placement candidates are all derived from a single
// vmLedger.List call (a strongly consistent read across imageArn's whole
// partition, see its own doc comment), rather than one query per concern —
// avoiding three consistent reads over the same partition per request. The
// newly launched MicroVM is registered in the ledger as soon as its ID is
// known (right after RunMicrovm) rather than after startProbingIfConfigured,
// to keep the window between this List call and the matching Register call
// as short as possible — the count/register pair is otherwise TOCTOU-prone
// (see vmLedger's doc comment), and widening that window past the RunMicrovm
// call itself would let a burst of requests all observe the same stale count
// while a MicroVM boots.
func (a *App) acquireMicrovm(ctx context.Context, imageName, imageArn string, cfg *LifecycleConfig) (endpoint, microvmID string, err error) {
	slog.DebugContext(ctx, "acquire microvm", "image_arn", imageArn, "probe", aws.ToString(cfg.Probe), "idle_timeout", *cfg.IdleTimeout, "execution_role_arn", aws.ToString(cfg.ExecutionRoleArn))

	limit := resolveMaxConcurrency(ctx, cfg)
	recs, err := a.ledger.List(ctx, imageArn)
	if err != nil {
		return "", "", fmt.Errorf("list microvms for image %s: %w", imageArn, err)
	}

	var inFlight int
	var idleRecs, suspendedRecs []vmRecord
	for _, rec := range recs {
		switch rec.State {
		case vmStateProvisioning, vmStateActive:
			inFlight++
		case vmStateIdle:
			idleRecs = append(idleRecs, rec)
		case vmStateSuspended:
			suspendedRecs = append(suspendedRecs, rec)
		}
	}
	if inFlight >= int(limit) {
		return "", "", errMaxConcurrencyExceeded
	}

	idleEndpoint, idleMicrovmID, ok, err := a.acquireIdleMicrovm(ctx, imageArn, cfg, idleRecs)
	if err != nil {
		return "", "", err
	}
	if ok {
		return idleEndpoint, idleMicrovmID, nil
	}

	suspendedEndpoint, suspendedMicrovmID, ok, err := a.acquireSuspendedMicrovm(ctx, imageName, imageArn, cfg, suspendedRecs)
	if err != nil {
		return "", "", err
	}
	if ok {
		return suspendedEndpoint, suspendedMicrovmID, nil
	}

	slog.InfoContext(ctx, "launching a new microvm", "image_arn", imageArn, "idle_timeout", *cfg.IdleTimeout, "execution_role_arn", aws.ToString(cfg.ExecutionRoleArn))
	out, err := a.client.RunMicrovm(ctx, &lambdamicrovms.RunMicrovmInput{
		ImageIdentifier:  aws.String(imageArn),
		ExecutionRoleArn: cfg.ExecutionRoleArn,
		IdlePolicy:       buildIdlePolicy(cfg),
	})
	if err != nil {
		return "", "", fmt.Errorf("run microvm %s: %w", imageArn, err)
	}
	microvmID = aws.ToString(out.MicrovmId)
	if err := a.ledger.Register(ctx, imageArn, microvmID, time.Now()); err != nil {
		a.terminateMicrovm(context.WithoutCancel(ctx), microvmID)
		return "", "", fmt.Errorf("register vm record for %s: %w", microvmID, err)
	}

	endpoint, err = a.waitForRunning(ctx, microvmID)
	if err != nil {
		a.terminateFailedAcquisition(context.WithoutCancel(ctx), imageArn, microvmID)
		return "", "", err
	}
	slog.DebugContext(ctx, "microvm is running", "microvm_id", microvmID, "endpoint", endpoint)
	if err := a.ledger.SetState(ctx, imageArn, microvmID, vmStateActive, endpoint, time.Now()); err != nil {
		a.terminateFailedAcquisition(context.WithoutCancel(ctx), imageArn, microvmID)
		return "", "", fmt.Errorf("set microvm %s active: %w", microvmID, err)
	}
	if err := a.startProbingIfConfigured(ctx, imageName, microvmID, cfg); err != nil {
		a.terminateFailedAcquisition(context.WithoutCancel(ctx), imageArn, microvmID)
		return "", "", err
	}
	return endpoint, microvmID, nil
}

// acquireIdleMicrovm attempts MicroVM Selection Tier 1 placement: reusing
// an already-running, currently vmStateIdle MicroVM for imageArn instead of
// launching a fresh one, searching among recs (imageArn's currently
// vmStateIdle records, see acquireMicrovm). ok is false if imageArn has no
// usable idle MicroVM right now — either recs is empty, none satisfy the
// DrainHeadroom guard below, or every candidate was lost to a concurrent
// claimant — in which case the caller falls back to a fresh launch.
//
// cfg.IdleTimeout == 0 opts imageArn out of MicroVM Selection Tier 1
// entirely (an idle-timeout of 0 means every MicroVM is terminated before
// it can ever become idle — see runProbeTick and ServeHTTP's probe-less path), so this
// returns immediately without even considering recs.
//
// Otherwise, only candidates with at least cfg.DrainHeadroom of remaining
// lifetime (see remainingLifetime) before microvmMaxLifetimeSeconds are
// considered, so a reused MicroVM is never handed a request it can't finish
// before AWS's own 8-hour cap reclaims it. Among those, the candidate with
// the least remaining lifetime is tried first (oldest MicroVMs get used up
// before newer ones), falling through to the next candidate whenever
// vmLedger.AcquireIdle reports errVMRecordClaimLost — a concurrent caller
// (another acquireIdleMicrovm call, or runProbeTick's
// ClaimForTermination racing to terminate the same MicroVM) already
// claimed it first.
func (a *App) acquireIdleMicrovm(ctx context.Context, imageArn string, cfg *LifecycleConfig, recs []vmRecord) (endpoint, microvmID string, ok bool, err error) {
	if *cfg.IdleTimeout <= 0 {
		return "", "", false, nil
	}

	now := time.Now()
	candidates := make([]vmRecord, 0, len(recs))
	for _, rec := range recs {
		if remainingLifetime(now, rec.CreatedAt) >= *cfg.DrainHeadroom {
			candidates = append(candidates, rec)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		return remainingLifetime(now, candidates[i].CreatedAt) < remainingLifetime(now, candidates[j].CreatedAt)
	})

	for _, rec := range candidates {
		id := rec.microvmID()
		if err := a.ledger.AcquireIdle(ctx, imageArn, id, rec.Version, now); err != nil {
			if errors.Is(err, errVMRecordClaimLost) {
				slog.DebugContext(ctx, "microvm selection tier 1: idle microvm claimed by a concurrent caller, trying next candidate", "image_arn", imageArn, "microvm_id", id)
				continue
			}
			return "", "", false, fmt.Errorf("acquire idle microvm %s for image %s: %w", id, imageArn, err)
		}
		slog.InfoContext(ctx, "microvm selection tier 1: reusing idle microvm", "image_arn", imageArn, "microvm_id", id, "endpoint", rec.Endpoint)
		return rec.Endpoint, id, true, nil
	}
	return "", "", false, nil
}

// acquireSuspendedMicrovm attempts MicroVM Selection Tier 2 placement:
// resuming an already-suspended MicroVM for imageArn instead of launching a
// fresh one, searching among recs (imageArn's currently vmStateSuspended
// records, see acquireMicrovm). ok is false if imageArn has no usable
// suspended MicroVM right now — either cfg.SuspendMax is 0 (this image
// never suspends — see retireIdle — so MicroVM Selection Tier 2 never
// participates), recs is empty, none satisfy the DrainHeadroom guard below,
// every candidate was lost to a concurrent claimant, or every won candidate
// failed to resume — in which case the caller falls back to a fresh launch.
//
// Candidate selection and the DrainHeadroom guard mirror acquireIdleMicrovm's
// MicroVM Selection Tier 1 exactly (least remaining lifetime tried first,
// so a resumed MicroVM is never handed a request it can't finish before AWS's own 8-hour
// cap reclaims it). vmLedger.AcquireSuspended's exclusive claim
// (vmStateSuspended → vmStateActive) must win before ResumeMicrovm is ever
// issued — the suspended→active leg of the same claim-before-act invariant
// claimAndTerminate enforces for terminate. errVMRecordClaimLost falls
// through to the next candidate, the same as MicroVM Selection Tier 1.
//
// Once claimed, resuming the winning candidate — issuing ResumeMicrovm,
// waiting for RUNNING (see waitForRunning), recording the resulting
// endpoint, and re-creating its tick schedule (see startProbingIfConfigured,
// resumeMicrovm) — is treated as one unit: any failure along the way (native
// already reclaimed it via its own SuspendedDurationSeconds safety valve, it
// never reaches RUNNING, or its tick schedule fails to start) drops the
// now-stale ledger record (see deleteVMRecord) and falls through to the next
// candidate, rather than failing this acquisition outright — the record is
// already claimed exclusively at that point, so no concurrent caller can be
// racing for it.
func (a *App) acquireSuspendedMicrovm(ctx context.Context, imageName, imageArn string, cfg *LifecycleConfig, recs []vmRecord) (endpoint, microvmID string, ok bool, err error) {
	if *cfg.SuspendMax <= 0 {
		return "", "", false, nil
	}

	now := time.Now()
	candidates := make([]vmRecord, 0, len(recs))
	for _, rec := range recs {
		if remainingLifetime(now, rec.CreatedAt) >= *cfg.DrainHeadroom {
			candidates = append(candidates, rec)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		return remainingLifetime(now, candidates[i].CreatedAt) < remainingLifetime(now, candidates[j].CreatedAt)
	})

	for _, rec := range candidates {
		id := rec.microvmID()
		expiresAt := rec.CreatedAt.Add(microvmMaxLifetimeSeconds * time.Second).Unix()
		if err := a.ledger.AcquireSuspended(ctx, imageArn, id, rec.Version, expiresAt, now); err != nil {
			if errors.Is(err, errVMRecordClaimLost) {
				slog.DebugContext(ctx, "microvm selection tier 2: suspended microvm claimed by a concurrent caller, trying next candidate", "image_arn", imageArn, "microvm_id", id)
				continue
			}
			return "", "", false, fmt.Errorf("acquire suspended microvm %s for image %s: %w", id, imageArn, err)
		}

		resumedEndpoint, resumeErr := a.resumeMicrovm(ctx, imageName, imageArn, id, cfg)
		if resumeErr != nil {
			slog.WarnContext(ctx, "microvm selection tier 2: resume failed, dropping stale ledger record and trying next candidate", "image_arn", imageArn, "microvm_id", id, "error", resumeErr)
			a.deleteVMRecord(ctx, imageArn, id)
			continue
		}
		slog.InfoContext(ctx, "microvm selection tier 2: resumed suspended microvm", "image_arn", imageArn, "microvm_id", id, "endpoint", resumedEndpoint)
		return resumedEndpoint, id, true, nil
	}
	return "", "", false, nil
}

// resumeMicrovm issues ResumeMicrovm for a MicroVM Selection Tier 2
// candidate already claimed by vmLedger.AcquireSuspended (see acquireSuspendedMicrovm), waits for it to
// reach RUNNING, records the resulting endpoint in the ledger, and
// re-creates its tick schedule via startProbingIfConfigured — suspending a
// MicroVM always deletes its schedule (see claimAndSuspendIdle in
// consumer.go), so resume must start a new one or the ledger never receives
// another tick for it.
func (a *App) resumeMicrovm(ctx context.Context, imageName, imageArn, microvmID string, cfg *LifecycleConfig) (endpoint string, err error) {
	if _, err := a.client.ResumeMicrovm(ctx, &lambdamicrovms.ResumeMicrovmInput{
		MicrovmIdentifier: aws.String(microvmID),
	}); err != nil {
		return "", fmt.Errorf("resume microvm %s: %w", microvmID, err)
	}

	endpoint, err = a.waitForRunning(ctx, microvmID)
	if err != nil {
		return "", fmt.Errorf("wait for resumed microvm %s to run: %w", microvmID, err)
	}
	if err := a.ledger.SetState(ctx, imageArn, microvmID, vmStateActive, endpoint, time.Now()); err != nil {
		return "", fmt.Errorf("set resumed microvm %s active: %w", microvmID, err)
	}
	if err := a.startProbingIfConfigured(ctx, imageName, microvmID, cfg); err != nil {
		return "", fmt.Errorf("start probing for resumed microvm %s: %w", microvmID, err)
	}
	return endpoint, nil
}

// remainingLifetime returns how much longer a MicroVM created at createdAt
// may run before it reaches microvmMaxLifetimeSeconds, the platform's
// absolute lifetime cap — the basis for LifecycleConfig.DrainHeadroom's
// MicroVM Selection Tier 1 reuse guard (see acquireIdleMicrovm).
func remainingLifetime(now, createdAt time.Time) time.Duration {
	return time.Duration(microvmMaxLifetimeSeconds)*time.Second - now.Sub(createdAt)
}

// startProbingIfConfigured begins periodic ticking for microvmID via
// a.prober whenever lifecycleManaged(cfg) — cfg.Probe is set or
// cfg.IdleTimeout is positive: runProbeTick needs a running EventBridge
// Schedule/reconcile-visible ledger record either way — to sample
// Healthy/Busy for a probe-configured image (even with a zero
// idle-timeout, since the first Healthy observation is what triggers
// termination for such an image — see runProbeTick's own doc comment), or
// to evaluate the ledger's idle-timeout against LastActivity alone for a
// probe-less one. Probe-less (cfg.Probe == nil) with a zero idle-timeout is
// the only no-op case (see lifecycleManaged) — a deliberate one-shot escape
// hatch, not merely because ServeHTTP's probe-less path already terminates
// such a MicroVM before it could need a tick (see acquireIdleMicrovm):
// runProbeTick itself also refuses to act on such a record if reconcile's
// ScanAll surfaces one anyway.
//
// Before starting, it logs a warning if cfg.IdleTimeout is positive but
// smaller than a.probeInterval (see idleTimeoutBelowProbeInterval): idle
// detection only advances once per tick, so an IdleTimeout below that
// granularity can't actually be honored, regardless of whether cfg.Probe is
// set.
func (a *App) startProbingIfConfigured(ctx context.Context, imageName, microvmID string, cfg *LifecycleConfig) error {
	if !lifecycleManaged(cfg) {
		return nil
	}
	if idleTimeoutBelowProbeInterval(cfg, a.probeInterval) {
		slog.WarnContext(ctx, "idle_timeout is positive but smaller than probe_interval; idle detection is quantized to probe_interval granularity", "idle_timeout", *cfg.IdleTimeout, "probe_interval", a.probeInterval)
	}
	if err := a.prober.Start(ctx, imageName, microvmID); err != nil {
		return fmt.Errorf("start probing microvm %s: %w", microvmID, err)
	}
	return nil
}

// idleTimeoutBelowProbeInterval reports whether cfg.IdleTimeout is positive
// but smaller than probeInterval. cfg.IdleTimeout is assumed non-nil: NewApp
// guarantees the default is set, and ApplyTags never replaces a non-nil base
// value with a nil override, the same guarantee createAuthToken relies on
// for AuthTokenTTL.
func idleTimeoutBelowProbeInterval(cfg *LifecycleConfig, probeInterval time.Duration) bool {
	return *cfg.IdleTimeout > 0 && *cfg.IdleTimeout < probeInterval
}

// microvmMaxLifetimeSeconds is the documented valid upper bound of
// RunMicrovmInput.MaximumDurationInSeconds (8 hours) — the longest a
// MicroVM can exist on this platform regardless of any other setting.
// eventBridgeProbeScheduler borrows it as a probe schedule's EndDate, and
// vmLedger.Register borrows it as a vmRecord's DynamoDB TTL, since neither
// needs to outlive it.
const microvmMaxLifetimeSeconds = 8 * 60 * 60

// nativeIdlePolicySafetyMarginSeconds is added to cfg.IdleTimeout to derive
// buildIdlePolicy's MaxIdleDurationSeconds. It also happens to be the native
// IdlePolicy API's minimum for that field, so the derived value satisfies
// that minimum on its own even when cfg.IdleTimeout is 0.
const nativeIdlePolicySafetyMarginSeconds = 60

// nativeSuspendedDurationSeconds is buildIdlePolicy's floor for
// SuspendedDurationSeconds, matching the native IdlePolicy API's minimum for
// that field (confirmed against a manually suspended MicroVM): cfg.SuspendMax
// is never allowed to produce a value below it, even when SuspendMax is 0
// (the suspend-stage-disabled default).
const nativeSuspendedDurationSeconds = 60

// buildIdlePolicy converts cfg into a native RunMicrovmInput.IdlePolicy
// safety valve, applied to every MicroVM regardless of whether cfg.Probe is
// set. It exists for the case where lamvmgr itself dies or otherwise fails
// to retire a MicroVM it launched before this policy's own margin would
// elapse: for a probe-configured image, probe traffic itself resets AWS's
// own idle timer as long as lamvmgr keeps ticking; for a probe-less image,
// lamvmgr's own idle-timeout eviction — ServeHTTP's synchronous terminate
// right after proxying when IdleTimeout is 0 (finishProbeLessRequest), or
// the idle-timeout tick's terminate/suspend otherwise (runProbeTick,
// retireIdle) — always fires first, since MaxIdleDurationSeconds below is
// derived from that same IdleTimeout with strictly more slack. So it's a
// fail-safe, not the primary terminate mechanism.
//
// AutoResumeEnabled is always false: lamvmgr drives resume itself, explicitly,
// via MicroVM Selection Tier 2 placement (see acquireSuspendedMicrovm) when a request arrives
// for an image with a suspended MicroVM. AWS's own auto-resume-on-traffic
// would be a second, uncoordinated resume trigger outside the ledger's
// claim-before-act invariant, so it stays disabled.
//
// MaxIdleDurationSeconds is cfg.IdleTimeout plus
// nativeIdlePolicySafetyMarginSeconds, rounded to the nearest second: giving
// AWS's own idle detection strictly more slack than lamvmgr's own
// probe-driven terminate decision (see runProbeTick) keeps this safety valve
// from firing first in ordinary operation, and the margin alone satisfies
// the API's minimum even when cfg.IdleTimeout is 0.
//
// SuspendedDurationSeconds is cfg.SuspendMax, floored at
// nativeSuspendedDurationSeconds (the API's own minimum for this field). For
// an image with a positive SuspendMax, this is where suspend-stage overrun
// recovery is delegated entirely to AWS's own native idle policy — lamvmgr
// itself never issues TerminateMicrovm against a MicroVM it suspended.
// cfg.SuspendMax 0 (the suspend-stage-disabled default) collapses to the
// floor alone, matching this field's pre-suspend-stage fixed behavior.
//
// cfg.IdleTimeout and cfg.SuspendMax are assumed non-nil, the same guarantee
// createAuthToken relies on for AuthTokenTTL.
func buildIdlePolicy(cfg *LifecycleConfig) *types.IdlePolicy {
	maxIdle := *cfg.IdleTimeout + nativeIdlePolicySafetyMarginSeconds*time.Second
	suspendedDuration := max(*cfg.SuspendMax, nativeSuspendedDurationSeconds*time.Second)
	policy := &types.IdlePolicy{
		AutoResumeEnabled:        aws.Bool(false),
		MaxIdleDurationSeconds:   aws.Int32(int32(math.Round(maxIdle.Seconds()))),
		SuspendedDurationSeconds: aws.Int32(int32(math.Round(suspendedDuration.Seconds()))),
	}
	slog.Debug("built idle policy", slog.Group("policy",
		slog.Bool("auto_resume_enabled", aws.ToBool(policy.AutoResumeEnabled)),
		slog.Int64("max_idle_duration_seconds", int64(aws.ToInt32(policy.MaxIdleDurationSeconds))),
		slog.Int64("suspended_duration_seconds", int64(aws.ToInt32(policy.SuspendedDurationSeconds))),
	))
	return policy
}

// waitForRunning polls GetMicrovm every microvmRunningPollInterval until id
// reaches the RUNNING state, returning its endpoint. Returns an error if it
// reaches any other terminal-ish state or ctx is canceled first.
//
// waitForRunning is called after both RunMicrovm (fresh launch, transient
// state: PENDING) and ResumeMicrovm (MicroVM Selection Tier 2 resume, see resumeMicrovm).
// SUSPENDED is tolerated as a transient state because a MicroVM being resumed
// may still briefly report it before reaching RUNNING; it is just polled again
// until it reaches RUNNING or a genuinely terminal state.
func (a *App) waitForRunning(ctx context.Context, id string) (endpoint string, err error) {
	ticker := time.NewTicker(a.pollInterval)
	defer ticker.Stop()

	for {
		out, err := a.client.GetMicrovm(ctx, &lambdamicrovms.GetMicrovmInput{
			MicrovmIdentifier: aws.String(id),
		})
		if err != nil {
			return "", fmt.Errorf("get microvm %s: %w", id, err)
		}
		switch out.State {
		case types.MicrovmStateRunning:
			return aws.ToString(out.Endpoint), nil
		case types.MicrovmStatePending, types.MicrovmStateSuspended:
		default:
			return "", fmt.Errorf("microvm %s reached unexpected state %s", id, out.State)
		}

		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
		}
	}
}

// createAuthToken issues a MicroVM auth token valid for cfg.AuthTokenTTL,
// granting access to all ports on microvmID's endpoint.
//
// cfg.AuthTokenTTL is assumed non-nil: NewApp guarantees the default is set,
// and ApplyTags never replaces a non-nil base value with a nil override, so
// every LifecycleConfig ServeHTTP produces has one.
// The lower bound is not similarly guaranteed — a per-image tag can set any
// value — so that is checked here. The upper bound is left to AWS.
func (a *App) createAuthToken(ctx context.Context, microvmID string, cfg *LifecycleConfig) (string, error) {
	if *cfg.AuthTokenTTL < minAuthTokenTTL {
		return "", fmt.Errorf("auth token ttl %s below minimum %s", *cfg.AuthTokenTTL, minAuthTokenTTL)
	}

	out, err := a.client.CreateMicrovmAuthToken(ctx, &lambdamicrovms.CreateMicrovmAuthTokenInput{
		MicrovmIdentifier:   aws.String(microvmID),
		AllowedPorts:        []types.PortSpecification{&types.PortSpecificationMemberAllPorts{}},
		ExpirationInMinutes: aws.Int32(int32(math.Round(cfg.AuthTokenTTL.Minutes()))),
	})
	if err != nil {
		return "", fmt.Errorf("create microvm auth token for %s: %w", microvmID, err)
	}
	token, ok := out.AuthToken[headerProxyAuth]
	if !ok {
		return "", fmt.Errorf("create microvm auth token for %s: response missing %q header key", microvmID, headerProxyAuth)
	}
	slog.DebugContext(ctx, "issued microvm auth token", "microvm_id", microvmID, "ttl", cfg.AuthTokenTTL)
	return token, nil
}

// handleProbeTick handles lamvmgr's internal probe-tick API route (see
// ServeHTTP's dispatch), forwarding an EventBridge Scheduler probe tick to
// runProbeTickWithSubTicks. A request body that fails to read, fails to
// parse as JSON, or parses with an empty MicrovmID or ImageName is logged
// (with the triggering error, where there is one) and gets a 400 — there is
// currently only one probe tick source, so an empty MicrovmID/ImageName is
// sufficient to detect "not a probe tick"; a second source would need an
// explicit discriminator. ImageName is checked here rather than left for
// a.configs.Get to fail on, since an empty NameFilter there would walk
// ListMicrovmImages' full, unintended listing instead of failing fast.
// Otherwise it writes 200 regardless of how runProbeTickWithSubTicks's
// probing went: EventBridge Scheduler's asynchronous Invoke never inspects
// the response status, so that only affects what shows up in logs.
func (a *App) handleProbeTick(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		slog.WarnContext(ctx, "invoke: failed to read probe tick body, ignoring", "path", r.URL.Path, "error", err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var tick probeTick
	if err := json.Unmarshal(body, &tick); err != nil {
		slog.WarnContext(ctx, "invoke: failed to parse probe tick body, ignoring", "path", r.URL.Path, "error", err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if tick.MicrovmID == "" || tick.ImageName == "" {
		slog.WarnContext(ctx, "invoke: not a recognized probe tick, ignoring", "path", r.URL.Path, "microvm_id", tick.MicrovmID, "image_name", tick.ImageName)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	a.runProbeTickWithSubTicks(ctx, tick)
	w.WriteHeader(http.StatusOK)
}

// Run starts the App. It selects and constructs a.prober — the
// probeScheduler implementation matching this run's environment
// (eventBridgeProbeScheduler on Lambda, reconcileScheduler otherwise) —
// then runs ridge (as an HTTP server locally, or as the Lambda handler on
// Lambda runtime — ridge itself decides which) until ctx is canceled.
//
// a.prober can't be constructed in NewApp: reconcileScheduler's loop
// goroutine must live for the App's whole run, but NewApp has no ctx of its
// own to derive that lifetime from.
//
// On Lambda runtime, Run also normalizes a.probeInterval via
// normalizeEventBridgeProbeInterval before constructing
// eventBridgeProbeScheduler, returning an error if it's below
// eventBridgeProbeIntervalFloor. reconcileScheduler uses a.probeInterval
// as-is, with no such floor.
func (a *App) Run(ctx context.Context) error {
	if ridge.OnLambdaRuntime() {
		effectiveInterval, err := normalizeEventBridgeProbeInterval(ctx, a.probeInterval)
		if err != nil {
			return fmt.Errorf("normalize probe interval: %w", err)
		}
		if effectiveInterval < time.Minute {
			a.probeSubTickInterval = effectiveInterval
		}
		a.prober = newEventBridgeProbeScheduler(a.schedulerClient, a.opts.SchedulerGroupName, aws.ToString(a.opts.SchedulerRoleArn), effectiveInterval, time.Duration(microvmMaxLifetimeSeconds)*time.Second)
	} else {
		a.prober = newReconcileScheduler(ctx, a.ledger, a.probeInterval, a.runProbeTick)
	}
	defer a.prober.StopAll()

	a.ridge.RunWithContext(ctx)
	return nil
}

// maxImageConfigCacheEntries bounds imageConfigCache.entries. Image names
// come from the request's Host/X-Forwarded-Host, which an attacker
// controls; without a bound, a stream of distinct bogus names would grow
// the map without limit.
const maxImageConfigCacheEntries = 1024

// imageConfigCache resolves and caches each MicroVM image's effective
// LifecycleConfig (base merged with that image's AWS tags) and ARN, keyed
// by image name. Each entry is fetched lazily on first access and refreshed
// independently of the others once its TTL (ttl, or notFoundTTL for an
// ErrImageNotFound result) has elapsed.
//
// entries is bounded at maxEntries: once full, adding a new image name
// evicts one arbitrary existing entry, picked by breaking out of a single
// range over the map (Go randomizes map iteration order, so this is an
// effectively random eviction with no LRU/FIFO bookkeeping). Eviction only
// ever touches c.mu, never an evicted entry's own mu, so it can't race with
// a goroutine that is still resolving that entry: that goroutine finishes
// against the (now detached) entry object it already holds, and the next
// Get for that image name simply creates a fresh entry and resolves again.
type imageConfigCache struct {
	client      LambdaMicrovmClient
	base        *LifecycleConfig
	prefix      string
	ttl         time.Duration
	notFoundTTL time.Duration
	now         func() time.Time

	mu         sync.Mutex
	entries    map[string]*imageConfigEntry
	maxEntries int
}

// imageConfigEntry is a single image's cached LifecycleConfig and ARN, or
// the error from the last resolution attempt if it failed (see Get). Its own
// mutex serializes that image's refreshes without blocking unrelated images.
type imageConfigEntry struct {
	mu       sync.Mutex
	cfg      *LifecycleConfig
	imageArn string
	err      error
	loadedAt time.Time
}

// newImageConfigCache creates an imageConfigCache resolving images via
// client, applying their tags (read under prefix) onto base, and caching a
// resolved result for ttl or an ErrImageNotFound result for notFoundTTL.
func newImageConfigCache(client LambdaMicrovmClient, base *LifecycleConfig, prefix string, ttl time.Duration, notFoundTTL time.Duration) *imageConfigCache {
	return &imageConfigCache{
		client:      client,
		base:        base,
		prefix:      prefix,
		ttl:         ttl,
		notFoundTTL: notFoundTTL,
		now:         time.Now,
		entries:     make(map[string]*imageConfigEntry),
		maxEntries:  maxImageConfigCacheEntries,
	}
}

// Get returns imageName's effective LifecycleConfig and MicroVM image ARN,
// reusing the cached value if it is younger than its TTL, otherwise
// resolving it from the image's AWS tags. ErrImageNotFound is cached too,
// for notFoundTTL (usually short): without this, a Host naming an image
// that doesn't resolve would re-walk ListMicrovmImages' full pagination on
// every single request for that name, e.g. under attacker-supplied
// Host/X-Forwarded-Host values. Any other resolution error (an AWS-side
// throttling or transient failure, or a tag parsing error) is not cached,
// so it doesn't pin a genuinely healthy image to that error for the rest of
// ttl; the entry is dropped so a repeatedly-failing image name doesn't
// linger in entries either.
func (c *imageConfigCache) Get(ctx context.Context, imageName string) (*LifecycleConfig, string, error) {
	c.mu.Lock()
	entry, ok := c.entries[imageName]
	if !ok {
		if len(c.entries) >= c.maxEntries {
			for evict := range c.entries {
				delete(c.entries, evict)
				break
			}
		}
		entry = &imageConfigEntry{}
		c.entries[imageName] = entry
	}
	c.mu.Unlock()

	entry.mu.Lock()
	defer entry.mu.Unlock()

	ttl := c.ttl
	if errors.Is(entry.err, ErrImageNotFound) {
		ttl = c.notFoundTTL
	}
	if !entry.loadedAt.IsZero() && c.now().Sub(entry.loadedAt) < ttl {
		return entry.cfg, entry.imageArn, entry.err
	}

	cfg, imageArn, err := c.resolve(ctx, imageName)
	if err != nil && !errors.Is(err, ErrImageNotFound) {
		c.mu.Lock()
		if c.entries[imageName] == entry {
			delete(c.entries, imageName)
		}
		c.mu.Unlock()
		return cfg, imageArn, err
	}

	entry.cfg, entry.imageArn, entry.err = cfg, imageArn, err
	entry.loadedAt = c.now()
	return cfg, imageArn, err
}

// resolve does imageName's actual AWS lookup and tag merge, with no caching.
// This is the single choke point every consumer's LifecycleConfig passes
// through (both ServeHTTP and runProbeTick reach it via Get), so it also
// clamps cfg.IdleTimeout, cfg.DrainHeadroom, and cfg.SuspendMax to
// non-negative (see clampNonNegativeDuration): a negative value can reach
// here either from c.base (a CLI flag/env var, unvalidated below kong's
// lower bound of 0 for a duration) or from an AWS-tag override (ApplyTags'
// duration parser accepts any value time.ParseDuration accepts, including
// negative ones), and downstream consumers (buildIdlePolicy, the
// DrainHeadroom guard in acquireIdleMicrovm/acquireSuspendedMicrovm/
// idleShouldTerminate) assume all three are non-negative.
func (c *imageConfigCache) resolve(ctx context.Context, imageName string) (*LifecycleConfig, string, error) {
	imageArn, tags, err := resolveMicrovmImage(ctx, c.client, imageName)
	if err != nil {
		return nil, "", err
	}
	cfg, err := c.base.ApplyTags(c.prefix, tags)
	if err != nil {
		return nil, "", fmt.Errorf("apply lifecycle config tags for image %q: %w", imageName, err)
	}
	cfg.IdleTimeout = clampNonNegativeDuration(ctx, "idle_timeout", cfg.IdleTimeout)
	cfg.DrainHeadroom = clampNonNegativeDuration(ctx, "drain_headroom", cfg.DrainHeadroom)
	cfg.SuspendMax = clampNonNegativeDuration(ctx, "suspend_max", cfg.SuspendMax)
	return cfg, imageArn, nil
}

// clampNonNegativeDuration returns d unchanged if it is nil (unset) or
// already non-negative. A negative d is fail-safe clamped to a fresh
// pointer to 0 instead, with a warning logged under name (the
// LifecycleConfig field it came from), the same fail-safe-not-fail-hard
// treatment resolveMaxConcurrency gives an out-of-range max_concurrency. A
// fresh pointer is returned rather than overwriting *d in place, since d may
// be a pointer this image's LifecycleConfig shares with c.base (unmodified
// by ApplyTags because no per-image tag overrode it) or with another
// image's cached LifecycleConfig — mutating through it would corrupt that
// shared value for every other image relying on it.
func clampNonNegativeDuration(ctx context.Context, name string, d *time.Duration) *time.Duration {
	if d == nil || *d >= 0 {
		return d
	}
	slog.WarnContext(ctx, "invalid duration, clamping to 0", "field", name, "value", *d)
	clamped := time.Duration(0)
	return &clamped
}
