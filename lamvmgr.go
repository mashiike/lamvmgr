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
	// e.g. prefix "lamvmgr:" and lamvmgrtag "idle-timeout" reads tag
	// "lamvmgr:idle-timeout".
	ResourceTagPrefix string `name:"resource-tag-prefix" help:"Prefix prepended to LifecycleConfig field names to form the AWS tag keys read from a MicroVM image." default:"lamvmgr:" env:"LAMVMGR_RESOURCE_TAG_PREFIX"`

	// ConfigCacheTTL is how long a per-image LifecycleConfig, once resolved
	// from that image's AWS tags, is cached before being re-resolved.
	ConfigCacheTTL time.Duration `name:"config-cache-ttl" help:"How long to cache a per-image LifecycleConfig resolved from AWS tags before re-resolving it." default:"5m" env:"LAMVMGR_CONFIG_CACHE_TTL"`

	// NotFoundCacheTTL is how long an image name that was not found
	// (ErrImageNotFound) is cached before being re-resolved, independently of
	// ConfigCacheTTL.
	NotFoundCacheTTL time.Duration `name:"not-found-cache-ttl" help:"How long to cache an image name that was not found before re-resolving it." default:"10s" env:"LAMVMGR_NOT_FOUND_CACHE_TTL"`

	// ProbeInterval is how often runProbeTick fires for a binding once it
	// reaches envStateRunning (see startProbing). Fixed application-wide,
	// not per-image. Must be positive; NewApp itself accepts any positive
	// value, but on Lambda runtime Run additionally normalizes it (see
	// normalizeEventBridgeProbeInterval) to what EventBridge Scheduler's
	// rate() expression can drive, since it has no unit finer than a
	// minute.
	ProbeInterval time.Duration `name:"probe-interval" help:"How often a probe-configured MicroVM is probed. On Lambda runtime, adjusted to the nearest value EventBridge Scheduler can drive (whole minutes, or one of 15s/20s/30s below a minute)." default:"1m" env:"LAMVMGR_PROBE_INTERVAL"`

	// SchedulerGroupName is the EventBridge Scheduler schedule group probe
	// schedules are created in.
	SchedulerGroupName string `name:"scheduler-group-name" help:"EventBridge Scheduler schedule group for probe schedules." default:"lamvmgr" env:"LAMVMGR_SCHEDULER_GROUP_NAME"`

	// SchedulerRoleArn is the IAM role EventBridge Scheduler assumes to
	// invoke this Lambda function for probe ticks. Required only on Lambda
	// runtime, since every binding that reaches envStateRunning gets a
	// probe schedule (see startProbing); validated lazily (by CreateSchedule
	// itself) rather than required here.
	SchedulerRoleArn *string `name:"scheduler-role-arn" help:"IAM role ARN EventBridge Scheduler assumes to invoke this function for probe ticks." env:"LAMVMGR_SCHEDULER_ROLE_ARN"`

	// DynamoDBTable is the table lamvmgr's own per-binding ledger records
	// live in (see envRecord). CLI.Run ensures it exists (see ensureTable)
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

	// ledger tracks every named environment binding's lifecycle state — one
	// item per binding (see envRecord), not per MicroVM. acquireMicrovm's
	// entire state machine is driven off a single envLedger.Get per
	// binding. NewApp requires it non-nil.
	ledger envLedger

	// prober is nil until Run selects and constructs an implementation
	// (eventBridgeProbeScheduler on Lambda, reconcileScheduler otherwise) —
	// see Run's doc comment for why this can't happen in NewApp.
	//
	// On Lambda, tick delivery is still per-binding: startProbing calls
	// Start once a binding first reaches envStateRunning, and runProbeTick's
	// reconcile paths call Stop once its MicroVM is lost or natively
	// suspended. Off Lambda, reconcileScheduler makes Start/Stop no-ops:
	// every ledger record is swept every round regardless of who placed
	// it, so there is no per-binding tick to start or stop.
	prober probeScheduler

	// pollInterval is waitForRunning's poll interval, and also
	// acquireMicrovm's wait-for-wake retry interval. It defaults to
	// microvmRunningPollInterval; tests shrink it to avoid waiting on a
	// real timer.
	pollInterval time.Duration

	// acquireDeadline bounds acquireMicrovm's own wait-for-wake retry loop
	// (see acquireOverallDeadline's own doc comment, which it defaults to).
	// Tests shrink it, alongside pollInterval, to exercise errAcquireTimeout
	// without waiting on a real timer.
	acquireDeadline time.Duration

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
// schedulerClient backs eventBridgeProbeScheduler (see probeScheduler, Run);
// it may be nil if this App will never run on Lambda runtime, since it's
// only touched lazily on that path. ledger must be non-nil — see
// App.ledger's own doc comment.
//
// Returns an error if ledger is nil, if opts.AuthTokenTTL, opts.IdleTimeout,
// or opts.SuspendMax is nil, if opts.ProbeInterval isn't positive, or if
// generating App.internalToken fails: createAuthToken relies on every
// LifecycleConfig it sees having a non-nil AuthTokenTTL, buildIdlePolicy
// relies on a non-nil IdleTimeout and SuspendMax (zero disables the suspend
// stage — see LifecycleConfig.SuspendMax's own doc comment), and a
// crypto/rand failure at startup is an unrecoverable environment fault.
// kong's default:"15m"/default:"2m"/default:"0" tags guarantee the first
// three for CLI-driven callers; callers constructing AppOptions directly
// must set them themselves.
//
// opts.ProbeInterval isn't required to be a whole number of minutes here:
// that constraint only applies to eventBridgeProbeScheduler (EventBridge
// Scheduler's rate() has no finer unit), so Run enforces it lazily — via
// normalizeEventBridgeProbeInterval — only when actually constructing that
// scheduler on Lambda runtime. reconcileScheduler has no such restriction.
func NewApp(opts AppOptions, client LambdaMicrovmClient, schedulerClient SchedulerClient, ledger envLedger) (*App, error) {
	if opts.AuthTokenTTL == nil {
		return nil, errors.New("lamvmgr: AppOptions.AuthTokenTTL must be set")
	}
	if opts.IdleTimeout == nil {
		return nil, errors.New("lamvmgr: AppOptions.IdleTimeout must be set")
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
		acquireDeadline: acquireOverallDeadline,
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
// requestHost) is bare opts.DomainSuffix with no environment name in front
// of it — resolveImageName treats that as a dead namespace, since no
// environment can ever have an empty name, so ServeHTTP claims it as
// lamvmgr's own internal API instead. That API currently has one route: a
// POST to internalProbePath carrying headerInternalToken equal to
// a.internalToken (see buildRequest's invoke fallback), dispatched to
// handleProbeTick. Any other path, method, or an incorrect/missing token
// gets the same generic 404 as an unresolvable Host below (see
// respondError's doc comment) — an external caller can't distinguish "no
// such internal route" from "no such environment".
//
// For every other Host, ServeHTTP resolves the target environment name and
// its LifecycleConfig, then acquires its bound MicroVM (see acquireMicrovm)
// and reverse-proxies the request to its endpoint. Every proxied request
// shares the same running MicroVM (mirage-type request rideshare — there is
// no per-request exclusive claim, unlike the fungible-pool design this
// replaces), so there is nothing left for ServeHTTP to do once proxying
// finishes: the binding's suspend/loss disposition is entirely tick- and
// native-IdlePolicy-driven (see runProbeTick), independent of any single
// request.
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

	name, err := resolveImageName(r, a.opts.DomainSuffix)
	if err != nil {
		// Deliberately 404, not 400: a distinct status for "malformed host"
		// vs. "well-formed host, no such environment" (below) would let an
		// attacker probing arbitrary subdomains learn which environment
		// names exist. Both cases now look identical from the outside.
		a.respondError(ctx, w, http.StatusNotFound, "resolve environment name", err, "host", r.Host)
		return
	}

	cfg, _, err := a.configs.Get(ctx, name)
	if err != nil {
		if errors.Is(err, ErrImageNotFound) {
			a.respondError(ctx, w, http.StatusNotFound, "environment not found", err, "name", name)
			return
		}
		a.respondError(ctx, w, http.StatusBadGateway, "resolve lifecycle config", err, "name", name)
		return
	}

	endpoint, microvmID, err := a.acquireMicrovm(ctx, name, cfg)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return
		}
		switch {
		case errors.Is(err, errEnvNotBound):
			a.respondError(ctx, w, http.StatusNotFound, "environment not bound", err, "name", name)
		case errors.Is(err, errEnvGone):
			a.respondError(ctx, w, http.StatusGone, "environment's microvm is gone", err, "name", name)
		case errors.Is(err, errAcquireTimeout):
			a.respondError(ctx, w, http.StatusServiceUnavailable, "timed out acquiring microvm", err, "name", name)
		default:
			a.respondError(ctx, w, http.StatusBadGateway, "acquire microvm", err, "name", name)
		}
		return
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
			a.respondError(r.Context(), w, http.StatusBadGateway, "proxy to microvm backend failed", err, "microvm_id", microvmID)
		},
	}
	proxy.ServeHTTP(w, r)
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
	case status == http.StatusGone:
		message = "gone"
	case status == http.StatusServiceUnavailable:
		message = "service unavailable"
	case status >= http.StatusInternalServerError:
		message = "bad gateway"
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

// Sentinel errors acquireMicrovm returns to ServeHTTP, each mapped to a
// distinct HTTP status there.
var (
	// errEnvNotBound is returned when name has no envRecord at all — never
	// created, or already Purged (a later phase). ServeHTTP turns it into a
	// 404, identical to an unresolvable name, so an external caller can't
	// distinguish the two.
	errEnvNotBound = errors.New("environment not bound")
	// errEnvGone is returned when name's binding is envStateLost with
	// OnVMLoss OnVMLossGone (the fail-closed default): its MicroVM is gone
	// and this binding does not opt into automatic reprovisioning. Also
	// returned for envStateTerminating (Purge/TTL path, a later phase).
	// ServeHTTP turns it into a 410.
	errEnvGone = errors.New("environment's microvm is gone")
	// errAcquireTimeout is returned when acquireMicrovm's own
	// acquireOverallDeadline elapses while waiting on a concurrent
	// resume/provision to finish (see the wait-for-wake loop below).
	// ServeHTTP turns it into a 503.
	errAcquireTimeout = errors.New("timed out acquiring microvm")
	// errRetryAcquire is acquireMicrovm's own internal signal that its
	// current attempt (a claim race lost, or a resume/provision drive that
	// failed and was reconciled to envStateLost) should be retried against
	// a freshly read envRecord, rather than surfaced to ServeHTTP. It never
	// escapes acquireMicrovm itself.
	errRetryAcquire = errors.New("acquire: retry")
)

// acquireResumeTimeout bounds how long a ResumeBinding winner has to drive
// ResumeMicrovm through to RUNNING before its TransitionDeadline makes the
// binding eligible for a stale-takeover by a later caller (see
// envLedger.ResumeBinding). Generous relative to measured resume latency
// (~1.2s) to tolerate ordinary variance without inviting a redundant
// concurrent resume attempt.
const acquireResumeTimeout = 30 * time.Second

// acquireProvisionTimeout is acquireResumeTimeout's counterpart for
// envLedger.ClaimForProvision: how long a claim winner has to drive
// RunMicrovm through to RUNNING (measured fresh-launch latency ~1.8s)
// before the binding becomes eligible for a stale-takeover.
const acquireProvisionTimeout = 60 * time.Second

// acquireOverallDeadline bounds acquireMicrovm's own wait-for-wake retry
// loop: a request that spends longer than this waiting on a concurrent
// resume/provision it did not itself win gives up with errAcquireTimeout
// rather than holding the connection open indefinitely when the request's
// own context carries no deadline of its own.
const acquireOverallDeadline = 30 * time.Second

// acquireMicrovm resolves name's bound MicroVM, driving whatever state
// transition is needed to reach envStateRunning: reusing a shared running
// MicroVM outright (mirage-type request rideshare — every proxied request
// against a running binding shares the same MicroVM; there is no
// per-request exclusive claim, unlike the fungible-pool design this
// replaces), resuming a suspended one (envLedger.ResumeBinding), or
// (re)provisioning a lost/fresh one (envLedger.ClaimForProvision) —
// CreateBinding leaves a freshly created binding in exactly the same shape
// (envStateProvisioning, TransitionDeadline already elapsed) a lost binding
// with OnVMLossReprovision is in, so both drive through the identical claim
// and RunMicrovm call, with no separate first-launch code path.
//
// A caller that observes envStateProvisioning/envStateResuming with a
// still-live TransitionDeadline is not the one driving that transition —
// some other, earlier caller already won the claim — so it waits for that
// driver to finish instead of racing it: it polls envLedger.Get again after
// a.pollInterval, up to acquireOverallDeadline total, and only attempts its
// own claim once TransitionDeadline has elapsed (a stale-takeover, on the
// assumption the original claimant died mid-drive). errEnvNotBound (no
// envRecord at all) and errEnvGone (envStateLost with OnVMLossGone, or
// envStateTerminating) are returned immediately, without waiting.
func (a *App) acquireMicrovm(ctx context.Context, name string, cfg *LifecycleConfig) (endpoint, microvmID string, err error) {
	slog.DebugContext(ctx, "acquire microvm", "name", name, "idle_timeout", *cfg.IdleTimeout, "execution_role_arn", aws.ToString(cfg.ExecutionRoleArn))

	deadline := time.Now().Add(a.acquireDeadline)
	for {
		rec, ok, err := a.ledger.Get(ctx, name)
		if err != nil {
			return "", "", fmt.Errorf("get env record for %s: %w", name, err)
		}
		if !ok {
			return "", "", errEnvNotBound
		}

		var retry bool
		switch rec.State {
		case envStateRunning:
			return rec.Endpoint, rec.MicrovmID, nil

		case envStateTerminating:
			return "", "", errEnvGone

		case envStateSuspended:
			endpoint, microvmID, err = a.driveResume(ctx, name, rec)
			retry = errors.Is(err, errRetryAcquire)

		case envStateResuming:
			if rec.TransitionDeadline >= time.Now().Unix() {
				retry = true
			} else {
				endpoint, microvmID, err = a.driveResume(ctx, name, rec)
				retry = errors.Is(err, errRetryAcquire)
			}

		case envStateProvisioning:
			if rec.TransitionDeadline >= time.Now().Unix() {
				retry = true
			} else {
				endpoint, microvmID, err = a.driveClaimForProvision(ctx, name, rec, cfg)
				retry = errors.Is(err, errRetryAcquire)
			}

		case envStateLost:
			if rec.OnVMLoss != OnVMLossReprovision {
				return "", "", errEnvGone
			}
			endpoint, microvmID, err = a.driveClaimForProvision(ctx, name, rec, cfg)
			retry = errors.Is(err, errRetryAcquire)

		default:
			return "", "", fmt.Errorf("env %s in unrecognized state %q", name, rec.State)
		}

		if !retry {
			if err != nil {
				return "", "", err
			}
			return endpoint, microvmID, nil
		}
		if time.Now().After(deadline) {
			return "", "", errAcquireTimeout
		}
		select {
		case <-ctx.Done():
			return "", "", ctx.Err()
		case <-time.After(a.pollInterval):
		}
	}
}

// markLostBestEffort transitions name's envRecord to envStateLost via
// envLedger.MarkLost, logging (rather than returning) any failure other
// than errEnvRecordClaimLost — a concurrent caller already reconciling the
// same loss first is expected, not an error. Always runs against a
// context.WithoutCancel of ctx, the same way terminateMicrovm's callers
// treat it: this cleanup must still happen even if the acquireMicrovm
// request that triggered it has itself already given up, since skipping it
// would leave the binding stuck in envStateProvisioning/envStateResuming
// until TransitionDeadline elapses.
func (a *App) markLostBestEffort(ctx context.Context, name, deadMicrovmID string) {
	ctx = context.WithoutCancel(ctx)
	if err := a.ledger.MarkLost(ctx, name, deadMicrovmID); err != nil && !errors.Is(err, errEnvRecordClaimLost) {
		slog.WarnContext(ctx, "mark env lost failed, relying on next tick to retry", "name", name, "error", err)
	}
}

// driveResume attempts the resume claim over name's binding (rec, already
// observed envStateSuspended or a stale envStateResuming) and, having won
// it, drives ResumeMicrovm through to RUNNING. Losing the claim
// (errEnvRecordClaimLost — a concurrent caller already won it first) and a
// drive failure (ResumeMicrovm itself failing, or the resumed MicroVM never
// reaching RUNNING — in which case the MicroVM is best-effort terminated
// and the binding marked envStateLost so a later caller can reprovision
// without waiting out TransitionDeadline) both return errRetryAcquire: the
// caller's own loop re-reads the record and reacts to whatever state it
// finds next, rather than this function distinguishing the two outcomes any
// further.
func (a *App) driveResume(ctx context.Context, name string, rec envRecord) (endpoint, microvmID string, err error) {
	now := time.Now()
	if err := a.ledger.ResumeBinding(ctx, name, rec.Version, now.Add(acquireResumeTimeout).Unix(), now); err != nil {
		if errors.Is(err, errEnvRecordClaimLost) {
			return "", "", errRetryAcquire
		}
		return "", "", fmt.Errorf("resume binding %s: %w", name, err)
	}
	microvmID = rec.MicrovmID

	if _, err := a.client.ResumeMicrovm(ctx, &lambdamicrovms.ResumeMicrovmInput{
		MicrovmIdentifier: aws.String(microvmID),
	}); err != nil {
		slog.WarnContext(ctx, "resume microvm failed, marking env lost", "name", name, "microvm_id", microvmID, "error", err)
		a.markLostBestEffort(ctx, name, microvmID)
		return "", "", errRetryAcquire
	}

	endpoint, err = a.waitForRunning(ctx, microvmID)
	if err != nil {
		slog.WarnContext(ctx, "resumed microvm failed to reach running, marking env lost", "name", name, "microvm_id", microvmID, "error", err)
		a.terminateMicrovm(context.WithoutCancel(ctx), microvmID)
		a.markLostBestEffort(ctx, name, microvmID)
		return "", "", errRetryAcquire
	}
	if err := a.ledger.SetState(ctx, name, envStateRunning, microvmID, endpoint); err != nil {
		return "", "", fmt.Errorf("set env %s running after resume: %w", name, err)
	}
	if err := a.startProbing(ctx, name); err != nil {
		return "", "", fmt.Errorf("start probing env %s: %w", name, err)
	}
	return endpoint, microvmID, nil
}

// driveClaimForProvision attempts the (re)provision claim over name's
// binding (rec, already observed envStateLost or a stale
// envStateProvisioning) and, having won it, drives RunMicrovm — using
// rec.LaunchSpec verbatim, whether this is the binding's very first
// provision or a later on-vm-loss reprovision — through to RUNNING. Losing
// the claim and a drive failure both return errRetryAcquire, the same as
// driveResume, for the same reason: the caller's loop reacts to a fresh
// read rather than this function distinguishing the outcomes further.
func (a *App) driveClaimForProvision(ctx context.Context, name string, rec envRecord, cfg *LifecycleConfig) (endpoint, microvmID string, err error) {
	now := time.Now()
	if err := a.ledger.ClaimForProvision(ctx, name, rec.Version, now.Add(acquireProvisionTimeout).Unix(), now); err != nil {
		if errors.Is(err, errEnvRecordClaimLost) {
			return "", "", errRetryAcquire
		}
		return "", "", fmt.Errorf("claim env %s for provision: %w", name, err)
	}

	slog.InfoContext(ctx, "provisioning microvm for environment", "name", name, "image_arn", rec.LaunchSpec.ImageArn)
	out, err := a.client.RunMicrovm(ctx, &lambdamicrovms.RunMicrovmInput{
		ImageIdentifier:  aws.String(rec.LaunchSpec.ImageArn),
		ExecutionRoleArn: rec.LaunchSpec.ExecutionRoleArn,
		IdlePolicy:       buildIdlePolicy(ctx, cfg),
	})
	if err != nil {
		slog.WarnContext(ctx, "run microvm failed, marking env lost", "name", name, "error", err)
		// rec.MicrovmID, not "": ClaimForProvision never writes MicrovmID, so
		// the ledger's current value is still whatever rec had — non-empty
		// when this claim was a stale-takeover of another caller's own
		// provision attempt that had already reached SetState(provisioning).
		a.markLostBestEffort(ctx, name, rec.MicrovmID)
		return "", "", errRetryAcquire
	}
	microvmID = aws.ToString(out.MicrovmId)
	// Recorded immediately, ahead of waitForRunning, to keep the window in
	// which this MicroVM exists on AWS's side but isn't yet reflected in the
	// ledger as short as possible.
	if err := a.ledger.SetState(ctx, name, envStateProvisioning, microvmID, ""); err != nil {
		a.terminateMicrovm(context.WithoutCancel(ctx), microvmID)
		return "", "", fmt.Errorf("set env %s provisioning with new microvm: %w", name, err)
	}

	endpoint, err = a.waitForRunning(ctx, microvmID)
	if err != nil {
		slog.WarnContext(ctx, "provisioned microvm failed to reach running, marking env lost", "name", name, "microvm_id", microvmID, "error", err)
		a.terminateMicrovm(context.WithoutCancel(ctx), microvmID)
		a.markLostBestEffort(ctx, name, microvmID)
		return "", "", errRetryAcquire
	}
	if err := a.ledger.SetState(ctx, name, envStateRunning, microvmID, endpoint); err != nil {
		return "", "", fmt.Errorf("set env %s running: %w", name, err)
	}
	if err := a.startProbing(ctx, name); err != nil {
		return "", "", fmt.Errorf("start probing env %s: %w", name, err)
	}
	return endpoint, microvmID, nil
}

// startProbing begins periodic ticking for name via a.prober. Every
// binding that reaches envStateRunning needs one — mirage-type bindings
// have no one-shot escape hatch, unlike the fungible-pool design this
// replaces: on-vm-loss detection and native-suspend reconciliation (see
// runProbeTick) are load-bearing for every binding, not opt-in.
func (a *App) startProbing(ctx context.Context, name string) error {
	return a.prober.Start(ctx, name)
}

// microvmMaxLifetimeSeconds is the documented valid upper bound of
// RunMicrovmInput.MaximumDurationInSeconds (8 hours) — the longest a
// MicroVM can exist on this platform regardless of any other setting.
// eventBridgeProbeScheduler borrows it as a probe schedule's EndDate.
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
// safety valve, applied to every MicroVM at launch (see
// driveClaimForProvision). Phase 1 has no lamvmgr-driven idle-timeout
// evaluation of its own (see runProbeTick's doc comment) — this native
// safety valve is the sole mechanism suspending an idle binding's MicroVM
// for now; a later phase replaces/augments it with an explicit
// last-access-driven decision.
//
// AutoResumeEnabled is always false: lamvmgr drives resume itself,
// explicitly, via envLedger.ResumeBinding (see driveResume) when a request
// arrives against a suspended binding. AWS's own auto-resume-on-traffic
// would be a second, uncoordinated resume trigger outside the ledger's
// claim-before-act invariant, so it stays disabled.
//
// MaxIdleDurationSeconds is cfg.IdleTimeout plus
// nativeIdlePolicySafetyMarginSeconds, rounded to the nearest second, and
// the margin alone satisfies the API's minimum even when cfg.IdleTimeout is
// 0.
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
func buildIdlePolicy(ctx context.Context, cfg *LifecycleConfig) *types.IdlePolicy {
	maxIdle := *cfg.IdleTimeout + nativeIdlePolicySafetyMarginSeconds*time.Second
	suspendedDuration := max(*cfg.SuspendMax, nativeSuspendedDurationSeconds*time.Second)
	policy := &types.IdlePolicy{
		AutoResumeEnabled:        aws.Bool(false),
		MaxIdleDurationSeconds:   aws.Int32(int32(math.Round(maxIdle.Seconds()))),
		SuspendedDurationSeconds: aws.Int32(int32(math.Round(suspendedDuration.Seconds()))),
	}
	slog.DebugContext(ctx, "built idle policy", slog.Group("policy",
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
// waitForRunning is called after both RunMicrovm (fresh/reprovisioned
// launch, transient state: PENDING; see driveClaimForProvision) and
// ResumeMicrovm (see driveResume). SUSPENDED is tolerated as a transient
// state because a MicroVM being resumed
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
// parse as JSON, or parses with an empty Name is logged (with the
// triggering error, where there is one) and gets a 400 — there is currently
// only one probe tick source, so an empty Name is sufficient to detect "not
// a probe tick"; a second source would need an explicit discriminator.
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
	if tick.Name == "" {
		slog.WarnContext(ctx, "invoke: not a recognized probe tick, ignoring", "path", r.URL.Path, "name", tick.Name)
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
// clamps cfg.IdleTimeout and cfg.SuspendMax to non-negative (see
// clampNonNegativeDuration): a negative value can reach here either from
// c.base (a CLI flag/env var, unvalidated below kong's lower bound of 0 for
// a duration) or from an AWS-tag override (ApplyTags' duration parser
// accepts any value time.ParseDuration accepts, including negative ones),
// and buildIdlePolicy assumes both are non-negative.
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
	cfg.SuspendMax = clampNonNegativeDuration(ctx, "suspend_max", cfg.SuspendMax)
	return cfg, imageArn, nil
}

// clampNonNegativeDuration returns d unchanged if it is nil (unset) or
// already non-negative. A negative d is fail-safe clamped to a fresh
// pointer to 0 instead, with a warning logged under name (the
// LifecycleConfig field it came from). A fresh pointer is returned rather
// than overwriting *d in place, since d may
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
