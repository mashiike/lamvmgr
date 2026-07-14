package lamvmgr

import (
	"fmt"
	"reflect"
	"strconv"
	"sync"
	"time"
)

// Trigger values for LifecycleConfig.Trigger.
const (
	// TriggerNone rejects every HTTP request for the image with a 404 (see
	// resolveTrigger, ServeHTTP): the image opts in to no entry point.
	TriggerNone = "none"
	// TriggerHTTP lets ServeHTTP acquire and proxy to the image's MicroVMs
	// as normal.
	TriggerHTTP = "http"
)

// LifecycleConfig is the effective per-MicroVM-image lifecycle configuration:
// the result of merging lamvmgr's CLI-flag defaults with any per-image
// overrides parsed from the MicroVM image's AWS tags (see ApplyTags). Each
// field's lamvmgrtag struct tag names the AWS tag key (before any
// AppOptions.ResourceTagPrefix) it is read from.
type LifecycleConfig struct {
	// Trigger selects which entry point may acquire/proxy to this image's
	// MicroVMs. See TriggerNone / TriggerHTTP. An AWS-tag override outside
	// {TriggerNone, TriggerHTTP} bypasses this enum constraint (kong only
	// validates CLI flags/env vars), so resolveTrigger treats it the same as
	// unset: falls back to TriggerNone, logging a warning.
	Trigger *string `lamvmgrtag:"trigger" name:"trigger" help:"Entry point allowed to acquire this image's MicroVMs: none (default, HTTP requests get 404) or http." enum:"none,http" default:"none" env:"TRIGGER"`

	// Probe is the HTTP path the sweeper calls to ask a running MicroVM
	// whether it is busy or idle. Nil means idle is judged by in-flight
	// requests only.
	Probe *string `lamvmgrtag:"probe" name:"probe" help:"Probe path asking a MicroVM whether it is busy or idle. Unset means idle is judged by in-flight requests only." env:"PROBE"`

	// IdleTimeout is how long a MicroVM may stay idle — Healthy, for a
	// probe-configured image; response-completed, for a probe-less one —
	// before it is retired (see idleShouldTerminate, retireIdle):
	// terminated outright, or suspended first if SuspendMax is also
	// positive. 0 means it is retired the moment it would go idle: a
	// probe-configured MicroVM on its very first Healthy observation, and a
	// probe-less one synchronously by ServeHTTP right after proxying
	// (finishProbeLessRequest) rather than through a later tick. A positive
	// IdleTimeout applies the same way regardless of Probe: the MicroVM is
	// marked idle and left to runProbeTick's idle-timeout evaluation,
	// becoming a MicroVM Selection Tier 1 reuse candidate in the meantime.
	// buildIdlePolicy also derives the native IdlePolicy safety valve's
	// MaxIdleDurationSeconds from it (see that function's own doc comment),
	// applied to every MicroVM regardless of whether Probe is set. NewApp
	// guarantees this is never nil, the same as AuthTokenTTL.
	IdleTimeout *time.Duration `lamvmgrtag:"idle-timeout" name:"idle-timeout" default:"2m" help:"Idle duration before a MicroVM is retired (terminated, or suspended first if suspend-max is also set); 0 retires it the moment it would go idle." env:"IDLE_TIMEOUT"`

	// AuthTokenTTL is how long a CreateMicrovmAuthToken-issued token stays
	// valid. AWS requires this and caps it at 60 minutes.
	AuthTokenTTL *time.Duration `lamvmgrtag:"auth-token-ttl" name:"auth-token-ttl" help:"MicroVM auth token lifetime (1m-60m)." default:"15m" env:"AUTH_TOKEN_TTL"`

	// ExecutionRoleArn is passed through to RunMicrovmInput.ExecutionRoleArn.
	// Nil leaves the image's own default execution role in effect.
	ExecutionRoleArn *string `lamvmgrtag:"execution-role-arn" name:"execution-role-arn" help:"IAM role ARN assumed by the MicroVM during execution. Unset uses the image's default execution role." env:"EXECUTION_ROLE_ARN"`

	// MaxConcurrency is the maximum number of MicroVMs concurrently
	// executing a request for this image (Lambda's Reserved Concurrency
	// semantics: acquireMicrovm returns errMaxConcurrencyExceeded once it's
	// reached, ServeHTTP turns that into a 429, no queueing). Unlike this
	// struct's other fields, it isn't a pointer: resolveMaxConcurrency
	// treats any value below 1 — including the zero value from a
	// LifecycleConfig built without going through kong's CLI default — the
	// same as a misconfigured AWS-tag override, logging a warning and
	// falling back to 1.
	MaxConcurrency int32 `lamvmgrtag:"max-concurrency" name:"max-concurrency" default:"10000" help:"Maximum number of MicroVMs concurrently executing a request for this image; exceeding it returns 429 (Lambda's Reserved Concurrency semantics, no queueing). Values below 1 — including from an AWS-tag override — are treated as 1, with a warning." env:"MAX_CONCURRENCY"`

	// DrainHeadroom is MicroVM Selection Tier 1 placement's
	// remaining-lifetime guard: an idle MicroVM is only reused (see
	// acquireMicrovm) if its remaining lifetime before
	// microvmMaxLifetimeSeconds is at least this long, so a reused
	// MicroVM isn't handed a request it can't finish before AWS's own 8-hour
	// cap terminates it out from under it. An idle MicroVM failing this
	// guard is left for runProbeTick to terminate instead. NewApp guarantees
	// this is never nil, the same as AuthTokenTTL/IdleTimeout.
	DrainHeadroom *time.Duration `lamvmgrtag:"drain-headroom" name:"drain-headroom" default:"10m" help:"Minimum remaining lifetime (before the platform's 8-hour cap) an idle MicroVM must have to be reused by MicroVM Selection Tier 1 placement; otherwise it is left for idle-timeout termination." env:"DRAIN_HEADROOM"`

	// SuspendMax is the maximum duration an idle MicroVM may stay Suspended
	// before buildIdlePolicy's native SuspendedDurationSeconds safety valve
	// reclaims it. 0 (the default) disables the suspend stage entirely: an
	// idle MicroVM that has earned exit (see idleShouldTerminate) always goes
	// straight to Terminated instead of Suspended (see retireIdle), and
	// acquireSuspendedMicrovm's MicroVM Selection Tier 2 placement never
	// participates for this image. Once positive, suspend-max overrun
	// recovery is delegated entirely to AWS's own native idle policy (see
	// buildIdlePolicy) — lamvmgr itself never issues TerminateMicrovm
	// against a MicroVM it suspended. NewApp guarantees this is never nil, the same as
	// AuthTokenTTL/IdleTimeout/DrainHeadroom.
	SuspendMax *time.Duration `lamvmgrtag:"suspend-max" name:"suspend-max" default:"0" help:"Maximum duration an idle MicroVM may stay Suspended before AWS's own native idle policy reclaims it; 0 (default) disables the suspend stage entirely (idle MicroVMs are terminated instead)." env:"SUSPEND_MAX"`
}

// lifecycleConfigTagField is one LifecycleConfig field's lamvmgrtag metadata:
// its struct field index, the AWS tag name it is read from, and a parser
// converting a raw tag value into that field's reflect.Value. Used by
// ApplyTags.
type lifecycleConfigTagField struct {
	index int
	name  string
	parse func(raw string) (reflect.Value, error)
}

// lifecycleConfigTagFields returns every LifecycleConfig field carrying a
// lamvmgrtag struct tag, computed once via reflection and cached for
// subsequent calls. Returns an error if any such field's type has no
// registered parser (see lifecycleConfigTagParser).
var lifecycleConfigTagFields = sync.OnceValues(func() ([]lifecycleConfigTagField, error) {
	t := reflect.TypeFor[LifecycleConfig]()
	fields := make([]lifecycleConfigTagField, 0, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		name, ok := f.Tag.Lookup("lamvmgrtag")
		if !ok {
			continue
		}
		parse, err := lifecycleConfigTagParser(f.Type)
		if err != nil {
			return nil, fmt.Errorf("lamvmgr: LifecycleConfig field %s: %w", f.Name, err)
		}
		fields = append(fields, lifecycleConfigTagField{
			index: i,
			name:  name,
			parse: parse,
		})
	}
	return fields, nil
})

// lifecycleConfigTagParser returns a function parsing a raw AWS tag value
// into a reflect.Value of type t, for each LifecycleConfig field type
// ApplyTags supports (*string, *time.Duration, int32). Returns an error if t
// isn't one of those.
func lifecycleConfigTagParser(t reflect.Type) (func(raw string) (reflect.Value, error), error) {
	switch t {
	case reflect.TypeFor[*string]():
		return func(raw string) (reflect.Value, error) {
			return reflect.ValueOf(&raw), nil
		}, nil
	case reflect.TypeFor[*time.Duration]():
		return func(raw string) (reflect.Value, error) {
			d, err := time.ParseDuration(raw)
			if err != nil {
				return reflect.Value{}, err
			}
			return reflect.ValueOf(&d), nil
		}, nil
	case reflect.TypeFor[int32]():
		return func(raw string) (reflect.Value, error) {
			n, err := strconv.ParseInt(raw, 10, 32)
			if err != nil {
				return reflect.Value{}, err
			}
			return reflect.ValueOf(int32(n)), nil
		}, nil
	default:
		return nil, fmt.Errorf("no tag parser registered for type %s", t)
	}
}

// ApplyTags returns a LifecycleConfig combining c (lamvmgr's CLI-flag
// defaults) with any per-image overrides found in tags: for each of c's
// fields, if tags contains prefix+that field's lamvmgrtag name, its parsed
// value takes precedence, otherwise c's value is kept. Returns an error if a
// present tag's value fails to parse.
func (c *LifecycleConfig) ApplyTags(prefix string, tags map[string]string) (*LifecycleConfig, error) {
	fields, err := lifecycleConfigTagFields()
	if err != nil {
		return nil, err
	}

	merged := *c
	v := reflect.ValueOf(&merged).Elem()

	for _, f := range fields {
		key := prefix + f.name
		raw, ok := tags[key]
		if !ok {
			continue
		}
		parsed, err := f.parse(raw)
		if err != nil {
			return nil, fmt.Errorf("parse tag %s=%q: %w", key, raw, err)
		}
		v.Field(f.index).Set(parsed)
	}

	return &merged, nil
}
