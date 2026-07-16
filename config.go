package lamvmgr

import (
	"fmt"
	"reflect"
	"strconv"
	"sync"
	"time"
)

// LifecycleConfig is the effective per-MicroVM-image lifecycle configuration:
// the result of merging lamvmgr's CLI-flag defaults with any per-image
// overrides parsed from the MicroVM image's AWS tags (see ApplyTags). Each
// field's lamvmgrtag struct tag names the AWS tag key (before any
// AppOptions.ResourceTagPrefix) it is read from.
type LifecycleConfig struct {
	// IdleTimeout is currently only consulted by buildIdlePolicy, to derive
	// the native IdlePolicy safety valve's MaxIdleDurationSeconds (see that
	// function's own doc comment) — Phase 1 has no lamvmgr-driven
	// idle-timeout evaluation of its own (see runProbeTick's doc comment); a
	// later phase is responsible for that. NewApp guarantees this is never
	// nil, the same as AuthTokenTTL.
	IdleTimeout *time.Duration `lamvmgrtag:"idle-timeout" name:"idle-timeout" default:"2m" help:"Idle duration before AWS's own native idle policy suspends the MicroVM (lamvmgr does not itself evaluate idleness in Phase 1). 0 makes it eligible for suspension the moment it goes idle; see suspend-max for how long it then stays Suspended before AWS reclaims it." env:"IDLE_TIMEOUT"`

	// AuthTokenTTL is how long a CreateMicrovmAuthToken-issued token stays
	// valid. AWS requires this and caps it at 60 minutes.
	AuthTokenTTL *time.Duration `lamvmgrtag:"auth-token-ttl" name:"auth-token-ttl" help:"MicroVM auth token lifetime (1m-60m)." default:"15m" env:"AUTH_TOKEN_TTL"`

	// ExecutionRoleArn is passed through to RunMicrovmInput.ExecutionRoleArn.
	// Nil leaves the image's own default execution role in effect.
	ExecutionRoleArn *string `lamvmgrtag:"execution-role-arn" name:"execution-role-arn" help:"IAM role ARN assumed by the MicroVM during execution. Unset uses the image's default execution role." env:"EXECUTION_ROLE_ARN"`

	// SuspendMax is the maximum duration a resumed MicroVM may stay
	// Suspended before buildIdlePolicy's native SuspendedDurationSeconds
	// safety valve reclaims it. AWS's own IdlePolicy API enforces its own
	// minimum for this field regardless of SuspendMax (see
	// nativeSuspendedDurationSeconds) — 0 (the default) does not skip the
	// Suspended state, it just leaves that platform minimum as the only
	// wait before reclaim, rather than the caller-chosen SuspendMax — see
	// buildIdlePolicy's own doc comment. NewApp guarantees this is never
	// nil, the same as AuthTokenTTL/IdleTimeout.
	SuspendMax *time.Duration `lamvmgrtag:"suspend-max" name:"suspend-max" default:"0" help:"Maximum duration an idle MicroVM may stay Suspended before AWS's own native idle policy reclaims it. AWS enforces its own minimum regardless of this setting, so 0 (default) does not skip the Suspended state — it just leaves that platform minimum as the only wait before reclaim." env:"SUSPEND_MAX"`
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
