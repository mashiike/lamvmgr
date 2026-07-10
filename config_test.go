package lamvmgr

import (
	"testing"
	"time"
)

func TestLifecycleConfig_ApplyTags(t *testing.T) {
	t.Parallel()

	probe := "/base-ping"
	idleTimeout := time.Minute
	base := &LifecycleConfig{
		Probe:        &probe,
		IdleTimeout:  &idleTimeout,
		AuthTokenTTL: durationPtr(15 * time.Minute),
	}

	t.Run("empty tags leave base as-is", func(t *testing.T) {
		t.Parallel()
		merged, err := base.ApplyTags("lamvmgr:", nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if merged.Probe != base.Probe {
			t.Errorf("Probe = %v, want %v", merged.Probe, base.Probe)
		}
		if merged.IdleTimeout != base.IdleTimeout {
			t.Errorf("IdleTimeout = %v, want %v", merged.IdleTimeout, base.IdleTimeout)
		}
		if merged.AuthTokenTTL != base.AuthTokenTTL {
			t.Errorf("AuthTokenTTL = %v, want %v", merged.AuthTokenTTL, base.AuthTokenTTL)
		}
	})

	t.Run("tags under prefix override base per field", func(t *testing.T) {
		t.Parallel()
		tags := map[string]string{
			"lamvmgr:probe":              "/override-ping",
			"lamvmgr:idle-timeout":       "30m",
			"lamvmgr:execution-role-arn": "arn:aws:iam::123456789012:role/override",
			"lamvmgr:trigger":            TriggerHTTP,
			"lamvmgr:max-concurrency":    "5",
		}
		merged, err := base.ApplyTags("lamvmgr:", tags)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if merged.Probe == nil || *merged.Probe != "/override-ping" {
			t.Errorf("Probe = %v, want /override-ping", merged.Probe)
		}
		if merged.IdleTimeout == nil || *merged.IdleTimeout != 30*time.Minute {
			t.Errorf("IdleTimeout = %v, want 30m", merged.IdleTimeout)
		}
		if merged.AuthTokenTTL != base.AuthTokenTTL {
			t.Errorf("AuthTokenTTL = %v, want base's %v (not overridden)", merged.AuthTokenTTL, base.AuthTokenTTL)
		}
		if merged.ExecutionRoleArn == nil || *merged.ExecutionRoleArn != "arn:aws:iam::123456789012:role/override" {
			t.Errorf("ExecutionRoleArn = %v, want arn:aws:iam::123456789012:role/override", merged.ExecutionRoleArn)
		}
		if merged.Trigger == nil || *merged.Trigger != TriggerHTTP {
			t.Errorf("Trigger = %v, want %v", merged.Trigger, TriggerHTTP)
		}
		if merged.MaxConcurrency != 5 {
			t.Errorf("MaxConcurrency = %d, want 5", merged.MaxConcurrency)
		}
	})

	t.Run("an unknown tag (e.g. the removed lamvmgr:strategy) is ignored, not an error", func(t *testing.T) {
		t.Parallel()
		merged, err := base.ApplyTags("lamvmgr:", map[string]string{"lamvmgr:strategy": "pool"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if merged.IdleTimeout != base.IdleTimeout {
			t.Errorf("IdleTimeout = %v, want unchanged %v", merged.IdleTimeout, base.IdleTimeout)
		}
	})

	t.Run("max_concurrency accepts a negative value (resolveMaxConcurrency clamps it later, not ApplyTags)", func(t *testing.T) {
		t.Parallel()
		merged, err := base.ApplyTags("lamvmgr:", map[string]string{"lamvmgr:max-concurrency": "-1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if merged.MaxConcurrency != -1 {
			t.Errorf("MaxConcurrency = %d, want -1", merged.MaxConcurrency)
		}
	})

	t.Run("max_concurrency accepts 0 (resolveMaxConcurrency clamps it later, not ApplyTags)", func(t *testing.T) {
		t.Parallel()
		merged, err := base.ApplyTags("lamvmgr:", map[string]string{"lamvmgr:max-concurrency": "0"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if merged.MaxConcurrency != 0 {
			t.Errorf("MaxConcurrency = %d, want 0", merged.MaxConcurrency)
		}
	})

	t.Run("suspend_max tag overrides base, and base's own 0 default is left as-is", func(t *testing.T) {
		t.Parallel()
		baseWithSuspendMax := &LifecycleConfig{
			SuspendMax:   durationPtr(0),
			AuthTokenTTL: durationPtr(15 * time.Minute),
		}

		unchanged, err := baseWithSuspendMax.ApplyTags("lamvmgr:", nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if unchanged.SuspendMax == nil || *unchanged.SuspendMax != 0 {
			t.Errorf("SuspendMax = %v, want 0 (default, unchanged)", unchanged.SuspendMax)
		}

		overridden, err := baseWithSuspendMax.ApplyTags("lamvmgr:", map[string]string{"lamvmgr:suspend-max": "30m"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if overridden.SuspendMax == nil || *overridden.SuspendMax != 30*time.Minute {
			t.Errorf("SuspendMax = %v, want 30m", overridden.SuspendMax)
		}
	})

	t.Run("tags without the prefix are ignored", func(t *testing.T) {
		t.Parallel()
		merged, err := base.ApplyTags("lamvmgr:", map[string]string{"probe": "/no-prefix-ping"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if merged.Probe != base.Probe {
			t.Errorf("Probe = %v, want unchanged %v", merged.Probe, base.Probe)
		}
	})

	t.Run("empty prefix uses tag names directly", func(t *testing.T) {
		t.Parallel()
		merged, err := base.ApplyTags("", map[string]string{"probe": "/no-prefix-ping"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if merged.Probe == nil || *merged.Probe != "/no-prefix-ping" {
			t.Errorf("Probe = %v, want /no-prefix-ping", merged.Probe)
		}
	})

	t.Run("does not mutate base", func(t *testing.T) {
		t.Parallel()
		overrideProbe := "/mutation-check"
		_, err := base.ApplyTags("lamvmgr:", map[string]string{"lamvmgr:probe": overrideProbe})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if base.Probe != &probe || *base.Probe != "/base-ping" {
			t.Errorf("base was mutated: %+v", base)
		}
	})

	t.Run("invalid duration is an error", func(t *testing.T) {
		t.Parallel()
		for _, key := range []string{"idle-timeout", "auth-token-ttl", "suspend-max"} {
			t.Run(key, func(t *testing.T) {
				t.Parallel()
				_, err := base.ApplyTags("lamvmgr:", map[string]string{"lamvmgr:" + key: "not-a-duration"})
				if err == nil {
					t.Fatal("expected error, got nil")
				}
			})
		}
	})

	t.Run("non-numeric max_concurrency is an error", func(t *testing.T) {
		t.Parallel()
		_, err := base.ApplyTags("lamvmgr:", map[string]string{"lamvmgr:max-concurrency": "not-a-number"})
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}
