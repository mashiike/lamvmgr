package lamvmgr

import (
	"testing"
	"time"
)

func TestLifecycleConfig_ApplyTags(t *testing.T) {
	t.Parallel()

	idleTimeout := time.Minute
	base := &LifecycleConfig{
		IdleTimeout:  &idleTimeout,
		AuthTokenTTL: durationPtr(15 * time.Minute),
	}

	t.Run("empty tags leave base as-is", func(t *testing.T) {
		t.Parallel()
		merged, err := base.ApplyTags("lamvmgr:", nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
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
			"lamvmgr:idle-timeout":       "30m",
			"lamvmgr:execution-role-arn": "arn:aws:iam::123456789012:role/override",
		}
		merged, err := base.ApplyTags("lamvmgr:", tags)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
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
		merged, err := base.ApplyTags("lamvmgr:", map[string]string{"idle-timeout": "45m"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if merged.IdleTimeout != base.IdleTimeout {
			t.Errorf("IdleTimeout = %v, want unchanged %v", merged.IdleTimeout, base.IdleTimeout)
		}
	})

	t.Run("empty prefix uses tag names directly", func(t *testing.T) {
		t.Parallel()
		merged, err := base.ApplyTags("", map[string]string{"idle-timeout": "45m"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if merged.IdleTimeout == nil || *merged.IdleTimeout != 45*time.Minute {
			t.Errorf("IdleTimeout = %v, want 45m", merged.IdleTimeout)
		}
	})

	t.Run("does not mutate base", func(t *testing.T) {
		t.Parallel()
		_, err := base.ApplyTags("lamvmgr:", map[string]string{"lamvmgr:idle-timeout": "45m"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if base.IdleTimeout != &idleTimeout || *base.IdleTimeout != time.Minute {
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

}
