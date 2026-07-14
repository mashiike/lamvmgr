package lamvmgr

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestParseCLI(t *testing.T) {
	t.Run("uses default values", func(t *testing.T) {
		t.Parallel()
		cli, _, err := parseCLI([]string{"--domain-suffix=example.com"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cli.DomainSuffix != "example.com" {
			t.Errorf("DomainSuffix = %q, want %q", cli.DomainSuffix, "example.com")
		}
		if cli.IdleTimeout == nil || *cli.IdleTimeout != 2*time.Minute {
			t.Errorf("IdleTimeout = %v, want 2m", cli.IdleTimeout)
		}
		if cli.DrainHeadroom == nil || *cli.DrainHeadroom != 10*time.Minute {
			t.Errorf("DrainHeadroom = %v, want 10m", cli.DrainHeadroom)
		}
		if cli.AuthTokenTTL == nil || *cli.AuthTokenTTL != 15*time.Minute {
			t.Errorf("AuthTokenTTL = %v, want 15m", cli.AuthTokenTTL)
		}
		if cli.Trigger == nil || *cli.Trigger != TriggerNone {
			t.Errorf("Trigger = %v, want %q", cli.Trigger, TriggerNone)
		}
		if cli.ConfigCacheTTL != 5*time.Minute {
			t.Errorf("ConfigCacheTTL = %v, want %v", cli.ConfigCacheTTL, 5*time.Minute)
		}
		if cli.NotFoundCacheTTL != 10*time.Second {
			t.Errorf("NotFoundCacheTTL = %v, want %v", cli.NotFoundCacheTTL, 10*time.Second)
		}
		if cli.ResourceTagPrefix != "lamvmgr:" {
			t.Errorf("ResourceTagPrefix = %q, want %q", cli.ResourceTagPrefix, "lamvmgr:")
		}
		if cli.ProbeInterval != time.Minute {
			t.Errorf("ProbeInterval = %v, want %v", cli.ProbeInterval, time.Minute)
		}
		if cli.SchedulerGroupName != "lamvmgr" {
			t.Errorf("SchedulerGroupName = %q, want %q", cli.SchedulerGroupName, "lamvmgr")
		}
		if cli.SchedulerRoleArn != nil {
			t.Errorf("SchedulerRoleArn = %v, want nil", cli.SchedulerRoleArn)
		}
		if cli.DynamoDBTable != "lamvmgr" {
			t.Errorf("DynamoDBTable = %q, want %q", cli.DynamoDBTable, "lamvmgr")
		}
		if !cli.AutoEnsure {
			t.Error("AutoEnsure = false, want true")
		}
	})

	t.Run("--no-auto-ensure disables AutoEnsure", func(t *testing.T) {
		t.Parallel()
		cli, _, err := parseCLI([]string{"--domain-suffix=example.com", "--no-auto-ensure"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cli.AutoEnsure {
			t.Error("AutoEnsure = true, want false")
		}
	})

	t.Run("--not-found-cache-ttl overrides the default", func(t *testing.T) {
		t.Parallel()
		cli, _, err := parseCLI([]string{"--domain-suffix=example.com", "--not-found-cache-ttl=1m"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cli.NotFoundCacheTTL != time.Minute {
			t.Errorf("NotFoundCacheTTL = %v, want %v", cli.NotFoundCacheTTL, time.Minute)
		}
	})

	t.Run("LAMVMGR_AUTO_ENSURE=false disables AutoEnsure", func(t *testing.T) {
		t.Setenv("LAMVMGR_AUTO_ENSURE", "false")

		cli, _, err := parseCLI([]string{"--domain-suffix=example.com"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cli.AutoEnsure {
			t.Error("AutoEnsure = true, want false")
		}
	})

	t.Run("can be overridden by environment variables", func(t *testing.T) {
		t.Setenv("LAMVMGR_DOMAIN_SUFFIX", "example.com")
		t.Setenv("LAMVMGR_CONFIG_CACHE_TTL", "10m")
		t.Setenv("LAMVMGR_NOT_FOUND_CACHE_TTL", "30s")
		t.Setenv("LAMVMGR_DEFAULT_IDLE_TIMEOUT", "30s")
		t.Setenv("LAMVMGR_RESOURCE_TAG_PREFIX", "custom:")
		t.Setenv("LAMVMGR_PROBE_INTERVAL", "5m")
		t.Setenv("LAMVMGR_SCHEDULER_GROUP_NAME", "custom-group")
		t.Setenv("LAMVMGR_SCHEDULER_ROLE_ARN", "arn:aws:iam::123456789012:role/scheduler")
		t.Setenv("LAMVMGR_DYNAMODB_TABLE", "lamvmgr-idle")

		cli, _, err := parseCLI(nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cli.DomainSuffix != "example.com" {
			t.Errorf("DomainSuffix = %q, want %q", cli.DomainSuffix, "example.com")
		}
		if cli.ConfigCacheTTL != 10*time.Minute {
			t.Errorf("ConfigCacheTTL = %v, want %v", cli.ConfigCacheTTL, 10*time.Minute)
		}
		if cli.NotFoundCacheTTL != 30*time.Second {
			t.Errorf("NotFoundCacheTTL = %v, want %v", cli.NotFoundCacheTTL, 30*time.Second)
		}
		if cli.IdleTimeout == nil || *cli.IdleTimeout != 30*time.Second {
			t.Errorf("IdleTimeout = %v, want 30s", cli.IdleTimeout)
		}
		if cli.ResourceTagPrefix != "custom:" {
			t.Errorf("ResourceTagPrefix = %q, want %q", cli.ResourceTagPrefix, "custom:")
		}
		if cli.ProbeInterval != 5*time.Minute {
			t.Errorf("ProbeInterval = %v, want %v", cli.ProbeInterval, 5*time.Minute)
		}
		if cli.SchedulerGroupName != "custom-group" {
			t.Errorf("SchedulerGroupName = %q, want %q", cli.SchedulerGroupName, "custom-group")
		}
		if cli.SchedulerRoleArn == nil || *cli.SchedulerRoleArn != "arn:aws:iam::123456789012:role/scheduler" {
			t.Errorf("SchedulerRoleArn = %v, want %q", cli.SchedulerRoleArn, "arn:aws:iam::123456789012:role/scheduler")
		}
		if cli.DynamoDBTable != "lamvmgr-idle" {
			t.Errorf("DynamoDBTable = %q, want %q", cli.DynamoDBTable, "lamvmgr-idle")
		}
	})

	t.Run("flag takes precedence over environment variable", func(t *testing.T) {
		t.Setenv("LAMVMGR_DOMAIN_SUFFIX", "example.com")

		cli, _, err := parseCLI([]string{"--domain-suffix=other.example.com"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cli.DomainSuffix != "other.example.com" {
			t.Errorf("DomainSuffix = %q, want %q", cli.DomainSuffix, "other.example.com")
		}
	})

	t.Run("invalid log-level is an error", func(t *testing.T) {
		t.Parallel()
		_, _, err := parseCLI([]string{"--domain-suffix=example.com", "--log-level=verbose"})
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("omitting domain-suffix is an error", func(t *testing.T) {
		t.Parallel()
		_, _, err := parseCLI(nil)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestRun_exitsWithCode1AndWritesStderrOnParseError(t *testing.T) {
	t.Parallel()

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"--log-level=verbose"}, &stdout, &stderr)
	if code != 1 {
		t.Errorf("code = %d, want 1", code)
	}
	if stderr.Len() == 0 {
		t.Error("expected error message on stderr, got none")
	}
}

func TestNewLogger_writesToInjectedWriter(t *testing.T) {
	t.Parallel()

	cli := &CLI{Color: false, LogFormat: "json", LogLevel: "info"}
	var buf bytes.Buffer
	logger, err := newLogger(cli, &buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	logger.Info("hello")
	if buf.Len() == 0 {
		t.Error("expected log output in the injected writer, got none")
	}
}
