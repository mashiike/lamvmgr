package lamvmgr

//go:generate go run go.uber.org/mock/mockgen -source=store.go -destination=store_mock_test.go -package=lamvmgr

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/guregu/dynamo/v2"
	"github.com/oklog/ulid/v2"
)

// attrPK / attrSK are this table's DynamoDB key attribute names.
const (
	attrPK = "PK"
	attrSK = "SK"
)

// recordTableTTLAttribute is the attribute ensureTable enables DynamoDB's
// TTL sweep on.
const recordTableTTLAttribute = "ExpiresAt"

// envState values for envRecord.State: a named environment's binding
// lifecycle. There is no "terminated" state value — a record becomes
// absent by deletion ahead of TerminateMicrovm (Purge/TTL path only, a
// later phase — see docs). envStateLost is reached when a tick observes
// the bound MicroVM gone from AWS's side (native idle policy reclaim, or
// an external terminate) while the environment name itself is still meant
// to persist: unlike every other non-absent state, envStateLost has no
// bound MicroVM (MicrovmID is cleared) — see MarkLost.
const (
	envStateProvisioning = "provisioning"
	envStateRunning      = "running"
	envStateSuspended    = "suspended"
	envStateResuming     = "resuming"
	envStateLost         = "lost"
	envStateTerminating  = "terminating"
)

// OnVMLoss values for envRecord.OnVMLoss: the per-binding policy governing
// what acquireMicrovm does when it observes envStateLost.
const (
	// OnVMLossGone answers a request against a envStateLost binding with a
	// permanent failure (410) rather than silently relaunching — the
	// fail-closed default, since automatic MicroVM re-creation is a cost and
	// security surprise a binding must opt into.
	OnVMLossGone = "gone"
	// OnVMLossReprovision answers a request against a envStateLost binding
	// by driving a fresh RunMicrovm for it (see ClaimForProvision),
	// preserving the environment name across the underlying MicroVM's loss.
	OnVMLossReprovision = "reprovision"
)

// launchSpec is a binding's re-launch recipe: what CreateBinding is given
// once (at binding creation) and acquireMicrovm reads back verbatim to
// drive both the binding's very first RunMicrovm and any later
// OnVMLossReprovision. ImageArn is resolved once, at CreateBinding time,
// from the same config.Get(name) lookup acquireMicrovm itself uses for
// LifecycleConfig — a single source of truth, rather than re-resolving it
// independently on every reprovision and risking drift between the two.
type launchSpec struct {
	ImageArn         string
	ExecutionRoleArn *string
}

// envRecord is the ledger table's single item shape: one item per named
// environment binding — not per MicroVM. A binding's MicrovmID moves
// between a real value (envStateRunning/envStateSuspended/
// envStateResuming/envStateProvisioning) and "" (envStateLost): the
// environment name is the persistent unit, the underlying MicroVM is not.
type envRecord struct {
	PK string `dynamo:"PK,hash"`
	SK string `dynamo:"SK,range"`
	// State is this binding's envState.
	State string
	// MicrovmID is the currently-bound MicroVM's ID, or "" if none is bound
	// (envStateLost, or a freshly CreateBinding-d record that has never been
	// provisioned yet).
	MicrovmID string
	// Endpoint is MicrovmID's proxy target, valid only while State is
	// envStateRunning.
	Endpoint string
	// LaunchSpec is this binding's re-launch recipe (see launchSpec).
	LaunchSpec launchSpec
	// OnVMLoss is this binding's on-vm-loss policy (see OnVMLossGone /
	// OnVMLossReprovision).
	OnVMLoss string
	// CreatedAt is this binding's creation time (CreateBinding), not the
	// underlying MicroVM's — a binding outlives any number of MicroVMs
	// bound to it over time.
	CreatedAt time.Time
	// TransitionDeadline is the claim-before-act stale-takeover deadline for
	// this binding's in-flight transition (envStateResuming or
	// envStateProvisioning only): a concurrent caller may re-claim the
	// binding once this deadline has passed, on the assumption its original
	// claimant died mid-drive. Deliberately a separate attribute from
	// ExpiresAt, not reused: ExpiresAt is this table's DynamoDB TTL sweep
	// trigger (recordTableTTLAttribute) and must never carry a
	// resume/provision deadline, or the sweep would delete a sticky
	// binding out from under it. A freshly CreateBinding-d record is given
	// TransitionDeadline 0 (already elapsed) so its very first
	// acquireMicrovm caller can win ClaimForProvision through the exact
	// same stale-takeover branch a later reprovision uses — no separate
	// first-launch code path is needed.
	TransitionDeadline int64
	// Version is this record's optimistic-concurrency token: a fresh ULID
	// generated on every write that creates or transitions the record. A
	// ULID rather than a counter rules out the ABA problem a re-created
	// record could otherwise cause: two records can never coincidentally
	// share a Version, even across a Delete followed by a fresh
	// CreateBinding.
	Version string
	// ExpiresAt is this record's DynamoDB TTL sweep marker. Deliberately
	// left unset (omitted, via the omitempty tag below) for the lifetime of
	// this slice: a mirage-type binding is sticky by design and must not be
	// TTL-reaped while its name is still meant to exist. The Purge/TTL path
	// that gives bindings a real expiry is a later phase's responsibility.
	ExpiresAt int64 `dynamo:",omitempty"`
}

// envPK returns name's partition key value. Each named environment binding
// owns its own partition (one item), unlike the image-shared partitions of
// the fungible-pool design this replaces.
func envPK(name string) string { return "ENV#" + name }

// envSK is every envRecord's fixed range key: one item per partition, so
// SK carries no per-item identity of its own.
const envSK = "BINDING"

// name recovers rec's environment name from its PK, inverting envPK. Used
// by callers that discover records via ScanAll, which spans every binding
// and so — unlike Get — has no already-known name to pass alongside the
// record.
func (rec envRecord) name() string { return strings.TrimPrefix(rec.PK, "ENV#") }

// errEnvRecordConflict is returned by envLedger.SetState when a record was
// concurrently modified since it was last read, and the retry budget was
// exhausted.
var errEnvRecordConflict = errors.New("env record was concurrently modified")

// errEnvRecordClaimLost is returned by envLedger.ResumeBinding,
// envLedger.ClaimForProvision, envLedger.TransitionState, and
// envLedger.MarkLost when the record's required State/Version (or, for
// MarkLost, MicrovmID) condition no longer holds at write time: a
// concurrent caller already moved this binding on first. This is how the
// loser finds out in each case.
var errEnvRecordClaimLost = errors.New("env record claim lost to a concurrent caller")

// envLedger is the boundary lamvmgr's own persisted per-binding lifecycle
// state is stored behind, consumed by acquireMicrovm/ServeHTTP/
// runProbeTick. One item per named environment binding (envRecord)
// replaces the former one-item-per-MicroVM design: a binding's identity —
// and its record — outlives any single MicroVM bound to it.
type envLedger interface {
	// CreateBinding creates name's envRecord in envStateProvisioning, with
	// MicrovmID "" (unprovisioned), TransitionDeadline 0 (already elapsed —
	// see envRecord's own doc comment), CreatedAt set to now, and spec/
	// onVMLoss stored verbatim for later (re)launches. Guarded by
	// attribute_not_exists, not optimistic-concurrency: this is creation,
	// not a state transition, and doubles as the name-uniqueness
	// constraint (claim-on-name) — a second CreateBinding for the same
	// name fails.
	CreateBinding(ctx context.Context, name string, spec launchSpec, onVMLoss string, now time.Time) error

	// SetState transitions name's envRecord to state, optimistically
	// concurrency-controlled (retried internally against
	// errEnvRecordConflict; the caller never sees a version). Used only by
	// a caller that already owns the record outright — just after
	// CreateBinding/ClaimForProvision (provisioning -> running, once
	// RunMicrovm/waitForRunning succeed) or just after ResumeBinding
	// (resuming -> running, once ResumeMicrovm/waitForRunning succeed) — so
	// retrying past a transient conflict is safe: there is no other writer
	// with a legitimate claim on this record while it is provisioning or
	// resuming. If microvmID is non-empty, it replaces the record's stored
	// MicrovmID; if endpoint is non-empty, it replaces Endpoint; pass "" to
	// leave either unchanged. Transitioning to envStateRunning also clears
	// TransitionDeadline back to 0, since a running binding is not subject
	// to stale-takeover. A no-op if name's envRecord doesn't exist
	// (already deleted).
	SetState(ctx context.Context, name, state, microvmID, endpoint string) error

	// Get returns name's envRecord, or ok=false if none exists (never
	// created, or already deleted). Uses a strongly consistent read: this
	// is the sole read acquireMicrovm and runProbeTick base every
	// subsequent conditional write on, so it must never observe a stale
	// Version (see .claude/rules/ledger-concurrency.md).
	Get(ctx context.Context, name string) (rec envRecord, ok bool, err error)

	// ScanAll returns every binding's envRecord via a single, internally
	// paginated table Scan — the reconcile loop's per-round input (see
	// reconcileScheduler). Eventually consistent: reconcile's correctness
	// comes from runProbeTick's own claim-before-act writes, not from
	// Scan's freshness.
	ScanAll(ctx context.Context) ([]envRecord, error)

	// ResumeBinding attempts acquireMicrovm's resume claim over
	// name's envRecord: transitions it to envStateResuming, bumping
	// Version and setting TransitionDeadline to deadline, if it is either
	// still envStateSuspended (the ordinary case) or envStateResuming with
	// its current TransitionDeadline already elapsed (before now) — a
	// stale-takeover of a resume some earlier claimant never finished
	// driving to completion (see runProbeTick's on-vm-loss reconciliation
	// for how such a claimant's death is otherwise detected). The winner,
	// and only the winner, calls ResumeMicrovm. Returns
	// errEnvRecordClaimLost if neither condition holds — a concurrent
	// caller already claimed this resume (ordinary or stale-takeover)
	// first — in which case the caller falls back to wait-for-wake
	// (poll Get until the binding leaves envStateResuming).
	ResumeBinding(ctx context.Context, name, expectedVersion string, deadline int64, now time.Time) error

	// ClaimForProvision attempts the (re)provision claim over name's
	// envRecord: transitions it to envStateProvisioning, bumping Version
	// and setting TransitionDeadline to deadline, if it is either still
	// envStateLost (an on-vm-loss OnVMLossReprovision) or
	// envStateProvisioning with its current TransitionDeadline already
	// elapsed — which also covers a binding's very first provision, since
	// CreateBinding leaves a fresh record in exactly that shape (State
	// envStateProvisioning, TransitionDeadline 0). The winner, and only the
	// winner, calls RunMicrovm. Returns errEnvRecordClaimLost if neither
	// condition holds, in which case the caller falls back to wait-for-wake.
	ClaimForProvision(ctx context.Context, name, expectedVersion string, deadline int64, now time.Time) error

	// TransitionState attempts runProbeTick's observation-driven exclusive
	// claim over name's envRecord: moves it from fromState to toState,
	// bumping Version, only if it is still fromState at expectedVersion —
	// used for the tick's envStateRunning -> envStateSuspended
	// reconciliation once GetMicrovm reports the MicroVM SUSPENDED (Phase 1
	// relies on the MicroVM's native IdlePolicy safety valve to decide
	// *when* that happens; see buildIdlePolicy). Returns
	// errEnvRecordClaimLost if the condition no longer holds, in which case
	// the caller abandons this transition rather than retrying — the next
	// tick observes the record afresh instead.
	TransitionState(ctx context.Context, name, fromState, toState, expectedVersion string, now time.Time) error

	// MarkLost is runProbeTick's on-vm-loss reconciliation: transitions
	// name's envRecord to envStateLost and clears MicrovmID/Endpoint,
	// bumping Version, only if its MicrovmID is still deadMicrovmID — the
	// MicroVM ID this tick itself observed gone from AWS's side. If a
	// concurrent ClaimForProvision has already replaced it with a fresh
	// MicrovmID (a reprovision beat this tick to noticing the loss), that
	// condition no longer holds and this call backs off
	// (errEnvRecordClaimLost) rather than clobbering the new binding. This
	// never deletes the record: the environment name is meant to persist
	// through the loss of any single MicroVM bound to it (see docs on
	// on-vm-loss).
	MarkLost(ctx context.Context, name, deadMicrovmID string) error

	// ClaimTick attempts the reconcile loop's shared TICK#ALL lease
	// claim/renewal for one round (see reconcileScheduler): succeeds (true)
	// if the lease is unclaimed, the previous owner's lease has expired, or
	// ownerID already holds it (renewal) — in which case it's overwritten
	// with Owner=ownerID and ExpiresAt=now.Add(ttl). Returns (false, nil) —
	// not an error — if a different owner's lease is still live: the caller
	// must skip Scan+reconcile for this round entirely.
	ClaimTick(ctx context.Context, ownerID string, now time.Time, ttl time.Duration) (bool, error)
}

// tickLease is the reconcile loop's shared TICK#ALL lease item, stored in
// the same table as envRecord — ScanAll's begins_with("ENV#") filter
// already excludes it, so no second table or GSI is needed.
type tickLease struct {
	PK    string `dynamo:"PK,hash"`
	SK    string `dynamo:"SK,range"`
	Owner string

	// ExpiresAt doubles as this item's own DynamoDB TTL sweep marker (see
	// recordTableTTLAttribute, which targets "ExpiresAt" table-wide) — no
	// separate attribute needed. The TTL sweep's own delay (up to ~48h)
	// doesn't matter: ClaimTick's own attribute-value comparison, not TTL,
	// is what governs the lease.
	ExpiresAt int64
}

const (
	tickLeasePK = "TICK#ALL"
	tickLeaseSK = "LEASE"
)

// dynamoEnvLedger is envLedger backed by DynamoDB via guregu/dynamo/v2.
type dynamoEnvLedger struct {
	table dynamo.Table
}

// newDynamoEnvLedger returns an envLedger backed by table.
func newDynamoEnvLedger(table dynamo.Table) *dynamoEnvLedger {
	return &dynamoEnvLedger{table: table}
}

// CreateBinding implements envLedger.
func (s *dynamoEnvLedger) CreateBinding(ctx context.Context, name string, spec launchSpec, onVMLoss string, now time.Time) error {
	rec := envRecord{
		PK:         envPK(name),
		SK:         envSK,
		State:      envStateProvisioning,
		LaunchSpec: spec,
		OnVMLoss:   onVMLoss,
		CreatedAt:  now,
		Version:    ulid.Make().String(),
	}
	if err := s.table.Put(rec).If("attribute_not_exists(PK)").Run(ctx); err != nil {
		return fmt.Errorf("create binding %s: %w", name, err)
	}
	return nil
}

// maxSetStateRetries bounds SetState's retry loop against
// errEnvRecordConflict. A conflict means another writer put a newer
// version between this call's Get and Put; a handful of retries is
// enough to win the race once contention clears, without looping
// indefinitely.
const maxSetStateRetries = 3

// SetState implements envLedger.
func (s *dynamoEnvLedger) SetState(ctx context.Context, name, state, microvmID, endpoint string) error {
	for attempt := 0; ; attempt++ {
		existing, ok, err := s.Get(ctx, name)
		if err != nil {
			return fmt.Errorf("get env record for %s: %w", name, err)
		}
		if !ok {
			return nil
		}

		rec := existing
		rec.State = state
		rec.Version = ulid.Make().String()
		if microvmID != "" {
			rec.MicrovmID = microvmID
		}
		if endpoint != "" {
			rec.Endpoint = endpoint
		}
		if state == envStateRunning {
			rec.TransitionDeadline = 0
		}

		err = s.table.Put(rec).If("'Version' = ?", existing.Version).Run(ctx)
		if err == nil {
			return nil
		}
		if !dynamo.IsCondCheckFailed(err) {
			return fmt.Errorf("set state for env %s: %w", name, err)
		}
		if attempt >= maxSetStateRetries {
			return errEnvRecordConflict
		}
	}
}

// Get implements envLedger.
func (s *dynamoEnvLedger) Get(ctx context.Context, name string) (envRecord, bool, error) {
	var rec envRecord
	err := s.table.Get(attrPK, envPK(name)).Range(attrSK, dynamo.Equal, envSK).
		Consistent(true).
		One(ctx, &rec)
	if errors.Is(err, dynamo.ErrNotFound) {
		return envRecord{}, false, nil
	}
	if err != nil {
		return envRecord{}, false, fmt.Errorf("get env record for %s: %w", name, err)
	}
	return rec, true, nil
}

// ScanAll implements envLedger.
func (s *dynamoEnvLedger) ScanAll(ctx context.Context) ([]envRecord, error) {
	var recs []envRecord
	err := s.table.Scan().
		Filter("begins_with($, ?)", attrPK, "ENV#").
		All(ctx, &recs)
	if err != nil {
		return nil, fmt.Errorf("scan all env records: %w", err)
	}
	return recs, nil
}

// ClaimTick implements envLedger.
func (s *dynamoEnvLedger) ClaimTick(ctx context.Context, ownerID string, now time.Time, ttl time.Duration) (bool, error) {
	lease := tickLease{PK: tickLeasePK, SK: tickLeaseSK, Owner: ownerID, ExpiresAt: now.Add(ttl).Unix()}
	err := s.table.Put(lease).
		If("attribute_not_exists(PK) OR 'ExpiresAt' < ? OR 'Owner' = ?", now.Unix(), ownerID).
		Run(ctx)
	if err == nil {
		return true, nil
	}
	if dynamo.IsCondCheckFailed(err) {
		return false, nil
	}
	return false, fmt.Errorf("claim tick lease: %w", err)
}

// ResumeBinding implements envLedger.
func (s *dynamoEnvLedger) ResumeBinding(ctx context.Context, name, expectedVersion string, deadline int64, now time.Time) error {
	err := s.table.Update(attrPK, envPK(name)).
		Range(attrSK, envSK).
		Set("State", envStateResuming).
		Set("TransitionDeadline", deadline).
		Set("Version", ulid.Make().String()).
		If("'Version' = ? AND ('State' = ? OR ('State' = ? AND 'TransitionDeadline' < ?))",
			expectedVersion, envStateSuspended, envStateResuming, now.Unix()).
		Run(ctx)
	if err == nil {
		return nil
	}
	if dynamo.IsCondCheckFailed(err) {
		return errEnvRecordClaimLost
	}
	return fmt.Errorf("resume binding %s: %w", name, err)
}

// ClaimForProvision implements envLedger.
func (s *dynamoEnvLedger) ClaimForProvision(ctx context.Context, name, expectedVersion string, deadline int64, now time.Time) error {
	err := s.table.Update(attrPK, envPK(name)).
		Range(attrSK, envSK).
		Set("State", envStateProvisioning).
		Set("TransitionDeadline", deadline).
		Set("Version", ulid.Make().String()).
		If("'Version' = ? AND ('State' = ? OR ('State' = ? AND 'TransitionDeadline' < ?))",
			expectedVersion, envStateLost, envStateProvisioning, now.Unix()).
		Run(ctx)
	if err == nil {
		return nil
	}
	if dynamo.IsCondCheckFailed(err) {
		return errEnvRecordClaimLost
	}
	return fmt.Errorf("claim env %s for provision: %w", name, err)
}

// TransitionState implements envLedger.
func (s *dynamoEnvLedger) TransitionState(ctx context.Context, name, fromState, toState, expectedVersion string, now time.Time) error {
	err := s.table.Update(attrPK, envPK(name)).
		Range(attrSK, envSK).
		Set("State", toState).
		Set("Version", ulid.Make().String()).
		If("'State' = ? AND 'Version' = ?", fromState, expectedVersion).
		Run(ctx)
	if err == nil {
		return nil
	}
	if dynamo.IsCondCheckFailed(err) {
		return errEnvRecordClaimLost
	}
	return fmt.Errorf("transition env %s from %s to %s: %w", name, fromState, toState, err)
}

// MarkLost implements envLedger.
func (s *dynamoEnvLedger) MarkLost(ctx context.Context, name, deadMicrovmID string) error {
	err := s.table.Update(attrPK, envPK(name)).
		Range(attrSK, envSK).
		Set("State", envStateLost).
		Set("MicrovmID", "").
		Set("Endpoint", "").
		Set("TransitionDeadline", int64(0)).
		Set("Version", ulid.Make().String()).
		If("'MicrovmID' = ?", deadMicrovmID).
		Run(ctx)
	if err == nil {
		return nil
	}
	if dynamo.IsCondCheckFailed(err) {
		return errEnvRecordClaimLost
	}
	return fmt.Errorf("mark env %s lost: %w", name, err)
}

// ensureTable creates tableName in db (on-demand billing) if it doesn't
// already exist, tolerating the already-exists race from concurrent Lambda
// cold starts, and ensures TTL is enabled on recordTableTTLAttribute
// regardless of whether the table already existed — covering the case where
// a previous ensureTable call created the table but was interrupted before
// enabling TTL.
func ensureTable(ctx context.Context, db *dynamo.DB, tableName string) error {
	table := db.Table(tableName)
	if _, err := table.Describe().Run(ctx); err != nil {
		if !isResourceNotFoundErr(err) {
			return fmt.Errorf("describe table %s: %w", tableName, err)
		}
		if err := db.CreateTable(tableName, envRecord{}).OnDemand(true).Wait(ctx); err != nil && !isResourceInUseErr(err) {
			return fmt.Errorf("create table %s: %w", tableName, err)
		}
	}

	ttl, err := table.DescribeTTL().Run(ctx)
	if err != nil {
		return fmt.Errorf("describe ttl on table %s: %w", tableName, err)
	}
	// TTLEnabling is also treated as done: calling UpdateTTL again while a
	// previous enable is still in flight fails with a ValidationException.
	if ttl.Status != dynamo.TTLEnabled && ttl.Status != dynamo.TTLEnabling {
		if err := table.UpdateTTL(recordTableTTLAttribute, true).Run(ctx); err != nil {
			return fmt.Errorf("enable ttl on table %s: %w", tableName, err)
		}
	}
	return nil
}

// verifyTableExists checks that tableName already exists in db, without
// creating or modifying it — for CLI.AutoEnsure false, where the table
// is managed by IaC instead of lamvmgr itself.
func verifyTableExists(ctx context.Context, db *dynamo.DB, tableName string) error {
	if _, err := db.Table(tableName).Describe().Run(ctx); err != nil {
		return fmt.Errorf("describe table %s: %w", tableName, err)
	}
	return nil
}

func isResourceNotFoundErr(err error) bool {
	var e *dynamodbtypes.ResourceNotFoundException
	return errors.As(err, &e)
}

func isResourceInUseErr(err error) bool {
	var e *dynamodbtypes.ResourceInUseException
	return errors.As(err, &e)
}
