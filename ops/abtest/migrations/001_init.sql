-- AB-2.2: durable A/B experiment state (PostgreSQL 17). Applied once by a superuser (or a role with
-- CREATEROLE that is a member of ab_owner) through ops/abtest/store.py migrate(); never run in production
-- without a separate approval (no production instance is chosen yet).
--
-- Six tables only. Safety invariants are enforced here as well as in Python (ops/abtest/state.py):
-- every UPDATE is a CAS (version must be old + 1), the lifecycle transition list equals state.ALLOWED,
-- a stage can only be reached through an action finalized or reconciled in the same transaction, each
-- role can write only its own columns and status moves, approvals cannot be granted by the proposer,
-- PROMOTE and RESTORE need an owner (or local_simulation) approval, arm identities and approved
-- policies are immutable, decisions and artifacts are append-only, and CLEANUP is accepted only when
-- ab.exposure() proves NOT_EXPOSED. Transition proofs are bound to the transaction id that resolved the
-- action or recorded the decision (pg_current_xact_id()), never to a matching timestamp.

DO $roles$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ab_owner') THEN CREATE ROLE ab_owner NOLOGIN; END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ab_registrar') THEN CREATE ROLE ab_registrar NOLOGIN; END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ab_approver') THEN CREATE ROLE ab_approver NOLOGIN; END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ab_controller') THEN CREATE ROLE ab_controller NOLOGIN; END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ab_executor') THEN CREATE ROLE ab_executor NOLOGIN; END IF;
END
$roles$;

CREATE SCHEMA ab AUTHORIZATION ab_owner;
REVOKE ALL ON SCHEMA ab FROM PUBLIC;
SET ROLE ab_owner;

-- ---------------------------------------------------------------------------------------------------
-- Contract shared with ops/abtest/state.py (tests/abtest/test_store_pg.py compares both sides).

CREATE FUNCTION ab.transition_allowed(from_state text, to_state text) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
  SELECT from_state = to_state OR (from_state, to_state) IN (VALUES
    ('AB_50', 'RECONCILE_REQUIRED'), ('AB_50', 'ROLLBACK_PENDING'), ('AB_50', 'VERIFY_100'),
    ('CANARY_10', 'AB_50'), ('CANARY_10', 'RECONCILE_REQUIRED'), ('CANARY_10', 'ROLLBACK_PENDING'),
    ('OFFLINE_EVAL', 'PREPARED'), ('OFFLINE_EVAL', 'RECONCILE_REQUIRED'), ('OFFLINE_EVAL', 'REJECTED'),
    ('OFFLINE_EVAL', 'ROLLBACK_PENDING'),
    ('PREPARED', 'CANARY_10'), ('PREPARED', 'RECONCILE_REQUIRED'), ('PREPARED', 'REJECTED'),
    ('PREPARED', 'ROLLBACK_PENDING'),
    ('PROMOTED_AND_VERIFIED', 'RECONCILE_REQUIRED'), ('PROMOTED_AND_VERIFIED', 'RESTORED_AFTER_ACCEPTANCE'),
    ('PROMOTED_AND_VERIFIED', 'RESTORE_FAILED'),
    ('PROMOTION_PENDING_APPROVAL', 'PROMOTED_AND_VERIFIED'), ('PROMOTION_PENDING_APPROVAL', 'RECONCILE_REQUIRED'),
    ('PROMOTION_PENDING_APPROVAL', 'ROLLBACK_PENDING'),
    ('RECONCILE_REQUIRED', 'AB_50'), ('RECONCILE_REQUIRED', 'CANARY_10'), ('RECONCILE_REQUIRED', 'OFFLINE_EVAL'),
    ('RECONCILE_REQUIRED', 'PREPARED'), ('RECONCILE_REQUIRED', 'PROMOTED_AND_VERIFIED'),
    ('RECONCILE_REQUIRED', 'PROMOTION_PENDING_APPROVAL'), ('RECONCILE_REQUIRED', 'REJECTED'),
    ('RECONCILE_REQUIRED', 'RESTORED_AFTER_ACCEPTANCE'), ('RECONCILE_REQUIRED', 'RESTORE_FAILED'),
    ('RECONCILE_REQUIRED', 'ROLLBACK_FAILED'), ('RECONCILE_REQUIRED', 'ROLLBACK_PENDING'),
    ('RECONCILE_REQUIRED', 'ROLLED_BACK'), ('RECONCILE_REQUIRED', 'VERIFY_100'),
    ('REGISTERED', 'OFFLINE_EVAL'), ('REGISTERED', 'REJECTED'),
    ('REJECTED', 'RECONCILE_REQUIRED'),
    ('ROLLBACK_PENDING', 'RECONCILE_REQUIRED'), ('ROLLBACK_PENDING', 'ROLLBACK_FAILED'),
    ('ROLLBACK_PENDING', 'ROLLED_BACK'),
    ('VERIFY_100', 'PROMOTION_PENDING_APPROVAL'), ('VERIFY_100', 'RECONCILE_REQUIRED'),
    ('VERIFY_100', 'ROLLBACK_PENDING'))
$$;

CREATE FUNCTION ab.action_shape_ok(kind text, from_state text, target_state text) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
  SELECT (kind, from_state, target_state) IN (VALUES
    ('CLEANUP', 'REJECTED', 'REJECTED'),
    ('PREPARE', 'OFFLINE_EVAL', 'PREPARED'),
    ('PROMOTE', 'PROMOTION_PENDING_APPROVAL', 'PROMOTED_AND_VERIFIED'),
    ('RESTORE', 'PROMOTED_AND_VERIFIED', 'RESTORED_AFTER_ACCEPTANCE'),
    ('ROLLBACK', 'ROLLBACK_PENDING', 'ROLLED_BACK'),
    ('SET_WEIGHTS', 'AB_50', 'VERIFY_100'),
    ('SET_WEIGHTS', 'CANARY_10', 'AB_50'),
    ('SET_WEIGHTS', 'PREPARED', 'CANARY_10'))
$$;

CREATE FUNCTION ab.acting(role_name text) RETURNS boolean
LANGUAGE sql STABLE AS $$ SELECT pg_has_role(current_user, role_name, 'MEMBER') $$;

-- ---------------------------------------------------------------------------------------------------
-- Tables

CREATE TABLE ab.experiments (
  id                       text PRIMARY KEY CHECK (id ~ '^[a-z0-9][a-z0-9-]{2,62}\.r[1-9][0-9]*$'),
  kind                     text NOT NULL CHECK (kind IN ('ml', 'llm', 'agent')),
  unit                     text NOT NULL CHECK (unit IN ('user_id', 'context_id')),
  revision                 integer NOT NULL CHECK (revision >= 1),
  parent_sha256            text CHECK (parent_sha256 ~ '^[0-9a-f]{64}$'),
  cohort_salt              text NOT NULL CHECK (cohort_salt <> ''),
  source_git_sha           text NOT NULL CHECK (source_git_sha ~ '^[0-9a-f]{40}$'),
  created_by               text NOT NULL CHECK (created_by <> ''),
  -- The owner-approved source document (ExperimentDefinition.from_mapping input) and the hash of the parsed
  -- policy; store.load() re-parses it and refuses a hash that no longer matches.
  policy_source            jsonb NOT NULL,
  policy_sha256            text NOT NULL CHECK (policy_sha256 ~ '^[0-9a-f]{64}$'),
  policy_approved_by       text,
  policy_approved_at       timestamptz,
  policy_approval_ref      text,
  policy_approval_mode     text CHECK (policy_approval_mode IN ('owner', 'local_simulation')),
  state                    text NOT NULL,
  terminal_reason          text CHECK (terminal_reason IN ('HARD_FAIL', 'EVIDENCE_TIMEOUT', 'BUDGET_EXHAUSTED',
                                                           'APPROVAL_TIMEOUT', 'OWNER_REJECTED', 'OPERATOR_ABORT')),
  verified_stage           text,               -- last runtime state proven by a VERIFIED action readback
  baseline_snapshot        jsonb,
  baseline_snapshot_sha256 text CHECK (baseline_snapshot_sha256 ~ '^[0-9a-f]{64}$'),
  last_action_id           uuid,               -- proof of the latest action-driven change (see guard)
  last_decision_id         bigint,             -- proof of the latest decision-driven change (see guard)
  version                  bigint NOT NULL DEFAULT 0 CHECK (version >= 0),
  created_at               timestamptz NOT NULL DEFAULT now(),
  updated_at               timestamptz NOT NULL DEFAULT now(),
  CHECK (state IN ('REGISTERED', 'OFFLINE_EVAL', 'PREPARED', 'CANARY_10', 'AB_50', 'VERIFY_100',
                   'PROMOTION_PENDING_APPROVAL', 'PROMOTED_AND_VERIFIED', 'REJECTED', 'ROLLBACK_PENDING',
                   'ROLLED_BACK', 'ROLLBACK_FAILED', 'RESTORED_AFTER_ACCEPTANCE', 'RESTORE_FAILED',
                   'RECONCILE_REQUIRED')),
  CHECK ((revision = 1) = (parent_sha256 IS NULL)),
  CHECK (policy_approved_by IS NULL OR policy_approved_by <> created_by),
  CHECK (num_nulls(policy_approved_by, policy_approved_at, policy_approval_ref, policy_approval_mode) IN (0, 4)),
  CHECK ((baseline_snapshot IS NULL) = (baseline_snapshot_sha256 IS NULL)),
  CHECK (state NOT IN ('REJECTED', 'ROLLBACK_PENDING', 'ROLLED_BACK', 'ROLLBACK_FAILED') OR terminal_reason IS NOT NULL)
);

CREATE TABLE ab.arm_versions (
  experiment_id   text NOT NULL REFERENCES ab.experiments(id),
  arm             text NOT NULL CHECK (arm IN ('control', 'candidate')),
  identity        jsonb NOT NULL,
  identity_sha256 text NOT NULL CHECK (identity_sha256 ~ '^[0-9a-f]{64}$'),
  PRIMARY KEY (experiment_id, arm)
);

CREATE TABLE ab.gate_decisions (
  id                      bigserial PRIMARY KEY,
  experiment_id           text NOT NULL REFERENCES ab.experiments(id),
  window_id               bigint,
  stage                   text NOT NULL,
  decision                text NOT NULL CHECK (decision IN ('PASS', 'HOLD', 'FAIL')),
  deadline_expired        boolean NOT NULL,
  rollback_reason         text,
  reasons                 jsonb NOT NULL,
  policy_sha256           text NOT NULL CHECK (policy_sha256 ~ '^[0-9a-f]{64}$'),
  experiment_version_seen bigint NOT NULL,
  resulting_state         text NOT NULL,
  controller_id           text NOT NULL CHECK (controller_id <> ''),
  evaluated_at            timestamptz NOT NULL DEFAULT now(),
  decided_xact            xid8                -- set by the guard: the transaction that recorded it
);

CREATE TABLE ab.release_actions (
  id                          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  experiment_id               text NOT NULL REFERENCES ab.experiments(id),
  idempotency_key             text NOT NULL UNIQUE,
  kind                        text NOT NULL CHECK (kind IN ('PREPARE', 'SET_WEIGHTS', 'PROMOTE', 'ROLLBACK',
                                                            'RESTORE', 'CLEANUP')),
  from_state                  text NOT NULL,
  target_state                text NOT NULL,
  reason                      text,
  expected_experiment_version bigint NOT NULL,
  expected_runtime_revision   jsonb NOT NULL,
  target_runtime              jsonb NOT NULL,
  from_verified_stage         text,           -- set by the guard: the verified stage when the action was proposed
  execution_id                uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),   -- stamped on mutated objects
  proposed_by                 text NOT NULL CHECK (proposed_by <> ''),
  proposed_at                 timestamptz NOT NULL DEFAULT now(),
  approved_by                 text,
  approved_at                 timestamptz,
  approval_ref                text,
  approval_mode               text CHECK (approval_mode IN ('owner', 'envelope', 'local_simulation')),
  status                      text NOT NULL DEFAULT 'PROPOSED'
                              CHECK (status IN ('PROPOSED', 'APPROVED', 'WITHDRAWN', 'CLAIMED', 'REPORTED',
                                                'VERIFIED', 'NOT_APPLIED', 'FAILED_APPLIED', 'UNKNOWN')),
  claimed_by                  text,
  claim_expires_at            timestamptz,
  readback                    jsonb,
  observed_runtime_revision   jsonb,
  executor_ref                text,
  finished_at                 timestamptz,
  resulting_state             text,
  finalized_at                timestamptz,
  reconcile_readback          jsonb,          -- read-only observation that resolved an UNKNOWN outcome
  reconciled_at               timestamptz,
  resulting_verified_stage    text,           -- the verified stage this outcome leaves (target only if VERIFIED)
  resolved_xact               xid8,           -- set by the guard: the transaction that recorded the outcome
  CHECK (approved_by IS NULL OR approved_by <> proposed_by),
  CHECK (num_nulls(approved_by, approved_at, approval_ref, approval_mode) IN (0, 4)),
  CHECK (approval_mode IS DISTINCT FROM 'envelope' OR kind IN ('SET_WEIGHTS', 'ROLLBACK')),
  CHECK (kind NOT IN ('PROMOTE', 'RESTORE') OR approval_mode IS NULL OR approval_mode IN ('owner', 'local_simulation'))
);
-- One open action per experiment, of any kind: a rollback can only be proposed after the forward
-- action was withdrawn (unclaimed) or resolved (claimed).
CREATE UNIQUE INDEX release_actions_one_open ON ab.release_actions (experiment_id)
  WHERE status IN ('PROPOSED', 'APPROVED', 'CLAIMED', 'REPORTED', 'UNKNOWN');

CREATE TABLE ab.stage_windows (
  id                 bigserial PRIMARY KEY,
  experiment_id      text NOT NULL REFERENCES ab.experiments(id),
  stage              text NOT NULL CHECK (stage IN ('PREPARED', 'CANARY_10', 'AB_50', 'VERIFY_100',
                                                    'PROMOTION_PENDING_APPROVAL')),
  attempt            integer NOT NULL CHECK (attempt >= 1),
  weights            jsonb NOT NULL,
  params             jsonb NOT NULL,
  verified_at        timestamptz NOT NULL DEFAULT now(),
  not_before         timestamptz NOT NULL,
  deadline_at        timestamptz NOT NULL,
  opened_by_action   uuid REFERENCES ab.release_actions(id),
  opened_by_decision bigint REFERENCES ab.gate_decisions(id),
  closed_at          timestamptz,
  close_reason       text,
  UNIQUE (experiment_id, stage, attempt),
  CHECK (num_nonnulls(opened_by_action, opened_by_decision) = 1),
  CHECK (deadline_at > not_before AND not_before >= verified_at)
);
CREATE UNIQUE INDEX stage_windows_one_open ON ab.stage_windows (experiment_id) WHERE closed_at IS NULL;

ALTER TABLE ab.gate_decisions ADD FOREIGN KEY (window_id) REFERENCES ab.stage_windows(id);
ALTER TABLE ab.experiments ADD FOREIGN KEY (last_action_id) REFERENCES ab.release_actions(id);
ALTER TABLE ab.experiments ADD FOREIGN KEY (last_decision_id) REFERENCES ab.gate_decisions(id);

CREATE TABLE ab.artifact_refs (
  id            bigserial PRIMARY KEY,
  experiment_id text NOT NULL REFERENCES ab.experiments(id),
  action_id     uuid REFERENCES ab.release_actions(id),
  kind          text NOT NULL CHECK (kind IN ('offline_eval', 'dataset', 'telemetry_snapshot', 'readback',
                                              'journal', 'handoff', 'executor_acceptance', 'policy_approval')),
  uri           text NOT NULL CHECK (uri <> ''),
  sha256        text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
  detail        jsonb NOT NULL DEFAULT '{}'::jsonb,
  produced_by   text NOT NULL CHECK (produced_by <> ''),
  created_at    timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------------------------------
-- Exposure: proven NOT_EXPOSED, EXPOSED, UNKNOWN, or NOT_DEPLOYED (nothing was ever executed).
-- Evidence is the readback "exposure" block ({"candidate_weight": n, "candidate_requests": n}) of every
-- action an executor claimed. Any unresolved claimed action, or any claimed action without numeric
-- evidence, makes exposure UNKNOWN; the absence of stage windows is never taken as proof.

CREATE FUNCTION ab.exposure(eid text) RETURNS text
LANGUAGE plpgsql STABLE AS $$
DECLARE
  a record;
  evidence jsonb;
  executed boolean := false;
  unknown boolean := false;
  deployed boolean;
BEGIN
  IF EXISTS (SELECT 1 FROM ab.stage_windows WHERE experiment_id = eid
             AND stage IN ('CANARY_10', 'AB_50', 'VERIFY_100', 'PROMOTION_PENDING_APPROVAL')) THEN
    RETURN 'EXPOSED';
  END IF;
  FOR a IN SELECT status, readback, reconcile_readback FROM ab.release_actions
           WHERE experiment_id = eid AND claimed_by IS NOT NULL
           ORDER BY COALESCE(reconciled_at, finalized_at) NULLS LAST, proposed_at LOOP
    executed := true;
    evidence := COALESCE(a.reconcile_readback, a.readback) -> 'exposure';
    IF jsonb_typeof(evidence -> 'candidate_weight') = 'number'
       AND jsonb_typeof(evidence -> 'candidate_requests') = 'number' THEN
      IF (evidence ->> 'candidate_weight')::numeric > 0 OR (evidence ->> 'candidate_requests')::numeric > 0 THEN
        RETURN 'EXPOSED';    -- positive evidence counts even before the outcome is resolved
      END IF;
    ELSE
      unknown := true;
    END IF;
    IF a.status IN ('CLAIMED', 'REPORTED', 'UNKNOWN') THEN
      unknown := true;       -- an unresolved mutation: nothing is proven, in either direction
    ELSIF jsonb_typeof(evidence -> 'candidate_deployed') = 'boolean' THEN
      deployed := (evidence ->> 'candidate_deployed')::boolean;   -- the latest resolved evidence wins
    ELSE
      unknown := true;
    END IF;
  END LOOP;
  IF unknown THEN RETURN 'UNKNOWN'; END IF;
  IF NOT executed OR NOT deployed THEN RETURN 'NOT_DEPLOYED'; END IF;
  RETURN 'NOT_EXPOSED';
END
$$;

-- ---------------------------------------------------------------------------------------------------
-- Guards

CREATE FUNCTION ab.reject_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'ab.%: % is not allowed (append-only or immutable)', TG_TABLE_NAME, TG_OP
    USING ERRCODE = 'insufficient_privilege';
END
$$;

CREATE FUNCTION ab.experiments_insert_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF NOT ab.acting('ab_registrar') THEN
    RAISE EXCEPTION 'only ab_registrar registers experiments' USING ERRCODE = 'insufficient_privilege';
  END IF;
  IF NEW.state <> 'REGISTERED' OR NEW.version <> 0 OR NEW.terminal_reason IS NOT NULL
     OR NEW.verified_stage IS NOT NULL OR NEW.baseline_snapshot IS NOT NULL OR NEW.policy_approved_by IS NOT NULL
     OR NEW.last_action_id IS NOT NULL OR NEW.last_decision_id IS NOT NULL THEN
    RAISE EXCEPTION 'an experiment starts REGISTERED at version 0 with no approval, baseline or outcome'
      USING ERRCODE = 'check_violation';
  END IF;
  NEW.created_at := now();
  NEW.updated_at := now();
  RETURN NEW;
END
$$;

CREATE FUNCTION ab.experiments_update_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
  a ab.release_actions%ROWTYPE;
  d ab.gate_decisions%ROWTYPE;
BEGIN
  IF (NEW.id, NEW.kind, NEW.unit, NEW.revision, NEW.parent_sha256, NEW.cohort_salt, NEW.source_git_sha,
      NEW.created_by, NEW.policy_source, NEW.policy_sha256, NEW.created_at)
     IS DISTINCT FROM
     (OLD.id, OLD.kind, OLD.unit, OLD.revision, OLD.parent_sha256, OLD.cohort_salt, OLD.source_git_sha,
      OLD.created_by, OLD.policy_source, OLD.policy_sha256, OLD.created_at) THEN
    RAISE EXCEPTION 'experiment identity and approved policy are immutable' USING ERRCODE = 'check_violation';
  END IF;
  IF OLD.policy_approved_by IS NOT NULL AND
     (NEW.policy_approved_by, NEW.policy_approved_at, NEW.policy_approval_ref, NEW.policy_approval_mode)
     IS DISTINCT FROM
     (OLD.policy_approved_by, OLD.policy_approved_at, OLD.policy_approval_ref, OLD.policy_approval_mode) THEN
    RAISE EXCEPTION 'a policy approval is recorded once' USING ERRCODE = 'check_violation';
  END IF;
  IF OLD.baseline_snapshot_sha256 IS NOT NULL AND
     (NEW.baseline_snapshot, NEW.baseline_snapshot_sha256) IS DISTINCT FROM (OLD.baseline_snapshot, OLD.baseline_snapshot_sha256) THEN
    RAISE EXCEPTION 'the baseline snapshot is recorded once' USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.version <> OLD.version + 1 THEN
    RAISE EXCEPTION 'compare-and-set: version must become % (was %)', OLD.version + 1, NEW.version
      USING ERRCODE = 'serialization_failure';
  END IF;
  NEW.updated_at := now();

  -- APPROVE: the approver records the policy approval, which opens OFFLINE_EVAL, and nothing else.
  IF NEW.policy_approved_by IS DISTINCT FROM OLD.policy_approved_by THEN
    IF NOT ab.acting('ab_approver') THEN
      RAISE EXCEPTION 'only ab_approver approves a policy' USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF OLD.state <> 'REGISTERED' OR NEW.state <> 'OFFLINE_EVAL'
       OR (NEW.terminal_reason, NEW.verified_stage, NEW.baseline_snapshot_sha256, NEW.last_action_id, NEW.last_decision_id)
          IS DISTINCT FROM (OLD.terminal_reason, OLD.verified_stage, OLD.baseline_snapshot_sha256, OLD.last_action_id, OLD.last_decision_id)
       OR (SELECT count(*) FROM ab.arm_versions WHERE experiment_id = NEW.id) <> 2 THEN
      RAISE EXCEPTION 'a policy approval moves a registered experiment with both arms to OFFLINE_EVAL only'
        USING ERRCODE = 'check_violation';
    END IF;
    NEW.policy_approved_at := now();
    RETURN NEW;
  END IF;

  IF NOT ab.acting('ab_controller') THEN
    RAISE EXCEPTION 'only ab_controller changes experiment state' USING ERRCODE = 'insufficient_privilege';
  END IF;
  IF OLD.state = 'REGISTERED' AND NEW.state = 'OFFLINE_EVAL' THEN
    RAISE EXCEPTION 'OFFLINE_EVAL opens only through a policy approval' USING ERRCODE = 'check_violation';
  END IF;

  -- BASELINE: recorded once, in OFFLINE_EVAL, before the first runtime mutation; nothing else changes.
  IF NEW.baseline_snapshot_sha256 IS DISTINCT FROM OLD.baseline_snapshot_sha256 THEN
    IF OLD.state <> 'OFFLINE_EVAL' OR NEW.state <> OLD.state
       OR (NEW.last_action_id, NEW.last_decision_id, NEW.verified_stage, NEW.terminal_reason)
          IS DISTINCT FROM (OLD.last_action_id, OLD.last_decision_id, OLD.verified_stage, OLD.terminal_reason) THEN
      RAISE EXCEPTION 'the baseline is recorded alone, in OFFLINE_EVAL' USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
  END IF;

  IF NOT ab.transition_allowed(OLD.state, NEW.state) THEN
    RAISE EXCEPTION '% -> % is not an allowed transition', OLD.state, NEW.state USING ERRCODE = 'check_violation';
  END IF;

  -- Proof: the referenced action of THIS experiment was resolved by THIS transaction (the same action can back
  -- two changes: UNKNOWN -> RECONCILE_REQUIRED, then its reconciliation), or else a decision recorded by it.
  SELECT * INTO a FROM ab.release_actions WHERE id = NEW.last_action_id AND resolved_xact = pg_current_xact_id();
  IF FOUND THEN
    IF a.experiment_id IS DISTINCT FROM NEW.id OR a.resulting_state IS DISTINCT FROM NEW.state
       OR a.resulting_verified_stage IS DISTINCT FROM NEW.verified_stage THEN
      RAISE EXCEPTION 'the state change is not backed by an action of this experiment resolved in this transaction'
        USING ERRCODE = 'check_violation';
    END IF;
    -- A finalize or expiry happens at the version the action was planned for; a reconciliation one change later.
    IF (OLD.state = 'RECONCILE_REQUIRED' AND a.status = 'UNKNOWN')
       OR (OLD.state <> 'RECONCILE_REQUIRED' AND OLD.version <> a.expected_experiment_version) THEN
      RAISE EXCEPTION 'compare-and-set: the action proof is stale' USING ERRCODE = 'serialization_failure';
    END IF;
    -- D1: a PREPARE that changed the runtime unexpectedly goes where its measured exposure says.
    IF a.kind = 'PREPARE' AND a.status = 'FAILED_APPLIED' AND NEW.state IS DISTINCT FROM
       (CASE ab.exposure(NEW.id) WHEN 'EXPOSED' THEN 'ROLLBACK_PENDING' WHEN 'UNKNOWN' THEN 'RECONCILE_REQUIRED'
                                 ELSE 'REJECTED' END) THEN
      RAISE EXCEPTION 'a failed PREPARE with exposure % cannot lead to %', ab.exposure(NEW.id), NEW.state
        USING ERRCODE = 'check_violation';
    END IF;
    -- A stage is entered by a VERIFIED action; the only other way back into one is a reconciliation proving the
    -- action was NOT_APPLIED, which returns the experiment to the state the action started from.
    IF NEW.state <> OLD.state AND NEW.state IN ('PREPARED', 'CANARY_10', 'AB_50', 'VERIFY_100', 'PROMOTED_AND_VERIFIED',
                                                'ROLLED_BACK', 'RESTORED_AFTER_ACCEPTANCE') AND a.status <> 'VERIFIED'
       AND NOT (a.status = 'NOT_APPLIED' AND NEW.state = a.from_state) THEN
      RAISE EXCEPTION '% is reached only by a VERIFIED action', NEW.state USING ERRCODE = 'check_violation';
    END IF;
    IF NEW.state IN ('ROLLBACK_FAILED', 'RESTORE_FAILED') AND NEW.state <> OLD.state AND a.status <> 'FAILED_APPLIED' THEN
      RAISE EXCEPTION '% records a FAILED_APPLIED action', NEW.state USING ERRCODE = 'check_violation';
    END IF;
    IF NEW.state = 'RECONCILE_REQUIRED' AND OLD.state <> 'RECONCILE_REQUIRED'
       AND a.status NOT IN ('UNKNOWN', 'FAILED_APPLIED') THEN
      RAISE EXCEPTION 'RECONCILE_REQUIRED records an UNKNOWN or unsafe outcome' USING ERRCODE = 'check_violation';
    END IF;
  ELSIF NEW.last_decision_id IS DISTINCT FROM OLD.last_decision_id THEN
    SELECT * INTO d FROM ab.gate_decisions WHERE id = NEW.last_decision_id;
    IF d.experiment_id IS DISTINCT FROM NEW.id OR d.decided_xact IS DISTINCT FROM pg_current_xact_id()
       OR d.resulting_state IS DISTINCT FROM NEW.state
       OR d.experiment_version_seen <> OLD.version OR NEW.state = OLD.state
       OR NEW.state NOT IN ('PROMOTION_PENDING_APPROVAL', 'ROLLBACK_PENDING', 'REJECTED')
       OR NEW.verified_stage IS DISTINCT FROM OLD.verified_stage THEN
      RAISE EXCEPTION 'a decision may only move to PROMOTION_PENDING_APPROVAL, ROLLBACK_PENDING or REJECTED'
        USING ERRCODE = 'check_violation';
    END IF;
  ELSE
    RAISE EXCEPTION 'an experiment change needs an action or a decision resolved in this transaction'
      USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END
$$;

CREATE FUNCTION ab.arm_versions_insert_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF NOT ab.acting('ab_registrar') OR NOT EXISTS (
      SELECT 1 FROM ab.experiments WHERE id = NEW.experiment_id AND state = 'REGISTERED' AND version = 0) THEN
    RAISE EXCEPTION 'arm identities are registered once, with their experiment' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END
$$;

CREATE FUNCTION ab.gate_decisions_insert_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE e ab.experiments%ROWTYPE;
BEGIN
  SELECT * INTO e FROM ab.experiments WHERE id = NEW.experiment_id;
  IF NOT ab.acting('ab_controller') OR NEW.policy_sha256 IS DISTINCT FROM e.policy_sha256
     OR NEW.experiment_version_seen IS DISTINCT FROM e.version THEN
    RAISE EXCEPTION 'a decision is recorded by the controller against the current version and approved policy'
      USING ERRCODE = 'check_violation';
  END IF;
  NEW.evaluated_at := now();
  NEW.decided_xact := pg_current_xact_id();
  RETURN NEW;
END
$$;

CREATE FUNCTION ab.release_actions_insert_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE e ab.experiments%ROWTYPE;
BEGIN
  IF NOT ab.acting('ab_controller') THEN
    RAISE EXCEPTION 'only ab_controller proposes actions' USING ERRCODE = 'insufficient_privilege';
  END IF;
  SELECT * INTO e FROM ab.experiments WHERE id = NEW.experiment_id;
  IF NEW.status <> 'PROPOSED'
     OR num_nonnulls(NEW.approved_by, NEW.approved_at, NEW.approval_ref, NEW.approval_mode, NEW.claimed_by,
                     NEW.claim_expires_at, NEW.readback, NEW.observed_runtime_revision, NEW.executor_ref,
                     NEW.finished_at, NEW.resulting_state, NEW.finalized_at, NEW.reconcile_readback,
                     NEW.reconciled_at, NEW.resulting_verified_stage, NEW.resolved_xact) > 0 THEN
    RAISE EXCEPTION 'an action starts PROPOSED, unapproved and unclaimed' USING ERRCODE = 'check_violation';
  END IF;
  IF e.state IS DISTINCT FROM NEW.from_state OR e.version IS DISTINCT FROM NEW.expected_experiment_version THEN
    RAISE EXCEPTION 'compare-and-set: the action was planned against another state or version'
      USING ERRCODE = 'serialization_failure';
  END IF;
  IF NOT ab.action_shape_ok(NEW.kind, NEW.from_state, NEW.target_state) THEN
    RAISE EXCEPTION '% from % to % is not an allowed action', NEW.kind, NEW.from_state, NEW.target_state
      USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.kind = 'PREPARE' AND e.baseline_snapshot_sha256 IS NULL THEN
    RAISE EXCEPTION 'the baseline snapshot must be recorded before the first runtime mutation'
      USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.kind = 'CLEANUP' AND ab.exposure(NEW.experiment_id) <> 'NOT_EXPOSED' THEN
    RAISE EXCEPTION 'CLEANUP needs a deployed candidate proven NOT_EXPOSED (exposure is %)', ab.exposure(NEW.experiment_id)
      USING ERRCODE = 'check_violation';
  END IF;
  -- D2: a promotion names the approved candidate identity it promotes; the readback must echo it.
  IF NEW.kind = 'PROMOTE' AND NEW.target_runtime ->> 'candidate_identity_sha256' IS DISTINCT FROM (
      SELECT identity_sha256 FROM ab.arm_versions WHERE experiment_id = NEW.experiment_id AND arm = 'candidate') THEN
    RAISE EXCEPTION 'PROMOTE must target the registered candidate identity' USING ERRCODE = 'check_violation';
  END IF;
  NEW.from_verified_stage := e.verified_stage;
  NEW.proposed_at := now();
  RETURN NEW;
END
$$;

CREATE FUNCTION ab.release_actions_update_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
  e ab.experiments%ROWTYPE;
  move text := OLD.status || '>' || NEW.status;
BEGIN
  IF (NEW.id, NEW.experiment_id, NEW.idempotency_key, NEW.kind, NEW.from_state, NEW.target_state, NEW.reason,
      NEW.expected_experiment_version, NEW.expected_runtime_revision, NEW.target_runtime, NEW.execution_id,
      NEW.proposed_by, NEW.proposed_at, NEW.from_verified_stage)
     IS DISTINCT FROM
     (OLD.id, OLD.experiment_id, OLD.idempotency_key, OLD.kind, OLD.from_state, OLD.target_state, OLD.reason,
      OLD.expected_experiment_version, OLD.expected_runtime_revision, OLD.target_runtime, OLD.execution_id,
      OLD.proposed_by, OLD.proposed_at, OLD.from_verified_stage) THEN
    RAISE EXCEPTION 'an action intent is immutable' USING ERRCODE = 'check_violation';
  END IF;
  IF (OLD.approved_by IS NOT NULL AND (NEW.approved_by, NEW.approved_at, NEW.approval_ref, NEW.approval_mode)
        IS DISTINCT FROM (OLD.approved_by, OLD.approved_at, OLD.approval_ref, OLD.approval_mode))
     OR (OLD.claimed_by IS NOT NULL AND (NEW.claimed_by, NEW.claim_expires_at)
        IS DISTINCT FROM (OLD.claimed_by, OLD.claim_expires_at))
     OR (OLD.readback IS NOT NULL AND (NEW.readback, NEW.observed_runtime_revision, NEW.executor_ref, NEW.finished_at)
        IS DISTINCT FROM (OLD.readback, OLD.observed_runtime_revision, OLD.executor_ref, OLD.finished_at))
     OR (OLD.reconcile_readback IS NOT NULL AND (NEW.reconcile_readback, NEW.reconciled_at)
        IS DISTINCT FROM (OLD.reconcile_readback, OLD.reconciled_at))
     OR (OLD.finalized_at IS NOT NULL AND NEW.finalized_at IS DISTINCT FROM OLD.finalized_at) THEN
    RAISE EXCEPTION 'approval, claim, report and outcome are recorded once' USING ERRCODE = 'check_violation';
  END IF;

  IF move = 'PROPOSED>APPROVED' THEN
    IF NOT ab.acting('ab_approver') OR NEW.approved_by IS NULL THEN
      RAISE EXCEPTION 'only ab_approver approves an action' USING ERRCODE = 'insufficient_privilege';
    END IF;
    NEW.approved_at := now();
  ELSIF move IN ('PROPOSED>WITHDRAWN', 'APPROVED>WITHDRAWN') THEN
    IF NOT ab.acting('ab_controller') THEN
      RAISE EXCEPTION 'only ab_controller withdraws an unclaimed action' USING ERRCODE = 'insufficient_privilege';
    END IF;
  ELSIF move = 'APPROVED>CLAIMED' THEN
    SELECT * INTO e FROM ab.experiments WHERE id = NEW.experiment_id;
    IF NOT ab.acting('ab_executor') OR NEW.claimed_by IS NULL OR NEW.claim_expires_at <= now() THEN
      RAISE EXCEPTION 'only ab_executor claims an approved action, with a future lease' USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF e.state IS DISTINCT FROM NEW.from_state OR e.version IS DISTINCT FROM NEW.expected_experiment_version THEN
      RAISE EXCEPTION 'compare-and-set: the experiment moved since the action was planned'
        USING ERRCODE = 'serialization_failure';
    END IF;
  ELSIF move = 'CLAIMED>REPORTED' THEN
    IF NOT ab.acting('ab_executor') OR NEW.readback IS NULL OR now() > OLD.claim_expires_at THEN
      RAISE EXCEPTION 'only the claiming executor reports a readback, before the lease expires'
        USING ERRCODE = 'insufficient_privilege';
    END IF;
    NEW.finished_at := now();
  ELSIF move = 'CLAIMED>UNKNOWN' THEN
    IF NOT ab.acting('ab_controller') OR OLD.claim_expires_at >= now() OR NEW.finalized_at <> now()
       OR NEW.resulting_state IS DISTINCT FROM 'RECONCILE_REQUIRED' THEN
      RAISE EXCEPTION 'an unreported claim becomes UNKNOWN only after its lease expired'
        USING ERRCODE = 'check_violation';
    END IF;
  ELSIF move IN ('REPORTED>VERIFIED', 'REPORTED>NOT_APPLIED', 'REPORTED>FAILED_APPLIED', 'REPORTED>UNKNOWN') THEN
    IF NOT ab.acting('ab_controller') OR NEW.finalized_at <> now() OR NEW.resulting_state IS NULL THEN
      RAISE EXCEPTION 'only ab_controller finalizes a reported action' USING ERRCODE = 'insufficient_privilege';
    END IF;
  ELSIF move IN ('UNKNOWN>VERIFIED', 'UNKNOWN>NOT_APPLIED', 'UNKNOWN>FAILED_APPLIED') THEN
    IF NOT ab.acting('ab_controller') OR NEW.reconcile_readback IS NULL OR NEW.reconciled_at <> now()
       OR NEW.resulting_state IS NULL THEN
      RAISE EXCEPTION 'only ab_controller reconciles an UNKNOWN action, from a readback' USING ERRCODE = 'insufficient_privilege';
    END IF;
  ELSE
    RAISE EXCEPTION 'action status % is not an allowed move', move USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.status IN ('VERIFIED', 'NOT_APPLIED', 'FAILED_APPLIED', 'UNKNOWN') THEN
    NEW.resolved_xact := pg_current_xact_id();
    IF NEW.resulting_verified_stage IS DISTINCT FROM
       (CASE WHEN NEW.status = 'VERIFIED' THEN NEW.target_state ELSE NEW.from_verified_stage END) THEN
      RAISE EXCEPTION 'resulting_verified_stage is the target only when VERIFIED, else the verified stage it started from'
        USING ERRCODE = 'check_violation';
    END IF;
  END IF;

  IF NEW.status = 'VERIFIED' THEN
    -- A verified outcome must be stamped with this action's execution id and reach its target.
    IF COALESCE(NEW.reconcile_readback, NEW.readback) ->> 'execution_id' IS DISTINCT FROM NEW.execution_id::text
       OR NEW.resulting_state IS DISTINCT FROM NEW.target_state THEN
      RAISE EXCEPTION 'VERIFIED needs a readback stamped with execution id % that reached %', NEW.execution_id,
        NEW.target_state USING ERRCODE = 'check_violation';
    END IF;
    IF NEW.kind IN ('PROMOTE', 'RESTORE') AND NEW.approval_mode NOT IN ('owner', 'local_simulation') THEN
      RAISE EXCEPTION '% needs an owner approval', NEW.kind USING ERRCODE = 'check_violation';
    END IF;
  END IF;
  IF NEW.status = 'NOT_APPLIED' AND NEW.resulting_state IS DISTINCT FROM NEW.from_state
     AND NEW.resulting_state <> 'RECONCILE_REQUIRED' THEN
    RAISE EXCEPTION 'NOT_APPLIED leaves the experiment in %', NEW.from_state USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.status = 'UNKNOWN' AND NEW.resulting_state IS DISTINCT FROM 'RECONCILE_REQUIRED' THEN
    RAISE EXCEPTION 'UNKNOWN always requires reconciliation' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END
$$;

CREATE FUNCTION ab.stage_windows_insert_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF NOT ab.acting('ab_controller')
     OR NOT EXISTS (SELECT 1 FROM ab.experiments WHERE id = NEW.experiment_id AND state = NEW.stage)
     OR (NEW.opened_by_action IS NOT NULL AND NOT EXISTS (
          SELECT 1 FROM ab.release_actions WHERE id = NEW.opened_by_action AND experiment_id = NEW.experiment_id
          AND status = 'VERIFIED' AND resulting_state = NEW.stage AND resolved_xact = pg_current_xact_id()))
     OR (NEW.opened_by_decision IS NOT NULL AND NOT EXISTS (
          SELECT 1 FROM ab.gate_decisions WHERE id = NEW.opened_by_decision AND experiment_id = NEW.experiment_id
          AND resulting_state = NEW.stage AND decided_xact = pg_current_xact_id())) THEN
    RAISE EXCEPTION 'a window opens only for the stage the experiment just entered' USING ERRCODE = 'check_violation';
  END IF;
  NEW.verified_at := now();
  RETURN NEW;
END
$$;

CREATE FUNCTION ab.stage_windows_update_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF NOT ab.acting('ab_controller') OR OLD.closed_at IS NOT NULL OR NEW.closed_at IS NULL
     OR (NEW.id, NEW.experiment_id, NEW.stage, NEW.attempt, NEW.weights, NEW.params, NEW.verified_at, NEW.not_before,
         NEW.deadline_at, NEW.opened_by_action, NEW.opened_by_decision)
        IS DISTINCT FROM
        (OLD.id, OLD.experiment_id, OLD.stage, OLD.attempt, OLD.weights, OLD.params, OLD.verified_at, OLD.not_before,
         OLD.deadline_at, OLD.opened_by_action, OLD.opened_by_decision) THEN
    RAISE EXCEPTION 'a window is only closed, once' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END
$$;

CREATE TRIGGER guard_insert BEFORE INSERT ON ab.experiments FOR EACH ROW EXECUTE FUNCTION ab.experiments_insert_guard();
CREATE TRIGGER guard_update BEFORE UPDATE ON ab.experiments FOR EACH ROW EXECUTE FUNCTION ab.experiments_update_guard();
CREATE TRIGGER guard_insert BEFORE INSERT ON ab.arm_versions FOR EACH ROW EXECUTE FUNCTION ab.arm_versions_insert_guard();
CREATE TRIGGER guard_insert BEFORE INSERT ON ab.gate_decisions FOR EACH ROW EXECUTE FUNCTION ab.gate_decisions_insert_guard();
CREATE TRIGGER guard_insert BEFORE INSERT ON ab.release_actions FOR EACH ROW EXECUTE FUNCTION ab.release_actions_insert_guard();
CREATE TRIGGER guard_update BEFORE UPDATE ON ab.release_actions FOR EACH ROW EXECUTE FUNCTION ab.release_actions_update_guard();
CREATE TRIGGER guard_insert BEFORE INSERT ON ab.stage_windows FOR EACH ROW EXECUTE FUNCTION ab.stage_windows_insert_guard();
CREATE TRIGGER guard_update BEFORE UPDATE ON ab.stage_windows FOR EACH ROW EXECUTE FUNCTION ab.stage_windows_update_guard();
-- Immutable rows and append-only audit: no UPDATE, DELETE or TRUNCATE for anyone, the owner included.
CREATE TRIGGER immutable BEFORE UPDATE OR DELETE ON ab.arm_versions FOR EACH ROW EXECUTE FUNCTION ab.reject_change();
CREATE TRIGGER append_only BEFORE UPDATE OR DELETE ON ab.gate_decisions FOR EACH ROW EXECUTE FUNCTION ab.reject_change();
CREATE TRIGGER append_only BEFORE UPDATE OR DELETE ON ab.artifact_refs FOR EACH ROW EXECUTE FUNCTION ab.reject_change();
CREATE TRIGGER no_delete BEFORE DELETE ON ab.experiments FOR EACH ROW EXECUTE FUNCTION ab.reject_change();
CREATE TRIGGER no_delete BEFORE DELETE ON ab.release_actions FOR EACH ROW EXECUTE FUNCTION ab.reject_change();
CREATE TRIGGER no_delete BEFORE DELETE ON ab.stage_windows FOR EACH ROW EXECUTE FUNCTION ab.reject_change();
CREATE TRIGGER no_truncate BEFORE TRUNCATE ON ab.experiments FOR EACH STATEMENT EXECUTE FUNCTION ab.reject_change();
CREATE TRIGGER no_truncate BEFORE TRUNCATE ON ab.arm_versions FOR EACH STATEMENT EXECUTE FUNCTION ab.reject_change();
CREATE TRIGGER no_truncate BEFORE TRUNCATE ON ab.gate_decisions FOR EACH STATEMENT EXECUTE FUNCTION ab.reject_change();
CREATE TRIGGER no_truncate BEFORE TRUNCATE ON ab.release_actions FOR EACH STATEMENT EXECUTE FUNCTION ab.reject_change();
CREATE TRIGGER no_truncate BEFORE TRUNCATE ON ab.stage_windows FOR EACH STATEMENT EXECUTE FUNCTION ab.reject_change();
CREATE TRIGGER no_truncate BEFORE TRUNCATE ON ab.artifact_refs FOR EACH STATEMENT EXECUTE FUNCTION ab.reject_change();

-- ---------------------------------------------------------------------------------------------------
-- Least privilege. Everyone reads; each role writes only the columns its operation needs.

GRANT USAGE ON SCHEMA ab TO ab_registrar, ab_approver, ab_controller, ab_executor;
GRANT SELECT ON ALL TABLES IN SCHEMA ab TO ab_registrar, ab_approver, ab_controller, ab_executor;
GRANT EXECUTE ON FUNCTION ab.exposure(text), ab.transition_allowed(text, text), ab.action_shape_ok(text, text, text)
  TO ab_registrar, ab_approver, ab_controller, ab_executor;

-- REGISTER
GRANT INSERT ON ab.experiments, ab.arm_versions TO ab_registrar;
-- APPROVE (policy and actions)
GRANT UPDATE (policy_approved_by, policy_approved_at, policy_approval_ref, policy_approval_mode, state, version,
              updated_at) ON ab.experiments TO ab_approver;
GRANT UPDATE (status, approved_by, approved_at, approval_ref, approval_mode) ON ab.release_actions TO ab_approver;
-- DECIDE, FINALIZE, RECONCILE
GRANT UPDATE (state, verified_stage, terminal_reason, version, updated_at, baseline_snapshot, baseline_snapshot_sha256,
              last_action_id, last_decision_id) ON ab.experiments TO ab_controller;
GRANT INSERT ON ab.gate_decisions, ab.release_actions, ab.stage_windows TO ab_controller;
GRANT UPDATE (status, resulting_state, resulting_verified_stage, finalized_at, reconcile_readback, reconciled_at)
  ON ab.release_actions TO ab_controller;
GRANT UPDATE (closed_at, close_reason) ON ab.stage_windows TO ab_controller;
GRANT USAGE ON SEQUENCE ab.gate_decisions_id_seq, ab.stage_windows_id_seq TO ab_controller;
-- CLAIM, REPORT
GRANT UPDATE (status, claimed_by, claim_expires_at, readback, observed_runtime_revision, executor_ref, finished_at)
  ON ab.release_actions TO ab_executor;
-- Evidence references, from every role that produces evidence
GRANT INSERT ON ab.artifact_refs TO ab_registrar, ab_approver, ab_controller, ab_executor;
GRANT USAGE ON SEQUENCE ab.artifact_refs_id_seq TO ab_registrar, ab_approver, ab_controller, ab_executor;

RESET ROLE;
