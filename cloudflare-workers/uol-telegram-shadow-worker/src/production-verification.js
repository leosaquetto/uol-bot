import { classifyHeadlessHealth } from "./headless-health.js";
import { DEFAULT_MAX_SCAN_AGE_MS } from "./health-contract.js";

const MAX_RECOMMENDED_POLL_INTERVAL_SECONDS = 30;
const MAX_PRIMARY_ESTIMATED_ROWS_READ = 512;
const MAX_PRIMARY_SINGLE_CYCLE_ROWS_READ = 4_096;
const PRIMARY_ESTIMATE_SAFETY_FACTOR = 1.5;
const MAX_PROJECTED_ROWS_WRITTEN = 80_000;
const MIN_WRITE_HEADROOM = 20_000;

function finiteNumber(value) {
  return typeof value === "number" && Number.isFinite(value);
}

function validateHealth({
  livenessStatus,
  readinessStatus,
  liveness,
  readiness,
} = {}, {
  expectedVersionId = "",
  expectedMode = "",
  maxScanAgeMs = DEFAULT_MAX_SCAN_AGE_MS,
  now = new Date(),
} = {}, allowHistorical = false) {
  const normalizedExpectedVersionId = String(expectedVersionId || "").trim();
  const normalizedExpectedMode = String(expectedMode || "").trim().toLowerCase();
  if (!normalizedExpectedVersionId) throw new Error("expected_version_id_required");
  if (normalizedExpectedMode && !["live", "shadow"].includes(normalizedExpectedMode)) {
    throw new Error("expected_delivery_mode_invalid");
  }

  const nowMs = now instanceof Date ? now.getTime() : Number(now);
  if (!Number.isFinite(nowMs)) throw new Error("verification_now_invalid");
  const normalizedMaxScanAgeMs = Number(maxScanAgeMs);
  if (!Number.isFinite(normalizedMaxScanAgeMs) || normalizedMaxScanAgeMs <= 0) {
    throw new Error("max_scan_age_invalid");
  }

  debtCounters(readiness?.checks, "readiness");
  const headless = classifyHeadlessHealth({
    liveness: { status: livenessStatus, body: liveness },
    readiness: { status: readinessStatus, body: readiness },
    now: nowMs,
    maxScanAgeMs: normalizedMaxScanAgeMs,
    expectedMode: normalizedExpectedMode || "live",
  });
  const reasons = new Set(headless.reasons);
  if (reasons.has("liveness_http") || reasons.has("liveness_body")) {
    throw new Error("liveness_not_ok");
  }
  if (reasons.has("liveness_worker")) {
    throw new Error("liveness_worker_identity_mismatch");
  }
  if (reasons.has("readiness_worker")) {
    throw new Error("readiness_worker_identity_mismatch");
  }
  if (reasons.has("liveness_version_missing") || reasons.has("readiness_version_missing")) {
    throw new Error("version_metadata_missing");
  }
  if (reasons.has("version_mismatch")) {
    throw new Error("version_metadata_mismatch");
  }
  if (reasons.has("mode_invalid")) {
    throw new Error("delivery_mode_invalid");
  }
  if (reasons.has("mode_not_live") || reasons.has("mode_not_expected")) {
    throw new Error(
      `delivery_mode_${headless.snapshot.mode || "missing"}_expected_${normalizedExpectedMode || "live"}`,
    );
  }
  if (headless.hardFailure) {
    if (reasons.has("scan_stale")) throw new Error("scan_missing_or_stale");
    if (
      reasons.has("alarm_stale") || reasons.has("maintenance_stale") ||
      reasons.has("delivery_unconfigured")
    ) {
      throw new Error(`headless_outage:${headless.reasons.join(",") || "unknown"}`);
    }
    throw new Error(`not_ready:${headless.state}:${headless.reasons.join(",") || "unknown"}`);
  }
  if (headless.snapshot.versionId !== normalizedExpectedVersionId) {
    throw new Error("deployed_version_id_mismatch");
  }

  const allowedDegradedReasons = new Set([
    "intentional_shadow",
    "maintenance_deferred",
    "quota_reserve",
    "write_quota_risk",
  ]);
  const rejectedDegradedReasons = headless.reasons.filter(
    (reason) => !allowedDegradedReasons.has(reason),
  );
  const historicalReasons = new Set(["critical_incidents", "dead_letters", "unknown_deliveries", "maintenance_dead_letters"]);
  if (rejectedDegradedReasons.some(reason => !allowHistorical || !historicalReasons.has(reason))) {
    throw new Error(`not_ready:degraded:${rejectedDegradedReasons.join(",")}`);
  }

  const criticalPending = readiness.queueSlo?.criticalPending;
  if (!finiteNumber(criticalPending) || criticalPending < 0) {
    throw new Error("critical_queue_missing");
  }
  if (criticalPending > 0) {
    throw new Error(`critical_queue_pending:${criticalPending}`);
  }

  const budget = readiness.storageReadBudget;
  if (readiness.checks?.storageReadBudgetHealthy !== true ||
      budget?.primaryAllowed !== true || budget?.withinFreeTier !== true) {
    throw new Error("storage_read_budget_not_healthy");
  }
  const recommendedPollIntervalSeconds = budget?.recommendedPollIntervalSeconds;
  if (!finiteNumber(recommendedPollIntervalSeconds) || recommendedPollIntervalSeconds <= 0) {
    throw new Error("recommended_poll_interval_missing");
  }
  if (recommendedPollIntervalSeconds > MAX_RECOMMENDED_POLL_INTERVAL_SECONDS) {
    throw new Error(`recommended_poll_interval_too_slow:${recommendedPollIntervalSeconds}`);
  }

  const primaryLastSuccessfulVersionId = String(
    budget?.primaryLastSuccessfulVersionId || "",
  );
  if (primaryLastSuccessfulVersionId !== normalizedExpectedVersionId) {
    throw new Error(
      `primary_cycle_version_mismatch:${primaryLastSuccessfulVersionId || "missing"}`,
    );
  }
  const primaryLastSuccessfulRowsRead = budget?.primaryLastSuccessfulRowsRead;
  if (!finiteNumber(primaryLastSuccessfulRowsRead) || primaryLastSuccessfulRowsRead <= 0) {
    throw new Error("primary_cycle_missing");
  }
  const primaryLastSuccessfulAt = Date.parse(budget?.primaryLastSuccessfulAt || "");
  if (!Number.isFinite(primaryLastSuccessfulAt) || primaryLastSuccessfulAt > nowMs ||
      nowMs - primaryLastSuccessfulAt > normalizedMaxScanAgeMs) {
    throw new Error("primary_cycle_stale");
  }

  const primaryEstimatedRowsRead = budget?.primaryEstimatedRowsRead;
  const observedPrimaryEstimate = budget?.observedPrimaryEstimate;
  const primaryRowsWithSafety = budget?.primaryRowsWithSafety;
  if (!finiteNumber(primaryEstimatedRowsRead) || primaryEstimatedRowsRead < 0 ||
      !finiteNumber(observedPrimaryEstimate) || observedPrimaryEstimate <= 0) {
    throw new Error("primary_estimate_missing");
  }
  const highestEstimate = Math.max(primaryEstimatedRowsRead, observedPrimaryEstimate);
  if (highestEstimate > MAX_PRIMARY_ESTIMATED_ROWS_READ) {
    throw new Error(`primary_estimate_too_high:${highestEstimate}`);
  }
  if (observedPrimaryEstimate < Math.max(64, primaryEstimatedRowsRead)) {
    throw new Error("primary_estimate_inconsistent");
  }
  const conservativeSafetyEstimate = Math.ceil(
    observedPrimaryEstimate * PRIMARY_ESTIMATE_SAFETY_FACTOR,
  );
  if (!finiteNumber(primaryRowsWithSafety) ||
      primaryRowsWithSafety < conservativeSafetyEstimate) {
    throw new Error("primary_safety_estimate_not_conservative");
  }
  const primaryMaxRowsRead = budget?.primaryMaxRowsRead;
  if (!finiteNumber(primaryMaxRowsRead) || primaryMaxRowsRead < 0) {
    throw new Error("primary_single_cycle_missing");
  }
  if (primaryMaxRowsRead > MAX_PRIMARY_SINGLE_CYCLE_ROWS_READ) {
    throw new Error(`primary_single_cycle_too_high:${primaryMaxRowsRead}`);
  }

  const rowsWritten = budget?.rowsWritten;
  const writeBudget = readiness.storageWriteBudget;
  if (!finiteNumber(rowsWritten) || rowsWritten < 0) {
    throw new Error("rows_written_missing");
  }
  if (!writeBudget || !finiteNumber(writeBudget.limit) ||
      !finiteNumber(writeBudget.projected) || !finiteNumber(writeBudget.headroom) ||
      typeof writeBudget.withinFreeTier !== "boolean") {
    throw new Error("write_budget_missing");
  }
  if (writeBudget.limit !== 100_000) throw new Error("write_budget_limit_invalid");
  if (rowsWritten >= writeBudget.limit) {
    throw new Error(`write_limit_reached:${rowsWritten}`);
  }
  if (rowsWritten > MAX_PROJECTED_ROWS_WRITTEN) {
    throw new Error(`write_usage_too_high:${rowsWritten}`);
  }
  if (!writeBudget.withinFreeTier || writeBudget.projected > MAX_PROJECTED_ROWS_WRITTEN ||
      writeBudget.headroom < MIN_WRITE_HEADROOM) {
    throw new Error(`write_projection_too_high:${writeBudget.projected}`);
  }

  return {
    ok: true,
    worker: headless.snapshot.worker,
    versionId: headless.snapshot.versionId,
    mode: headless.snapshot.mode,
    lastScanAt: headless.snapshot.lastScanAt,
    checks: headless.snapshot.checks,
    headlessState: headless.state,
    headlessReasons: headless.reasons,
    projectedRowsWritten: writeBudget.projected,
    writeHeadroom: writeBudget.headroom,
  };
}

// Strict callers retain their original readiness contract.
export function validateProductionHealth(snapshot, options) {
  return validateHealth(snapshot, options);
}

const HISTORICAL_COUNTERS = ["criticalIncidents", "deadLetters", "unknown", "maintenanceDeadLetters"];
const WORKER_NAME = "uol-telegram-shadow-pilot";

function debtCounters(value, prefix) {
  const counters = {};
  for (const key of HISTORICAL_COUNTERS) {
    if (!Number.isSafeInteger(value?.[key]) || value[key] < 0) {
      throw new Error(`${prefix}_checks_invalid:${key}`);
    }
    counters[key] = value[key];
  }
  return counters;
}

// This snapshot comes from the authenticated, untruncated release-debt endpoint.
export function productionBaseline(debt) {
  if (debt?.worker !== WORKER_NAME) throw new Error("baseline_worker_invalid");
  if (typeof debt.versionId !== "string" || !debt.versionId.trim()) {
    throw new Error("baseline_version_missing");
  }
  if (typeof debt.checkedAt !== "string" || !Number.isFinite(Date.parse(debt.checkedAt))) {
    throw new Error("baseline_checked_at_invalid");
  }
  const checks = debtCounters(debt.checks, "baseline");
  const identities = {};
  for (const key of HISTORICAL_COUNTERS) {
    const values = debt.identities?.[key];
    if (!Array.isArray(values) || values.some(value => typeof value !== "string" || !value.trim()) ||
        new Set(values).size !== values.length || values.length < checks[key] ||
        (values.length === 0) !== (checks[key] === 0)) {
      throw new Error(`baseline_identities_invalid:${key}`);
    }
    identities[key] = [...values].sort();
  }
  return { worker: WORKER_NAME, versionId: debt.versionId, checkedAt: debt.checkedAt, checks, identities };
}

// Release-only exception for one owner-approved, already observed WhatsApp delivery.
export function baselineWithApprovedWhatsAppUnknown(baseline, predeploy, offerId) {
  if (typeof offerId !== "string" || !/^[a-z0-9][a-z0-9-]{2,159}$/u.test(offerId)) {
    throw new Error("release_whatsapp_exception_invalid");
  }
  const allowed = productionBaseline(baseline);
  const observed = productionBaseline(predeploy);
  const identity = JSON.stringify(["whatsapp", offerId]);
  for (const key of ["deadLetters", "unknown"]) {
    if (!observed.identities[key].includes(identity) || allowed.identities[key].includes(identity)) {
      throw new Error(`release_whatsapp_exception_not_new_and_present:${key}`);
    }
    allowed.identities[key].push(identity);
    allowed.checks[key] += 1;
  }
  return allowed;
}

export function productionDebtRegressions(baseline, current) {
  const original = productionBaseline(baseline);
  const observed = productionBaseline(current);
  return HISTORICAL_COUNTERS.flatMap(key => {
    const known = new Set(original.identities[key]);
    const added = observed.identities[key].filter(identity => !known.has(identity));
    return [
      ...(observed.checks[key] > original.checks[key] ? [`${key}:increased`] : []),
      ...(added.length ? [`${key}:new_identities:${added.length}`] : []),
    ];
  });
}

export function reportProductionHealth(snapshot, options = {}, baseline = null, debt = null) {
  const published = Boolean(options.expectedVersionId &&
    snapshot?.liveness?.worker === WORKER_NAME &&
    snapshot.liveness.versionId === options.expectedVersionId &&
    snapshot?.readiness?.worker === WORKER_NAME &&
    snapshot.readiness.versionId === options.expectedVersionId);
  let runtime;
  let runtimeError = "";
  try {
    runtime = validateHealth(snapshot, options, true);
  } catch (error) { runtimeError = String(error.message); }
  const counts = snapshot?.readiness?.checks || {};
  const pending = HISTORICAL_COUNTERS.filter(key => Number.isSafeInteger(counts[key]) && counts[key] > 0)
    .map(key => ({ kind: key, count: counts[key] }));
  const regressions = [];
  if (!Number.isSafeInteger(counts.blockedConfiguration) || counts.blockedConfiguration < 0) {
    regressions.push("blockedConfiguration:invalid");
  } else if (counts.blockedConfiguration > 0) regressions.push("blockedConfiguration");
  let debtValidated = false;
  try {
    const current = productionBaseline(debt);
    if (current.versionId !== options.expectedVersionId) throw new Error("debt_version_mismatch");
    for (const key of HISTORICAL_COUNTERS) {
      // O readyz conta só a dívida recente; a antiga vem à parte e as duas somam o total privado.
      const aged = Number(snapshot.readiness.agedDeliveryDebt?.[key] || 0);
      if (current.checks[key] !== counts[key] + aged) throw new Error(`debt_readiness_mismatch:${key}`);
    }
    if (baseline) regressions.push(...productionDebtRegressions(baseline, current));
    else if (options.bootstrapDebt !== true) throw new Error("debt_baseline_missing");
    debtValidated = true;
  } catch (error) { regressions.push(String(error.message)); }
  const debtVerified = debtValidated && options.bootstrapDebt !== true;
  const ready = Boolean(runtime && snapshot.readinessStatus === 200 && snapshot.readiness.ok === true);
  return {
    published, runtimeVerified: Boolean(runtime), debtVerified, ready,
    ok: Boolean(runtime) && debtValidated && regressions.length === 0,
    versionId: options.expectedVersionId, pending, regressions,
    ...(runtimeError ? { runtimeError } : {}),
    ...(runtime ? { runtime } : {}),
  };
}
