import assert from "node:assert/strict";
import test from "node:test";
import { debtCutoff, debtGraceHours, isAgedDebt } from "../src/delivery-debt.js";
import { buildIncidentSignals } from "../src/operations.js";

test("prazo padrão, limites e item sem data", () => {
  assert.equal(debtGraceHours({}), 1);
  assert.equal(debtGraceHours({ OPS_DELIVERY_DEBT_GRACE_HOURS: "12" }), 12);
  assert.equal(debtGraceHours({ OPS_DELIVERY_DEBT_GRACE_HOURS: "0" }), 1);
  const cutoff = debtCutoff({}, Date.parse("2026-11-30T12:00:00Z"));
  assert.equal(cutoff, "2026-11-30T11:00:00.000Z");
  assert.equal(isAgedDebt(cutoff, "2026-11-30T10:59:59.000Z"), true);
  assert.equal(isAgedDebt(cutoff, "2026-11-30T05:00:00.000Z", "2026-11-30T11:30:00.000Z"), false);
  assert.equal(isAgedDebt(cutoff, "", undefined), false);
});

test("entrega antiga vira aviso; a recente continua crítica", () => {
  const issue = { target: "main", state: "unknown", title: "x" };
  const signals = buildIncidentSignals({ deliveryIssues: [{ ...issue, id: "nova" }, { ...issue, id: "velha", aged: true }] });
  const severity = Object.fromEntries(signals.map(signal => [signal.key, signal.severity]));
  assert.equal(severity["delivery-queue:nova:main"], "critical");
  assert.equal(severity["delivery-queue:velha:main"], "warning");
});
