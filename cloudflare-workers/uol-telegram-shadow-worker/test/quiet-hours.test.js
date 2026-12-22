import assert from "node:assert/strict";
import test from "node:test";
import { quietIntervalSeconds, quietWindow, scanMaxAgeMs } from "../src/quiet-hours.js";
import { evaluateHealthContract } from "../src/health-contract.js";

const at = (iso) => Date.parse(iso);

test("madrugada de Brasília vai das 00h às 06h e termina às 06h em ponto", () => {
  const night = quietWindow(at("2026-12-10T04:00:00Z"), {}); // 01h BRT
  assert.equal(night.quiet, true);
  assert.equal(new Date(night.endsAt).toISOString(), "2026-12-10T09:00:00.000Z");
  assert.equal(quietWindow(at("2026-12-10T02:59:00Z"), {}).quiet, false); // 23h59 BRT
  assert.equal(quietWindow(at("2026-12-10T03:00:00Z"), {}).quiet, true); // 00h BRT
  assert.equal(quietWindow(at("2026-12-10T09:00:00Z"), {}).quiet, false); // 06h BRT
  assert.equal(quietWindow(at("2026-12-10T04:00:00Z"), { QUIET_HOURS_BRT: "off" }).quiet, false);
  assert.equal(quietIntervalSeconds({}), 3_600);
  assert.equal(quietIntervalSeconds({ QUIET_INTERVAL_SECONDS: "5" }), 30);
});

test("idade aceita da varredura cresce só na madrugada e logo depois dela", () => {
  const day = 180_000;
  assert.equal(scanMaxAgeMs(at("2026-12-10T15:00:00Z"), {}, day), day);
  assert.equal(scanMaxAgeMs(at("2026-12-10T04:00:00Z"), {}, day), 70 * 60_000);
  assert.equal(scanMaxAgeMs(at("2026-12-10T09:05:00Z"), {}, day), 70 * 60_000);
  assert.equal(scanMaxAgeMs(at("2026-12-10T09:11:00Z"), {}, day), day);
});

test("contrato de saúde aceita a idade anunciada pelo Worker, com teto", () => {
  const now = at("2026-12-10T05:00:00Z");
  const base = (lastScanAt, scanMaxAgeSeconds) => evaluateHealthContract({
    now,
    liveness: { status: 200, body: { ok: true, worker: "uol-telegram-shadow-pilot", versionId: "v" } },
    readiness: { status: 200, body: { ok: true, worker: "uol-telegram-shadow-pilot", versionId: "v", mode: "live",
      lastScanAt, scanMaxAgeSeconds, checks: { alarmFresh: true, scanFresh: true, maintenanceFresh: true,
        maintenanceDeferred: false, deliveryConfigured: true, criticalIncidents: 0, deadLetters: 0, unknown: 0,
        blockedConfiguration: 0, maintenanceDeadLetters: 0 } } },
  });
  const fortyMinutesAgo = new Date(now - 40 * 60_000).toISOString();
  assert.ok(base(fortyMinutesAgo, 4_200).reasons.every(reason => reason !== "scan_stale"));
  assert.ok(base(fortyMinutesAgo, undefined).reasons.includes("scan_stale"));
  const twoHoursAgo = new Date(now - 120 * 60_000).toISOString();
  assert.ok(base(twoHoursAgo, 99_999).reasons.includes("scan_stale"));
});
