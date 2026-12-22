import assert from "node:assert/strict";
import test from "node:test";
import { publicSourceError, publicSourceHealth } from "../src/public-source-health.js";

test("erro público é só um código curto, nunca o texto do provedor", () => {
  assert.equal(publicSourceError(""), "");
  assert.equal(publicSourceError(undefined), "");
  assert.equal(publicSourceError("uol_http_500"), "uol_http_500");
  assert.equal(publicSourceError("uol_api_http_503"), "uol_api_http_503");
  assert.equal(publicSourceError("The operation was aborted due to timeout"), "timeout");
  assert.equal(publicSourceError("TimeoutError: timed out"), "timeout");
  assert.equal(publicSourceError("Bearer abc123 secret https://x.example/?token=1"), "other");
  assert.equal(publicSourceError("x".repeat(500)), "other");
});

test("saúde pública da fonte tem forma fixa e aceita snapshot vazio", () => {
  assert.deepEqual(publicSourceHealth(undefined), { lastError: "", lastSuccessAt: "", lastElapsedMs: 0 });
  assert.deepEqual(
    publicSourceHealth({ lastError: "uol_http_500", lastSuccessAt: "2026-12-09T16:00:00.000Z", lastElapsedMs: "1143", extra: "x" }, { failureStreak: 2 }),
    { lastError: "uol_http_500", lastSuccessAt: "2026-12-09T16:00:00.000Z", lastElapsedMs: 1143, failureStreak: 2 },
  );
});
