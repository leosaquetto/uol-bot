// Public, credential-free view of why a source failed: a short code, never the raw provider text.
export function publicSourceError(value) {
  const text = String(value ?? "").trim();
  if (!text) return "";
  if (/^[a-z][a-z0-9_]{0,59}$/.test(text)) return text;
  if (/timeout|timed out|aborted/i.test(text)) return "timeout";
  return "other";
}

export function publicSourceHealth(snapshot, extra = {}) {
  const number = (value) => (Number.isFinite(Number(value)) ? Number(value) : 0);
  return {
    lastError: publicSourceError(snapshot?.lastError),
    lastSuccessAt: String(snapshot?.lastSuccessAt || ""),
    lastElapsedMs: number(snapshot?.lastElapsedMs),
    ...extra,
  };
}
