// Madrugada lenta (decisão do dono, 10/12/2026): das 00h às 06h de Brasília o
// Clube quase nunca publica, então o alarme principal roda de hora em hora em
// vez de a cada 30 s, desde que não haja entrega pendente nem oferta recente.
// Brasília não tem horário de verão desde 2019: UTC-3 fixo.
const BRT_OFFSET_MS = -3 * 3_600_000;

function hourRange(env) {
  const raw = String(env?.QUIET_HOURS_BRT ?? "0-6").trim();
  if (!raw || raw === "off") return null;
  const match = /^(\d{1,2})-(\d{1,2})$/.exec(raw);
  if (!match) return null;
  const start = Number(match[1]);
  const end = Number(match[2]);
  if (start > 23 || end > 24 || start === end) return null;
  return { start, end };
}

export function quietIntervalSeconds(env) {
  const value = Number(env?.QUIET_INTERVAL_SECONDS ?? 3_600);
  return Number.isFinite(value) ? Math.min(3_600, Math.max(30, Math.floor(value))) : 3_600;
}

// { quiet, endsAt } para o instante dado; endsAt é o fim da janela (ms UTC).
export function quietWindow(nowMs, env) {
  const range = hourRange(env);
  if (!range || !Number.isFinite(nowMs)) return { quiet: false, endsAt: Number.NaN };
  const local = new Date(nowMs + BRT_OFFSET_MS);
  const hour = local.getUTCHours();
  const inside = range.start < range.end
    ? hour >= range.start && hour < range.end
    : hour >= range.start || hour < range.end;
  if (!inside) return { quiet: false, endsAt: Number.NaN };
  const end = new Date(local);
  end.setUTCHours(range.end % 24, 0, 0, 0);
  if (end.getTime() <= local.getTime()) end.setUTCDate(end.getUTCDate() + 1);
  return { quiet: true, endsAt: end.getTime() - BRT_OFFSET_MS };
}

// Idade máxima aceitável da última varredura: na madrugada (e nos 10 min depois
// dela, até a primeira varredura do dia) vale o intervalo lento mais folga.
export function scanMaxAgeMs(nowMs, env, dayMaxMs) {
  const slowMs = quietIntervalSeconds(env) * 1_000 + 10 * 60_000;
  const now = quietWindow(nowMs, env);
  const before = quietWindow(nowMs - 10 * 60_000, env);
  return now.quiet || before.quiet ? Math.max(dayMaxMs, slowMs) : dayMaxMs;
}
