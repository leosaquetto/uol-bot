// Uma entrega incerta ou esgotada pede atenção por algumas horas. Depois disso continua registrada
// (release-debt, filas e /decisions), mas deixa de manter o Worker inteiro como não pronto: um item parado
// escondia as falhas novas, porque o monitor só avisa quando o estado muda (25–30/11/2026, WhatsApp).
const DEFAULT_GRACE_HOURS = 1;

export function debtGraceHours(env = {}) {
  const value = Number(env.OPS_DELIVERY_DEBT_GRACE_HOURS);
  return Number.isFinite(value) && value >= 1 && value <= 720 ? value : DEFAULT_GRACE_HOURS;
}

export function debtCutoff(env, now) {
  return new Date(Number(now) - debtGraceHours(env) * 3_600_000).toISOString();
}

// Sem data conhecida o item conta como novo: na dúvida, o alerta continua.
export function isAgedDebt(cutoff, ...timestamps) {
  const latest = timestamps.map((value) => String(value || "")).sort().at(-1) || "";
  return latest !== "" && latest < cutoff;
}
