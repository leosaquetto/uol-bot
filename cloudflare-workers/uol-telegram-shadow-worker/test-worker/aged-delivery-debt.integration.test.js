import { env } from "cloudflare:workers";
import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";

// 25–30/11/2026: um WhatsApp incerto manteve o /readyz em 503 por dias e escondia falhas novas.
const ago = (hours) => new Date(Date.now() - hours * 3_600_000).toISOString();

function offer(state, id, values) {
  const row = {
    id, link: `https://clube.uol.com.br/campanhasdeingresso/${id}`, preview_title: "Ingresso",
    first_seen_at: ago(200), last_seen_at: ago(200), decision_at: ago(200), status: "delivered",
    delivery_mode: "live", delivery_generation: 1, ...values,
  };
  state.storage.sql.exec(
    `INSERT INTO offers(${Object.keys(row).join(",")}) VALUES (${Object.keys(row).map(() => "?").join(",")})`,
    ...Object.values(row),
  );
}

function whatsapp(instance, state, id, hours) {
  offer(state, id, {});
  state.storage.sql.exec(
    "INSERT INTO beeper_delivery_queue(offer_id,attempts,last_error) VALUES (?,10,'ambiguous:delivery_unknown')", id);
  instance.recordDeliveryLedgerEvent({ dedupeKey: `event-${id}`, offerId: id, target: "beeper",
    operation: "delivery", state: "unknown", attempt: 1, generation: 1, occurredAt: ago(hours) });
}

describe("dívida de entrega antiga", () => {
  it("sai da prontidão depois do prazo, mas continua registrada e sem reenvio", async () => {
    await runInDurableObject(env.UOL_TELEGRAM_SHADOW.getByName("aged-whatsapp"), async (instance, state) => {
      whatsapp(instance, state, "antigo", 120);
      const result = await instance.getReadiness();
      expect(result.checks).toMatchObject({ unknown: 0, deadLetters: 0 });
      expect(result.agedDeliveryDebt).toEqual({ deadLetters: 1, unknown: 1, maintenanceDeadLetters: 0, graceHours: 1 });
      expect(result.beeper).toMatchObject({ pending: 1, unknown: 1, exhausted: 1 });
      expect(instance.getReleaseDebt().checks).toMatchObject({ unknown: 1, deadLetters: 1 });
      expect(instance.beeperQueueHasDueWork(new Date(), 10)).toBe(false);
    });
  });

  it("uma falha nova volta a contar mesmo com outra antiga parada", async () => {
    await runInDurableObject(env.UOL_TELEGRAM_SHADOW.getByName("aged-and-new"), async (instance, state) => {
      whatsapp(instance, state, "antigo", 120);
      whatsapp(instance, state, "novo", 0.2);
      const result = await instance.getReadiness();
      expect(result.checks).toMatchObject({ unknown: 1, deadLetters: 1 });
      expect(result.agedDeliveryDebt).toMatchObject({ unknown: 1, deadLetters: 1 });
    });
  });

  it("vale para ofertas, comentários e manutenção; sem data continua alertando", async () => {
    await runInDurableObject(env.UOL_TELEGRAM_SHADOW.getByName("aged-offers"), async (instance, state) => {
      offer(state, "incerta-velha", { status: "delivery_unknown", delivery_unknown_at: ago(30), main_delivery_unknown_at: ago(30), delivery_unknown_target: "main" });
      offer(state, "incerta-nova", { status: "delivery_unknown", delivery_unknown_at: ago(0.2), main_delivery_unknown_at: ago(0.2), delivery_unknown_target: "main" });
      offer(state, "esgotada-velha", { status: "delivery_dead_letter", delivery_dead_letter_at: ago(30) });
      offer(state, "esgotada-sem-data", { status: "delivery_dead_letter" });
      offer(state, "comentario-velho", { comment_delivery_unknown_at: ago(30) });
      offer(state, "esgotado-sem-editar", { status: "sold_out", sold_out_at: ago(30), main_sold_out_attempts: 10 });
      const result = await instance.getReadiness();
      expect(result.checks).toMatchObject({ unknown: 1, deadLetters: 1, maintenanceDeadLetters: 0 });
      expect(result.agedDeliveryDebt).toMatchObject({ unknown: 2, deadLetters: 1, maintenanceDeadLetters: 1 });
      const total = instance.getReleaseDebt().checks;
      for (const key of ["unknown", "deadLetters", "maintenanceDeadLetters"]) {
        expect(total[key]).toBe(result.checks[key] + result.agedDeliveryDebt[key]);
      }
      const issues = instance.deliveryQueueIssues(new Date());
      const aged = Object.fromEntries(issues.map(issue => [issue.id, Boolean(issue.aged)]));
      expect(aged).toMatchObject({ "incerta-velha": true, "incerta-nova": false, "esgotada-velha": true,
        "esgotada-sem-data": false, "comentario-velho": true });
    });
  });

  it("dispensa o WhatsApp esgotado depois do prazo, uma vez, sem reenviar", async () => {
    await runInDurableObject(env.UOL_TELEGRAM_SHADOW.getByName("dismiss-whatsapp"), async (instance, state) => {
      whatsapp(instance, state, "velho", 120);
      whatsapp(instance, state, "recente", 0.2);
      const alerts = [];
      instance.enqueueOperationalAlert = signal => { alerts.push(signal.key); return true; };
      expect(instance.dismissStuckBeeperDeliveries(new Date())).toBe(1);
      expect(instance.dismissStuckBeeperDeliveries(new Date())).toBe(0);
      expect(alerts).toEqual(["whatsapp-dismissed:velho"]);
      const row = state.storage.sql.exec("SELECT * FROM beeper_delivery_queue WHERE offer_id = 'velho'").one();
      expect(row).toMatchObject({ sent_at: "", last_error: "closed_unverified", attempts: 10 });
      expect(instance.getReleaseDebt().identities.unknown).toEqual([JSON.stringify(["whatsapp", "recente"])]);
      expect(instance.beeperQueueDiagnostics(10).pendingIds).toEqual(["recente"]);
      expect(instance.beeperQueueHasDueWork(new Date(), 10)).toBe(false);
    });
  });
});
