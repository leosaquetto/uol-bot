import { env } from "cloudflare:workers";
import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";

// Fixa quantas linhas as rotas quentes escrevem (rowsWritten do SQLite do DO,
// 09/12/2026: o tocar de last_seen_at de ~50 ofertas a cada 15 min custava
// ~100 linhas por toque, cerca de 9 mil por dia).
const card = (n) => ({
  id: `qd${n}-oferta-${n}`,
  link: `https://clube.uol.com.br/parceiro/qd${n}-oferta-${n}`,
  previewTitle: `Oferta ${n}`,
  category: "parceiro",
  cardImageUrl: "",
  partnerImageUrl: "",
  partnerName: "Parceiro",
});
const minutes = (base, value) => new Date(Date.parse(base) + value * 60_000).toISOString();

describe("economia de escritas nas rotas quentes", () => {
  it("toque de last_seen_at das ofertas visíveis é de 60 em 60 minutos", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("write-economy-touch");
    await runInDurableObject(stub, async (instance) => {
      const start = "2026-12-09T12:00:00.000Z";
      const cards = Array.from({ length: 20 }, (_, index) => card(index));
      for (const item of cards) instance.insertCard(item, start, "delivered");
      const writesAt = (offset) => {
        const before = instance.storageUsage.rowsWritten;
        instance.resolveListingCards(cards, minutes(start, offset), "pending_enrichment");
        return instance.storageUsage.rowsWritten - before;
      };
      // Uma varredura por minuto durante 59 minutos não escreve nenhuma linha.
      let quiet = 0;
      for (let offset = 1; offset < 60; offset += 1) quiet += writesAt(offset);
      expect(quiet).toBe(0);
      // Passada a hora, cada oferta é tocada uma vez (e só uma).
      const touched = writesAt(61);
      expect(touched).toBeGreaterThanOrEqual(20);
      expect(touched).toBeLessThanOrEqual(20 * 3);
      expect(writesAt(61.5)).toBe(0);
      // Mudança de conteúdo continua sendo gravada na hora.
      const changed = { ...cards[0], previewTitle: "Título novo" };
      const before = instance.storageUsage.rowsWritten;
      instance.resolveListingCards([changed, ...cards.slice(1)], minutes(start, 62), "pending_enrichment");
      expect(instance.storageUsage.rowsWritten - before).toBeGreaterThan(0);
    });
  });

  it("poda de runs mantém 240 linhas e não escreve sem excesso", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("write-economy-runs");
    await runInDurableObject(stub, async (instance, state) => {
      const run = (index) => ({
        startedAt: `2026-12-09T00:${String(index % 60).padStart(2, "0")}:00.000Z`,
        finishedAt: `2026-12-09T00:${String(index % 60).padStart(2, "0")}:01.000Z`,
        source: "alarm", outcome: "live_decisions_recorded", offersSeen: 1, newOffers: 1,
        enriched: 0, wouldSendMain: 0, wouldSendCanal2: 0, soldOutDetected: 0, mainSent: 0,
        canal2Sent: 0, deliveryFailed: 0, soldOutMainEdited: 0, soldOutCanal2Edited: 0, error: "",
      });
      const count = () => Number(state.storage.sql.exec("SELECT COUNT(*) AS n FROM runs").one().n);
      for (let index = 0; index < 239; index++) instance.insertRun(run(index));
      expect(count()).toBe(239);
      instance.insertRun(run(239));
      expect(count()).toBe(240);
      instance.insertRun(run(240));
      expect(count()).toBe(240);
      const probe = state.storage.sql.exec("DELETE FROM runs WHERE id <= (SELECT id FROM runs ORDER BY id DESC LIMIT 1 OFFSET 240)");
      probe.toArray();
      expect(probe.rowsWritten).toBe(0);
      expect(probe.rowsRead).toBeLessThanOrEqual(245);
    });
  });
});
