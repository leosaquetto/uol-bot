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
  it("carimbo sem conteúdo novo fica na memória e vai ao disco a cada 5 min", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("write-economy-stamps");
    await runInDurableObject(stub, async (instance) => {
      const realNow = Date.now;
      let clock = Date.parse("2026-12-10T15:00:00.000Z");
      Date.now = () => clock;
      try {
        const writes = (action) => {
          const before = instance.storageUsage.rowsWritten;
          action();
          return instance.storageUsage.rowsWritten - before;
        };
        const snapshot = (minute, cards = ["a"]) => ({ api: { lastSuccessAt: new Date(clock).toISOString(),
          lastElapsedMs: 100 + minute, failureStreak: 0, cards } });
        // Primeira gravação depois de um reinício vai ao disco.
        expect(writes(() => instance.setCriticalSourceSnapshot(snapshot(0)))).toBeGreaterThan(0);
        expect(writes(() => instance.setMetadataLazy("ops_health_checked_at", new Date(clock).toISOString()))).toBeGreaterThan(0);
        // Ciclos de 30 s com o mesmo conteúdo: só a memória muda, nada no disco.
        let quiet = 0;
        for (let step = 1; step < 10; step += 1) {
          clock += 30_000;
          quiet += writes(() => instance.setCriticalSourceSnapshot(snapshot(step)));
          quiet += writes(() => instance.setMetadataLazy("ops_health_checked_at", new Date(clock).toISOString()));
        }
        expect(quiet).toBe(0);
        expect(instance.runtimeValue("api", "lastSuccessAt")).toBe(new Date(clock).toISOString());
        // Conteúdo novo vai na hora.
        clock += 30_000;
        expect(writes(() => instance.setCriticalSourceSnapshot(snapshot(11, ["a", "b"])))).toBeGreaterThan(0);
        // Passados 5 min sem conteúdo novo, o carimbo é regravado uma vez.
        clock += 5 * 60_000;
        expect(writes(() => instance.setCriticalSourceSnapshot(snapshot(12, ["a", "b"])))).toBeGreaterThan(0);
        clock += 30_000;
        expect(writes(() => instance.setCriticalSourceSnapshot(snapshot(13, ["a", "b"])))).toBe(0);
      } finally {
        Date.now = realNow;
      }
    });
  });

  it("madrugada estica o alarme para 1 h só sem oferta recente e sem entrega pendente", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("write-economy-quiet");
    await runInDurableObject(stub, async (instance, state) => {
      instance.env = { ...instance.env, QUIET_HOURS_BRT: "0-6" };
      // Datas sempre no futuro: alarme marcado no passado dispara durante o teste.
      const base = new Date(Date.now() + 2 * 86_400_000);
      base.setUTCHours(5, 0, 0, 0);
      const night = base.getTime(); // 02h BRT
      const at = (hoursUtc, minutes = 0) => night + ((hoursUtc - 5) * 60 + minutes) * 60_000;
      await state.storage.setAlarm(night + 30_000);
      // De dia nada muda.
      const day = at(15);
      await state.storage.setAlarm(day + 30_000);
      expect(await instance.applyQuietCadence({ newOffers: 0 }, day)).toBe(false);
      // Madrugada, sem nada pendente: próximo alarme em 1 h.
      await state.storage.setAlarm(night + 30_000);
      expect(await instance.applyQuietCadence({ newOffers: 0 }, night)).toBe(true);
      expect(await state.storage.getAlarm()).toBe(night + 3_600_000);
      // Perto do fim da janela, o alarme cai às 06h em ponto.
      const late = at(8, 40);
      await state.storage.setAlarm(late + 30_000);
      expect(await instance.applyQuietCadence({ newOffers: 0 }, late)).toBe(true);
      expect(await state.storage.getAlarm()).toBe(at(9));
      // Oferta nova: os 30 min seguintes ficam no ritmo de 30 s.
      await state.storage.setAlarm(night + 30_000);
      expect(await instance.applyQuietCadence({ newOffers: 1 }, night)).toBe(false);
      expect(await instance.applyQuietCadence({ newOffers: 0 }, night + 10 * 60_000)).toBe(false);
      // Entrega recente pendente também segura o ritmo rápido.
      instance.lastOfferActivityAt = 0;
      instance.insertCard(card(1), new Date(night - 60_000).toISOString(), "delivery_pending");
      expect(await instance.applyQuietCadence({ newOffers: 0 }, night)).toBe(false);
      // Pedido imediato (wake) não é adiado.
      state.storage.sql.exec("UPDATE offers SET status = 'delivered'");
      await state.storage.setAlarm(night + 250);
      expect(await instance.applyQuietCadence({ newOffers: 0 }, night)).toBe(false);
      await state.storage.deleteAlarm();
    });
  });

  it("readiness tolera o carimbo do disco só antes da primeira gravação da instância", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("write-economy-cold-readiness");
    await runInDurableObject(stub, async (instance) => {
      const stamp = (ageSeconds) => {
        const at = new Date(Date.now() - ageSeconds * 1_000).toISOString();
        return JSON.stringify({ api: { lastSuccessAt: at }, ticketListing: { lastSuccessAt: at } });
      };
      // Simula um reinício: o valor vem do disco, sem gravação desta instância.
      const coldRead = async (ageSeconds) => {
        instance.setMetadata("runtime:critical_sources", stamp(ageSeconds));
        instance.metadataCache.clear();
        instance.runtimeSnapshotCache.clear();
        instance.metadataPersistedAt.clear();
        instance.readinessCache = null;
        return (await instance.getReadiness()).checks.scanFresh;
      };
      // Teto de dia no teste: 120 s. Carimbo de 4 min atrás, recém-lido do disco: ok.
      expect(await coldRead(240)).toBe(true);
      // Instância aquecida (já gravou): o mesmo carimbo é atraso de verdade.
      instance.setMetadata("runtime:critical_sources", stamp(240));
      instance.readinessCache = null;
      expect((await instance.getReadiness()).checks.scanFresh).toBe(false);
      // Bot parado de verdade continua acusado mesmo depois de reinício.
      expect(await coldRead(15 * 60)).toBe(false);
    });
  });

  it("regravar uma anotação existente custa 1 linha (a chave não muda o índice)", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("write-economy-metadata-row");
    await runInDurableObject(stub, async (instance, state) => {
      const upsert = (value) => {
        const cursor = state.storage.sql.exec(
          "INSERT INTO metadata(key, value) VALUES ('runtime:probe', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
          value,
        );
        cursor.toArray();
        return cursor.rowsWritten;
      };
      expect(upsert("a")).toBe(2); // chave nova: linha + índice
      expect(upsert("b")).toBe(1); // chave existente: só a linha
      expect(upsert("c")).toBe(1);
    });
  });

  it("versão nova antecipa um ciclo quando o próximo alarme está longe (madrugada)", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("write-economy-version-cycle");
    await runInDurableObject(stub, async (instance, state) => {
      const hour = () => Date.now() + 3_600_000;
      // Mesma versão: o alarme de 1 h da madrugada fica como está.
      instance.env = { ...instance.env, WORKER_VERSION: { id: "versao-a" } };
      instance.storageUsage.primaryLastVersionId = "versao-a";
      let alarm = hour();
      await state.storage.setAlarm(alarm);
      await instance.ensureAlarm();
      expect(await state.storage.getAlarm()).toBe(alarm);
      // Deploy de outra versão: o próximo ciclo vem em segundos, não em 1 h.
      instance.env = { ...instance.env, WORKER_VERSION: { id: "versao-b" } };
      const before = Date.now();
      await instance.ensureAlarm();
      const pulled = await state.storage.getAlarm();
      await state.storage.deleteAlarm();
      expect(pulled).toBeGreaterThanOrEqual(before);
      expect(pulled).toBeLessThanOrEqual(Date.now() + 2_000);
      // Só uma vez por instância: o ritmo lento volta a valer depois.
      alarm = hour();
      await state.storage.setAlarm(alarm);
      await instance.ensureAlarm();
      expect(await state.storage.getAlarm()).toBe(alarm);
      await state.storage.deleteAlarm();
    });
  });
});
