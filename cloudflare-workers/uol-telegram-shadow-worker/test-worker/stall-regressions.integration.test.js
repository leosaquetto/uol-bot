import { env } from "cloudflare:workers";
import { runInDurableObject } from "cloudflare:test";
import { afterEach, describe, expect, it, vi } from "vitest";

// Revisão de 30/11/2026: uma oferta ou um erro não podem parar o resto do fluxo.
const AT = new Date(Date.now() - 600_000).toISOString();

function configure(instance) {
  instance.env = {
    ...instance.env, DELIVERY_MODE: "live", TELEGRAM_TOKEN: "test", TELEGRAM_CHAT_ID: "-100111",
    CANAL2_DELIVERY_ENABLED: "false", DISCORD_DELIVERY_ENABLED: "false", BEEPER_DELIVERY_ENABLED: "false",
  };
  instance.setMetadata("delivery_mode_override", "live");
  instance.storageUsageSnapshot = () => ({ maintenanceAllowed: true, primaryAllowed: true });
}

function insert(state, values) {
  const row = {
    title: "10% OFF", preview_title: "10% OFF", category: "c", description: "d",
    first_seen_at: AT, last_seen_at: AT, delivery_mode: "live", delivery_generation: 1, ...values,
  };
  state.storage.sql.exec(
    `INSERT INTO offers(${Object.keys(row).join(",")}) VALUES (${Object.keys(row).map(() => "?").join(",")})`,
    ...Object.values(row),
  );
}

const offer = (state, id) => state.storage.sql.exec("SELECT * FROM offers WHERE id = ?", id).one();
const poison = {
  id: "veneno", status: "pending_enrichment", detail_attempts: 2,
  link: "https://clube.uol.com.br/parceiro/pAbc-10-off",
};
// Falha injetada: qualquer exceção ao processar UMA oferta (dado inesperado, limite do SQLite, bug).
function breakOneOffer(instance) {
  const original = instance.sqlExec.bind(instance);
  instance.sqlExec = (query, ...args) => {
    if (/UPDATE offers SET\s+title = \?/.test(query) && args.at(-1) === "veneno") throw new Error("falha_so_desta_oferta");
    return original(query, ...args);
  };
}
const healthy = {
  id: "saudavel", status: "pending_enrichment", detail_attempts: 2, first_seen_at: new Date().toISOString(),
  link: "https://clube.uol.com.br/loja/pXyz-10-off",
};
const waiting = {
  id: "pronta", status: "delivery_pending", would_send_main: 1, decision_at: AT,
  link: "https://clube.uol.com.br/outraloja/pDef-20-off",
};

describe("uma falha não para o resto", () => {
  afterEach(() => { vi.unstubAllGlobals(); });

  it("a oferta com erro vai para o fim, as outras seguem e ela é dispensada depois", async () => {
    vi.stubGlobal("fetch", async () => new Response("blocked", { status: 403 }));
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("prova-veneno");
    await runInDurableObject(stub, async (instance, state) => {
      configure(instance);
      insert(state, poison);
      insert(state, healthy);
      breakOneOffer(instance);
      const alerts = [];
      instance.enqueueOperationalAlert = signal => { alerts.push(signal.key); return true; };
      await instance.processPending(new Map(), new Date());
      expect(offer(state, "saudavel").status).not.toBe("pending_enrichment");
      expect(offer(state, "veneno")).toMatchObject({ status: "pending_enrichment", detail_attempts: 3 });
      for (let round = 0; round < 7; round += 1) await instance.processPending(new Map(), new Date());
      expect(offer(state, "veneno")).toMatchObject({ status: "discarded", discard_reason: "erro_processamento" });
      expect(alerts).toEqual(["offer-dismissed:veneno"]);
    });
  });

  it("falha do armazenamento não dispensa ninguém", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("prova-cota");
    await runInDurableObject(stub, async (instance) => {
      expect(() => instance.recordEnrichmentFailure("x", 10, new Error("Exceeded allowed rows written"), new Date()))
        .toThrow(/Exceeded/);
    });
  });

  it("a varredura entrega o que estava pronto mesmo com uma oferta quebrada", async () => {
    const posts = [];
    vi.stubGlobal("fetch", async (url) => {
      if (String(url).includes("api.telegram.org")) {
        posts.push(String(url));
        return Response.json({ ok: true, result: { message_id: 10 + posts.length, chat: { id: -100111 } } });
      }
      return new Response("blocked", { status: 403 });
    });
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("prova-varredura");
    await runInDurableObject(stub, async (instance, state) => {
      configure(instance);
      instance.setMetadata("initialized_at", AT);
      insert(state, poison);
      insert(state, waiting);
      breakOneOffer(instance);
      instance.fetchAllApi = async () => [];
      instance.fetchTicketListing = async () => [{
        id: "nova", link: "https://clube.uol.com.br/campanhasdeingresso/pNew-ingresso",
        previewTitle: "Ingresso", category: "campanhasdeingresso",
      }];
      const result = await instance.scan("alarm");
      expect(result.error).toBe("");
      expect(offer(state, "pronta").main_sent_at).not.toBe("");
    });
  });

  it("um erro na preparação não deixa a trava da varredura presa", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("prova-trava");
    await runInDurableObject(stub, async (instance) => {
      configure(instance);
      instance.fetchAllApi = async () => [];
      instance.fetchTicketListing = async () => [];
      const original = instance.runtimeSnapshot.bind(instance);
      instance.runtimeSnapshot = () => { throw new Error("falha_transitoria_de_leitura"); };
      await expect(instance.scan("alarm")).rejects.toThrow("falha_transitoria_de_leitura");
      instance.runtimeSnapshot = original;
      expect((await instance.scan("alarm")).outcome).not.toBe("scan_in_progress");
    });
  });

  it("duas ofertas do mesmo parceiro de nome longo são processadas", async () => {
    vi.stubGlobal("fetch", async () => new Response("blocked", { status: 403 }));
    const base = "https://clube.uol.com.br/restaurante-e-churrascaria-la-parrilla-argentina-jardins";
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("prova-like");
    await runInDurableObject(stub, async (instance, state) => {
      configure(instance);
      insert(state, { id: "primeira", status: "pending_enrichment", detail_attempts: 2, link: `${base}/pAaa-10-off` });
      await instance.processPending(new Map(), new Date());
      insert(state, { id: "segunda", status: "pending_enrichment", detail_attempts: 2, link: `${base}/pBbb-10-off` });
      await instance.processPending(new Map(), new Date());
      expect(offer(state, "segunda")).toMatchObject({ detail_error: expect.not.stringMatching(/LIKE/) });
      expect(offer(state, "segunda").status).not.toBe("pending_enrichment");
    });
  });

  it("o aviso de dispensa leva o motivo e o nome da oferta", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("prova-aviso");
    await runInDurableObject(stub, async (instance, state) => {
      configure(instance);
      insert(state, { ...waiting, id: "show", title: "2 INGRESSOS Show" });
      for (const kind of ["offer-dismissed", "whatsapp-dismissed"]) {
        instance.enqueueOperationalAlert({ key: `${kind}:show`, severity: "warning", summary: "x" }, false, new Date());
        const event = instance.loadOperationsOutbox(new Date()).events.find(item => item.key === `${kind}:show`);
        expect(event.kind).toBe(kind);
        const text = instance.operationalAlertText(event, new Date()).join(" | ");
        expect(text).toMatch(/dispensad/);
        expect(text).toContain("2 INGRESSOS Show");
      }
    });
  });

  it("falha na descoberta não segura a entrega pronta", async () => {
    const posts = [];
    vi.stubGlobal("fetch", async (url) => {
      if (String(url).includes("api.telegram.org")) {
        posts.push(String(url));
        return Response.json({ ok: true, result: { message_id: 77, chat: { id: -100111 } } });
      }
      return new Response("blocked", { status: 403 });
    });
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("prova-descoberta");
    await runInDurableObject(stub, async (instance, state) => {
      configure(instance);
      instance.setMetadata("initialized_at", AT);
      insert(state, waiting);
      instance.fetchAllApi = async () => [];
      instance.fetchTicketListing = async () => [{ id: "nova", link: "https://clube.uol.com.br/campanhasdeingresso/pNew-i", previewTitle: "I", category: "campanhasdeingresso" }];
      instance.resolveListingCards = () => { throw new Error("cartao_invalido"); };
      const result = await instance.scan("alarm");
      expect(result.error).toMatch(/cartao_invalido/);
      expect(offer(state, "pronta").main_sent_at).not.toBe("");
    });
  });

  it("aviso que não entra na fila não aborta o lote", async () => {
    vi.stubGlobal("fetch", async () => new Response("blocked", { status: 403 }));
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("prova-aviso-cheio");
    await runInDurableObject(stub, async (instance, state) => {
      configure(instance);
      insert(state, { ...poison, detail_attempts: 9 });
      insert(state, healthy);
      breakOneOffer(instance);
      instance.enqueueOperationalAlert = () => { throw new Error("operations_outbox_capacity"); };
      await instance.processPending(new Map(), new Date());
      expect(offer(state, "veneno").status).toBe("discarded");
      expect(offer(state, "saudavel").status).not.toBe("pending_enrichment");
    });
  });
});

