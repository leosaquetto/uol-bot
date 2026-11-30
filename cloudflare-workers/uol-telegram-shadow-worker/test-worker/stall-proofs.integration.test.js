import { env } from "cloudflare:workers";
import { runInDurableObject } from "cloudflare:test";
import { afterEach, describe, expect, it, vi } from "vitest";

// Provas da revisão de 30/11/2026: cada teste descreve o comportamento ATUAL que trava o fluxo.
// Passar aqui significa que a falha existe. Ao corrigir, inverta as expectativas.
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

describe("travas do fluxo", () => {
  afterEach(() => { vi.unstubAllGlobals(); });

  it("uma única oferta com erro aborta o enriquecimento para sempre", async () => {
    vi.stubGlobal("fetch", async () => new Response("blocked", { status: 403 }));
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("prova-veneno");
    await runInDurableObject(stub, async (instance, state) => {
      configure(instance);
      insert(state, poison);
      insert(state, healthy);
      breakOneOffer(instance);
      for (let round = 0; round < 3; round += 1) {
        await expect(instance.processPending(new Map(), new Date())).rejects.toThrow(/falha_so_desta_oferta/);
      }
      // A tentativa nem é contada, então a oferta nunca sai da frente.
      expect(offer(state, "veneno")).toMatchObject({ status: "pending_enrichment", detail_attempts: 2 });
      expect(offer(state, "saudavel").status).toBe("pending_enrichment");
    });
  });

  it("a mesma oferta impede a varredura de entregar o que já estava pronto", async () => {
    const posts = [];
    vi.stubGlobal("fetch", async (url) => {
      if (String(url).includes("api.telegram.org")) posts.push(String(url));
      return new Response("blocked", { status: 403 });
    });
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("prova-varredura");
    await runInDurableObject(stub, async (instance, state) => {
      configure(instance);
      instance.setMetadata("initialized_at", AT);
      insert(state, poison);
      insert(state, waiting);
      breakOneOffer(instance);
      let round = 0;
      instance.fetchAllApi = async () => [];
      instance.fetchTicketListing = async () => [{
        id: `nova-${++round}`, link: `https://clube.uol.com.br/campanhasdeingresso/pNew${round}-ingresso`,
        previewTitle: "Ingresso", category: "campanhasdeingresso",
      }];
      for (let index = 0; index < 3; index += 1) {
        const result = await instance.scan("alarm");
        expect(JSON.stringify(result)).toMatch(/falha_so_desta_oferta/);
      }
      expect(posts).toEqual([]);
      expect(offer(state, "pronta").status).toBe("delivery_pending");
    });
  });

  it("um erro de leitura no começo da varredura deixa a trava presa", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("prova-trava");
    await runInDurableObject(stub, async (instance) => {
      configure(instance);
      instance.fetchAllApi = async () => [];
      instance.fetchTicketListing = async () => [];
      const original = instance.runtimeSnapshot.bind(instance);
      instance.runtimeSnapshot = () => { throw new Error("falha_transitoria_de_leitura"); };
      await expect(instance.scan("alarm")).rejects.toThrow("falha_transitoria_de_leitura");
      instance.runtimeSnapshot = original;
      for (let round = 0; round < 3; round += 1) {
        expect(await instance.scan("alarm")).toMatchObject({ outcome: "scan_in_progress" });
      }
    });
  });
});

describe("gatilho real: limite de 50 bytes do LIKE", () => {
  it("duas ofertas do mesmo parceiro de nome longo travam o enriquecimento", async () => {
    vi.stubGlobal("fetch", async () => new Response("blocked", { status: 403 }));
    const base = "https://clube.uol.com.br/restaurante-e-churrascaria-la-parrilla-argentina-jardins";
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("prova-like");
    await runInDurableObject(stub, async (instance, state) => {
      configure(instance);
      insert(state, { id: "primeira", status: "pending_enrichment", detail_attempts: 2, link: `${base}/pAaa-10-off` });
      await instance.processPending(new Map(), new Date());
      expect(offer(state, "primeira").status).not.toBe("pending_enrichment");
      insert(state, { id: "segunda", status: "pending_enrichment", detail_attempts: 2, link: `${base}/pBbb-10-off` });
      for (let round = 0; round < 3; round += 1) {
        await expect(instance.processPending(new Map(), new Date())).rejects.toThrow(/LIKE or GLOB pattern too complex/);
      }
      expect(offer(state, "segunda")).toMatchObject({ status: "pending_enrichment", detail_attempts: 2 });
    });
    vi.unstubAllGlobals();
  });
});
