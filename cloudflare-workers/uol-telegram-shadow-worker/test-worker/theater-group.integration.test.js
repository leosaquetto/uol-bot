import { env } from "cloudflare:workers";
import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it, vi } from "vitest";

const base = "https://clube.uol.com.br/campanhasdeingresso";

function configure(instance) {
  instance.env = {
    ...instance.env, DELIVERY_MODE: "live", TELEGRAM_TOKEN: "test-theater",
    TELEGRAM_CHAT_ID: "-100111", GRUPO_COMENTARIO_ID: "-100222",
    CANAL2_DELIVERY_ENABLED: "false", DISCORD_DELIVERY_ENABLED: "false",
    BEEPER_DELIVERY_ENABLED: "false",
  };
  instance.setMetadata("delivery_mode_override", "live");
  instance.setMetadata("delivery_mode_generation", 2);
  instance.storageUsageSnapshot = () => ({ maintenanceAllowed: true, primaryAllowed: true });
}

function insert(instance, state, id, link, title, at, image = "https://img.uol/a.jpg") {
  const row = {
    id, link, title, preview_title: title, category: "campanhasdeingresso",
    first_seen_at: at, last_seen_at: at, decision_at: at, status: "delivery_pending",
    would_send_main: 1, delivery_mode: "live", image_url: image,
    delivery_generation: instance.currentDeliveryGeneration(),
  };
  state.storage.sql.exec(
    `INSERT INTO offers(${Object.keys(row).join(",")}) VALUES (${Object.keys(row).map(() => "?").join(",")})`,
    ...Object.values(row),
  );
}

describe("agrupamento de ofertas de teatro", () => {
  it("retém, junta as datas em uma única mensagem e não envia as demais", async () => {
    const bodies = [];
    vi.stubGlobal("fetch", async (url, init = {}) => {
      bodies.push(String(init.body instanceof FormData ? [...init.body.values()].join("\n") : init.body || ""));
      return Response.json({ ok: true, result: { message_id: 700 + bodies.length } });
    });
    try {
      await runInDurableObject(env.UOL_TELEGRAM_SHADOW.getByName("theater-group"), async (instance, state) => {
        configure(instance);
        const t0 = new Date("2026-11-13T13:00:00.000Z");
        insert(instance, state, "d14", `${base}/pWS-2-ingressos-14-11-comedia-o-tigre-rj-teatro-vanucci-rj`, "2 INGRESSOS: 14/11 Comédia O Tigre - RJ", t0.toISOString());
        insert(instance, state, "d15", `${base}/pWT-2-ingressos-15-11-comedia-o-tigre-rj-teatro-vanucci-rj`, "2 INGRESSOS: 15/11 Comédia O Tigre - RJ", new Date(t0.getTime() + 5_000).toISOString());
        insert(instance, state, "show", `${base}/pWJ-2-ingressos-14-11-tokio-marine-hall-sp`, "2 INGRESSOS: 14/11 Tokio Marine Hall SP", new Date(t0.getTime() + 1_000).toISOString(), "https://img.uol/show.jpg");

        // Dentro da retenção: só o show (sem teatro no slug) sai, sem esperar.
        await instance.processDeliveryQueue(new Date(t0.getTime() + 30_000), { targetNames: ["main"], waitForMainImage: false });
        const held = state.storage.sql.exec("SELECT id, main_sent_at FROM offers ORDER BY id").toArray();
        expect(held.find(row => row.id === "show").main_sent_at).not.toBe("");
        expect(held.find(row => row.id === "d14").main_sent_at).toBe("");
        expect(held.find(row => row.id === "d15").main_sent_at).toBe("");

        // Após a retenção: uma única mensagem com as duas datas.
        const before = bodies.length;
        await instance.processDeliveryQueue(new Date(t0.getTime() + 100_000), { targetNames: ["main"], waitForMainImage: false });
        expect(bodies.length - before).toBe(1);
        expect(bodies[bodies.length - 1]).toMatch(/14\/11 ➜ https/);
        expect(bodies[bodies.length - 1]).toMatch(/15\/11 ➜ https/);
        const rows = state.storage.sql.exec("SELECT id, status, main_message_id, group_items_json FROM offers WHERE id IN ('d14','d15')").toArray();
        expect(rows.find(row => row.id === "d14").main_message_id).toBeGreaterThan(0);
        expect(rows.find(row => row.id === "d15")).toMatchObject({ status: "delivered", main_message_id: 0 });
        expect(rows.find(row => row.id === "d15").group_items_json).toContain("mergedInto");

        // Nada mais é enviado depois.
        await instance.processDeliveryQueue(new Date(t0.getTime() + 200_000), { targetNames: ["main"], waitForMainImage: false });
        expect(bodies.length - before).toBe(1);
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  // 25/11/2026: as datas do Teatro Claro saíram uma a uma porque cada data traz outro nome de imagem.
  it("agrupa datas do mesmo show sem atraso e risca só a data que esgota", async () => {
    const art = "0122ac3fa7163a24bf276d5a6f853cd0";
    const calls = [];
    vi.stubGlobal("fetch", async (url, init = {}) => {
      const body = init.body instanceof FormData ? Object.fromEntries(init.body.entries()) : JSON.parse(init.body || "{}");
      calls.push({ method: String(url).split("/").at(-1).split("?")[0], body });
      return Response.json({ ok: true, result: { message_id: 900, photo: [{ file_id: "f" }] } });
    });
    try {
      await runInDurableObject(env.UOL_TELEGRAM_SHADOW.getByName("group-sold-out"), async (instance, state) => {
        configure(instance);
        const at = new Date(Date.now() - 60_000).toISOString();
        for (const [id, day, prefix] of [["s26", 26, "6b0728ec39d07_"], ["s27", 27, "6b072fc484439_6b0728ec39d07_"], ["s28", 28, ""]]) {
          insert(instance, state, id, `${base}/qa${day}-2-ingressos-${day}-11-allianz-sp`, `2 INGRESSOS: ${day}/11 Allianz SP`, at,
            `https://cdn.uol/beneficios/${prefix}${art}.png`);
        }
        insert(instance, state, "sem-data", `${base}/qaz-20-off-ingressos`, "20% OFF em ingressos", at, `https://cdn.uol/beneficios/${art}.png`);
        await instance.processDeliveryQueue(new Date(), { targetNames: ["main"], waitForMainImage: false });
        const leader = () => state.storage.sql.exec("SELECT * FROM offers WHERE id = 's26'").one();
        expect(JSON.parse(leader().group_items_json).items.map(item => item.label)).toEqual(["26/11", "27/11", "28/11"]);
        expect(leader().main_message_id).toBe(900);
        expect(instance.groupLeaders().map(entry => entry.id)).toEqual(["s26"]);
        const text = call => String(call.body.caption || call.body.text || "");
        const edits = () => calls.filter(call => call.method.startsWith("editMessage"));
        const sell = id => state.storage.sql.exec("UPDATE offers SET status = 'sold_out', sold_out_at = ? WHERE id = ?", new Date().toISOString(), id);

        expect(await instance.publishGroupedAvailability()).toBe(0);
        sell("s27");
        expect(await instance.publishGroupedAvailability()).toBe(1);
        expect(text(edits().at(-1))).toMatch(/❌ <s>27\/11 ➜ [^<]+<\/s> Esgotado/);
        expect(text(edits().at(-1))).toMatch(/🔗 26\/11 ➜/);
        expect(text(edits().at(-1))).toContain("comentários");
        expect(text(edits().at(-1))).not.toContain("[ESGOTADO]");
        expect(await instance.publishGroupedAvailability()).toBe(0);

        // A própria líder esgota: o post continua aberto enquanto houver data.
        sell("s26");
        await instance.publishGroupedAvailability();
        expect(text(edits().at(-1))).toMatch(/🔗 28\/11 ➜/);
        expect(text(edits().at(-1))).not.toContain("[ESGOTADO]");
        sell("s28");
        await instance.publishGroupedAvailability();
        expect(text(edits().at(-1))).toContain("[ESGOTADO]");

        // Uma data volta: o post reabre.
        state.storage.sql.exec("UPDATE offers SET status = 'delivered', sold_out_at = '' WHERE id = 's27'");
        await instance.publishGroupedAvailability();
        expect(text(edits().at(-1))).not.toContain("[ESGOTADO]");
        expect(text(edits().at(-1))).toMatch(/🔗 27\/11 ➜/);
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("falha repetida na reedição desiste depois de cinco vezes, sem travar", async () => {
    vi.stubGlobal("fetch", async () => Response.json({ ok: false, description: "Bad Request: other" }, { status: 400 }));
    try {
      await runInDurableObject(env.UOL_TELEGRAM_SHADOW.getByName("group-edit-fail"), async (instance, state) => {
        configure(instance);
        const at = new Date().toISOString();
        insert(instance, state, "a", `${base}/qa1-a`, "2 INGRESSOS: 26/11 X", at);
        insert(instance, state, "b", `${base}/qa2-b`, "2 INGRESSOS: 27/11 X", at);
        state.storage.sql.exec("UPDATE offers SET main_message_id = 5, group_items_json = ? WHERE id = 'a'",
          JSON.stringify({ title: "X", items: [{ id: "a", link: "l1", label: "26/11" }, { id: "b", link: "l2", label: "27/11" }] }));
        instance.trackGroupLeader("a", at);
        state.storage.sql.exec("UPDATE offers SET status = 'sold_out', sold_out_at = ? WHERE id = 'b'", at);
        for (let round = 0; round < 5; round += 1) expect(await instance.publishGroupedAvailability()).toBe(1);
        expect(await instance.publishGroupedAvailability()).toBe(0);
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  // Regra do dono (30/11): o link de show sai o mais rápido possível, também nas casas exclusivas.
  it("show nunca espera: a data que está pronta sai na hora e leva a que ainda aguardava", async () => {
    const bodies = [];
    vi.stubGlobal("fetch", async (url, init = {}) => {
      bodies.push(String(init.body instanceof FormData ? [...init.body.values()].join("\n") : init.body || ""));
      return Response.json({ ok: true, result: { message_id: 800 + bodies.length } });
    });
    try {
      await runInDurableObject(env.UOL_TELEGRAM_SHADOW.getByName("show-never-waits"), async (instance, state) => {
        configure(instance);
        const now = new Date();
        const at = new Date(now.getTime() - 2_000).toISOString();
        insert(instance, state, "m1", `${base}/qb1-2-ingressos-12-12-morumbis-sp`, "2 INGRESSOS: 12/12 Morumbis SP", at);
        insert(instance, state, "m2", `${base}/qb2-2-ingressos-13-12-morumbis-sp`, "2 INGRESSOS: 13/12 Morumbis SP", now.toISOString());
        state.storage.sql.exec("UPDATE offers SET main_delivery_next_attempt_at = ? WHERE id = 'm1'", new Date(now.getTime() + 40_000).toISOString());
        await instance.processDeliveryQueue(now, { targetNames: ["main"], waitForMainImage: false });
        expect(bodies.length).toBe(1);
        expect(bodies[0]).toMatch(/12\/12 ➜ https/);
        expect(bodies[0]).toMatch(/13\/12 ➜ https/);
        expect(state.storage.sql.exec("SELECT main_message_id FROM offers WHERE id = 'm2'").one().main_message_id).toBeGreaterThan(0);
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("show sozinho sai na primeira passada", async () => {
    let posts = 0;
    vi.stubGlobal("fetch", async () => { posts += 1; return Response.json({ ok: true, result: { message_id: 5 } }); });
    try {
      await runInDurableObject(env.UOL_TELEGRAM_SHADOW.getByName("show-alone"), async (instance, state) => {
        configure(instance);
        const now = new Date();
        insert(instance, state, "n1", `${base}/qc1-2-ingressos-12-12-nubank-parque-sp`, "2 INGRESSOS: 12/12 Nubank Parque SP", now.toISOString());
        await instance.processDeliveryQueue(now, { targetNames: ["main"], waitForMainImage: false });
        expect(posts).toBe(1);
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

