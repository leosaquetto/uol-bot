import { env, exports } from "cloudflare:workers";
import { runDurableObjectAlarm, runInDurableObject } from "cloudflare:test";
import { describe, expect, it, vi } from "vitest";

const ADMIN_AUTHORIZATION = "Bearer vitest-admin-token-not-a-secret";

describe("UOL Worker no runtime Cloudflare", () => {
  it("busca conflitos por URL com índice e poucas leituras", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("url-conflict-index");
    await runInDurableObject(stub, (instance, state) => {
      for (let i = 0; i < 350; i++) state.storage.sql.exec(
        "INSERT INTO offers(id, link, preview_title, first_seen_at, last_seen_at, status) VALUES (?, ?, '', '', '', 'delivered')",
        `offer-${i}`, `https://clube.uol.com.br/beneficios/offer-${i}`,
      );
      const query = "SELECT id, link FROM offers WHERE link = ? AND id <> ? ORDER BY first_seen_at ASC LIMIT 16";
      const args = ["https://clube.uol.com.br/beneficios/offer-349", "other"];
      const indexed = state.storage.sql.exec(query, ...args);
      expect(indexed.toArray()).toHaveLength(1);
      expect(indexed.rowsRead).toBeLessThanOrEqual(3);
      const plan = state.storage.sql.exec("EXPLAIN QUERY PLAN " + query, ...args).toArray();
      expect(JSON.stringify(plan)).toContain("offers_link_first_seen_v26");
      state.storage.sql.exec("DROP INDEX offers_link_first_seen_v26");
      const unindexed = state.storage.sql.exec(query, ...args);
      unindexed.toArray();
      expect(unindexed.rowsRead).toBeGreaterThanOrEqual(350);
      instance.migrate();
    });
  });

  it("falhas repetidas da API não antecipam manutenção global", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("api-error-no-maintenance-storm");
    await runInDurableObject(stub, async (instance) => {
      const calls = [];
      instance.scan = async () => ({ ok: true, apiError: "uol_api_http_404" });
      instance.scheduleCriticalBeeperDelivery = () => {};
      instance.runMaintenanceTick = async (source) => {
        calls.push(source);
        return { ok: true, outcome: "maintenance_coalesced" };
      };
      await instance.alarm();
      await instance.alarm();
      expect(calls).toEqual(["alarm", "alarm"]);
    });
  });

  it("coalesce manutenção concorrente mantendo fila persistente e prazo", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("maintenance-cadence-coalesced");
    await runInDurableObject(stub, async (instance) => {
      instance.setMetadata("maintenance_periodic_started_at", new Date().toISOString());
      const result = await instance.runMaintenanceTick("alarm");
      expect(result.outcome).toBe("maintenance_coalesced");
      expect(Date.parse(result.retryAt)).toBeGreaterThan(Date.now());
      instance.maintenanceInFlight = true;
      expect((await instance.runMaintenanceTick("alarm")).outcome).toBe("maintenance_in_progress");
      instance.maintenanceInFlight = false;
    });
  });

  it("recupera HTML sem bloquear ingressos e não repete snapshot igual", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("api-404-fallback-fast");
    await runInDurableObject(stub, async (instance) => {
      instance.setMetadata("initialized_at", new Date().toISOString());
      const card = { id: "fallback-new", link: "https://clube.uol.com.br/beneficios/fallback-new", previewTitle: "Oferta nova" };
      let release;
      instance.fetchMainListingShared = () => new Promise(resolve => { release = () => resolve({ cards: [card], completedAt: new Date().toISOString(), elapsedMs: 1 }); });
      let resolutions = 0;
      instance.resolveListingCards = cards => { resolutions++; return { cards, inserted: 1, insertedIds: [card.id] }; };
      instance.processPending = async () => ({ enriched: 0 });
      instance.processDeliveryQueue = async () => ({ selectedRows: [] });
      instance.scheduleDiscordDelivery = () => {};
      instance.scheduleCriticalBeeperDelivery = () => {};
      const task = instance.scheduleMainSourceRecovery();
      expect(instance.scheduleMainSourceRecovery()).toBe(task);
      expect(resolutions).toBe(0);
      release(); await task;
      const second = instance.scheduleMainSourceRecovery();
      release(); await second;
      expect(resolutions).toBe(1);
    });
  });

  it("mede cursores sem duplicar contagem e sem expor bindings", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("query-cycle-metrics");
    await runInDurableObject(stub, async (instance) => {
      await instance.withStorageCycle("maintenance", async () => {
        const cursor = instance.sqlExec("SELECT value FROM metadata WHERE key = ?", "private-binding");
        cursor.toArray();
        const read = cursor.rowsRead;
        expect(cursor.rowsRead).toBe(read);
      });
      const diagnostics = instance.cycleDiagnostics.maintenance;
      expect(diagnostics.queries).toHaveLength(1);
      expect(diagnostics.queries[0].calls).toBe(1);
      expect(diagnostics.queries[0].rowsRead).toBe(diagnostics.rowsRead);
      expect(JSON.stringify(diagnostics)).not.toContain("private-binding");
    });
  });

  it("inicializa o schema SQLite completo em uma instância nova", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("schema-current");

    await runInDurableObject(stub, (_instance, state) => {
      const version = Number(
        state.storage.sql
          .exec("SELECT COALESCE(MAX(id), 0) AS version FROM _sql_schema_migrations")
          .one().version,
      );
      const tables = state.storage.sql
        .exec("SELECT name FROM sqlite_schema WHERE type = 'table'")
        .toArray()
        .map((row) => row.name);
      const offersSchema = String(
        state.storage.sql
          .exec("SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = 'offers'")
          .one().sql,
      );

      expect(version).toBeGreaterThanOrEqual(21);
      expect(tables).toEqual(expect.arrayContaining([
        "metadata",
        "offers",
        "runs",
        "incidents",
        "pending_discussion_forwards",
        "discord_availability_sync",
        "ticket_probe_state",
        "delivery_events",
      ]));
      for (const column of [
        "delivery_generation",
        "delivery_dead_letter_at",
        "delivery_unknown_at",
        "main_delivery_unknown_at",
        "canal2_delivery_unknown_at",
        "discord_delivery_unknown_at",
        "delivery_quarantine_reason",
        "restocked_at",
        "main_sold_out_next_attempt_at",
        "canal2_restock_next_attempt_at",
        "main_image_upgrade_attempts",
        "main_image_upgrade_next_attempt_at",
        "main_image_upgrade_error",
        "discord_image_proxy_url",
        "discord_image_cache_message_id",
        "discord_image_cache_attempts",
        "discord_image_cache_next_attempt_at",
        "discord_image_cache_error",
      ]) {
        expect(offersSchema).toContain(column);
      }
    });
  });

  it("reprocessa somente ingressos permitidos e recupera tentativa Beeper uma vez", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("beeper-approved-recovery");
    const delivered = [];
    vi.stubGlobal("fetch", async (input, init = {}) => {
      const url = String(input);
      if (url === "https://beeper.test/v1/readyz/uol") {
        expect(init.method).toBe("GET");
        expect(init.headers.Authorization).toBe("Bearer vitest-beeper-token");
        return Response.json({
          ok: true,
          deliveryConfirmation: "confirmed_by_whatsapp_bridge",
        });
      }
      if (url === "https://beeper.test/v1/send-offer") {
        const payload = JSON.parse(init.body);
        delivered.push(payload.link.split("/").at(-1));
        return Response.json({
          pendingMessageID: `pending-${delivered.length}`,
          deliveryState: "confirmed_by_whatsapp_bridge",
        }, {
          status: 202,
        });
      }
      throw new Error(`unexpected_fetch:${url}`);
    });

    try {
      await runInDurableObject(stub, async (instance, state) => {
        instance.env = {
          ...instance.env,
          BEEPER_DELIVERY_ENABLED: "true",
          BEEPER_DESTINATION_KEY: "whatsapp-group",
          BEEPER_DELIVERY_OFFER_IDS: "ticket-a,ticket-b,ticket-new,ticket-missing",
          BEEPER_GATEWAY_URL: "https://beeper.test/v1/send-offer",
          BEEPER_GATEWAY_TOKEN: "vitest-beeper-token",
          DELIVERY_MAX_ATTEMPTS: "10",
          DELIVERY_IN_FLIGHT_STALE_SECONDS: "30",
        };
        const seenAt = "2026-08-17T18:14:48.754Z";
        const insertOffer = `INSERT INTO offers(
          id, link, preview_title, title, category, image_url,
          first_seen_at, last_seen_at, status, discord_sent_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'delivered', ?)`;
        for (const id of ["ticket-a", "ticket-b", "ticket-new", "ticket-outside"]) {
          state.storage.sql.exec(
            insertOffer,
            id,
            `https://clube.uol.com.br/campanhasdeingresso/${id}`,
            id,
            id,
            "campanhasdeingresso",
            "https://ddrxgn8ucibei.cloudfront.net/beneficios/test.jpg",
            seenAt,
            seenAt,
            seenAt,
          );
        }
        state.storage.sql.exec(
          "UPDATE offers SET discord_sent_at = '' WHERE id = 'ticket-new'",
        );
        state.storage.sql.exec(
          insertOffer,
          "ordinary",
          "https://clube.uol.com.br/beneficio/ordinary",
          "Oferta comum",
          "Oferta comum",
          "gastronomia",
          "",
          seenAt,
          seenAt,
          seenAt,
        );
        state.storage.sql.exec(
          `INSERT INTO beeper_delivery_queue(
             offer_id, attempts, next_attempt_at, in_flight_at
           ) VALUES (?, ?, '', ?)`,
          "ticket-a",
          10,
          "",
        );
        state.storage.sql.exec(
          `INSERT INTO beeper_delivery_queue(
             offer_id, attempts, next_attempt_at, in_flight_at
           ) VALUES (?, ?, '', ?)`,
          "ticket-b",
          2,
          "2026-08-17T18:00:00.000Z",
        );
        state.storage.sql.exec(
          "INSERT INTO beeper_delivery_queue(offer_id) VALUES (?)",
          "ticket-outside",
        );
        const ordinary = state.storage.sql.exec(
          "SELECT * FROM offers WHERE id = 'ordinary'",
        ).one();
        expect(instance.enqueueBeeperOffer(ordinary)).toBe(false);

        const result = await instance.processBeeperDeliveryQueue(
          new Date("2026-08-17T19:00:00.000Z"),
        );
        expect(result).toMatchObject({ sent: 3, failed: 0, blocked: false });
        expect(delivered.sort()).toEqual(["ticket-a", "ticket-b", "ticket-new"]);
        expect(state.storage.sql.exec(
          "SELECT sent_at FROM beeper_delivery_queue WHERE offer_id = 'ticket-outside'",
        ).one().sent_at).toBe("");
        expect(state.storage.sql.exec(
          `SELECT target, state FROM delivery_events
            WHERE target = 'beeper'
            ORDER BY offer_id, state`,
        ).toArray()).toEqual([
          { target: "beeper", state: "accepted" },
          { target: "beeper", state: "attempt_started" },
          { target: "beeper", state: "accepted" },
          { target: "beeper", state: "attempt_started" },
          { target: "beeper", state: "accepted" },
          { target: "beeper", state: "attempt_started" },
        ]);

        const replay = await instance.processBeeperDeliveryQueue(
          new Date("2026-08-17T19:01:00.000Z"),
        );
        expect(replay.sent).toBe(0);
        expect(delivered).toHaveLength(3);
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("retenta resposta ambígua do WhatsApp com a mesma chave idempotente", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("beeper-ambiguous-idempotent-retry");
    const idempotencyKeys = [];
    let sendCalls = 0;
    vi.stubGlobal("fetch", async (input, init = {}) => {
      const url = String(input);
      if (url === "https://beeper.test/v1/readyz/uol") {
        return Response.json({
          ok: true,
          deliveryConfirmation: "confirmed_by_whatsapp_bridge",
        });
      }
      if (url === "https://beeper.test/v1/send-offer") {
        sendCalls += 1;
        idempotencyKeys.push(init.headers["Idempotency-Key"]);
        if (sendCalls === 1) {
          return new Response("{", {
            status: 202,
            headers: { "content-type": "application/json" },
          });
        }
        return Response.json({
          pendingMessageID: "pending-replayed",
          deliveryState: "confirmed_by_whatsapp_bridge",
          replayed: true,
        }, { status: 202 });
      }
      throw new Error(`unexpected_fetch:${url}`);
    });

    try {
      await runInDurableObject(stub, async (instance, state) => {
        instance.env = {
          ...instance.env,
          BEEPER_DELIVERY_ENABLED: "true",
          BEEPER_DESTINATION_KEY: "whatsapp-group",
          BEEPER_DELIVERY_OFFER_IDS: "",
          BEEPER_GATEWAY_URL: "https://beeper.test/v1/send-offer",
          BEEPER_GATEWAY_TOKEN: "vitest-beeper-token",
          DELIVERY_MAX_ATTEMPTS: "10",
        };
        const seenAt = "2026-08-28T12:00:00.000Z";
        state.storage.sql.exec(
          `INSERT INTO offers(
             id, link, preview_title, title, category,
             first_seen_at, last_seen_at, status, discord_sent_at
           ) VALUES (?, ?, ?, ?, 'campanhasdeingresso', ?, ?, 'delivered', ?)`,
          "ticket-ambiguous",
          "https://clube.uol.com.br/campanhasdeingresso/ticket-ambiguous",
          "2 INGRESSOS: oferta ambígua",
          "2 INGRESSOS: oferta ambígua",
          seenAt,
          seenAt,
          seenAt,
        );
        state.storage.sql.exec(
          `INSERT INTO beeper_delivery_queue(
             offer_id, attempts, next_attempt_at, last_error
           ) VALUES (?, 10, '', 'ambiguous:beeper_send_response_ambiguous')`,
          "ticket-ambiguous",
        );

        const first = await instance.processCriticalBeeperDeliveryQueue(
          new Date("2026-09-03T14:00:00.000Z"),
        );
        expect(first).toMatchObject({ sent: 0, failed: 1, blocked: false });
        expect(state.storage.sql.exec(
          `SELECT attempts, next_attempt_at, sent_at, last_error
             FROM beeper_delivery_queue WHERE offer_id = ?`,
          "ticket-ambiguous",
        ).one()).toMatchObject({
          attempts: 1,
          next_attempt_at: expect.stringMatching(/^2026-09-03T14:00:/),
          sent_at: "",
          last_error: "ambiguous:beeper_send_response_ambiguous",
        });

        const second = await instance.processCriticalBeeperDeliveryQueue(
          new Date("2026-09-03T14:01:00.000Z"),
        );
        expect(second).toMatchObject({ sent: 1, failed: 0, blocked: false });
        expect(idempotencyKeys).toHaveLength(2);
        expect(new Set(idempotencyKeys).size).toBe(1);
        expect(state.storage.sql.exec(
          `SELECT attempts, sent_at, last_error
             FROM beeper_delivery_queue WHERE offer_id = ?`,
          "ticket-ambiguous",
        ).one()).toMatchObject({
          attempts: 2,
          sent_at: expect.stringMatching(/^\d{4}-\d{2}-\d{2}T/),
          last_error: "",
        });
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("não retenta entrega WhatsApp declarada unknown pelo gateway", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("beeper-gateway-unknown-terminal");
    let sendCalls = 0;
    vi.stubGlobal("fetch", async (input) => {
      const url = String(input);
      if (url === "https://beeper.test/v1/send-offer") sendCalls += 1;
      throw new Error(`unexpected_fetch:${url}`);
    });

    try {
      await runInDurableObject(stub, async (instance, state) => {
        instance.env = {
          ...instance.env,
          BEEPER_DELIVERY_ENABLED: "true",
          BEEPER_DESTINATION_KEY: "whatsapp-group",
          BEEPER_DELIVERY_OFFER_IDS: "",
          BEEPER_GATEWAY_URL: "https://beeper.test/v1/send-offer",
          BEEPER_GATEWAY_TOKEN: "vitest-beeper-token",
          DELIVERY_MAX_ATTEMPTS: "10",
        };
        const seenAt = "2026-08-28T12:00:00.000Z";
        state.storage.sql.exec(
          `INSERT INTO offers(
             id, link, preview_title, title, category,
             first_seen_at, last_seen_at, status, discord_sent_at
           ) VALUES (?, ?, ?, ?, 'campanhasdeingresso', ?, ?, 'delivered', ?)`,
          "ticket-gateway-unknown",
          "https://clube.uol.com.br/campanhasdeingresso/ticket-gateway-unknown",
          "2 INGRESSOS: entrega unknown",
          "2 INGRESSOS: entrega unknown",
          seenAt,
          seenAt,
          seenAt,
        );
        state.storage.sql.exec(
          `INSERT INTO beeper_delivery_queue(
             offer_id, attempts, next_attempt_at, last_error
           ) VALUES (?, 10, '', 'ambiguous:delivery_unknown')`,
          "ticket-gateway-unknown",
        );

        const result = await instance.processCriticalBeeperDeliveryQueue(
          new Date("2026-09-03T14:00:00.000Z"),
        );
        expect(result).toMatchObject({ sent: 0, failed: 0, blocked: false });
        expect(sendCalls).toBe(0);
        expect(state.storage.sql.exec(
          `SELECT attempts, next_attempt_at, sent_at, last_error
             FROM beeper_delivery_queue WHERE offer_id = ?`,
          "ticket-gateway-unknown",
        ).one()).toEqual({
          attempts: 10,
          next_attempt_at: "",
          sent_at: "",
          last_error: "ambiguous:delivery_unknown",
        });
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("entrega Beeper sob reserva, publica pending vivo e não sonda fila vazia", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("beeper-critical-under-reserve");
    const gatewayCalls = [];
    vi.stubGlobal("fetch", async (input) => {
      const url = String(input);
      gatewayCalls.push(url);
      if (url === "https://beeper.test/v1/readyz/uol") {
        return Response.json({
          ok: true,
          deliveryConfirmation: "confirmed_by_whatsapp_bridge",
        });
      }
      if (url === "https://beeper.test/v1/send-offer") {
        return Response.json({
          pendingMessageID: "pending-critical-1",
          deliveryState: "confirmed_by_whatsapp_bridge",
        }, { status: 202 });
      }
      throw new Error(`unexpected_fetch:${url}`);
    });

    try {
      await runInDurableObject(stub, async (instance, state) => {
        instance.env = {
          ...instance.env,
          BEEPER_DELIVERY_ENABLED: "true",
          BEEPER_DESTINATION_KEY: "whatsapp-group",
          BEEPER_GATEWAY_URL: "https://beeper.test/v1/send-offer",
          BEEPER_GATEWAY_TOKEN: "vitest-beeper-token",
          DELIVERY_MAX_ATTEMPTS: "10",
        };
        const seenAt = "2026-08-17T20:58:00.000Z";
        state.storage.sql.exec(
          `INSERT INTO offers(
             id, link, preview_title, title, category, image_url,
             first_seen_at, last_seen_at, status, discord_sent_at
           ) VALUES (?, ?, ?, ?, 'campanhasdeingresso', ?, ?, ?, 'delivered', ?)`,
          "ticket-critical",
          "https://clube.uol.com.br/campanhasdeingresso/ticket-critical",
          "2 INGRESSOS: oferta crítica",
          "2 INGRESSOS: oferta crítica",
          "https://ddrxgn8ucibei.cloudfront.net/beneficios/test.jpg",
          seenAt,
          seenAt,
          seenAt,
        );
        const row = state.storage.sql.exec(
          "SELECT * FROM offers WHERE id = 'ticket-critical'",
        ).one();
        expect(instance.enqueueBeeperOffer(row)).toBe(true);
        expect(instance.runtimeSnapshot("beeper")).toMatchObject({ pending: 1 });

        instance.updateBeeperRuntimeSnapshot({ pending: 0 });
        instance.readinessCache = null;
        await expect(instance.getReadiness()).resolves.toMatchObject({
          beeper: { pending: 1 },
        });

        instance.storageUsageSnapshot = () => ({
          rowsRead: 4_900_000,
          limit: 5_000_000,
          criticalReserve: 1_000_000,
          resetAt: "2026-08-18T00:00:00.000Z",
          maintenanceAllowed: false,
          primaryAllowed: true,
        });
        instance.completeStorageUsageCycle = () => 0;
        await expect(instance.runMaintenanceTick("test")).resolves.toMatchObject({
          outcome: "storage_read_budget_guard",
        });

        await expect(instance.processCriticalBeeperDeliveryQueue(
          new Date("2026-08-17T21:00:00.000Z"),
        )).resolves.toMatchObject({ sent: 1, failed: 0, blocked: false });
        expect(gatewayCalls).toEqual([
          "https://beeper.test/v1/readyz/uol",
          "https://beeper.test/v1/send-offer",
        ]);

        gatewayCalls.length = 0;
        instance.updateBeeperRuntimeSnapshot({ gatewayOk: false });
        await expect(instance.processCriticalBeeperDeliveryQueue(
          new Date("2026-08-17T21:01:00.000Z"),
        )).resolves.toMatchObject({ sent: 0, skipped: true });
        expect(gatewayCalls).toEqual([]);
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("limita saúde operacional e reparos ao intervalo de cinco minutos", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("ops-health-cadence");
    await runInDurableObject(stub, (instance) => {
      instance.setMetadata("ops_health_checked_at", "2026-08-17T20:00:00.000Z");
      expect(instance.operationalHealthDue(
        new Date("2026-08-17T20:04:59.999Z"),
      )).toBe(false);
      expect(instance.operationalHealthDue(
        new Date("2026-08-17T20:05:00.000Z"),
      )).toBe(true);
    });
  });

  it("consulta o ciclo Discord sem exceder o limite de colunas SQLite", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("discord-availability-empty");
    await runInDurableObject(stub, async (instance) => {
      expect(await instance.processDiscordAvailabilitySync(
        new Date("2026-08-03T20:00:00.000Z"),
      )).toEqual({
        soldOutEdited: 0,
        restockEdited: 0,
        messageMissing: 0,
        failed: 0,
      });
    });
  });

  it("limita custo acionável e não deixa retry Discord antigo faminto", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("free-tier-actionable-maintenance");
    const discordEdits = [];
    vi.stubGlobal("fetch", async (input) => {
      const url = String(input);
      if (url.startsWith("https://api.telegram.org/")) {
        return Response.json({ ok: true, result: { message_id: 7_001 } });
      }
      if (url.startsWith("https://discord.test/webhook/messages/")) {
        const messageId = decodeURIComponent(new URL(url).pathname.split("/").at(-1));
        discordEdits.push(messageId);
        return Response.json({ id: messageId });
      }
      throw new Error(`unexpected_fetch:${url}`);
    });

    try {
      await runInDurableObject(stub, async (instance, state) => {
        instance.env = {
          ...instance.env,
          DELIVERY_MODE: "live",
          TELEGRAM_TOKEN: "vitest-telegram-token-not-a-secret",
          GRUPO_COMENTARIO_ID: "-100222",
          DISCORD_DELIVERY_ENABLED: "true",
          DISCORD_WEBHOOK_URL: "https://discord.test/webhook",
        };
        instance.setMetadata("delivery_mode_override", "live");
        const insertTerminal = `INSERT INTO offers(
          id, link, preview_title, first_seen_at, last_seen_at, status
        ) VALUES (?, ?, ?, ?, ?, 'delivered')`;
        for (let index = 0; index < 300; index += 1) {
          const id = `action-terminal-${String(index).padStart(3, "0")}`;
          const seenAt = `2026-08-01T12:${String(index % 60).padStart(2, "0")}:00.000Z`;
          state.storage.sql.exec(
            insertTerminal,
            id,
            `https://clube.uol.com.br/beneficios/${id}`,
            `Oferta terminal ${index}`,
            seenAt,
            seenAt,
          );
          state.storage.sql.exec(
            "INSERT INTO ticket_probe_state(offer_id, next_at) VALUES (?, '')",
            id,
          );
          state.storage.sql.exec(
            `INSERT INTO discord_availability_sync(
               offer_id, sold_out_synced_at, restock_synced_at
             ) VALUES (?, ?, ?)`,
            id,
            seenAt,
            seenAt,
          );
        }

        state.storage.sql.exec(
          `INSERT INTO offers(
             id, link, preview_title, title, description,
             first_seen_at, last_seen_at, status, discussion_message_id,
             delivery_generation
           ) VALUES (?, ?, ?, ?, ?, ?, ?, 'delivered', 9001, 1)`,
          "due-comment",
          "https://clube.uol.com.br/beneficios/due-comment",
          "Comentário devido",
          "Comentário devido",
          "Descrição completa para a discussão.",
          "2026-08-10T10:00:00.000Z",
          "2026-08-10T10:00:00.000Z",
        );
        state.storage.sql.exec(
          `INSERT INTO offers(
             id, link, preview_title, title, category,
             first_seen_at, last_seen_at, status, missing_since,
             absence_count, main_sent_at
           ) VALUES (?, ?, ?, ?, 'campanhasdeingresso', ?, ?, 'delivered', ?, 2, ?)`,
          "due-ticket",
          "https://clube.uol.com.br/campanhasdeingresso/due-ticket",
          "Ingresso devido",
          "Ingresso devido",
          "2026-08-10T10:00:00.000Z",
          "2026-08-10T10:00:00.000Z",
          "2026-08-10T09:44:00.000Z",
          "2026-08-10T10:00:01.000Z",
        );
        state.storage.sql.exec(
          `INSERT INTO ticket_probe_state(offer_id, next_at, last_result)
           VALUES (
             'due-ticket', '2026-08-10T10:01:00.000Z', 'listing_absence_pending'
           )`,
        );

        const discordCandidates = [
          {
            id: "discord-retry-old",
            soldOutAt: "2026-08-01T10:00:00.000Z",
            nextAt: "2026-08-10T11:59:00.000Z",
          },
          ...Array.from({ length: 5 }, (_, index) => ({
            id: `discord-new-${index}`,
            soldOutAt: `2026-08-10T12:0${index}:00.000Z`,
            nextAt: "",
          })),
        ];
        for (const candidate of discordCandidates) {
          state.storage.sql.exec(
            `INSERT INTO offers(
               id, link, preview_title, title, category,
               first_seen_at, last_seen_at, status, sold_out_at,
               discord_message_id, delivery_generation
             ) VALUES (?, ?, ?, ?, 'campanhasdeingresso', ?, ?, 'sold_out', ?, ?, 1)`,
            candidate.id,
            `https://clube.uol.com.br/campanhasdeingresso/${candidate.id}`,
            candidate.id,
            candidate.id,
            candidate.soldOutAt,
            candidate.soldOutAt,
            candidate.soldOutAt,
            candidate.id,
          );
          state.storage.sql.exec(
            `INSERT INTO discord_availability_sync(
               offer_id, sold_out_attempts, sold_out_next_attempt_at,
               restock_synced_at
             ) VALUES (?, 1, ?, ?)`,
            candidate.id,
            candidate.nextAt,
            candidate.soldOutAt,
          );
        }

        instance.currentDeliveryMode();
        instance.currentDeliveryGeneration();
        let before = Number(instance.storageUsage.rowsRead || 0);
        await expect(instance.processDiscussionComments(2)).resolves.toMatchObject({
          sent: 1,
          failed: 0,
        });
        const commentReads = Number(instance.storageUsage.rowsRead || 0) - before;

        before = Number(instance.storageUsage.rowsRead || 0);
        await expect(instance.processTicketAvailabilityProbes(
          new Date("2026-08-10T12:00:00.000Z"),
          {
            fetchImpl: async () => new Response("Detalhes da oferta", { status: 200 }),
          },
        )).resolves.toMatchObject({ probed: 1, failed: 0 });
        const ticketReads = Number(instance.storageUsage.rowsRead || 0) - before;

        before = Number(instance.storageUsage.rowsRead || 0);
        await expect(instance.processDiscordAvailabilitySync(
          new Date("2026-08-10T12:00:00.000Z"),
          4,
        )).resolves.toMatchObject({ soldOutEdited: 4, failed: 0 });
        const discordReads = Number(instance.storageUsage.rowsRead || 0) - before;

        expect(discordEdits).toContain("discord-retry-old");
        expect(commentReads).toBeLessThanOrEqual(128);
        expect(ticketReads).toBeLessThanOrEqual(128);
        expect(discordReads).toBeLessThanOrEqual(128);
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("agenda Discord depois do principal sem bloquear o fim do scan crítico", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("api-fast-path");
    const deliveryCalls = [];

    await runInDurableObject(stub, async (instance) => {
      instance.setMetadata("initialized_at", "2026-08-03T12:00:00.000Z");
      instance.fetchAllApi = async () => [{
        id: "oferta-relampago-1",
        link: "https://clube.uol.com.br/beneficios/oferta-relampago-1",
        previewTitle: "Oferta relâmpago",
        apiDetail: { title: "Oferta relâmpago" },
      }];
      instance.fetchTicketListing = async () => [];
      instance.recordSourceCards = () => {};
      instance.resolveListingCards = () => ({
        cards: [],
        inserted: 1,
        insertedIds: ["oferta-relampago-1"],
      });
      instance.processPending = async () => ({
        enriched: 1,
        wouldSendMain: 1,
        wouldSendCanal2: 1,
      });
      instance.processDeliveryQueue = async (_now, options) => {
        deliveryCalls.push(options);
        return {
          mainSent: 1,
          canal2Sent: 1,
          discordSent: 0,
          failed: 0,
          selectedRows: [{ id: "oferta-relampago-1" }],
        };
      };
      instance.scheduleDiscordDelivery = (options) => {
        deliveryCalls.push({ ...options, targetNames: ["discord"] });
        return new Promise(() => {});
      };
      instance.runMaintenanceTick = async () => {
        throw new Error("maintenance_must_not_run_in_api_scan");
      };

      const result = await instance.scan("test");
      expect(result).toMatchObject({
        ok: true,
        outcome: "telegram_delivered",
        apiOffersSeen: 1,
        newOffers: 1,
        mainSent: 1,
      });
    });

    expect(deliveryCalls).toHaveLength(2);
    expect(deliveryCalls[0]).toMatchObject({
      priorityIds: ["oferta-relampago-1"],
      waitForMainImage: true,
      targetNames: ["main", "canal2"],
    });
    expect(deliveryCalls[1]).toMatchObject({
      priorityIds: ["oferta-relampago-1"],
      rows: [{ id: "oferta-relampago-1" }],
      targetNames: ["discord"],
    });
  });

  it("edita a mensagem Telegram com o proxy Discord após o envio secundário", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("discord-image-upgrade-handoff");
    const telegramMethods = [];
    vi.stubGlobal("fetch", async (input, init = {}) => {
      const url = String(input);
      if (url === "https://discord.test/webhook?wait=true") {
        return Response.json({
          id: "discord-image-1",
          embeds: [{ image: { proxy_url: "https://cdn.discord.test/ticket.jpg" } }],
        });
      }
      if (url.startsWith("https://api.telegram.org/")) {
        const method = new URL(url).pathname.split("/").at(-1);
        telegramMethods.push(method);
        if (method === "editMessageMedia") {
          return Response.json({
            ok: true,
            result: {
              message_id: 901,
              photo: [{ file_id: "telegram-photo-1", file_unique_id: "telegram-photo-unique-1" }],
            },
          });
        }
      }
      throw new Error(`unexpected_fetch:${url}`);
    });

    try {
      await runInDurableObject(stub, async (instance, state) => {
        instance.env = {
          ...instance.env,
          DELIVERY_MODE: "live",
          TELEGRAM_TOKEN: "vitest-telegram-token-not-a-secret",
          TELEGRAM_CHAT_ID: "-100111",
          CANAL2_DELIVERY_ENABLED: "false",
          DISCORD_DELIVERY_ENABLED: "true",
          DISCORD_WEBHOOK_URL: "https://discord.test/webhook",
          BEEPER_DELIVERY_ENABLED: "false",
        };
        instance.setMetadata("delivery_mode_override", "live");
        const seenAt = "2026-09-04T15:00:00.000Z";
        state.storage.sql.exec(
          `INSERT INTO offers(
             id, link, preview_title, title, category, image_url,
             first_seen_at, last_seen_at, status, decision_at,
             would_send_main, would_send_canal2, delivery_mode, delivery_generation,
             main_sent_at, main_message_id, main_message_kind, telegram_image_strategy,
             main_image_upgrade_next_attempt_at
           ) VALUES (?, ?, ?, ?, 'campanhasdeingresso', ?, ?, ?, 'partial_delivery', ?,
                     1, 0, 'live', 1, ?, 901, 'text', 'text_timeout', ?)` ,
          "ticket-discord-image-upgrade",
          "https://clube.uol.com.br/campanhasdeingresso/ticket-discord-image-upgrade",
          "2 INGRESSOS: oferta com imagem",
          "2 INGRESSOS: oferta com imagem",
          "https://ddrxgn8ucibei.cloudfront.net/beneficios/ticket.jpg",
          seenAt,
          seenAt,
          seenAt,
          seenAt,
          "2099-01-01T00:00:00.000Z",
        );
        const row = state.storage.sql.exec(
          "SELECT * FROM offers WHERE id = 'ticket-discord-image-upgrade'",
        ).one();

        const result = await instance.scheduleDiscordDelivery({
          rows: [row],
          source: "test-image-upgrade",
        });

        expect(result).toMatchObject({
          discordSent: 1,
          failed: 0,
          mainImagesUpgraded: 1,
          imageUpgradeFailed: 0,
        });
        expect(telegramMethods).toEqual(["editMessageMedia"]);
        expect(state.storage.sql.exec(
          `SELECT main_message_kind, telegram_image_strategy,
                  main_image_upgrade_attempts, main_image_upgrade_next_attempt_at,
                  discord_image_proxy_url
           FROM offers WHERE id = 'ticket-discord-image-upgrade'`,
        ).one()).toMatchObject({
          main_message_kind: "photo",
          telegram_image_strategy: "discord_proxy_edit",
          main_image_upgrade_attempts: 1,
          main_image_upgrade_next_attempt_at: "",
          discord_image_proxy_url: "https://cdn.discord.test/ticket.jpg",
        });
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("persiste ingressos do HTML crítico mesmo quando a API os omite", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("ticket-critical-fallback");
    const missingIds = [
      "pcb-2-ingressos-16-08-teatro-vanucci-rj",
      "pca-2-ingressos-15-08-teatro-vanucci-rj",
      "pc9-2-ingressos-14-08-teatro-vanucci-rj",
      "pc1-2-ingressos-13-08-cultura-artistica-sp",
    ];
    const ticketHtml = `<!doctype html><html><body>
      <div class="beneficio" data-categoria="campanhasdeingresso">
        <a href="/campanhasdeingresso/pCB-2-ingressos-16-08-teatro-vanucci-rj">
          <p class="titulo">2 INGRESSOS: 16/08 Teatro Vanucci RJ</p>
        </a>
      </div>
      <div class="beneficio" data-categoria="campanhasdeingresso">
        <a href="/campanhasdeingresso/pCA-2-ingressos-15-08-teatro-vanucci-rj">
          <p class="titulo">2 INGRESSOS: 15/08 Teatro Vanucci RJ</p>
        </a>
      </div>
      <div class="beneficio" data-categoria="campanhasdeingresso">
        <a href="/campanhasdeingresso/pC9-2-ingressos-14-08-teatro-vanucci-rj">
          <p class="titulo">2 INGRESSOS: 14/08 Teatro Vanucci RJ</p>
        </a>
      </div>
      <div class="beneficio" data-categoria="campanhasdeingresso">
        <a href="/campanhasdeingresso/pC1-2-ingressos-13-08-cultura-artistica-sp">
          <p class="titulo">2 INGRESSOS: 13/08 Cultura Artística SP</p>
        </a>
      </div>
    </body></html>`;
    const deliveryCalls = [];
    let mainDeliveryCount = 0;

    await runInDurableObject(stub, async (instance, state) => {
      instance.setMetadata("initialized_at", "2026-08-10T12:00:00.000Z");
      instance.fetchAllApi = async () => [];
      instance.fetchMainListingShared = async () => ({ cards: [], completedAt: new Date().toISOString(), elapsedMs: 0 });
      const fetchTicketListing = instance.fetchTicketListing.bind(instance);
      instance.fetchTicketListing = () => fetchTicketListing(async (url) => {
        expect(String(url)).toContain("categoria=ingressosexclusivos");
        return new Response(ticketHtml, {
          headers: { "content-type": "text/html; charset=UTF-8" },
        });
      });
      instance.processDeliveryQueue = async (_now, options) => {
        deliveryCalls.push(options);
        if (options.targetNames.includes("discord")) {
          const rows = options.rows || [];
          for (const row of rows) {
            state.storage.sql.exec(
              "UPDATE offers SET discord_sent_at = ? WHERE id = ?",
              "2026-08-10T21:00:01.000Z",
              row.id,
            );
          }
          return {
            mainSent: 0,
            canal2Sent: 0,
            discordSent: rows.length,
            failed: 0,
            selectedRows: rows,
          };
        }
        const rows = state.storage.sql.exec(
          `SELECT id FROM offers
           WHERE id IN (${missingIds.map(() => "?").join(", ")})
             AND main_sent_at = ''`,
          ...missingIds,
        ).toArray();
        for (const row of rows) {
          state.storage.sql.exec(
            `UPDATE offers SET main_sent_at = ?, canal2_sent_at = ?, status = 'delivered'
             WHERE id = ?`,
            "2026-08-10T21:00:00.000Z",
            "2026-08-10T21:00:00.000Z",
            row.id,
          );
        }
        mainDeliveryCount += rows.length;
        return {
          mainSent: rows.length,
          canal2Sent: rows.length,
          discordSent: 0,
          failed: 0,
          selectedRows: rows,
        };
      };
      instance.scheduleDiscordDelivery = (options) => {
        if (!options.rows.length) return Promise.resolve({ discordSent: 0, failed: 0 });
        return instance.processDeliveryQueue(new Date(), {
          ...options,
          targetNames: ["discord"],
        });
      };
      instance.processTicketAvailabilityProbes = async () => ({
        probed: 0,
        confirmed: 0,
        fallback: 0,
        soldOutMainEdited: 0,
        soldOutCanal2Edited: 0,
        soldOutDiscordEdited: 0,
        failed: 0,
      });

      const first = await instance.scan("test");
      expect(first).toMatchObject({
        ok: true,
        outcome: "telegram_delivered",
        apiOffersSeen: 0,
        ticketListingOffersSeen: 4,
        newOffers: 4,
        mainSent: 4,
        discordSent: 0,
      });
      const second = await instance.scan("test-repeat");
      expect(second).toMatchObject({
        ok: true,
        outcome: "no_change",
        newOffers: 0,
        mainSent: 0,
        discordSent: 0,
      });

      const persisted = state.storage.sql.exec(
        `SELECT COUNT(*) AS tracked,
                SUM(CASE WHEN main_sent_at <> '' THEN 1 ELSE 0 END) AS sent,
                SUM(CASE WHEN discord_sent_at <> '' THEN 1 ELSE 0 END) AS discord_sent
         FROM offers WHERE id IN (${missingIds.map(() => "?").join(", ")})`,
        ...missingIds,
      ).one();
      expect(Number(persisted.tracked)).toBe(4);
      expect(Number(persisted.sent)).toBe(4);
      expect(Number(persisted.discord_sent)).toBe(4);
    });

    expect(mainDeliveryCount).toBe(4);
    expect(deliveryCalls.map((call) => call.targetNames)).toEqual([
      ["main", "canal2"],
      ["discord"],
      ["main", "canal2"],
    ]);
    expect(deliveryCalls[1].rows.map((row) => row.id).sort()).toEqual([...missingIds].sort());
  });

  it("recupera ingressos distintos suprimidos por alias e conteúdo", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("ticket-reused-code-content-recovery");
    const observedAt = "2026-09-03T14:40:15.488Z";
    const oldId = "piz-2-ingressos-03-09-cultura-artistica-sp";
    const reusedCode = {
      id: "piz-2-ingressos-06-09-masp-sp",
      link: "https://clube.uol.com.br/campanhasdeingresso/pIZ-2-ingressos-06-09-masp-sp",
      previewTitle: "2 INGRESSOS: 06/09 MASP - SP",
      category: "campanhasdeingresso",
      cardImageUrl: "",
      partnerImageUrl: "",
      partnerName: "Campanhas de ingressos",
      apiDetail: {
        title: "2 INGRESSOS: 06/09 MASP - SP",
        validity: "Benefício válido até 06/09/2026 23:59.",
        description: "Resgate de um par de ingressos para o evento.",
        imageUrl: "",
      },
    };
    const siblingCards = ["pIK", "pIL"].map((code) => ({
      id: `${code.toLowerCase()}-2-ingressos-05-09-ecovilla-ri-happy-rj`,
      link: `https://clube.uol.com.br/campanhasdeingresso/${code}-2-ingressos-05-09-ecovilla-ri-happy-rj`,
      previewTitle: "2 INGRESSOS: 05/09 EcoVilla Ri Happy RJ",
      category: "campanhasdeingresso",
      cardImageUrl: "",
      partnerImageUrl: "",
      partnerName: "Campanhas de ingressos",
      apiDetail: {
        title: "2 INGRESSOS: 05/09 EcoVilla Ri Happy RJ",
        validity: "Benefício válido até 05/09/2026 23:59.",
        description: "Resgate de um par de ingressos para o evento.",
        imageUrl: "",
      },
    }));

    await runInDurableObject(stub, async (instance, state) => {
      instance.env = { ...instance.env, DELIVERY_MODE: "live" };
      state.storage.sql.exec(
        `INSERT INTO offers(
           id, link, preview_title, title, category, first_seen_at, last_seen_at,
           status, decision_at, would_send_main, would_send_canal2, main_sent_at
         ) VALUES (?, ?, ?, ?, 'campanhasdeingresso', ?, ?, 'delivered', ?, 1, 1, ?)`,
        oldId,
        reusedCode.link,
        "2 INGRESSOS: 03/09 Cultura Artística SP",
        "2 INGRESSOS: 03/09 Cultura Artística SP",
        "2026-09-01T15:10:29.024Z",
        observedAt,
        "2026-09-01T15:10:29.284Z",
        "2026-09-01T15:10:44.795Z",
      );
      for (const alias of [
        `id:${reusedCode.id}`,
        `slug:${reusedCode.id}`,
        "source:campanhasdeingresso|piz",
      ]) {
        state.storage.sql.exec(
          `INSERT INTO offer_identity_aliases(alias, offer_id, first_seen_at)
           VALUES (?, ?, ?)`,
          alias,
          oldId,
          observedAt,
        );
      }

      instance.insertCard(siblingCards[0], observedAt, "discarded");
      state.storage.sql.exec(
        `UPDATE offers SET discard_reason = 'duplicada_conteudo',
           decision_at = ? WHERE id = ?`,
        observedAt,
        siblingCards[0].id,
      );

      const cards = [reusedCode, ...siblingCards];
      const resolution = instance.resolveListingCards(
        cards,
        observedAt,
        "pending_enrichment",
      );
      expect(resolution.inserted).toBe(3);
      expect(resolution.insertedIds.sort()).toEqual(cards.map((card) => card.id).sort());

      const processed = await instance.processPending(
        new Map(cards.map((card) => [card.id, card])),
        new Date(observedAt),
        { priorityIds: resolution.insertedIds },
      );
      expect(processed).toMatchObject({
        enriched: 3,
        wouldSendMain: 3,
        wouldSendCanal2: 3,
      });

      const recovered = state.storage.sql.exec(
        `SELECT id, status, discard_reason, would_send_main, would_send_canal2
           FROM offers
          WHERE id IN (?, ?, ?)
          ORDER BY id`,
        reusedCode.id,
        siblingCards[0].id,
        siblingCards[1].id,
      ).toArray();
      expect(recovered).toHaveLength(3);
      expect(recovered.every((row) => row.status === "delivery_pending")).toBe(true);
      expect(recovered.every((row) => row.discard_reason === "")).toBe(true);
      expect(recovered.every((row) => Number(row.would_send_main) === 1)).toBe(true);
      expect(recovered.every((row) => Number(row.would_send_canal2) === 1)).toBe(true);
    });
  });

  it("separa oferta comum quando o parceiro reutiliza o código curto", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("common-reused-code-recovery");
    const observedAt = "2026-09-03T14:40:15.488Z";
    const oldId = "pim-ganhe-01-kookaburra-wings";
    const current = {
      id: "pim-ganhe-01-chopp-brahma-340ml",
      link: "https://clube.uol.com.br/outbacksteakhouse/pIM-ganhe-01-chopp-brahma-340ml",
      previewTitle: "Ganhe 01 Chopp Brahma (340ml)",
      category: "outbacksteakhouse",
      cardImageUrl: "",
      partnerImageUrl: "",
      partnerName: "Outback Steakhouse",
    };

    await runInDurableObject(stub, async (instance, state) => {
      instance.env = { ...instance.env, DELIVERY_MODE: "live" };
      state.storage.sql.exec(
        `INSERT INTO offers(
           id, link, preview_title, title, category, first_seen_at, last_seen_at,
           status, decision_at, would_send_main, main_sent_at
         ) VALUES (?, ?, ?, ?, 'outbacksteakhouse', ?, ?, 'delivered', ?, 1, ?)`,
        oldId,
        current.link,
        "Ganhe 01 Kookaburra Wings®",
        "Ganhe 01 Kookaburra Wings®",
        "2026-08-28T12:00:00.000Z",
        observedAt,
        "2026-08-28T12:00:00.000Z",
        "2026-08-28T12:00:01.000Z",
      );
      for (const alias of [
        `slug:${current.id}`,
        "source:outbacksteakhouse|pim",
      ]) {
        state.storage.sql.exec(
          `INSERT INTO offer_identity_aliases(alias, offer_id, first_seen_at)
           VALUES (?, ?, ?)`,
          alias,
          oldId,
          observedAt,
        );
      }

      const resolution = instance.resolveListingCards(
        [current],
        observedAt,
        "pending_enrichment",
      );
      expect(resolution).toMatchObject({ inserted: 1, insertedIds: [current.id] });
      await expect(instance.processPending(
        new Map([[current.id, current]]),
        new Date(observedAt),
        { priorityIds: resolution.insertedIds },
      )).resolves.toMatchObject({
        enriched: 1,
        wouldSendMain: 1,
        wouldSendCanal2: 0,
      });

      expect(state.storage.sql.exec(
        "SELECT id, link, title, status FROM offers WHERE id IN (?, ?) ORDER BY id",
        oldId,
        current.id,
      ).toArray()).toEqual([
        {
          id: current.id,
          link: current.link,
          title: current.previewTitle,
          status: "delivery_pending",
        },
        {
          id: oldId,
          link: `https://clube.uol.com.br/outbacksteakhouse/${oldId}`,
          title: "Ganhe 01 Kookaburra Wings®",
          status: "delivered",
        },
      ]);
    });
  });

  it("gera só um ciclo quando um ID terminal continua visível", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("terminal-reuse-single-cycle");
    const card = {
      id: "pgm-beneficio-recorrente",
      link: "https://clube.uol.com.br/parceiro/pGM-beneficio-recorrente",
      previewTitle: "Benefício recorrente",
      category: "parceiro",
      cardImageUrl: "",
      partnerImageUrl: "",
      partnerName: "Parceiro",
    };

    await runInDurableObject(stub, async (instance, state) => {
      instance.insertCard(card, "2026-08-01T12:00:00.000Z", "discarded");
      const first = instance.resolveListingCards(
        [card],
        "2026-09-03T14:40:00.000Z",
        "pending_enrichment",
      );
      expect(first.inserted).toBe(1);
      expect(first.insertedIds[0]).toMatch(/^pgm-beneficio-recorrente--\d{12}$/);
      state.storage.sql.exec(
        "UPDATE offers SET status = 'discarded' WHERE id = ?",
        first.insertedIds[0],
      );

      const second = instance.resolveListingCards(
        [card],
        "2026-09-03T14:41:00.000Z",
        "pending_enrichment",
      );
      expect(second).toMatchObject({ inserted: 0, insertedIds: [] });
      expect(state.storage.sql.exec(
        "SELECT COUNT(*) AS count FROM offers WHERE id LIKE 'pgm-beneficio-recorrente--%'",
      ).one().count).toBe(1);
      expect(state.storage.sql.exec(
        "SELECT last_seen_at FROM offers WHERE id = ?",
        card.id,
      ).one().last_seen_at).toBe("2026-09-03T14:40:00.000Z"); // toque a cada 60 min (OFFER_ROW_LAST_SEEN_TOUCH_MINUTES)
    });
  });

  it("pula reconciliação completa quando a assinatura da API não muda", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("api-unchanged-fingerprint");
    let resolveCalls = 0;
    let sourceCalls = 0;
    let pendingCalls = 0;
    let probeCalls = 0;
    const deliveryCalls = [];

    await runInDurableObject(stub, async (instance) => {
      instance.setMetadata("initialized_at", "2026-08-03T12:00:00.000Z");
      instance.fetchAllApi = async () => [{
        id: "oferta-estavel-1",
        link: "https://clube.uol.com.br/beneficios/oferta-estavel-1",
        previewTitle: "Oferta estável",
        title: "Oferta estável",
        description: "Descrição estável da oferta.",
      }];
      instance.fetchTicketListing = async () => [];
      instance.resolveListingCards = () => {
        resolveCalls += 1;
        return {
          cards: [],
          inserted: 0,
          insertedIds: [],
        };
      };
      instance.recordSourceCards = () => {
        sourceCalls += 1;
      };
      instance.processPending = async () => {
        pendingCalls += 1;
        return { enriched: 0, wouldSendMain: 0, wouldSendCanal2: 0 };
      };
      instance.processDeliveryQueue = async (_now, options) => {
        deliveryCalls.push(options);
        return {
          mainSent: 0,
          canal2Sent: 0,
          discordSent: 0,
          failed: 0,
          selectedRows: [],
        };
      };
      instance.processTicketAvailabilityProbes = async () => {
        probeCalls += 1;
        return {
          probed: 0,
          confirmed: 0,
          fallback: 0,
          soldOutMainEdited: 0,
          soldOutCanal2Edited: 0,
          soldOutDiscordEdited: 0,
          failed: 0,
        };
      };

      const first = await instance.scan("test");
      const second = await instance.scan("test");

      expect(first).toMatchObject({ ok: true, outcome: "no_change" });
      expect(second).toMatchObject({ ok: true, outcome: "no_change" });
    });

    expect(resolveCalls).toBe(1);
    expect(sourceCalls).toBe(1);
    expect(pendingCalls).toBe(1);
    expect(probeCalls).toBe(2);
    expect(deliveryCalls.length).toBeGreaterThanOrEqual(2);
  });

  it("mantém teto real de leitura no scan primário sem mudança", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("primary-no-change-read-ceiling");

    await runInDurableObject(stub, async (instance, state) => {
      instance.setMetadata("initialized_at", "2026-08-10T12:00:00.000Z");
      const terminalInsert = `INSERT INTO offers(
        id, link, preview_title, first_seen_at, last_seen_at, status
      ) VALUES (?, ?, ?, ?, ?, 'delivered')`;
      for (let index = 0; index < 300; index += 1) {
        const id = `primary-terminal-${String(index).padStart(3, "0")}`;
        state.storage.sql.exec(
          terminalInsert,
          id,
          `https://clube.uol.com.br/beneficios/${id}`,
          `Oferta terminal ${index}`,
          "2026-08-01T12:00:00.000Z",
          "2026-08-01T12:00:00.000Z",
        );
      }
      instance.fetchAllApi = async () => [{
        id: "primary-stable-1",
        link: "https://clube.uol.com.br/beneficios/primary-stable-1",
        previewTitle: "Oferta primária estável",
        title: "Oferta primária estável",
        description: "Descrição completa e estável.",
        validity: "31/08/2026",
      }];
      instance.fetchTicketListing = async () => [{
        id: "primary-ticket-stable-1",
        link: "https://clube.uol.com.br/campanhasdeingresso/primary-ticket-stable-1",
        previewTitle: "Ingresso primário estável",
        title: "Ingresso primário estável",
        category: "campanhasdeingresso",
        description: "Descrição completa e estável.",
      }];
      instance.processPending = async () => ({
        enriched: 0,
        wouldSendMain: 0,
        wouldSendCanal2: 0,
      });

      const first = await instance.scan("cost-baseline");
      const second = await instance.scan("cost-no-change");
      expect(first).toMatchObject({ ok: true, newOffers: 2 });
      expect(second).toMatchObject({ ok: true, outcome: "no_change" });
      expect(second.storageRowsRead).toBeLessThanOrEqual(256);

      instance.fetchAllApi = async () => {
        throw new Error("uol_api_http_503");
      };
      instance.fetchMainListingShared = async () => { throw new Error("simulated_html_unavailable"); };
      const failed = await instance.scan("cost-failed-source");
      expect(failed).toMatchObject({ ok: true, apiOffersSeen: 0 });
      expect(instance.runtimeSnapshot("api")).toMatchObject({
        lastOffersSeen: 0,
        lastSuccessfulOffersSeen: 1,
      });
      expect(instance.storageUsage).toMatchObject({
        primaryLastSuccessfulVersionId: String(instance.env.WORKER_VERSION?.id || ""),
        primaryLastSuccessfulRowsRead: expect.any(Number),
        primaryLastSuccessful: false,
      });
    });
  });

  it("pula ledger HTML idêntico, mas força refresh periódico e mudança real", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("html-unchanged-fingerprint");
    let title = "Oferta HTML estável";
    let resolveCalls = 0;
    let sourceCalls = 0;
    let healthCalls = 0;
    let sharpDrop = false;
    const html = () => `<!doctype html><html><body>
      <div class="beneficio" data-categoria="gastronomia">
        <a href="/beneficios/oferta-html-estavel">
          <p class="titulo">${title}</p>
        </a>
      </div>
    </body></html>`;
    vi.stubGlobal("fetch", async () => new Response(html(), {
      headers: { "content-type": "text/html; charset=UTF-8" },
    }));

    try {
      await runInDurableObject(stub, async (instance) => {
        instance.setMetadata("initialized_at", "2026-08-10T12:00:00.000Z");
        instance.storageUsageSnapshot = () => ({ maintenanceAllowed: true });
        instance.updateSourceHealth = () => {
          healthCalls += 1;
          return {
            mainListingHealthy: true,
            ticketListingHealthy: true,
            mainSharpDrop: sharpDrop,
            ticketSharpDrop: sharpDrop,
          };
        };
        instance.recordSourceCards = () => {
          sourceCalls += 1;
        };
        instance.resolveListingCards = (cards) => {
          resolveCalls += 1;
          return { cards, inserted: 0, insertedIds: [] };
        };
        instance.processPending = async () => ({
          enriched: 0,
          wouldSendMain: 0,
          wouldSendCanal2: 0,
        });
        instance.evaluateSoldOut = () => 0;
        instance.processDeliveryQueue = async () => ({
          mainSent: 0,
          canal2Sent: 0,
          discordSent: 0,
          failed: 0,
          selectedRows: [],
        });
        instance.primePendingDiscordImageCache = async () => ({ primed: 0, failed: 0 });
        instance.upgradeTimedOutMainImages = async () => ({ upgraded: 0, failed: 0 });
        instance.reconcileDiscussionForwards = () => 0;
        instance.processDiscussionComments = async () => ({ sent: 0, failed: 0 });
        instance.processRestockSync = async () => ({
          mainEdited: 0,
          canal2Edited: 0,
          mainReposted: 0,
          canal2Reposted: 0,
          failed: 0,
        });
        instance.repairKnownMaintenanceDeadLetters = () => ({
          mainMarkedSynced: 0,
          canal2Requeued: 0,
        });
        instance.processSoldOutSync = async () => ({
          mainEdited: 0,
          canal2Edited: 0,
          messageMissing: 0,
          failed: 0,
        });
        instance.processDiscordAvailabilitySync = async () => ({
          soldOutEdited: 0,
          restockEdited: 0,
          messageMissing: 0,
          failed: 0,
        });
        instance.pruneOffers = () => {};
        instance.ensureTelegramWebhook = async () => {};
        instance.processOperationalHealth = async () => {};

        const first = await instance.runMaintenanceTick("manual");
        const second = await instance.runMaintenanceTick("manual");
        expect(first).toMatchObject({
          ok: true,
          htmlLedgerReconciled: true,
          htmlLedgerReason: "missing_fingerprint",
        });
        expect(second).toMatchObject({
          ok: true,
          htmlLedgerReconciled: false,
          htmlLedgerReason: "unchanged_fresh",
        });
        expect(second.storageRowsRead).toBeLessThanOrEqual(128);
        expect(resolveCalls).toBe(1);

        instance.setMetadata("offer_identity_policy", "v1");
        const policyRecovery = await instance.runMaintenanceTick("manual");
        expect(policyRecovery).toMatchObject({
          htmlLedgerReconciled: true,
          htmlLedgerReason: "missing_fingerprint",
        });
        expect(instance.metadataValue("offer_identity_policy")).toBe("v2");

        instance.setMetadata(
          "runtime:html_snapshot_reconciled_at",
          "2026-08-10T00:00:00.000Z",
        );
        const periodic = await instance.runMaintenanceTick("manual");
        expect(periodic).toMatchObject({
          htmlLedgerReconciled: true,
          htmlLedgerReason: "periodic_refresh",
        });

        title = "Oferta HTML alterada";
        const changed = await instance.runMaintenanceTick("manual");
        expect(changed).toMatchObject({
          htmlLedgerReconciled: true,
          htmlLedgerReason: "changed",
        });

        instance.setRuntimeSnapshot("html", {
          ...instance.runtimeSnapshot("html"),
          mainLastSuccessfulOffersSeen: 230,
          ticketLastSuccessfulOffersSeen: 40,
        });
        sharpDrop = true;
        title = "Oferta HTML truncada";
        const guarded = await instance.runMaintenanceTick("manual");
        expect(guarded).toMatchObject({
          htmlLedgerReconciled: true,
          htmlLedgerReason: "incomplete",
        });
        expect(instance.runtimeSnapshot("html")).toMatchObject({
          mainLastOffersSeen: 1,
          mainLastSuccessfulOffersSeen: 230,
          ticketLastOffersSeen: 1,
          ticketLastSuccessfulOffersSeen: 40,
        });
      });
    } finally {
      vi.unstubAllGlobals();
    }

    expect(resolveCalls).toBe(5);
    expect(sourceCalls).toBe(10);
    expect(healthCalls).toBe(6);
  });

  it("mantém a fotografia da API fresca para saúde sem reler observações SQL", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("api-health-snapshot");

    await runInDurableObject(stub, async (instance) => {
      instance.runtimeSnapshot = (name) => name === "api"
        ? {
            lastOffersSeen: 1,
            lastError: "",
            lastSuccessAt: "2026-08-06T02:00:00.000Z",
            healthCards: [{
              id: "ingresso-fresco",
              link: "https://clube.uol.com.br/campanhasdeingresso/p-fresco",
              previewTitle: "Ingresso fresco",
              category: "campanhasdeingresso",
            }],
          }
        : {};
      instance.sqlExec = () => {
        throw new Error("source_observations_should_not_be_read");
      };

      expect(instance.recentApiCardsForHealth(new Date("2026-08-06T02:00:30.000Z"))).toEqual([
        {
          id: "ingresso-fresco",
          link: "https://clube.uol.com.br/campanhasdeingresso/p-fresco",
          previewTitle: "Ingresso fresco",
          category: "campanhasdeingresso",
          cardImageUrl: "",
          partnerImageUrl: "",
          partnerName: "",
        },
      ]);
    });
  });

  it("mantém secundários da oferta nova elegíveis sob reserva de quota", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("priority-delivery-quota");

    await runInDurableObject(stub, async (instance) => {
      instance.setMetadata("delivery_mode_override", "live");
      instance.storageUsageSnapshot = () => ({
        maintenanceAllowed: false,
        primaryAllowed: true,
      });
      instance.deliveryQueueSlo = () => ({
        pending: 0,
        criticalPending: 0,
        secondaryPending: 0,
        oldestAgeMs: 0,
        p95AgeMs: 0,
      });

      const oldSecondary = await instance.processDeliveryQueue(
        new Date("2026-08-05T12:00:00.000Z"),
        { targetNames: ["discord"] },
      );
      expect(oldSecondary).toMatchObject({
        deferred: true,
        deferredReason: "quota_reserve",
      });

      const freshSecondary = await instance.processDeliveryQueue(
        new Date("2026-08-05T12:00:00.000Z"),
        {
          priorityIds: ["oferta-nova-1"],
          targetNames: ["discord"],
        },
      );
      expect(freshSecondary.deferred).not.toBe(true);

      const suppliedRecentSecondary = await instance.processDeliveryQueue(
        new Date("2026-08-05T12:00:00.000Z"),
        {
          rows: [{ id: "oferta-recente-1", decision_at: "2026-08-05T11:59:00.000Z" }],
          targetNames: ["discord"],
        },
      );
      expect(suppliedRecentSecondary.deferred).not.toBe(true);

      const suppliedOldSecondary = await instance.processDeliveryQueue(
        new Date("2026-08-05T12:00:00.000Z"),
        {
          rows: [{ id: "oferta-antiga-1", decision_at: "2026-08-05T10:00:00.000Z" }],
          targetNames: ["discord"],
        },
      );
      expect(suppliedOldSecondary).toMatchObject({
        deferred: true,
        deferredReason: "quota_reserve",
      });
    });
  });

  it("encaminha ao Canal 2 quando o principal sai da espera de imagem sob reserva", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("canal2-after-main-image-wait");
    const newOfferId = "ticket-new-image-wait";
    const oldOfferId = "ticket-old-secondary";
    const telegramCalls = [];

    vi.stubGlobal("fetch", async (input, init = {}) => {
      if (String(input).startsWith("https://discord.test/webhook")) {
        telegramCalls.push({ method: "discord", chatId: "" });
        return Response.json({ id: "discord-message-1", embeds: [] });
      }
      const method = new URL(String(input)).pathname.split("/").at(-1);
      if (!String(input).startsWith("https://api.telegram.org/") ||
          !["sendMessage", "copyMessage"].includes(method)) {
        throw new Error(`unexpected_fetch:${method}`);
      }
      const payload = JSON.parse(String(init.body || "{}"));
      telegramCalls.push({ method, chatId: String(payload.chat_id || "") });
      return Response.json({
        ok: true,
        result: { message_id: method === "sendMessage" ? 801 : 802 },
      });
    });

    try {
      await runInDurableObject(stub, async (instance, state) => {
        instance.env = {
          ...instance.env,
          DELIVERY_MODE: "live",
          TELEGRAM_TOKEN: "vitest-telegram-token-not-a-secret",
          TELEGRAM_CHAT_ID: "-100111",
          CANAL2_ID: "-100333",
          CANAL2_DELIVERY_ENABLED: "true",
          DISCORD_DELIVERY_ENABLED: "true",
          DISCORD_WEBHOOK_URL: "https://discord.test/webhook",
          MAIN_IMAGE_WAIT_SECONDS: "60",
        };
        instance.setMetadata("delivery_mode_override", "live");
        instance.storageUsageSnapshot = () => ({
          maintenanceAllowed: false,
          primaryAllowed: true,
        });
        const now = new Date();
        const nowIso = now.toISOString();
        const oldIso = new Date(now.getTime() - 2 * 60 * 60_000).toISOString();
        state.storage.sql.exec(
          `INSERT INTO offers(
             id, link, preview_title, title, category, first_seen_at, last_seen_at,
             status, decision_at, would_send_main, would_send_canal2,
             delivery_mode, delivery_generation
           ) VALUES (?, ?, ?, ?, 'campanhasdeingresso', ?, ?,
                     'delivery_pending', ?, 1, 1, 'live', 1)`,
          newOfferId,
          "https://clube.uol.com.br/campanhasdeingresso/pNew-image-wait",
          "2 INGRESSOS: nova oferta",
          "2 INGRESSOS: nova oferta",
          nowIso,
          nowIso,
          nowIso,
        );
        state.storage.sql.exec(
          `INSERT INTO offers(
             id, link, preview_title, title, category, first_seen_at, last_seen_at,
             status, decision_at, would_send_main, would_send_canal2,
             delivery_mode, delivery_generation, main_sent_at, main_message_id
           ) VALUES (?, ?, ?, ?, 'campanhasdeingresso', ?, ?,
                     'partial_delivery', ?, 1, 1, 'live', 1, ?, 700)`,
          oldOfferId,
          "https://clube.uol.com.br/campanhasdeingresso/pOld-secondary",
          "2 INGRESSOS: oferta antiga",
          "2 INGRESSOS: oferta antiga",
          oldIso,
          oldIso,
          oldIso,
          oldIso,
        );

        const deferred = await instance.processDeliveryQueue(new Date(), {
          priorityIds: [newOfferId],
          waitForMainImage: true,
          targetNames: ["main", "canal2"],
        });
        expect(deferred).toMatchObject({ mainSent: 0, canal2Sent: 0, failed: 0 });
        expect(telegramCalls).toEqual([]);

        for (let index = 0; index < 40; index += 1) {
          const id = `ticket-bulk-old-${String(index).padStart(2, "0")}`;
          state.storage.sql.exec(
            `INSERT INTO offers(
               id, link, preview_title, title, category, first_seen_at, last_seen_at,
               status, decision_at, would_send_main, would_send_canal2,
               delivery_mode, delivery_generation
             ) VALUES (?, ?, ?, ?, 'campanhasdeingresso', ?, ?,
                       'delivery_pending', ?, 1, 1, 'live', 1)`,
            id,
            `https://clube.uol.com.br/campanhasdeingresso/${id}`,
            `2 INGRESSOS: backlog ${index}`,
            `2 INGRESSOS: backlog ${index}`,
            oldIso,
            oldIso,
            oldIso,
          );
        }
        state.storage.sql.exec(
          `UPDATE offers SET first_seen_at = ?, main_delivery_next_attempt_at = ''
           WHERE id = ?`,
          new Date(Date.now() - 61_000).toISOString(),
          newOfferId,
        );
        const delivered = await instance.processDeliveryQueue(new Date(), {
          waitForMainImage: true,
          targetNames: ["main", "canal2"],
        });
        expect(delivered).toMatchObject({ mainSent: 4, canal2Sent: 1, failed: 0 });
        expect(telegramCalls.filter((call) => call.method === "sendMessage")).toHaveLength(4);
        expect(telegramCalls.filter((call) => call.method === "copyMessage")).toEqual([
          { method: "copyMessage", chatId: "-100333" },
        ]);

        const rows = state.storage.sql.exec(
          `SELECT id, main_sent_at, canal2_sent_at, canal2_delivery_attempts
           FROM offers WHERE id IN (?, ?) ORDER BY id`,
          newOfferId,
          oldOfferId,
        ).toArray();
        expect(rows.find((row) => row.id === newOfferId)).toMatchObject({
          main_sent_at: expect.any(String),
          canal2_sent_at: expect.any(String),
          canal2_delivery_attempts: 1,
        });
        expect(rows.find((row) => row.id === oldOfferId)).toMatchObject({
          main_sent_at: oldIso,
          canal2_sent_at: "",
          canal2_delivery_attempts: 0,
        });

        state.storage.sql.exec("DELETE FROM offers WHERE id LIKE 'ticket-bulk-old-%'");
        const secondaryHandoff = await instance.processDeliveryQueue(new Date(), {
          waitForMainImage: true,
          targetNames: ["main", "canal2"],
        });
        expect(secondaryHandoff).toMatchObject({
          mainSent: 0,
          canal2Sent: 0,
          failed: 0,
        });
        expect(secondaryHandoff.selectedRows).toEqual([]);
        expect(secondaryHandoff.recentSecondaryRows.map((row) => row.id)).toEqual([
          newOfferId,
        ]);

        const discordRecovery = await instance.scheduleDiscordDelivery({
          rows: secondaryHandoff.selectedRows,
          recoveryRows: secondaryHandoff.recentSecondaryRows,
          source: "test-recovery",
        });
        expect(discordRecovery).toMatchObject({ discordSent: 1, failed: 0 });
        expect(telegramCalls.at(-1)).toEqual({ method: "discord", chatId: "" });

        const repeat = await instance.processDeliveryQueue(new Date(), {
          waitForMainImage: true,
          targetNames: ["main", "canal2"],
        });
        expect(repeat).toMatchObject({ mainSent: 0, canal2Sent: 0, failed: 0 });
        const repeatedDiscord = await instance.scheduleDiscordDelivery({
          rows: repeat.selectedRows,
          recoveryRows: repeat.recentSecondaryRows,
          source: "test-recovery-repeat",
        });
        expect(repeatedDiscord).toMatchObject({ discordSent: 0, failed: 0 });
        expect(telegramCalls).toHaveLength(6);
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("isola estágio e custo de ciclos concorrentes com AsyncLocalStorage", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("storage-context-isolation");

    await runInDurableObject(stub, async (instance) => {
      const [primaryRows, maintenanceRows] = await Promise.all([
        instance.withStorageCycle("primary", async () => {
          await instance.withStorageStage("delivery", async () => {
            instance.recordStorageUsage(3, 0);
            await Promise.resolve();
            instance.recordStorageUsage(2, 0);
          });
          return instance.completeStorageUsageCycle("primary", 0);
        }),
        instance.withStorageCycle("maintenance", async () => {
          await instance.withStorageStage("html", async () => {
            instance.recordStorageUsage(7, 0);
            await Promise.resolve();
            instance.recordStorageUsage(1, 0);
          });
          return instance.completeStorageUsageCycle("maintenance", 0);
        }),
      ]);

      expect(primaryRows).toBe(7);
      expect(maintenanceRows).toBe(10);
      expect(instance.storageUsage.stageReads.delivery).toBe(5);
      expect(instance.storageUsage.stageReads.html).toBe(8);
      expect(instance.storageUsage.primaryMaxRowsRead).toBe(7);
      expect(instance.storageUsage.maintenanceMaxRowsRead).toBe(10);
    });
  });

  it("não carrega o pico de leitura da versão anterior para o deploy atual", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("storage-version-boundary");

    await runInDurableObject(stub, async (instance) => {
      instance.env = {
        ...instance.env,
        WORKER_VERSION: { id: "version-current" },
      };
      instance.storageUsage.primaryLastVersionId = "version-previous";
      instance.storageUsage.primaryMaxRowsRead = 24_675;
      instance.storageUsage.primaryEstimatedRowsRead = 4_096;
      await instance.withStorageCycle("primary", async () => {
        instance.recordStorageUsage(18, 0);
        instance.completeStorageUsageCycle("primary", 0);
      });

      expect(instance.storageUsage).toMatchObject({
        primaryLastVersionId: "version-current",
        primaryMaxRowsRead: 20,
        primaryEstimatedRowsRead: 20,
      });
    });
  });

  it("devolve backoff quando a manutenção encontra a reserva de quota", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("maintenance-quota-backoff");

    await runInDurableObject(stub, async (instance) => {
      instance.storageUsageSnapshot = () => ({
        rowsRead: 4_900_000,
        limit: 5_000_000,
        criticalReserve: 1_000_000,
        resetAt: "2026-08-06T00:00:00.000Z",
        maintenanceAllowed: false,
      });
      instance.completeStorageUsageCycle = () => 0;
      const result = await instance.runMaintenanceTick("test");
      expect(result).toMatchObject({
        ok: false,
        outcome: "storage_read_budget_guard",
        retryReason: "storage_read_budget_guard",
      });
      expect(Date.parse(result.retryAt)).toBeGreaterThan(0);
    });
  });

  it("expõe dead letter da manutenção no monitor operacional", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("maintenance-dead-letter");

    await runInDurableObject(stub, async (instance, state) => {
      state.storage.sql.exec(
        `INSERT INTO offers(
           id, link, preview_title, first_seen_at, last_seen_at, status,
           main_sold_out_attempts, main_sold_out_error
         ) VALUES (?, ?, ?, ?, ?, 'sold_out', 10, ?)`,
        "oferta-esgotada-1",
        "https://clube.uol.com.br/beneficios/oferta-esgotada-1",
        "Oferta esgotada",
        "2026-08-03T12:00:00.000Z",
        "2026-08-03T12:00:00.000Z",
        "telegram_edit_failed",
      );

      expect(instance.deliveryQueueIssues()).toEqual(expect.arrayContaining([
        expect.objectContaining({
          id: "oferta-esgotada-1",
          target: "main_sold_out",
          state: "dead_letter",
          error: "telegram_edit_failed",
        }),
      ]));
    });
  });

  it("preserva envio principal incerto após a janela sem mutação externa", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("main-unknown-auto-retry");

    await runInDurableObject(stub, async (instance, state) => {
      state.storage.sql.exec(
        `INSERT INTO offers(
           id, link, preview_title, first_seen_at, last_seen_at, status,
           decision_at, would_send_main, delivery_mode, delivery_generation,
           main_delivery_attempts, main_delivery_unknown_at,
           delivery_unknown_at, delivery_unknown_target
         ) VALUES (?, ?, ?, ?, ?, 'delivery_unknown', ?, 1, 'live', 1, 1, ?, ?, 'main')`,
        "oferta-incerta-1",
        "https://clube.uol.com.br/beneficios/oferta-incerta-1",
        "Oferta incerta",
        "2026-08-03T12:00:00.000Z",
        "2026-08-03T12:00:00.000Z",
        "2026-08-03T12:00:00.000Z",
        "2026-08-03T12:00:01.000Z",
        "2026-08-03T12:00:01.000Z",
      );

      instance.setMetadata("delivery_mode_override", "live");
      instance.env = { ...instance.env, TELEGRAM_TOKEN: "fixture-no-network" };
      instance.storageUsageSnapshot = () => ({ maintenanceAllowed: true, primaryAllowed: true });
      const send = vi.fn(() => { throw new Error("unexpected_network_mutation"); });
      vi.stubGlobal("fetch", send);
      try {
        const before = state.storage.sql.exec("SELECT * FROM offers WHERE id = 'oferta-incerta-1'").one();
        await instance.processDeliveryQueue(new Date("2026-10-15T12:00:00.000Z"), { targetNames: ["main"] });
        expect(state.storage.sql.exec("SELECT * FROM offers WHERE id = 'oferta-incerta-1'").one()).toEqual(before);
        expect(send).not.toHaveBeenCalled();
      } finally { vi.unstubAllGlobals(); }
      const row = state.storage.sql.exec(
        `SELECT status, main_delivery_unknown_at, delivery_unknown_target
         FROM offers WHERE id = ?`,
        "oferta-incerta-1",
      ).one();
      expect(row).toMatchObject({
        status: "delivery_unknown",
        main_delivery_unknown_at: "2026-08-03T12:00:01.000Z",
        delivery_unknown_target: "main",
      });
    });
  });

  it("resolve unknown do WhatsApp com evidência independente sem reenviar", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("beeper-unknown-resolution");

    await runInDurableObject(stub, async (instance, state) => {
      const seenAt = "2026-08-28T12:00:00.000Z";
      state.storage.sql.exec(
        `INSERT INTO offers(
           id, link, preview_title, category, first_seen_at, last_seen_at,
           status, delivery_generation
         ) VALUES (?, ?, ?, 'campanhasdeingresso', ?, ?, 'delivered', 1)`,
        "ticket-beeper-confirmado",
        "https://clube.uol.com.br/campanhasdeingresso/ticket-beeper-confirmado",
        "Ingresso confirmado no bridge",
        seenAt,
        seenAt,
      );
      state.storage.sql.exec(
         `INSERT INTO beeper_delivery_queue(
           offer_id, attempts, sent_at, last_error
         ) VALUES (?, 10, '', 'terminal:idempotency_conflict')`,
        "ticket-beeper-confirmado",
      );

      expect(() => instance.resolveDeliveryUnknown(
        "ticket-beeper-confirmado",
        "beeper",
        "sent",
      )).toThrow("delivery_resolution_evidence_required");
      expect(() => instance.resolveDeliveryUnknown(
        "ticket-beeper-confirmado",
        "beeper",
        "not_sent",
      )).toThrow("delivery_target_not_unknown");
      expect(instance.resolveDeliveryUnknown(
        "ticket-beeper-confirmado",
        "beeper",
        "sent",
        { evidenceReference: "oracle-index:proof-1234" },
      )).toMatchObject({ ok: true, target: "beeper", outcome: "sent" });

      const queue = state.storage.sql.exec(
        `SELECT attempts, sent_at, last_error
           FROM beeper_delivery_queue WHERE offer_id = ?`,
        "ticket-beeper-confirmado",
      ).one();
      expect(queue).toMatchObject({ attempts: 10, last_error: "" });
      expect(queue.sent_at).toMatch(/^\d{4}-\d{2}-\d{2}T/);
      expect(state.storage.sql.exec(
        `SELECT state, external_id FROM delivery_events
          WHERE offer_id = ? AND target = 'beeper' ORDER BY id DESC LIMIT 1`,
        "ticket-beeper-confirmado",
      ).one()).toEqual({
        state: "resolved_sent",
        external_id: "oracle-index:proof-1234",
      });
      expect(instance.beeperQueueDiagnostics(10)).toMatchObject({
        pending: 0,
        exhausted: 0,
        unknown: 0,
      });
      expect(() => instance.resolveDeliveryUnknown(
        "ticket-beeper-confirmado",
        "beeper",
        "sent",
        { evidenceReference: "oracle-index:proof-1234" },
      )).toThrow("delivery_target_not_unknown");
    });
  });

  it("encerra unknown histórico de comentário sem reencaminhar a oferta", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("historical-comment-unknown");

    await runInDurableObject(stub, async (instance, state) => {
      instance.setMetadata("delivery_mode_override", "live");
      state.storage.sql.exec(
        `INSERT INTO offers(
           id, link, preview_title, first_seen_at, last_seen_at, status,
           discussion_message_id, comment_delivery_attempts,
           comment_delivery_unknown_at, delivery_generation
         ) VALUES (?, ?, ?, ?, ?, 'sold_out', ?, 1, ?, 1)`,
        "historical-comment-unknown-1",
        "https://clube.uol.com.br/beneficios/historical-comment-unknown-1",
        "Oferta histórica",
        "2026-08-04T18:00:00.000Z",
        "2026-08-04T18:00:00.000Z",
        6172,
        "2026-08-04T18:37:30.293Z",
      );

      const resolved = instance.resolveDeliveryUnknown(
        "historical-comment-unknown-1",
        "comment",
        "closed",
      );
      expect(resolved).toMatchObject({
        ok: true,
        target: "comment",
        outcome: "closed",
      });
      const row = state.storage.sql.exec(
        `SELECT status, comment_delivery_attempts, comment_delivery_error,
                comment_delivery_unknown_at, comment_delivery_in_flight_at,
                comment_delivery_next_attempt_at
         FROM offers WHERE id = ?`,
        "historical-comment-unknown-1",
      ).one();
      expect(row).toMatchObject({
        status: "sold_out",
        comment_delivery_attempts: 10,
        comment_delivery_error: "historical_unknown_closed",
        comment_delivery_unknown_at: "",
        comment_delivery_in_flight_at: "",
        comment_delivery_next_attempt_at: "",
      });
      expect(await instance.processDiscussionComments(2)).toEqual({ sent: 0, failed: 0 });
      expect(instance.deliveryQueueIssues().some(
        (issue) => issue.id === "historical-comment-unknown-1",
      )).toBe(false);
      expect(Number(state.storage.sql.exec(
        `SELECT COUNT(*) AS count FROM delivery_events
         WHERE offer_id = ? AND operation = 'comment' AND state = 'closed'`,
        "historical-comment-unknown-1",
      ).one().count)).toBe(1);
    });
  });

  it("reproduz duas sondas rápidas de ingresso pelo método de produção", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("ticket-probe-replay");
    await runInDurableObject(stub, async (instance, state) => {
      instance.setMetadata("delivery_mode_override", "live");
      state.storage.sql.exec(
        `INSERT INTO offers(
           id, link, preview_title, first_seen_at, last_seen_at, status,
           decision_at, missing_since, absence_count, main_sent_at, main_message_id
         ) VALUES (?, ?, ?, ?, ?, 'delivered', ?, ?, 2, ?, 101)`,
        "ticket-replay-1",
        "https://clube.uol.com.br/campanhasdeingresso/pReplay-ticket",
        "2 INGRESSOS: Replay",
        "2026-08-04T15:00:00.000Z",
        "2026-08-04T15:00:00.000Z",
        "2026-08-04T15:00:00.000Z",
        "2026-08-04T14:44:00.000Z",
        "2026-08-04T15:00:00.000Z",
      );
      state.storage.sql.exec(
        `INSERT INTO ticket_probe_state(offer_id, next_at, last_result)
         VALUES (?, ?, 'listing_absence_pending')`,
        "ticket-replay-1",
        "2026-08-04T15:00:00.000Z",
      );
      instance.processSoldOutSync = async () => ({
        mainEdited: 1,
        canal2Edited: 0,
        messageMissing: 0,
        failed: 0,
      });
      instance.processDiscordAvailabilitySync = async () => ({
        soldOutEdited: 1,
        restockEdited: 0,
        messageMissing: 0,
        failed: 0,
      });
      const fetchImpl = async () => new Response("", {
        status: 404,
        headers: { "content-type": "text/html" },
      });
      const first = await instance.processTicketAvailabilityProbes(
        new Date("2026-08-04T15:00:00.000Z"),
        { fetchImpl },
      );
      expect(first).toMatchObject({ probed: 1, confirmed: 0 });
      const second = await instance.processTicketAvailabilityProbes(
        new Date("2026-08-04T15:00:05.000Z"),
        { fetchImpl },
      );
      expect(second).toMatchObject({ probed: 1, confirmed: 1, soldOutMainEdited: 1 });
      expect(state.storage.sql.exec(
        "SELECT status, sold_out_at FROM offers WHERE id = ?",
        "ticket-replay-1",
      ).one().status).toBe("sold_out");
    });
  });

  it("não transforma ausência da listagem em esgotamento de ingresso", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("ticket-listing-absence");
    await runInDurableObject(stub, async (instance, state) => {
      instance.setMetadata("delivery_mode_override", "live");
      const now = new Date("2026-08-12T16:00:00.000Z");
      state.storage.sql.exec(
        `INSERT INTO offers(
           id, link, preview_title, first_seen_at, last_seen_at, status,
           decision_at, missing_since, absence_count, main_sent_at, main_message_id
         ) VALUES (?, ?, ?, ?, ?, 'delivered', ?, ?, 1, ?, 201)`,
        "ticket-listing-missing",
        "https://clube.uol.com.br/campanhasdeingresso/pListing-missing",
        "2 INGRESSOS: Ausente da listagem",
        "2026-08-12T15:40:00.000Z",
        "2026-08-12T15:40:00.000Z",
        "2026-08-12T15:40:00.000Z",
        "2026-08-12T15:44:00.000Z",
        "2026-08-12T15:40:01.000Z",
      );
      state.storage.sql.exec(
        `INSERT INTO ticket_probe_state(
           offer_id, next_at, last_at, last_result, gone_count, attempts
         ) VALUES (?, '', ?, 'available:offer_page', 0, 1)`,
        "ticket-listing-missing",
        "2026-08-12T15:41:00.000Z",
      );

      expect(instance.evaluateSoldOut(
        new Set(),
        now,
        "ticket",
      )).toBe(0);
      expect(state.storage.sql.exec(
        `SELECT status, sold_out_at, missing_since, absence_count
         FROM offers WHERE id = ?`,
        "ticket-listing-missing",
      ).one()).toMatchObject({
        status: "delivered",
        sold_out_at: "",
        missing_since: "2026-08-12T15:44:00.000Z",
        absence_count: 2,
      });
      expect(state.storage.sql.exec(
        `SELECT next_at, last_result, gone_count, attempts
         FROM ticket_probe_state WHERE offer_id = ?`,
        "ticket-listing-missing",
      ).one()).toMatchObject({
        next_at: "2026-08-12T16:01:00.000Z",
        last_result: "listing_absence_pending",
        gone_count: 0,
        attempts: 0,
      });

      const available = await instance.processTicketAvailabilityProbes(
        new Date("2026-08-12T16:01:00.000Z"),
        {
          fetchImpl: async () => new Response("Detalhes da oferta", { status: 200 }),
        },
      );
      expect(available).toMatchObject({ probed: 1, confirmed: 0, fallback: 1 });
      expect(state.storage.sql.exec(
        "SELECT status, sold_out_at FROM offers WHERE id = ?",
        "ticket-listing-missing",
      ).one()).toMatchObject({ status: "delivered", sold_out_at: "" });

      expect(instance.evaluateSoldOut(
        new Set(),
        new Date("2026-08-12T16:02:00.000Z"),
        "ticket",
      )).toBe(0);
      expect(state.storage.sql.exec(
        `SELECT next_at, last_result, gone_count, attempts
         FROM ticket_probe_state WHERE offer_id = ?`,
        "ticket-listing-missing",
      ).one()).toMatchObject({
        next_at: "2026-08-12T16:03:00.000Z",
        last_result: "listing_absence_pending",
        gone_count: 0,
        attempts: 0,
      });

      expect(instance.evaluateSoldOut(
        new Set(["ticket-listing-missing"]),
        new Date("2026-08-12T16:02:15.000Z"),
        "ticket",
      )).toBe(0);
      expect(state.storage.sql.exec(
        `SELECT next_at, last_result, gone_count, attempts
         FROM ticket_probe_state WHERE offer_id = ?`,
        "ticket-listing-missing",
      ).one()).toMatchObject({
        next_at: "",
        last_result: "available:listing",
        gone_count: 0,
        attempts: 0,
      });
    });
  });

  it("mantém duas ausências e quinze minutos para benefício comum", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("main-listing-absence");
    await runInDurableObject(stub, async (instance, state) => {
      state.storage.sql.exec(
        `INSERT INTO offers(
           id, link, preview_title, first_seen_at, last_seen_at, status,
           decision_at, missing_since, absence_count, main_sent_at
         ) VALUES (?, ?, ?, ?, ?, 'delivered', ?, ?, 1, ?)`,
        "main-listing-missing",
        "https://clube.uol.com.br/parceiro/pMain-listing-missing",
        "Benefício comum ausente",
        "2026-08-12T15:40:00.000Z",
        "2026-08-12T15:40:00.000Z",
        "2026-08-12T15:40:00.000Z",
        "2026-08-12T15:44:00.000Z",
        "2026-08-12T15:40:01.000Z",
      );

      expect(instance.evaluateSoldOut(
        new Set(),
        new Date("2026-08-12T16:00:00.000Z"),
        "main",
      )).toBe(1);
      expect(state.storage.sql.exec(
        "SELECT status, sold_out_at FROM offers WHERE id = ?",
        "main-listing-missing",
      ).one()).toMatchObject({
        status: "sold_out",
        sold_out_at: "2026-08-12T16:00:00.000Z",
      });
    });
  });

  it("persiste snapshots antes do cache e grava API+listagem atomicamente", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("critical-snapshot-ordering");
    await runInDurableObject(stub, async (instance, state) => {
      const originalSetMetadata = instance.setMetadata.bind(instance);
      const persistedKeys = [];
      instance.setMetadata = (key, value) => {
        if (key === "runtime:ordering") {
          expect(instance.runtimeSnapshotCache.has("ordering")).toBe(false);
        }
        persistedKeys.push(key);
        return originalSetMetadata(key, value);
      };

      instance.runtimeSnapshotCache.delete("ordering");
      instance.setRuntimeSnapshot("ordering", { ok: true });
      expect(JSON.parse(state.storage.sql.exec(
        "SELECT value FROM metadata WHERE key = 'runtime:ordering'",
      ).one().value)).toEqual({ ok: true });

      persistedKeys.length = 0;
      instance.setCriticalSourceSnapshot({
        api: { lastOffersSeen: 2 },
        ticketListing: {
          lastOffersSeen: 1,
          lastSuccessAt: "2026-08-12T16:00:00.000Z",
          cards: [{
            id: "ticket-atomic",
            link: "https://clube.uol.com.br/campanhasdeingresso/ticket-atomic",
            previewTitle: "Ingresso atômico",
          }],
        },
      });
      expect(persistedKeys).toEqual(["runtime:critical_sources"]);

      instance.runtimeSnapshotCache.clear();
      expect(instance.runtimeSnapshot("api")).toMatchObject({ lastOffersSeen: 2 });
      expect(instance.runtimeSnapshot("ticket_listing")).toMatchObject({
        lastOffersSeen: 1,
        cards: [expect.objectContaining({ id: "ticket-atomic" })],
      });
    });
  });

  it("reutiliza listagem crítica fresca e refaz GET quando expirada ou degradada", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("critical-ticket-reuse");
    await runInDurableObject(stub, async (instance) => {
      const observedAt = "2026-08-12T16:00:00.000Z";
      const card = {
        id: "ticket-reuse",
        link: "https://clube.uol.com.br/campanhasdeingresso/ticket-reuse",
        previewTitle: "Ingresso reutilizável",
        category: "campanhasdeingresso",
      };
      instance.setCriticalSourceSnapshot({
        api: {},
        ticketListing: {
          lastSuccessAt: observedAt,
          lastError: "",
          lastElapsedMs: 17,
          cards: [card],
        },
      });
      let fetches = 0;
      const fetchImpl = async () => {
        fetches += 1;
        return new Response(`<!doctype html><div class="beneficio"
          data-categoria="campanhasdeingresso"><a href="${card.link}">
          <p class="titulo">${card.previewTitle}</p></a></div>`, {
          headers: { "content-type": "text/html; charset=UTF-8" },
        });
      };

      const fresh = await instance.ticketListingForMaintenance(
        new Date("2026-08-12T16:00:45.000Z"),
        fetchImpl,
      );
      expect(fresh).toMatchObject({
        status: "fulfilled",
        value: { reused: true, elapsedMs: 17 },
      });
      expect(fetches).toBe(0);

      const expired = await instance.ticketListingForMaintenance(
        new Date("2026-08-12T16:00:45.001Z"),
        fetchImpl,
      );
      expect(expired).toMatchObject({ status: "fulfilled" });
      expect(expired.value.reused).toBeUndefined();
      expect(fetches).toBe(1);

      instance.setCriticalSourceSnapshot({
        api: {},
        ticketListing: {
          lastSuccessAt: observedAt,
          lastError: "uol_http_503",
          cards: [card],
        },
      });
      await instance.ticketListingForMaintenance(
        new Date("2026-08-12T16:00:01.000Z"),
        fetchImpl,
      );
      expect(fetches).toBe(2);
    });
  });

  it("API descobre sem limpar ausência ou restaurar oferta fora da listagem", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("api-not-availability-authority");
    await runInDurableObject(stub, async (instance, state) => {
      const firstSeenAt = "2026-08-12T15:00:00.000Z";
      const apiCards = [
        {
          id: "ticket-api-missing",
          link: "https://clube.uol.com.br/campanhasdeingresso/ticket-api-missing",
          previewTitle: "Ingresso ausente só na listagem",
          category: "campanhasdeingresso",
          cardImageUrl: "",
          partnerImageUrl: "",
          partnerName: "",
        },
        {
          id: "ticket-api-sold-out",
          link: "https://clube.uol.com.br/campanhasdeingresso/ticket-api-sold-out",
          previewTitle: "Ingresso esgotado ainda na API",
          category: "campanhasdeingresso",
          cardImageUrl: "",
          partnerImageUrl: "",
          partnerName: "",
        },
      ];
      const missingId = "api-not-authority-missing";
      const soldOutId = "api-not-authority-sold-out";
      state.storage.sql.exec(
        `INSERT INTO offers(
           id, link, preview_title, first_seen_at, last_seen_at, status,
           decision_at, missing_since, absence_count
         ) VALUES (?, ?, ?, ?, ?, 'delivered', ?, ?, 1)`,
        missingId,
        apiCards[0].link,
        apiCards[0].previewTitle,
        firstSeenAt,
        firstSeenAt,
        firstSeenAt,
        "2026-08-12T15:44:00.000Z",
      );
      state.storage.sql.exec(
        `INSERT INTO offers(
           id, link, preview_title, first_seen_at, last_seen_at, status,
           decision_at, sold_out_at, missing_since, absence_count
         ) VALUES (?, ?, ?, ?, ?, 'sold_out', ?, ?, ?, 2)`,
        soldOutId,
        apiCards[1].link,
        apiCards[1].previewTitle,
        firstSeenAt,
        firstSeenAt,
        firstSeenAt,
        "2026-08-12T15:45:00.000Z",
        "2026-08-12T15:44:00.000Z",
      );
      instance.recordIdentityAliases(missingId, apiCards[0].id, apiCards[0].link, firstSeenAt);
      instance.recordIdentityAliases(soldOutId, apiCards[1].id, apiCards[1].link, firstSeenAt);
      state.storage.sql.exec(
        `UPDATE offers SET status = 'delivered', decision_at = ?,
           missing_since = ?, absence_count = 1 WHERE id = ?`,
        firstSeenAt,
        "2026-08-12T15:44:00.000Z",
        missingId,
      );
      state.storage.sql.exec(
        `UPDATE offers SET status = 'sold_out', decision_at = ?, sold_out_at = ?,
           missing_since = ?, absence_count = 2 WHERE id = ?`,
        firstSeenAt,
        "2026-08-12T15:45:00.000Z",
        "2026-08-12T15:44:00.000Z",
        soldOutId,
      );
      instance.setMetadata("initialized_at", firstSeenAt);
      instance.fetchAllApi = async () => apiCards;
      instance.fetchTicketListing = async () => [];
      instance.processPending = async () => ({
        enriched: 0,
        wouldSendMain: 0,
        wouldSendCanal2: 0,
      });
      instance.processDeliveryQueue = async () => ({
        mainSent: 0,
        canal2Sent: 0,
        discordSent: 0,
        failed: 0,
        selectedRows: [],
      });
      instance.scheduleDiscordDelivery = () => {};
      instance.processTicketAvailabilityProbes = async () => ({
        probed: 0,
        controlProbed: 0,
        confirmed: 0,
        fallback: 0,
        soldOutMainEdited: 0,
        soldOutCanal2Edited: 0,
        soldOutDiscordEdited: 0,
        failed: 0,
      });
      instance.recordSourceCards = () => {};

      await expect(instance.scan("api-race")).resolves.toMatchObject({
        ok: true,
        apiOffersSeen: 2,
        ticketListingOffersSeen: 0,
      });
      expect(state.storage.sql.exec(
        `SELECT status, missing_since, absence_count FROM offers
         WHERE id = ?`,
        missingId,
      ).one()).toMatchObject({
        status: "delivered",
        missing_since: "2026-08-12T15:44:00.000Z",
        absence_count: 1,
      });
      expect(state.storage.sql.exec(
        `SELECT status, sold_out_at, missing_since, absence_count FROM offers
         WHERE id = ?`,
        soldOutId,
      ).one()).toMatchObject({
        status: "sold_out",
        sold_out_at: "2026-08-12T15:45:00.000Z",
        missing_since: "2026-08-12T15:44:00.000Z",
        absence_count: 2,
      });
    });
  });

  it("trata redirect simultâneo do candidato e controle como indeterminado", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("ticket-global-home-redirect");
    await runInDurableObject(stub, async (instance, state) => {
      instance.setMetadata("delivery_mode_override", "live");
      state.storage.sql.exec(
        `INSERT INTO offers(
           id, link, preview_title, first_seen_at, last_seen_at, status,
           decision_at, missing_since, absence_count, main_sent_at, main_message_id
         ) VALUES (?, ?, ?, ?, ?, 'delivered', ?, ?, 2, ?, 301)`,
        "ticket-home-candidate",
        "https://clube.uol.com.br/campanhasdeingresso/ticket-home-candidate",
        "Ingresso candidato",
        "2026-08-12T15:00:00.000Z",
        "2026-08-12T15:00:00.000Z",
        "2026-08-12T15:00:00.000Z",
        "2026-08-12T15:44:00.000Z",
        "2026-08-12T15:00:01.000Z",
      );
      state.storage.sql.exec(
        `INSERT INTO ticket_probe_state(offer_id, next_at, last_result)
         VALUES (?, ?, 'listing_absence_pending')`,
        "ticket-home-candidate",
        "2026-08-12T16:00:00.000Z",
      );
      const calls = [];
      const result = await instance.processTicketAvailabilityProbes(
        new Date("2026-08-12T16:00:00.000Z"),
        {
          controlCards: [{
            id: "ticket-home-control",
            link: "https://clube.uol.com.br/campanhasdeingresso/ticket-home-control",
            previewTitle: "Ingresso controle ativo",
            category: "campanhasdeingresso",
          }],
          fetchImpl: async (url) => {
            calls.push(String(url));
            return {
              status: 200,
              url: "https://clube.uol.com.br/",
              text: async () => "<html>home</html>",
            };
          },
        },
      );
      expect(result).toMatchObject({
        probed: 1,
        controlProbed: 1,
        confirmed: 0,
        fallback: 1,
      });
      expect(calls).toEqual([
        "https://clube.uol.com.br/campanhasdeingresso/ticket-home-candidate",
        "https://clube.uol.com.br/campanhasdeingresso/ticket-home-control",
      ]);
      expect(state.storage.sql.exec(
        "SELECT status, sold_out_at FROM offers WHERE id = 'ticket-home-candidate'",
      ).one()).toMatchObject({ status: "delivered", sold_out_at: "" });
      expect(state.storage.sql.exec(
        `SELECT next_at, last_result FROM ticket_probe_state
         WHERE offer_id = 'ticket-home-candidate'`,
      ).one()).toMatchObject({
        next_at: "",
        last_result: "indeterminate:global_home_redirect",
      });
    });
  });

  it("separa liveness, readiness e diagnóstico detalhado", async () => {
    const livenessResponse = await exports.default.fetch("https://worker.test/livez");
    expect(livenessResponse.status).toBe(200);
    expect(livenessResponse.headers.get("Cache-Control")).toBe("public, max-age=30");
    const liveness = await livenessResponse.json();
    expect(liveness).toMatchObject({
      ok: true,
      worker: "uol-telegram-shadow-pilot",
    });
    expect(typeof liveness.versionId).toBe("string");

    const readinessResponse = await exports.default.fetch("https://worker.test/readyz");
    expect(readinessResponse.status).toBe(503);
    expect(readinessResponse.headers.get("Cache-Control")).toBe("no-store");
    const readiness = await readinessResponse.json();
    expect(readiness).toMatchObject({
      ok: false,
      worker: "uol-telegram-shadow-pilot",
      mode: "shadow",
      checks: {
        alarmFresh: true,
        scanFresh: false,
        deliveryConfigured: false,
      },
      queueSlo: {
        pending: 0,
        criticalPending: 0,
        secondaryPending: 0,
      },
    });
    // Public and credential-free: only short error codes and timings per source.
    expect(readiness.sources).toEqual({
      api: { lastError: expect.any(String), lastSuccessAt: expect.any(String), lastElapsedMs: expect.any(Number) },
      ticketListing: {
        lastError: expect.any(String), lastSuccessAt: expect.any(String),
        lastElapsedMs: expect.any(Number), failureStreak: expect.any(Number),
      },
    });
    expect(readiness.sources.api.lastError).toMatch(/^[a-z0-9_]{0,60}$/);

    const healthResponse = await exports.default.fetch("https://worker.test/health");
    expect(healthResponse.status).toBe(503);
    expect(await healthResponse.json()).toMatchObject({
      ok: false,
      worker: readiness.worker,
      mode: readiness.mode,
      checks: readiness.checks,
    });

    const dashboardUnauthorized = await exports.default.fetch(
      "https://worker.test/dashboard.json",
    );
    expect(dashboardUnauthorized.status).toBe(401);

    const dashboardResponse = await exports.default.fetch(
      "https://worker.test/dashboard.json",
      { headers: { Authorization: ADMIN_AUTHORIZATION } },
    );
    expect(dashboardResponse.status).toBe(200);
    expect(await dashboardResponse.json()).toMatchObject({
      ok: true,
      worker: "uol-telegram-shadow-pilot",
      mode: "shadow",
      counts: { tracked: 0 },
    });

    const globalStub = env.UOL_TELEGRAM_SHADOW.getByName("clube-uol-global-monitor");
    await runInDurableObject(globalStub, async (_instance, state) => {
      expect(await state.storage.getAlarm()).not.toBeNull();
    });

    const unauthorized = await exports.default.fetch("https://worker.test/inventory");
    expect(unauthorized.status).toBe(401);

    const authorized = await exports.default.fetch("https://worker.test/inventory", {
      headers: { Authorization: ADMIN_AUTHORIZATION },
    });
    expect(authorized.status).toBe(200);
    expect(await authorized.json()).toMatchObject({ ok: true, inventory: [] });

    const missing = await exports.default.fetch("https://worker.test/unknown");
    expect(missing.status).toBe(404);
  });

  it("preserva horário e canal de entrega desconhecida nos diagnósticos protegidos", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("clube-uol-global-monitor");
    const unknownAt = "2026-10-14T12:34:56.000Z";
    await runInDurableObject(stub, (_instance, state) => {
      state.storage.sql.exec(
        `INSERT INTO offers(
          id, link, preview_title, title, first_seen_at, last_seen_at, status,
          main_sent_at, delivery_unknown_at, delivery_unknown_target
        ) VALUES (?, ?, ?, ?, ?, ?, 'delivered', ?, ?, 'canal2')`,
        "unknown-secondary", "https://clube.uol.com.br/beneficios/unknown-secondary",
        "Oferta de teste", "Oferta de teste", unknownAt, unknownAt, unknownAt, unknownAt,
      );
    });

    for (const [path, key] of [["/dashboard.json", "recent"], ["/decisions", "decisions"], ["/inventory", "inventory"]]) {
      const unauthorized = await exports.default.fetch(`https://worker.test${path}`);
      expect(unauthorized.status).toBe(401);
      const response = await exports.default.fetch(`https://worker.test${path}`, {
        headers: { Authorization: ADMIN_AUTHORIZATION },
      });
      expect(response.status).toBe(200);
      const body = await response.json();
      const decision = body[key].find((item) => item.id === "unknown-secondary");
      expect(decision).toMatchObject({
        id: "unknown-secondary",
        mainSent: true,
        deliveryUnknownAt: unknownAt,
        deliveryUnknownTarget: "canal2",
      });
    }

    const offers = await exports.default.fetch("https://unknown-projection.test/offers?limit=12");
    expect(offers.status).toBe(200);
    const publicPayload = await offers.json();
    expect(publicPayload.offers).toContainEqual(expect.objectContaining({ id: "unknown-secondary" }));
    expect(JSON.stringify(publicPayload)).not.toMatch(/deliveryUnknown|delivery_unknown/);

    await runInDurableObject(stub, (_instance, state) => {
      const row = state.storage.sql.exec(
        "SELECT main_sent_at, delivery_unknown_at, delivery_unknown_target FROM offers WHERE id = ?",
        "unknown-secondary",
      ).toArray()[0];
      expect(row).toEqual({
        main_sent_at: unknownAt,
        delivery_unknown_at: unknownAt,
        delivery_unknown_target: "canal2",
      });
      state.storage.sql.exec("DELETE FROM offers WHERE id = ?", "unknown-secondary");
    });
  });

  it("cacheia o diagnóstico de readiness por 15s sem deixar de rearmar o polling", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("readiness-cache-rearm");

    await runInDurableObject(stub, async (instance, state) => {
      await state.storage.setAlarm(Date.now() + 60_000);
      instance.setRuntimeSnapshot("api", {
        lastOffersSeen: 0,
        lastSuccessfulOffersSeen: 100,
      });
      instance.setRuntimeSnapshot("html", {
        mainLastOffersSeen: 0,
        mainLastSuccessfulOffersSeen: 40,
        ticketLastOffersSeen: 0,
        ticketLastSuccessfulOffersSeen: 30,
      });
      const readiness = await instance.getReadiness();
      expect(readiness).toMatchObject({
        // The 10s fixture with 170 cards exceeds the honest row/index/alarm
        // estimate. Readiness must expose that risk while retaining its cache.
        checks: { storageWriteBudgetHealthy: false },
        storageWriteBudget: {
          limit: 100_000,
          withinFreeTier: false,
          components: {
            sourceObservations: 170 * 96,
            offerTouches: 170 * 24, // toque das ofertas a cada 60 min
          },
        },
      });
      const rowsReadAfterFirst = instance.storageUsage.rowsRead;
      instance.deliveryQueueSlo = () => {
        throw new Error("readiness_cache_miss");
      };

      await expect(instance.getReadiness()).resolves.toMatchObject({
        worker: "uol-telegram-shadow-pilot",
      });
      expect(instance.storageUsage.rowsRead).toBe(rowsReadAfterFirst);

      await state.storage.deleteAlarm();
      await expect(instance.getReadiness()).resolves.toMatchObject({
        checks: { alarmFresh: true },
      });
      expect(await state.storage.getAlarm()).not.toBeNull();
    });
  });

  it("não considera tentativa recente como descoberta fresca quando ambas as fontes falham", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("readiness-source-success");

    await runInDurableObject(stub, async (instance, state) => {
      const now = new Date();
      const staleSuccess = new Date(now.getTime() - 10 * 60_000).toISOString();
      const recentAttempt = now.toISOString();
      instance.setRuntimeSnapshot("api", {
        lastCompletedAt: recentAttempt,
        lastSuccessAt: staleSuccess,
        lastError: "uol_api_http_503",
      });
      instance.setRuntimeSnapshot("ticket_listing", {
        lastCompletedAt: recentAttempt,
        lastSuccessAt: staleSuccess,
        lastError: "uol_http_503",
      });
      instance.setRuntimeSnapshot("maintenance", {
        lastCompletedAt: recentAttempt,
        lastError: "",
      });
      await state.storage.setAlarm(now.getTime() + 60_000);

      await expect(instance.getReadiness()).resolves.toMatchObject({
        checks: { scanFresh: false },
        lastScanAt: staleSuccess,
      });
    });
  });

  it("expõe ofertas públicas com limite normalizado e ETag", async () => {
    const first = await exports.default.fetch(
      "https://worker.test/offers?limit=999&ignored=1",
    );
    expect(first.status).toBe(200);
    expect(first.headers.get("Cache-Control")).toContain("max-age=30");
    const etag = first.headers.get("ETag");
    expect(etag).toMatch(/^"[a-f0-9]+"$/);
    expect(await first.json()).toMatchObject({ ok: true, offers: [] });

    const cached = await exports.default.fetch(
      "https://worker.test/offers?limit=12&ignored=2",
      { headers: { "If-None-Match": etag } },
    );
    expect(cached.status).toBe(304);
    expect(cached.headers.get("ETag")).toBe(etag);
  });

  it("rejeita webhook sem secret e aceita update inofensivo validado", async () => {
    const body = JSON.stringify({ update_id: 1 });
    const unauthorized = await exports.default.fetch("https://worker.test/telegram-webhook", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body,
    });
    expect(unauthorized.status).toBe(401);

    const authorized = await exports.default.fetch("https://worker.test/telegram-webhook", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Telegram-Bot-Api-Secret-Token": "vitest-webhook-token-not-a-secret",
      },
      body,
    });
    expect(authorized.status).toBe(200);
    expect(await authorized.json()).toEqual({ ok: true, matched: false });
  });

  it("sempre rearma o alarme quando o scan falha", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("alarm-recovery");
    const failure = new Error("falha simulada sem rede");

    await runInDurableObject(stub, async (instance, state) => {
      instance.ensureTelegramWebhook = async () => true;
      instance.scan = async () => {
        throw failure;
      };
      await state.storage.setAlarm(Date.now() + 60_000);
    });

    const before = Date.now();
    expect(await runDurableObjectAlarm(stub)).toBe(true);

    await runInDurableObject(stub, async (_instance, state) => {
      const nextAlarm = await state.storage.getAlarm();
      expect(nextAlarm).not.toBeNull();
      expect(nextAlarm).toBeGreaterThanOrEqual(before + 9_000);
    });
  });

  it("rearma polling antes de executar a manutenção coalescida", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("alarm-priority-order");
    const order = [];

    await runInDurableObject(stub, async (instance, state) => {
      instance.scan = async () => {
        order.push("scan");
        return { ok: true };
      };
      instance.runMaintenanceTick = async () => {
        const alarm = await state.storage.getAlarm();
        expect(alarm).not.toBeNull();
        order.push("maintenance_after_rearm");
        return { ok: true, outcome: "maintenance_coalesced" };
      };
      await state.storage.setAlarm(Date.now() + 1_000);
    });
    expect(await runDurableObjectAlarm(stub)).toBe(true);
    expect(order).toEqual(["scan", "maintenance_after_rearm"]);
  });

  it("aposenta o antigo Durable Object coordenador de manutenção", async () => {
    const stub = env.UOL_TELEGRAM_MAINTENANCE.getByName("maintenance-scheduler");
    await stub.ensureAlarm();
    expect(await runDurableObjectAlarm(stub)).toBe(true);
    await runInDurableObject(stub, async (_instance, state) => {
      expect(await state.storage.getAlarm()).toBeNull();
    });
  });

  it("reconcilia automaticamente um envio principal ambíguo pelo forward do Telegram", async () => {
    const stub = env.UOL_TELEGRAM_SHADOW.getByName("unknown-main-reconciliation");
    await runInDurableObject(stub, async (instance, state) => {
      state.storage.sql.exec(
        `INSERT INTO offers(
           id, link, preview_title, first_seen_at, last_seen_at, status,
           decision_at, would_send_main, delivery_mode, delivery_generation,
           delivery_unknown_at, delivery_unknown_target, main_delivery_unknown_at,
           main_delivery_attempts
        ) VALUES (?, ?, ?, ?, ?, 'delivery_unknown', ?, 1, 'live', 1, ?, 'main', ?, 1)`,
        "parceiro-p123-oferta-relampago",
        "https://clube.uol.com.br/parceiro/p123-40-off-no-cardpio",
        "Oferta relâmpago",
        "2026-08-02T12:00:00.000Z",
        "2026-08-02T12:00:00.000Z",
        "2026-08-02T12:00:00.000Z",
        "2026-08-02T12:00:08.000Z",
        "2026-08-02T12:00:08.000Z",
      );
      instance.recordIdentityAliases(
        "parceiro-p123-oferta-relampago", "",
        "https://clube.uol.com.br/parceiro/p123-40-off-no-cardpio",
        "2026-08-02T12:00:00.000Z",
      );
      instance.recordDeliveryLedgerEvent({
        offerId: "parceiro-p123-oferta-relampago", target: "main",
        operation: "delivery", state: "attempt_started", attempt: 1, generation: 1,
        occurredAt: "2026-08-02T12:00:00.000Z",
      });

      const result = await instance.handleTelegramUpdate({
        message: {
          is_automatic_forward: true,
          message_id: 901,
          chat: { id: -100222 },
          text: "Oferta https://clube.uol.com.br/parceiro/p123-40-off-no-cardapio",
          entities: [{ type: "url", offset: 7, length: 57 }],
          forward_origin: {
            type: "channel",
            chat: { id: -100111 },
            message_id: 701,
            date: 1785672000,
          },
        },
      });
      expect(result.reconciledOfferId).toBe("parceiro-p123-oferta-relampago");
      const row = state.storage.sql.exec(
        "SELECT main_message_id, main_sent_at, main_delivery_unknown_at FROM offers WHERE id = ?",
        "parceiro-p123-oferta-relampago",
      ).one();
      expect(Number(row.main_message_id)).toBe(701);
      expect(row.main_sent_at).not.toBe("");
      expect(row.main_delivery_unknown_at).toBe("");
    });
  });
});
