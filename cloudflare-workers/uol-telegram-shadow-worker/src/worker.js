import {createSaquettoOSPush} from '../../../services/saquetto-drops/src/saquettoos-push.mjs';
import { DurableObject } from "cloudflare:workers";
import { publicSourceHealth } from "./public-source-health.js";
import { AsyncLocalStorage } from "node:async_hooks";
import { InstagramWakeQueue, authenticateWake, WAKE_BODY_LIMIT } from "./instagram-wake.js";
import { HunterIntakeQueue, HUNTER_METADATA_KEY,
  readHunterIntakeJson, publicHunterError } from "./hunter-intake.js";
import { HunterAccessRegistry, HUNTER_ACCESS_KEY, hunterAccessProof, hunterAccessFailure } from "./hunter-access.js";
import { buildCatalog, buildAvailabilityEventsPage, catalogBudgetAllowed,
  serveCatalog, serveAvailabilityEvents, AVAILABILITY_EVENT_PAGE_LIMIT,
  CATALOG_TTL_SECONDS, CATALOG_OFFER_LIMIT, CATALOG_STORY_LIMIT,
  CATALOG_OFFERS_SQL, CATALOG_STORIES_SQL } from "./catalog.js";

import {
  buildDedupeKeys,
  buildDiscussionCommentChunks,
  cleanText,
  buildApiHealthSnapshot,
  buildApiSnapshotFingerprint,
  decideShadowDelivery,
  dedupeCards,
  estimateDailyRowWrites,
  evaluateDetailQuality,
  isTicketCampaign,
  maintenanceRetryAt,
  normalizeTicketProbeAt,
  observationFreshnessMinutes,
  offerIdentityCompatible,
  offerIdentityKeys,
  offerSourceKey,
  parseRuntimeSnapshot,
  rollingReadEstimate,
  storageReadBudget,
  storageWriteBudget,
  normalizeAccountStorageUsage,
  shouldPersistRunSummary,
  shouldReconcileHtmlSnapshot,
  shouldTouchObservation,
} from "./core.js";
import {
  cacheDiscordOfferImage,
  discordConfiguration,
  editDiscordOffer,
  getDiscordMessageImageProxy,
  sendDiscordOffer,
} from "./discord.js";
import {
  beeperDeliveryErrorCode,
  beeperDeliveryIdempotencyKey,
  beeperDestinationKey,
  beeperGatewayConfiguration,
  beeperLinkExcludedSql,
  beeperPendingDeliverySql,
  isBeeperLinkExcluded,
  probeBeeperGateway,
  sendBeeperOffer,
} from "./beeper.js";
import {
  fetchOffersFromApi,
  mergeOfferCards,
  prepareImmediateApiOffer,
  ticketApiConfiguration,
} from "./uol-api.js";
import { authorizationExpiresAt } from "./uol-auth.js";
import { buildTicketCodeCandidates, fetchTicketCodeOffer, fetchTicketCampaignOffer } from "./ticket-code-discovery.js";
import { planTicketCodeScan, recordTicketCodeResults, protectedTicketCodeIds,
  TICKET_CODE_DAILY_REQUEST_LIMIT, ticketCodeCardFingerprint, unresolvedTicketCodeEntries } from "./ticket-code-policy.js";
import {
  editMainOfferMedia,
  editSoldOutMessage,
  editMainOfferMessage,
  forwardToCanal2,
  sendMainOffer,
  sendDiscussionComment,
  TELEGRAM_MUTATION_TIMEOUT_SECONDS,
  telegramConfiguration,
  registerTelegramWebhook,
  getTelegramWebhookInfo,
} from "./telegram.js";
import {
  buildIncidentSignals,
  buildLatencyMetrics,
  digestKinds,
  operationalAlertDetail,
  operationalAlertRoute,
} from "./operations.js";
import { buildOperationalNotification, operationsTransport, sendOperationalNotification } from "./operations-notify.js";
import { enqueueOperationsEvent, reserveNextOperationsEvent,
  completeOperationsEvent, normalizeOperationsOutbox, retireOperationsBacklog } from "./operations-outbox.js";
import {
  compareOfferSources,
  sourceSnapshotSignature,
  summarizeSourceComparison,
} from "./source-health.js";
import {
  fetchDiscordOfferDetail,
  mergeDiscordOfferDetail,
} from "./discord-detail.js";
import { renderDashboard } from "./dashboard.js";
import {
  buildGroupedOffers, groupSignature, isGroupableOffer, isTheaterHeld, isTheaterLink, parseGroupedOffers, theaterGroupKey,
  theaterHoldUntil,
} from "./theater-group.js";
import { imageCircuitCooldownMinutes, nextImageCircuitState } from "./image-strategy.js";
import { debtCutoff, debtGraceHours, isAgedDebt } from "./delivery-debt.js";
import {
  classifyDeliveryRow,
  deliveryConfiguration,
  deliveryRetryAt,
  isAmbiguousDeliveryError,
} from "./delivery-state.js";
import {
  recordDeliveryEvent as writeDeliveryEvent,
  summarizeDeliveryTimeline,
  trimDeliveryEvents,
} from "./delivery-ledger.js";
import { isTelegramMessageMissingError } from "./transport-error.js";
import { classifyKnownMaintenanceRepair } from "./maintenance-repair.js";
import { currentBeeperGatewayHealth } from "./beeper-gateway-health.js";
import { htmlReconciliationDue } from "./scan-policy.js";
import {
  chooseDeliveryBudget,
  isRecentDeliveryDecision,
  RECENT_DELIVERY_PRIORITY_MS,
  summarizeQueueSlo,
} from "./queue-policy.js";
import {
  deferredMainDeliveryState,
  lateImageUpgradeDue,
  mainImageDeliveryOffer,
  photoMutationSafetySeconds,
} from "./image-deadline.js";
import {
  nextTicketProbeState,
  probeTicketOfferWithControl,
  ticketProbeBudget,
} from "./ticket-soldout-probe.js";
import { readinessChecksOk } from "./health-contract.js";
import { quietIntervalSeconds, quietWindow, scanMaxAgeMs } from "./quiet-hours.js";
import {
  InstagramStoryInbox,
  initializeInstagramStorySchema,
  readInstagramStoryJson,
  isInstagramStoryCaption,
} from "./instagram-story.js";
import { InstagramRelogin, RELOGIN_BODY_LIMIT } from "./instagram-relogin.js";

const BASE_URL = "https://clube.uol.com.br";
const LIST_URL = `${BASE_URL}/?order=new`;
const TICKET_LIST_URL = `${BASE_URL}/?categoria=ingressosexclusivos&order=new`;
const USER_AGENT =
  "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 " +
  "(KHTML, like Gecko) Chrome/138.0.0.0 Safari/537.36";
const INSTANCE_NAME = "clube-uol-global-monitor";
const MAX_HTML_BYTES = 2_000_000;
const DURABLE_OBJECT_FREE_ROWS_READ_LIMIT = 5_000_000;
const DURABLE_OBJECT_CRITICAL_READ_RESERVE = 1_000_000;
const READINESS_CACHE_TTL_MS = 15_000;
const BEEPER_RECOVERY_METADATA_KEY = "beeper_delivery_offer_ids_applied_v3";
const BEEPER_RESPONSE_REPLAY_METADATA_KEY = "beeper_response_replay_policy";
const BEEPER_RESPONSE_REPLAY_POLICY = "v1";
const IDENTITY_POLICY_METADATA_KEY = "offer_identity_policy";
const IDENTITY_POLICY_VERSION = "v2";
// Durable Objects SQLite supports at most 100 bound parameters per query.
// Leave a small margin for fixed bindings in priority statements.
const SQLITE_BOUND_PARAMETER_CHUNK = 96;
const IDENTITY_QUERY_CHUNK_SIZE = SQLITE_BOUND_PARAMETER_CHUNK;
const OPS_HEALTH_INTERVAL_SECONDS = 5 * 60;
const STORAGE_STAGE_NAMES = [
  "primary",
  "delivery",
  "tickets",
  "maintenanceLedger",
  "html",
  "comments",
  "images",
  "guard",
];

function emptyStorageStages() {
  return Object.fromEntries(STORAGE_STAGE_NAMES.map((stage) => [stage, 0]));
}

const PUBLIC_READINESS_CACHE_TTL_MS = 15_000;
const OPERATIONS_TRANSPORT_VERSION = "saquettoos-ntfy-v1";
let publicReadinessCache = {
  versionId: "",
  expiresAt: 0,
  payload: null,
};

// Conteúdo de um snapshot sem os carimbos de tempo (chaves terminadas em At ou
// Ms, em qualquer nível): decide se uma gravação traz informação nova.
export function runtimeContentSignature(value) {
  return JSON.stringify(value, (key, item) => (/(At|Ms)$/.test(key) ? undefined : item));
}

function envNumber(env, name, fallback, min = 1, max = Number.MAX_SAFE_INTEGER) {
  const parsed = Number.parseInt(String(env[name] || ""), 10);
  if (!Number.isFinite(parsed)) return fallback;
  return Math.min(max, Math.max(min, parsed));
}

function ticketProbeNextAt(env, now = new Date()) {
  const base = now instanceof Date ? now : new Date(now);
  const safeBase = Number.isNaN(base.getTime()) ? new Date() : base;
  const delaySeconds = envNumber(
    env,
    "TICKET_SOLD_OUT_PROBE_DELAY_SECONDS",
    60,
    30,
    300,
  );
  return new Date(safeBase.getTime() + delaySeconds * 1_000).toISOString();
}

function sanitizeError(error) {
  return cleanText(error?.message || error).slice(0, 240);
}

function deliveryMode(env) {
  return String(env.DELIVERY_MODE || "shadow").trim().toLowerCase() === "live"
    ? "live"
    : "shadow";
}

function logEvent(level, event, data = {}) {
  const payload = {
    level,
    event,
    timestamp: new Date().toISOString(),
    ...data,
  };
  const output = JSON.stringify(payload);
  if (level === "error") console.error(output);
  else console.log(output);
}

function jsonResponse(payload, status = 200) {
  return Response.json(payload, {
    status,
    headers: {
      "Cache-Control": "no-store",
      "X-Robots-Tag": "noindex, nofollow",
    },
  });
}

async function readRequestJson(request, maxBytes, allowEmpty = false) {
  const tooLarge = () => Object.assign(new Error("body_too_large"), { inputStatus: 413 });
  if (Number(request.headers.get("content-length")) > maxBytes) {
    await request.body?.cancel().catch(() => {});
    throw tooLarge();
  }
  const reader = request.body?.getReader();
  const chunks = [];
  let size = 0;
  try {
    if (reader) while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > maxBytes) {
        await reader.cancel().catch(() => {});
        throw tooLarge();
      }
      chunks.push(value);
    }
    const bytes = new Uint8Array(size);
    let offset = 0;
    for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.byteLength; }
    return !size && allowEmpty ? {} : JSON.parse(new TextDecoder().decode(bytes));
  } catch (error) {
    if (error?.inputStatus) throw error;
    throw Object.assign(new Error("invalid_json"), { operatorInput: true, inputStatus: 400 });
  } finally {
    reader?.releaseLock();
  }
}

async function readOperatorJson(request) {
  return readRequestJson(request, 16 * 1024);
}

async function operatorActionResponse(action) {
  try {
    return jsonResponse(await action());
  } catch (error) {
    const code = sanitizeError(error);
    if (error?.inputStatus) return jsonResponse({ ok: false, error: code }, error.inputStatus);
    if (error?.operatorInput || code === "invalid_json" || code.startsWith("delivery_")) {
      return jsonResponse({ ok: false, error: code }, 400);
    }
    throw error;
  }
}

async function constantTimeEqual(left, right) {
  const encoder = new TextEncoder();
  const [a, b] = await Promise.all([
    crypto.subtle.digest("SHA-256", encoder.encode(String(left || ""))),
    crypto.subtle.digest("SHA-256", encoder.encode(String(right || ""))),
  ]);
  return crypto.subtle.timingSafeEqual(a, b);
}

async function isAuthorized(request, env) {
  const expected = String(env.ADMIN_TOKEN || "").trim();
  const authorization = request.headers.get("Authorization") || "";
  const supplied = authorization.startsWith("Bearer ") ? authorization.slice(7) : "";
  if (!expected || !supplied || supplied.length > 4_096) return false;
  return constantTimeEqual(expected, supplied);
}

async function isDashboardAuthorized(request, env) {
  if (await isAuthorized(request, env)) return true;
  const expected = String(env.ADMIN_TOKEN || "").trim();
  const authorization = request.headers.get("Authorization") || "";
  if (!expected || !authorization.startsWith("Basic ")) return false;
  try {
    const decoded = atob(authorization.slice(6));
    const separator = decoded.indexOf(":");
    const username = separator >= 0 ? decoded.slice(0, separator) : "";
    const password = separator >= 0 ? decoded.slice(separator + 1) : "";
    return username === "admin" && password.length <= 4_096 &&
      await constantTimeEqual(expected, password);
  } catch {
    return false;
  }
}

function dashboardUnauthorized() {
  return new Response("Autenticação necessária", {
    status: 401,
    headers: {
      "WWW-Authenticate": 'Basic realm="Clube UOL Monitor", charset="UTF-8"',
      "Cache-Control": "no-store",
    },
  });
}

function freshUrl(value, marker) {
  const url = new URL(value);
  url.searchParams.set(marker, String(Date.now()));
  return url.href;
}

async function fetchHtml(url, marker, fetchImpl = fetch, timeoutMs = 20_000) {
  const response = await fetchImpl(freshUrl(url, marker), {
    headers: {
      "User-Agent": USER_AGENT,
      "Cache-Control": "no-cache, no-store, max-age=0",
      Pragma: "no-cache",
      Accept: "text/html,application/xhtml+xml",
    },
    cf: {
      cacheTtl: 0,
      cacheEverything: false,
    },
    signal: AbortSignal.timeout(Math.min(20_000, Math.max(1_000, Number(timeoutMs) || 20_000))),
  });

  if (!response.ok) throw new Error(`uol_http_${response.status}`);
  const contentType = response.headers.get("content-type") || "";
  if (!contentType.toLowerCase().includes("text/html")) {
    throw new Error("uol_content_type_invalido");
  }
  const contentLength = Number(response.headers.get("content-length") || 0);
  if (contentLength > MAX_HTML_BYTES) throw new Error("uol_html_excede_limite");
  return response;
}

async function drainRewriter(rewriter, response) {
  const transformed = rewriter.transform(response);
  if (transformed.body) {
    await transformed.body.pipeTo(new WritableStream());
  }
}

async function parseListing(response) {
  const cards = [];
  let current = null;
  const selector = "div.beneficio";

  const rewriter = new HTMLRewriter()
    .on(selector, {
      element(element) {
        current = {
          title: "",
          link: "",
          category: cleanText(element.getAttribute("data-categoria")),
          cardImageUrl: "",
          partnerImageUrl: "",
          partnerName: "",
        };
        cards.push(current);
      },
    })
    .on(`${selector} a[href]`, {
      element(element) {
        if (!current || current.link) return;
        current.link = new URL(element.getAttribute("href") || "", BASE_URL).href;
      },
    })
    .on(`${selector} p.titulo`, {
      text(text) {
        if (current && current.title.length < 500) current.title += text.text;
      },
    })
    .on(`${selector} .thumb[data-src]`, {
      element(element) {
        if (!current || current.cardImageUrl) return;
        current.cardImageUrl = new URL(element.getAttribute("data-src") || "", BASE_URL).href;
      },
    })
    .on(`${selector} img[data-src*="/parceiros/"]`, {
      element(element) {
        if (!current || current.partnerImageUrl) return;
        current.partnerImageUrl = new URL(element.getAttribute("data-src") || "", BASE_URL).href;
        current.partnerName = cleanText(element.getAttribute("title"));
      },
    });

  await drainRewriter(rewriter, response);
  return dedupeCards(cards);
}

async function fetchListing(
  fetchImpl = fetch,
  url = LIST_URL,
  marker = "_uol_shadow_ts",
  timeoutMs = 20_000,
) {
  const response = await fetchHtml(url, marker, fetchImpl, timeoutMs);
  return parseListing(response);
}

async function timedCards(fetcher) {
  const startedAt = new Date();
  const cards = await fetcher();
  const completedAt = new Date();
  return {
    cards,
    startedAt: startedAt.toISOString(),
    completedAt: completedAt.toISOString(),
    elapsedMs: completedAt.getTime() - startedAt.getTime(),
  };
}

async function settled(promise) {
  try {
    return { status: "fulfilled", value: await promise };
  } catch (reason) {
    return { status: "rejected", reason };
  }
}

function compactTicketListingCards(cards) {
  return (cards || []).filter(isTicketCampaign).map((card) => ({
    id: String(card.id || ""),
    link: String(card.link || ""),
    previewTitle: String(card.previewTitle || ""),
    category: String(card.category || "campanhasdeingresso"),
    cardImageUrl: String(card.cardImageUrl || ""),
    partnerImageUrl: String(card.partnerImageUrl || ""),
    partnerName: String(card.partnerName || ""),
  }));
}

async function runBounded(items, limit, handler) {
  const values = Array.from(items || []);
  if (!values.length) return [];
  const results = new Array(values.length);
  let cursor = 0;
  const workers = Array.from(
    { length: Math.min(values.length, Math.max(1, Number(limit || 1))) },
    async () => {
      while (cursor < values.length) {
        const index = cursor;
        cursor += 1;
        results[index] = await handler(values[index], index);
      }
    },
  );
  await Promise.all(workers);
  return results;
}

function telegramOfferUrls(message) {
  const urls = [];
  for (const [text, entities] of [
    [String(message?.text || ""), message?.entities],
    [String(message?.caption || ""), message?.caption_entities],
  ]) {
    for (const entity of Array.isArray(entities) ? entities : []) {
      if (entity?.type === "text_link" && entity.url) urls.push(String(entity.url));
      if (entity?.type === "url") {
        urls.push(text.slice(Number(entity.offset || 0), Number(entity.offset || 0) +
          Number(entity.length || 0)));
      }
    }
    urls.push(...text.match(/https:\/\/clube\.uol\.com\.br\/[^\s<>()]+/gi) || []);
  }
  return [...new Set(urls)].filter((value) => {
    try {
      const url = new URL(value);
      return url.protocol === "https:" && url.hostname === "clube.uol.com.br";
    } catch {
      return false;
    }
  });
}

function prepareImmediateListingOffer(card) {
  const detail = {
    title: cleanText(card?.previewTitle),
    validity: "",
    description: "",
    imageUrl: String(card?.cardImageUrl || "").trim(),
  };
  return {
    ...card,
    ...detail,
    quality: evaluateDetailQuality(detail),
    // HTML is only a degraded discovery source. A valid title + public link
    // is enough to notify now; richer detail never gates an expiring offer.
    detailOk: true,
    detailError: "",
    detailElapsedMs: 0,
  };
}


function rowToPublicDecision(row) {
  return {
    id: row.id,
    title: row.title || row.preview_title,
    path: new URL(row.link).pathname,
    category: row.category || "",
    status: row.status,
    detailQuality: row.detail_quality || "",
    descriptionLength: Number(row.description_length || 0),
    detailError: row.detail_error || "",
    detailRepairAttempts: Number(row.detail_repair_attempts || 0),
    detailRepairError: row.detail_repair_error || "",
    detailRepairedAt: row.detail_repaired_at || "",
    firstSeenAt: row.first_seen_at,
    decisionAt: row.decision_at || "",
    wouldSendMain: Boolean(row.would_send_main),
    wouldSendCanal2: Boolean(row.would_send_canal2),
    discardReason: row.discard_reason || "",
    soldOutAt: row.sold_out_at || "",
    restockedAt: row.restocked_at || "",
    mainSent: Boolean(row.main_sent_at),
    canal2Sent: Boolean(row.canal2_sent_at),
    discordSent: Boolean(row.discord_sent_at),
    discordMessageId: String(row.discord_message_id || ""),
    discordOfferMessageId: String(row.discord_image_cache_message_id || ""),
    discordOfferSent: Boolean(row.discord_image_cache_message_id),
    mainMessageId: Number(row.main_message_id || 0),
    mainMessageKind: row.main_message_kind || "",
    telegramImageStrategy: row.telegram_image_strategy || "",
    mainImageUpgradeAttempts: Number(row.main_image_upgrade_attempts || 0),
    mainImageUpgradeError: row.main_image_upgrade_error || "",
    discordImageProxyCached: Boolean(row.discord_image_proxy_url),
    canal2MessageId: Number(row.canal2_message_id || 0),
    mainDeliveryError: row.main_delivery_error || "",
    canal2DeliveryError: row.canal2_delivery_error || "",
    deliveryDeadLetterAt: row.delivery_dead_letter_at || "",
    deliveryDeadLetterReason: row.delivery_dead_letter_reason || "",
    deliveryUnknownAt: row.delivery_unknown_at || "",
    deliveryUnknownTarget: row.delivery_unknown_target || "",
    deliveryQuarantineReason: row.delivery_quarantine_reason || "",
    commentSent: Boolean(row.comment_sent_at),
    commentChunksSent: Number(row.comment_chunks_sent || 0),
    commentDeliveryError: row.comment_delivery_error || "",
    soldOutMainSynced: Boolean(row.main_sold_out_synced_at),
    soldOutCanal2Synced: Boolean(row.canal2_sold_out_synced_at),
    soldOutMainAttempts: Number(row.main_sold_out_attempts || 0),
    soldOutMainError: row.main_sold_out_error || "",
    soldOutCanal2Attempts: Number(row.canal2_sold_out_attempts || 0),
    soldOutCanal2Error: row.canal2_sold_out_error || "",
    ticketProbeNextAt: row.ticket_probe_next_at || "",
    ticketProbeLastAt: row.ticket_probe_last_at || "",
    ticketProbeLastResult: row.ticket_probe_last_result || "",
    ticketProbeGoneCount: Number(row.ticket_probe_gone_count || 0),
    ticketProbeAttempts: Number(row.ticket_probe_attempts || 0),
  };
}

function rowToOffer(row) {
  return {
    id: row.id,
    link: row.link,
    previewTitle: row.preview_title,
    title: row.title,
    category: row.category,
    cardImageUrl: row.card_image_url,
    partnerImageUrl: row.partner_image_url,
    partnerName: row.partner_name,
    imageUrl: row.image_url,
    discordImageProxyUrl: row.discord_image_proxy_url,
    validity: row.validity,
    description: row.description,
    firstSeenAt: row.first_seen_at,
    groupedOffers: parseGroupedOffers(row.group_items_json),
  };
}

const ENRICHMENT_MAX_FAILURES = 10;

function offerRowTouchMinutes(env) {
  return envNumber(env, "OFFER_ROW_LAST_SEEN_TOUCH_MINUTES", 60, 1, 1_440);
}

export class UolTelegramShadow extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.scanInFlight = false;
    this.maintenanceInFlight = false;
    this.mainImageUpgradeInFlight = false;
    this.beeperDeliveryInFlight = false;
    this.operationsDrainInFlight = false;
    this.operationsOutboxLoaded = false;
    this.metadataCache = new Map();
    this.instagramWake = new InstagramWakeQueue(this.metadataValue.bind(this), this.setMetadata.bind(this), env);
    this.runtimeSnapshotCache = new Map();
    // Quando cada chave de metadata foi gravada em disco e o conteúdo (sem carimbos)
    // gravado de cada snapshot runtime:*. Só memória: zera a cada reinício do DO.
    this.metadataPersistedAt = new Map();
    this.runtimeContentPersisted = new Map();
    this.readinessCache = null;
    this.catalogCache = null;
    this.storageContext = new AsyncLocalStorage();
    this.storageUsageReady = false;
    this.instagramStoryInbox = new InstagramStoryInbox(this.sqlExec.bind(this), env, {
      mode: () => this.currentDeliveryMode(),
    });
    this.hunterIntake = new HunterIntakeQueue({
      readState: () => this.metadataValue(HUNTER_METADATA_KEY),
      writeState: value => this.setMetadata(HUNTER_METADATA_KEY, value),
      budgetAllowed: () => this.storageUsageSnapshot().maintenanceAllowed === true,
      processPortal: (payload, event) => this.registerHunterPortal(payload, event),
      processStory: payload => this.instagramStoryInbox.ingest(payload),
      resumeStory: (key, payload) => this.instagramStoryInbox.resume(key, payload),
    });
    this.instagramRelogin = new InstagramRelogin({
      read: key => this.metadataValue(key), write: (key, value) => this.setMetadata(key, value),
    });
    this.hunterAccess = new HunterAccessRegistry({
      readState: () => this.metadataValue(HUNTER_ACCESS_KEY),
      writeState: value => this.setMetadata(HUNTER_ACCESS_KEY, value),
      budgetAllowed: () => this.storageUsageSnapshot().maintenanceAllowed === true,
      env,
    });
    this.storageUsage = {
      day: new Date().toISOString().slice(0, 10),
      rowsRead: 0,
      rowsWritten: 0,
      stageReads: emptyStorageStages(),
      stageWrites: emptyStorageStages(),
      primaryMaxRowsRead: 0,
      primaryEstimatedRowsRead: 0,
      primaryLastCompletedAt: "",
      primaryLastVersionId: "",
      primaryLastRowsRead: 0,
      primaryLastSuccessful: false,
      primaryLastSuccessfulAt: "",
      primaryLastSuccessfulVersionId: "",
      primaryLastSuccessfulRowsRead: 0,
      maintenanceMaxRowsRead: 0,
      maintenanceSkipped: 0,
      ticketProbeCount: 0,
      lastPersistedAt: "",
    };
    ctx.blockConcurrencyWhile(async () => {
      this.migrate();
      initializeInstagramStorySchema(this.sqlExec.bind(this));
      this.loadStorageUsage();
      try {
        this.migrateOperationsTransport();
      } catch {
        // A malformed legacy outbox is normalized on its next load; startup must not fail.
        this.setMetadataIfChanged("ops_health_error", "operations_transport_migration_failed");
      }
    });
  }

  async ingestInstagramStory(payload) {
    return this.instagramStoryInbox.ingest(payload);
  }

  async recordHunterIntake(payload, clientId, proof = null) {
    const receipt = await this.storageContext.run({ stage: "guard" },
      () => {
        if (proof && this.hunterAccess.authenticate(proof) !== clientId) throw new Error("hunter_client_invalid");
        return this.hunterIntake.accept(clientId, payload,
          () => !proof || this.hunterAccess.authenticate(proof) === clientId);
      });
    // Receipt means the observation is durable. Delivery belongs to the server.
    this.ctx.waitUntil(this.drainHunterIntake().catch(() => {
      logEvent("warn", "uol_hunter_drain_failed", { error: "processing_deferred" });
    }));
    return receipt;
  }

  hunterAccessAction(action, proof, body, admin = false) {
    return this.storageContext.run({ stage: "guard" }, () => {
      if (action === "authenticate") return this.hunterAccess.authenticate(proof);
      if (action === "status") return this.hunterAccess.status(proof);
      if (action === "request") return this.hunterAccess.request(proof, body);
      if (action === "config") return this.hunterAccess.config(proof);
      if (action === "account-config") return this.hunterAccess.accountConfig(proof, body);
      if (action === "devices") return this.hunterAccess.list(proof, admin);
      if (action === "decision") return this.hunterAccess.decide(proof, body, admin);
      throw new Error("hunter_access_request_invalid");
    });
  }

  getHunterIntakeStatus(clientId, eventId) {
    return this.storageContext.run({ stage: "guard" },
      () => this.hunterIntake.status(clientId, eventId));
  }

  drainHunterIntake() {
    if (this.hunterDrainInFlight) return this.hunterDrainInFlight;
    return this.storageContext.run({ stage: "guard" }, () => {
      if (!this.storageUsageSnapshot().maintenanceAllowed) return Promise.resolve({ status: "budget_guard" });
      if (!this.hunterIntake.load().pending.some(item => item.nextAt <= Date.now())) {
        return Promise.resolve({ status: "idle" });
      }
      const task = this.withDetachedStorageCycle("hunter", "guard", () => this.hunterIntake.drain())
        .finally(() => { this.hunterDrainInFlight = null; });
      this.hunterDrainInFlight = task;
      return task;
    });
  }

  async registerHunterPortal(payload, event) {
    let [card] = dedupeCards([{ title: payload.title || "Campanha Clube UOL",
      link: payload.link, category: payload.category || "Campanhas de ingressos",
      cardImageUrl: payload.imageUrl || "", partnerImageUrl: "", partnerName: payload.partner || "" }]);
    if (!card) throw new Error("hunter_campaign_invalid");
    const findExisting = () => this.chooseIdentityKeeper(
      (this.findIdentityRowsForCards([card]).get(this.identityLookupKey(card)) || [])
        .filter(row => row.status !== "discarded"));
    let existing = findExisting();
    if (!existing) {
      if (!this.storageUsageSnapshot().maintenanceAllowed) return { persisted: false };
      const confirmed = await this.fetchHunterPortal(payload.link);
      if (confirmed.status === "absent") throw Object.assign(new Error("hunter_campaign_unavailable"), { httpStatus: 410 });
      if (confirmed.status !== "found" || confirmed.card?.link !== payload.link) return { persisted: false };
      if (!this.storageUsageSnapshot().maintenanceAllowed) return { persisted: false };
      card = confirmed.card;
      // Primary discovery may have inserted the campaign during the public GET.
      existing = findExisting();
    }
    if (existing) {
      // A partial phone observation cannot restock a campaign, clear absence or
      // replace newer/richer metadata. Only fill previously missing public data.
      this.sqlExec(`UPDATE offers SET
        card_image_url = CASE WHEN card_image_url = '' THEN ? ELSE card_image_url END,
        image_url = CASE WHEN image_url = '' THEN ? ELSE image_url END,
        partner_name = CASE WHEN partner_name = '' THEN ? ELSE partner_name END
        WHERE id = ? AND ((card_image_url = '' AND ? <> '') OR
          (image_url = '' AND ? <> '') OR (partner_name = '' AND ? <> ''))`,
        card.cardImageUrl, card.cardImageUrl, card.partnerName, existing.id,
        card.cardImageUrl, card.cardImageUrl, card.partnerName);
    } else {
      this.resolveListingCards([card], new Date().toISOString(), "pending_enrichment");
    }
    this.catalogCache = null;
    // Registering presence never treats the rest of the source as absent.
    // The durable primary queue owns enrichment/delivery from here. Do not race
    // its enrichment or drain unrelated destinations from a phone request.
    return { persisted: true };
  }

  fetchHunterPortal(link) {
    return fetchTicketCampaignOffer(link);
  }

  recordInstagramWake(payload, clientId) {
    const receipt = this.instagramWake.enqueue(payload, clientId);
    this.ctx.waitUntil(this.instagramWake.drain().catch(() => {}));
    return receipt;
  }

  getInstagramWakeStatus() {
    return this.instagramWake.status();
  }

  getInstagramStoryStatus(storyId = "", limit = 20) {
    return this.instagramStoryInbox.status(storyId, limit);
  }

  async recordInstagramMonitorHeartbeat(payload) {
    const result = await this.instagramStoryInbox.recordMonitorHeartbeat(payload);
    this.instagramRelogin.recordAccounts(payload.accounts);
    return result;
  }

  // The owner's phone: account states and a renewed login. Never returns cookies.
  instagramAccountsAction(proof, body = null) {
    return this.storageContext.run({ stage: "guard" }, () => {
      this.hunterAccess.owner(proof);
      return body ? this.instagramRelogin.submit(body) : this.instagramRelogin.overview();
    });
  }

  // The Oracle monitor, already authenticated by its ingest token.
  instagramReloginMonitor(body = null) {
    return this.storageContext.run({ stage: "guard" },
      () => body ? this.instagramRelogin.complete(body) : this.instagramRelogin.next());
  }

  ingestStorageUsage(payload) {
    const normalized = normalizeAccountStorageUsage(payload);
    this.rollStorageUsageDay();
    const startedRowsRead = this.storageUsage.rowsRead;
    const previous = this.runtimeSnapshot("account_storage_usage");
    if (previous.day === normalized.day) {
      const before = Date.parse(previous.observedAt || "");
      const next = Date.parse(normalized.observedAt);
      if (next < before || normalized.accountRowsRead < previous.accountRowsRead ||
          normalized.accountRowsWritten < previous.accountRowsWritten ||
          (next === before && (normalized.accountRowsRead !== previous.accountRowsRead ||
            normalized.accountRowsWritten !== previous.accountRowsWritten ||
            (normalized.optionalWorkDeferred === true) !== (previous.optionalWorkDeferred === true) ||
            (normalized.optionalWorkReason || "none") !== (previous.optionalWorkReason || "none")))) {
        throw new Error("storage_usage_out_of_order");
      }
      if (next === before) return { ok: true, accepted: false, budget: this.storageUsageSnapshot() };
    }
    this.setRuntimeSnapshot("account_storage_usage", {
      ...normalized, localRowsWrittenAtReceipt: this.storageUsage.rowsWritten,
      localRowsReadAtReceipt: this.storageUsage.rowsRead,
    });
    // Keep the local baseline and increments aligned across eviction/restart.
    this.completeStorageUsageCycle("metrics", startedRowsRead);
    // New metrics may release an existing deferred maintenance retry early.
    this.accountUsageRevision = normalized.observedAt;
    return { ok: true, accepted: true, budget: this.storageUsageSnapshot() };
  }

  sqlExec(query, ...bindings) {
    const cursor = this.ctx.storage.sql.exec(query, ...bindings);
    if (!this.storageUsageReady) return cursor;
    const context = this.storageContext.getStore();
    if (context?.cycle?.queries) {
      // SQL templates only: bind values and literal contents never enter logs.
      const template = query.replace(/'([^']|'')*'/g, "?").replace(/\b\d+\b/g, "?")
        .replace(/\s+/g, " ").trim();
      let key = 2166136261;
      for (const char of template) key = Math.imul(key ^ char.charCodeAt(0), 16777619);
      const id = (key >>> 0).toString(16);
      const queries = context.cycle.queries;
      const entry = queries.get(id) || { id, stage: context.stage, calls: 0, rowsRead: 0, rowsWritten: 0 };
      if (queries.size < 128 || queries.has(id)) {
        entry.calls += 1;
        queries.set(id, entry);
        return this.trackSqlCursor(cursor, { ...context, queryMetrics: entry });
      }
    }
    return this.trackSqlCursor(cursor, context);
  }

  scheduleTicketAbsenceProbe(offerId, nextAt) {
    this.sqlExec(
      `INSERT INTO ticket_probe_state(
         offer_id, next_at, last_result, gone_count, attempts
       )
       SELECT id, ?, 'listing_absence_pending', 0, 0 FROM offers
       WHERE id = ? AND link LIKE '%/campanhasdeingresso/%'
       ON CONFLICT(offer_id) DO UPDATE SET
         next_at = CASE WHEN ticket_probe_state.next_at = ''
           THEN excluded.next_at ELSE ticket_probe_state.next_at END,
         last_result = CASE WHEN ticket_probe_state.next_at = ''
           THEN excluded.last_result ELSE ticket_probe_state.last_result END,
         gone_count = CASE WHEN ticket_probe_state.next_at = ''
           THEN 0 ELSE ticket_probe_state.gone_count END,
         attempts = CASE WHEN ticket_probe_state.next_at = ''
           THEN 0 ELSE ticket_probe_state.attempts END`,
      normalizeTicketProbeAt(nextAt),
      offerId,
    );
  }

  clearTicketAbsenceProbe(offerId) {
    this.sqlExec(
      `UPDATE ticket_probe_state SET next_at = '',
         last_result = 'available:listing', gone_count = 0, attempts = 0
       WHERE offer_id = ? AND (
         next_at <> '' OR last_result = 'listing_absence_pending' OR
         gone_count <> 0 OR attempts <> 0
       )`,
      offerId,
    );
  }

  trackSqlCursor(cursor, storageContext = this.storageContext.getStore()) {
    let accountedRead = 0;
    let accountedWritten = 0;
    const sync = () => {
      const rowsRead = Number(cursor.rowsRead || 0);
      const rowsWritten = Number(cursor.rowsWritten || 0);
      this.recordStorageUsage(
        Math.max(0, rowsRead - accountedRead),
        Math.max(0, rowsWritten - accountedWritten),
        storageContext,
      );
      accountedRead = rowsRead;
      accountedWritten = rowsWritten;
    };
    const wrapIterator = (iterator) => ({
      next: (...args) => {
        try {
          return iterator.next(...args);
        } finally {
          sync();
        }
      },
      return: (...args) => {
        try {
          return iterator.return ? iterator.return(...args) : { done: true };
        } finally {
          sync();
        }
      },
      throw: (...args) => {
        try {
          if (iterator.throw) return iterator.throw(...args);
          throw args[0];
        } finally {
          sync();
        }
      },
      [Symbol.iterator]() {
        return this;
      },
    });
    sync();
    return new Proxy(cursor, {
      get: (target, property) => {
        if (["toArray", "one", "next"].includes(property)) {
          return (...args) => {
            try {
              return target[property](...args);
            } finally {
              sync();
            }
          };
        }
        if (property === "raw") {
          return (...args) => wrapIterator(target.raw(...args));
        }
        if (property === Symbol.iterator) {
          return () => wrapIterator(target[Symbol.iterator]());
        }
        if (property === "rowsRead" || property === "rowsWritten") sync();
        const value = Reflect.get(target, property, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
  }

  loadStorageUsage() {
    const cursor = this.ctx.storage.sql.exec(
      "SELECT value FROM metadata WHERE key = 'runtime:storage_usage' LIMIT 1",
    );
    const row = cursor.toArray()[0];
    let previous = {};
    try {
      previous = JSON.parse(row?.value || "{}");
    } catch {
      previous = {};
    }
    const day = new Date().toISOString().slice(0, 10);
    if (previous.day === day) {
      this.storageUsage = {
        ...this.storageUsage,
        ...previous,
        day,
        rowsRead: Number(previous.rowsRead || 0) + Number(cursor.rowsRead || 0),
        rowsWritten: Number(previous.rowsWritten || 0),
      };
    } else {
      this.storageUsage.day = day;
      this.storageUsage.rowsRead = Number(cursor.rowsRead || 0);
    }
    this.storageUsageReady = true;
  }

  rollStorageUsageDay(now = new Date()) {
    const day = now.toISOString().slice(0, 10);
    if (this.storageUsage.day === day) return;
    this.storageUsage = {
      day,
      rowsRead: 0,
      rowsWritten: 0,
      stageReads: emptyStorageStages(),
      stageWrites: emptyStorageStages(),
      primaryMaxRowsRead: 0,
      primaryEstimatedRowsRead: 0,
      primaryLastCompletedAt: "",
      primaryLastVersionId: "",
      primaryLastRowsRead: 0,
      primaryLastSuccessful: false,
      primaryLastSuccessfulAt: "",
      primaryLastSuccessfulVersionId: "",
      primaryLastSuccessfulRowsRead: 0,
      maintenanceMaxRowsRead: 0,
      maintenanceSkipped: 0,
      ticketProbeCount: 0,
      lastPersistedAt: "",
    };
  }

  recordStorageUsage(
    rowsRead = 0,
    rowsWritten = 0,
    storageContext = this.storageContext.getStore(),
  ) {
    this.rollStorageUsageDay();
    const normalizedRowsRead = Math.max(0, Number(rowsRead || 0));
    const normalizedRowsWritten = Math.max(0, Number(rowsWritten || 0));
    if (storageContext?.queryMetrics) {
      storageContext.queryMetrics.rowsRead += normalizedRowsRead;
      storageContext.queryMetrics.rowsWritten += normalizedRowsWritten;
    }
    this.storageUsage.rowsRead += normalizedRowsRead;
    this.storageUsage.rowsWritten += normalizedRowsWritten;
    if (storageContext?.stage) {
      this.recordStorageStage(storageContext.stage, normalizedRowsRead, normalizedRowsWritten);
    }
    if (storageContext?.cycle) {
      storageContext.cycle.rowsRead += normalizedRowsRead;
      storageContext.cycle.rowsWritten += normalizedRowsWritten;
    }
  }

  recordStorageStage(stage, rowsRead = 0, rowsWritten = 0) {
    const key = STORAGE_STAGE_NAMES.includes(stage) ? stage : "primary";
    if (!this.storageUsage.stageReads || typeof this.storageUsage.stageReads !== "object") {
      this.storageUsage.stageReads = emptyStorageStages();
    }
    if (!this.storageUsage.stageWrites || typeof this.storageUsage.stageWrites !== "object") {
      this.storageUsage.stageWrites = emptyStorageStages();
    }
    this.storageUsage.stageReads[key] = Number(this.storageUsage.stageReads[key] || 0) +
      Math.max(0, Number(rowsRead || 0));
    this.storageUsage.stageWrites[key] = Number(this.storageUsage.stageWrites[key] || 0) +
      Math.max(0, Number(rowsWritten || 0));
  }

  async withStorageStage(stage, action) {
    const current = this.storageContext.getStore() || {};
    const nextStage = STORAGE_STAGE_NAMES.includes(stage) ? stage : current.stage;
    return this.storageContext.run({ ...current, stage: nextStage }, action);
  }

  async withStorageCycle(kind, action) {
    const current = this.storageContext.getStore();
    if (current?.cycle) return action();
    const stage = kind === "maintenance" ? "maintenanceLedger" : kind === "recovery" ? "html" : "primary";
    const cycle = { kind, rowsRead: 0, rowsWritten: 0, queries: new Map() };
    const started = Date.now();
    return this.storageContext.run({ stage, cycle }, async () => {
      try { return await action(); }
      finally {
        const summary = {
          kind, elapsedMs: Date.now() - started,
          rowsRead: cycle.rowsRead, rowsWritten: cycle.rowsWritten,
          queries: [...cycle.queries.values()].sort((a, b) => b.rowsRead - a.rowsRead).slice(0, 12),
          completedAt: new Date().toISOString(),
        };
        if (kind === "recovery") this.completeStorageUsageCycle(kind, 0);
        if (!this.cycleDiagnostics) this.cycleDiagnostics = {};
        this.cycleDiagnostics[kind] = summary;
        if (!this.lastCycleLog) this.lastCycleLog = {};
        if (Date.now() - (this.lastCycleLog[kind] || 0) >= 60_000) {
          logEvent("info", "uol_storage_cycle", summary);
          this.lastCycleLog[kind] = Date.now();
        }
      }
    });
  }

  withDetachedStorageCycle(kind, stage, action) {
    const context = {
      stage: STORAGE_STAGE_NAMES.includes(stage) ? stage : "primary",
      cycle: { kind, rowsRead: 0, rowsWritten: 0 },
    };
    return this.storageContext.run(context, async () => {
      const startedRowsRead = Number(this.storageUsage.rowsRead || 0);
      try {
        return await action();
      } finally {
        try {
          this.completeStorageUsageCycle(kind, startedRowsRead);
        } catch (error) {
          logEvent("error", "uol_storage_usage_persist_failed", {
            cycle: kind,
            error: sanitizeError(error),
          });
        }
      }
    });
  }

  scheduleDiscordDelivery({
    priorityIds = [],
    rows = [],
    recoveryRows = [],
    source = "scan",
  } = {}) {
    const suppliedRows = [...(Array.isArray(rows) ? rows : []),
      ...(Array.isArray(recoveryRows) ? recoveryRows : [])].filter(
      (row, index, candidates) => row?.id &&
        candidates.findIndex((candidate) => candidate?.id === row.id) === index,
    );
    if (suppliedRows.length === 0) return Promise.resolve({
      mainSent: 0,
      canal2Sent: 0,
      discordSent: 0,
      failed: 0,
      selectedRows: [],
    });
    const task = this.withDetachedStorageCycle(
      "delivery",
      "delivery",
      async () => {
        const result = await this.processDeliveryQueue(new Date(), {
          priorityIds,
          rows: suppliedRows,
          targetNames: ["discord"],
        });
        if (Number(result.discordSent || 0) > 0) {
          const imageUpgrades = await this.withStorageStage(
            "images",
            () => this.upgradeTimedOutMainImages(
              new Date(),
              Math.max(4, Math.min(16, suppliedRows.length)),
            ),
          );
          result.mainImagesUpgraded = Number(imageUpgrades.upgraded || 0);
          result.imageUpgradeFailed = Number(imageUpgrades.failed || 0);
        }
        if (Number(result.discordSent || 0) > 0) {
          const beeper = await this.processCriticalBeeperDeliveryQueue(new Date());
          result.beeperSent = Number(beeper.sent || 0);
          result.beeperFailed = Number(beeper.failed || 0);
        }
        return result;
      },
    ).then((result) => {
      logEvent(result.failed ? "warn" : "info", "uol_telegram_discord_delivery", {
        source,
        discordSent: Number(result.discordSent || 0),
        mainImagesUpgraded: Number(result.mainImagesUpgraded || 0),
        imageUpgradeFailed: Number(result.imageUpgradeFailed || 0),
        failed: Number(result.failed || 0),
        deferred: result.deferred === true,
        deferredReason: String(result.deferredReason || ""),
      });
      return result;
    }).catch((error) => {
      logEvent("error", "uol_telegram_discord_delivery_failed", {
        source,
        error: sanitizeError(error),
      });
      return {
        mainSent: 0,
        canal2Sent: 0,
        discordSent: 0,
        failed: 1,
        selectedRows: [],
        error: sanitizeError(error),
      };
    });
    this.ctx.waitUntil(task);
    return task;
  }

  scheduleCriticalBeeperDelivery(source = "alarm") {
    const now = new Date();
    const configuration = beeperGatewayConfiguration(this.env);
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    if (!this.beeperCriticalDeliveryDue(now, configuration, maxAttempts)) {
      return Promise.resolve({
        sent: 0,
        failed: 0,
        queued: 0,
        blocked: false,
        skipped: true,
      });
    }
    const task = this.withDetachedStorageCycle(
      "delivery",
      "delivery",
      () => this.processCriticalBeeperDeliveryQueue(now),
    ).catch((error) => {
      logEvent("error", "uol_beeper_critical_delivery_failed", {
        source,
        error: sanitizeError(error),
      });
      return { sent: 0, failed: 1, queued: 0, blocked: false };
    });
    this.ctx.waitUntil(task);
    return task;
  }

  storageUsageSnapshot(now = new Date()) {
    this.rollStorageUsageDay(now);
    const limit = envNumber(
      this.env,
      "DURABLE_OBJECT_ROWS_READ_DAILY_LIMIT",
      DURABLE_OBJECT_FREE_ROWS_READ_LIMIT,
      1_000_000,
      100_000_000_000,
    );
    const intervalSeconds = envNumber(this.env, "ALARM_INTERVAL_SECONDS", 30, 10, 3_600);
    const accountSample = this.runtimeSnapshot("account_storage_usage");
    const globalGuardEnabled = this.env.STORAGE_USAGE_GLOBAL_GUARD_ENABLED !== "false";
    const accountRowsRead = globalGuardEnabled && accountSample.day === this.storageUsage.day
      ? Math.max(this.storageUsage.rowsRead, Number(accountSample.accountRowsRead || 0) +
        Math.max(0, this.storageUsage.rowsRead - Number(accountSample.localRowsReadAtReceipt || 0)))
      : this.storageUsage.rowsRead;
    const readBudget = storageReadBudget({
      rowsRead: accountRowsRead,
      primaryEstimatedRowsRead: this.storageUsage.primaryEstimatedRowsRead,
      now, pollIntervalSeconds: intervalSeconds, limit,
      reserveFloor: DURABLE_OBJECT_CRITICAL_READ_RESERVE,
    });
    const writeBudget = storageWriteBudget({
      localRowsWritten: this.storageUsage.rowsWritten,
      sample: globalGuardEnabled ? accountSample : {}, now,
    });
    // Explicit rollback flag; production defaults to fail closed.
    if (!globalGuardEnabled) {
      writeBudget.globalFresh = true;
      writeBudget.writeMaintenanceAllowed = this.storageUsage.rowsWritten < 80_000;
      writeBudget.writeGuardReason = writeBudget.writeMaintenanceAllowed ? "" : "storage_write_budget_guard";
    }
    const optionalWorkDeferred = globalGuardEnabled && accountSample.day === this.storageUsage.day &&
      accountSample.optionalWorkDeferred === true;
    return {
      ...this.storageUsage,
      ...readBudget,
      ...writeBudget,
      localRowsRead: this.storageUsage.rowsRead,
      optionalWorkDeferred,
      optionalWorkReason: optionalWorkDeferred ? accountSample.optionalWorkReason : "none",
      maintenanceAllowed: readBudget.maintenanceAllowed && writeBudget.writeMaintenanceAllowed &&
        !optionalWorkDeferred,
    };
  }

  completeStorageUsageCycle(kind, startedRowsRead, details = {}) {
    this.rollStorageUsageDay();
    // The checkpoint costs 2 rows (row + key index). Persisting it on every
    // 30-second cycle spent ~3k Durable Object writes/day while idle, so it is
    // written at most every STORAGE_USAGE_PERSIST_SECONDS (and at once on a new
    // day or version). An eviction loses at most that window of local counts;
    // the account-wide guard still comes from the collector sample.
    const persistIntervalMs = envNumber(
      this.env, "STORAGE_USAGE_PERSIST_SECONDS", 300, 0, 3_600,
    ) * 1_000;
    const lastPersistedMs = Date.parse(this.storageUsage.lastPersistedAt || "");
    const versionNow = String(details.versionId || this.env.WORKER_VERSION?.id || "").trim();
    const persistDue = !Number.isFinite(lastPersistedMs) ||
      Date.now() - lastPersistedMs >= persistIntervalMs ||
      (kind === "primary" && versionNow &&
        versionNow !== String(this.storageUsage.primaryLastVersionId || "").trim());
    // Checkpoint (when due) and an alarm write. Normal sqlExec already
    // measures affected indexes using cursor.rowsWritten.
    this.recordStorageUsage(2, persistDue ? 3 : 1);
    const context = this.storageContext.getStore();
    const cycleRowsRead = context?.cycle?.kind === kind
      ? Math.max(0, Number(context.cycle.rowsRead || 0))
      : Math.max(
          0,
          Number(this.storageUsage.rowsRead || 0) - Number(startedRowsRead || 0),
        );
    if (kind === "primary") {
      const completedAt = normalizeTicketProbeAt(details.completedAt, new Date());
      const versionId = String(
        details.versionId || this.env.WORKER_VERSION?.id || "",
      ).trim();
      const previousVersionId = String(this.storageUsage.primaryLastVersionId || "").trim();
      const versionChanged = previousVersionId && versionId && previousVersionId !== versionId;
      this.storageUsage.primaryMaxRowsRead = versionChanged
        ? cycleRowsRead
        : Math.max(Number(this.storageUsage.primaryMaxRowsRead || 0), cycleRowsRead);
      this.storageUsage.primaryEstimatedRowsRead = versionChanged
        ? Math.min(512, Math.ceil(cycleRowsRead))
        : rollingReadEstimate(this.storageUsage.primaryEstimatedRowsRead, cycleRowsRead);
      this.storageUsage.primaryLastCompletedAt = completedAt;
      this.storageUsage.primaryLastVersionId = versionId;
      this.storageUsage.primaryLastRowsRead = cycleRowsRead;
      this.storageUsage.primaryLastSuccessful = details.successful === true;
      if (details.successful === true) {
        this.storageUsage.primaryLastSuccessfulAt = completedAt;
        this.storageUsage.primaryLastSuccessfulVersionId = versionId;
        this.storageUsage.primaryLastSuccessfulRowsRead = cycleRowsRead;
      }
    } else if (kind === "maintenance") {
      this.storageUsage.maintenanceMaxRowsRead = Math.max(
        Number(this.storageUsage.maintenanceMaxRowsRead || 0),
        cycleRowsRead,
      );
    }
    if (!persistDue) return cycleRowsRead;
    this.storageUsage.lastPersistedAt = new Date().toISOString();
    const serialized = JSON.stringify(this.storageUsage);
    this.ctx.storage.sql.exec(
      `INSERT INTO metadata(key, value) VALUES ('runtime:storage_usage', ?)
       ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
      serialized,
    );
    this.metadataCache.set("runtime:storage_usage", serialized);
    return cycleRowsRead;
  }

  migrate() {
    this.sqlExec(`
      CREATE TABLE IF NOT EXISTS _sql_schema_migrations (
        id INTEGER PRIMARY KEY,
        applied_at TEXT NOT NULL DEFAULT (datetime('now'))
      );
      CREATE TABLE IF NOT EXISTS metadata (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS offers (
        id TEXT PRIMARY KEY,
        link TEXT NOT NULL,
        preview_title TEXT NOT NULL,
        title TEXT NOT NULL DEFAULT '',
        category TEXT NOT NULL DEFAULT '',
        card_image_url TEXT NOT NULL DEFAULT '',
        partner_image_url TEXT NOT NULL DEFAULT '',
        partner_name TEXT NOT NULL DEFAULT '',
        image_url TEXT NOT NULL DEFAULT '',
        validity TEXT NOT NULL DEFAULT '',
        description TEXT NOT NULL DEFAULT '',
        dedupe_key TEXT NOT NULL DEFAULT '',
        loose_dedupe_key TEXT NOT NULL DEFAULT '',
        first_seen_at TEXT NOT NULL,
        last_seen_at TEXT NOT NULL,
        status TEXT NOT NULL,
        detail_quality TEXT NOT NULL DEFAULT '',
        detail_attempts INTEGER NOT NULL DEFAULT 0,
        detail_error TEXT NOT NULL DEFAULT '',
        decision_at TEXT NOT NULL DEFAULT '',
        would_send_main INTEGER NOT NULL DEFAULT 0,
        would_send_canal2 INTEGER NOT NULL DEFAULT 0,
        discard_reason TEXT NOT NULL DEFAULT '',
        missing_since TEXT NOT NULL DEFAULT '',
        absence_count INTEGER NOT NULL DEFAULT 0,
        sold_out_at TEXT NOT NULL DEFAULT ''
      );
      CREATE INDEX IF NOT EXISTS offers_first_seen_idx ON offers(first_seen_at DESC);
      CREATE INDEX IF NOT EXISTS offers_status_idx ON offers(status, first_seen_at DESC);
      CREATE INDEX IF NOT EXISTS offers_dedupe_idx ON offers(dedupe_key);
      CREATE INDEX IF NOT EXISTS offers_loose_dedupe_idx ON offers(loose_dedupe_key);
      CREATE TABLE IF NOT EXISTS runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        started_at TEXT NOT NULL,
        finished_at TEXT NOT NULL,
        source TEXT NOT NULL,
        outcome TEXT NOT NULL,
        offers_seen INTEGER NOT NULL DEFAULT 0,
        new_offers INTEGER NOT NULL DEFAULT 0,
        enriched INTEGER NOT NULL DEFAULT 0,
        would_send_main INTEGER NOT NULL DEFAULT 0,
        would_send_canal2 INTEGER NOT NULL DEFAULT 0,
        sold_out_detected INTEGER NOT NULL DEFAULT 0,
        error TEXT NOT NULL DEFAULT ''
      );
      CREATE INDEX IF NOT EXISTS runs_started_idx ON runs(started_at DESC);
      INSERT OR IGNORE INTO _sql_schema_migrations (id) VALUES (1);
    `);
    const currentVersion = Number(
      this.sqlExec("SELECT COALESCE(MAX(id), 0) AS version FROM _sql_schema_migrations")
        .one().version || 0,
    );
    if (currentVersion < 2) {
      this.sqlExec(`
        ALTER TABLE offers ADD COLUMN delivery_mode TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN main_message_id INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN main_message_kind TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN main_sent_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN main_delivery_attempts INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN main_delivery_error TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN canal2_message_id INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN canal2_sent_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN canal2_delivery_attempts INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN canal2_delivery_error TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN main_sold_out_synced_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN main_sold_out_attempts INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN main_sold_out_error TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN canal2_sold_out_synced_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN canal2_sold_out_attempts INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN canal2_sold_out_error TEXT NOT NULL DEFAULT '';
        ALTER TABLE runs ADD COLUMN main_sent INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE runs ADD COLUMN canal2_sent INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE runs ADD COLUMN delivery_failed INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE runs ADD COLUMN sold_out_main_edited INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE runs ADD COLUMN sold_out_canal2_edited INTEGER NOT NULL DEFAULT 0;
        INSERT INTO _sql_schema_migrations (id) VALUES (2);
        CREATE INDEX IF NOT EXISTS offers_delivery_idx
          ON offers(status, main_sent_at, canal2_sent_at, first_seen_at);
      `);
    }
    if (currentVersion < 3) {
      this.sqlExec(`
        ALTER TABLE offers ADD COLUMN title_validity_key TEXT NOT NULL DEFAULT '';
        CREATE INDEX IF NOT EXISTS offers_title_validity_idx
          ON offers(title_validity_key, main_sent_at);
        INSERT INTO _sql_schema_migrations (id) VALUES (3);
      `);
    }
    if (currentVersion < 4) {
      this.sqlExec(`
        ALTER TABLE offers ADD COLUMN discord_message_id TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN discord_sent_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN discord_delivery_attempts INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN discord_delivery_error TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN discussion_message_id INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN comment_message_ids TEXT NOT NULL DEFAULT '[]';
        ALTER TABLE offers ADD COLUMN comment_chunks_sent INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN comment_sent_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN comment_delivery_attempts INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN comment_delivery_error TEXT NOT NULL DEFAULT '';
        UPDATE offers
           SET discord_sent_at = main_sent_at
         WHERE main_sent_at <> ''
           AND link LIKE '%/campanhasdeingresso/%';
        INSERT INTO _sql_schema_migrations (id) VALUES (4);
        CREATE INDEX IF NOT EXISTS offers_comment_idx
          ON offers(discussion_message_id, comment_sent_at, first_seen_at);
        CREATE INDEX IF NOT EXISTS offers_discord_idx
          ON offers(discord_sent_at, first_seen_at);
      `);
    }
    if (currentVersion < 5) {
      this.sqlExec(`
        CREATE TABLE IF NOT EXISTS pending_discussion_forwards (
          origin_message_id INTEGER PRIMARY KEY,
          discussion_message_id INTEGER NOT NULL,
          received_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS pending_discussion_received_idx
          ON pending_discussion_forwards(received_at);
        INSERT INTO _sql_schema_migrations (id) VALUES (5);
      `);
    }
    if (currentVersion < 6) {
      this.sqlExec(`
        CREATE TABLE IF NOT EXISTS incidents (
          key TEXT PRIMARY KEY,
          status TEXT NOT NULL,
          severity TEXT NOT NULL,
          summary TEXT NOT NULL,
          details TEXT NOT NULL DEFAULT '',
          first_detected_at TEXT NOT NULL,
          last_detected_at TEXT NOT NULL,
          last_attempted_at TEXT NOT NULL DEFAULT '',
          last_alerted_at TEXT NOT NULL DEFAULT '',
          resolved_at TEXT NOT NULL DEFAULT '',
          occurrence_count INTEGER NOT NULL DEFAULT 1,
          alert_error TEXT NOT NULL DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS incidents_status_idx
          ON incidents(status, last_detected_at DESC);
        INSERT INTO _sql_schema_migrations (id) VALUES (6);
      `);
    }
    if (currentVersion < 7) {
      this.sqlExec(`
        ALTER TABLE offers ADD COLUMN telegram_photo_file_id TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN telegram_photo_file_unique_id TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN telegram_image_strategy TEXT NOT NULL DEFAULT '';
        CREATE TABLE IF NOT EXISTS source_observations (
          offer_key TEXT PRIMARY KEY,
          link TEXT NOT NULL,
          title TEXT NOT NULL DEFAULT '',
          api_first_seen_at TEXT NOT NULL DEFAULT '',
          api_last_seen_at TEXT NOT NULL DEFAULT '',
          listing_first_seen_at TEXT NOT NULL DEFAULT '',
          listing_last_seen_at TEXT NOT NULL DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS source_observations_recent_idx
          ON source_observations(api_last_seen_at, listing_last_seen_at);
        CREATE TABLE IF NOT EXISTS telegram_image_cache (
          image_key TEXT PRIMARY KEY,
          file_id TEXT NOT NULL,
          file_unique_id TEXT NOT NULL DEFAULT '',
          created_at TEXT NOT NULL,
          last_used_at TEXT NOT NULL,
          use_count INTEGER NOT NULL DEFAULT 0,
          failure_count INTEGER NOT NULL DEFAULT 0,
          last_error TEXT NOT NULL DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS telegram_image_cache_used_idx
          ON telegram_image_cache(last_used_at DESC);
        CREATE TABLE IF NOT EXISTS image_strategy_health (
          strategy TEXT PRIMARY KEY,
          state TEXT NOT NULL DEFAULT 'closed',
          consecutive_failures INTEGER NOT NULL DEFAULT 0,
          opened_until TEXT NOT NULL DEFAULT '',
          last_failure_at TEXT NOT NULL DEFAULT '',
          last_success_at TEXT NOT NULL DEFAULT '',
          last_error TEXT NOT NULL DEFAULT ''
        );
        INSERT OR IGNORE INTO image_strategy_health(strategy) VALUES
          ('file_id'), ('remote_url'), ('discord_proxy'), ('upload');
        INSERT INTO _sql_schema_migrations (id) VALUES (7);
      `);
    }
    if (currentVersion < 8) {
      this.sqlExec(`
        UPDATE offers
           SET main_sold_out_attempts = 0
         WHERE status = 'sold_out' AND main_sold_out_synced_at = '';
        UPDATE offers
           SET canal2_sold_out_attempts = 0
         WHERE status = 'sold_out' AND canal2_sold_out_synced_at = '';
        INSERT INTO _sql_schema_migrations (id) VALUES (8);
      `);
    }
    if (currentVersion < 9) {
      this.sqlExec(`
        ALTER TABLE offers ADD COLUMN detail_repair_attempts INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN detail_repair_error TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN detail_repaired_at TEXT NOT NULL DEFAULT '';
        INSERT INTO _sql_schema_migrations (id) VALUES (9);
        CREATE INDEX IF NOT EXISTS offers_detail_repair_idx
          ON offers(detail_repaired_at, detail_repair_attempts, first_seen_at);
      `);
    }
    if (currentVersion < 10) {
      this.sqlExec(`
        ALTER TABLE offers ADD COLUMN delivery_generation INTEGER NOT NULL DEFAULT 1;
        ALTER TABLE offers ADD COLUMN main_delivery_next_attempt_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN main_delivery_in_flight_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN canal2_delivery_next_attempt_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN canal2_delivery_in_flight_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN discord_delivery_next_attempt_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN discord_delivery_in_flight_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN comment_delivery_next_attempt_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN comment_delivery_in_flight_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN comment_delivery_unknown_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN delivery_dead_letter_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN delivery_dead_letter_reason TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN delivery_unknown_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN delivery_unknown_target TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN delivery_quarantine_reason TEXT NOT NULL DEFAULT '';
        INSERT OR IGNORE INTO metadata(key, value) VALUES ('delivery_mode_generation', '1');
        INSERT INTO _sql_schema_migrations (id) VALUES (10);
        CREATE INDEX IF NOT EXISTS offers_delivery_retry_idx
          ON offers(status, delivery_generation, first_seen_at);
      `);
    }
    if (currentVersion < 11) {
      this.sqlExec(`
        ALTER TABLE offers ADD COLUMN status_before_sold_out TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN restocked_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN main_restock_synced_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN canal2_restock_synced_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN main_restock_attempts INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN canal2_restock_attempts INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN main_restock_error TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN canal2_restock_error TEXT NOT NULL DEFAULT '';
        INSERT INTO _sql_schema_migrations (id) VALUES (11);
      `);
    }
    if (currentVersion < 12) {
      this.sqlExec(`
        ALTER TABLE offers ADD COLUMN main_delivery_unknown_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN canal2_delivery_unknown_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN discord_delivery_unknown_at TEXT NOT NULL DEFAULT '';
        UPDATE offers SET main_delivery_unknown_at = delivery_unknown_at
         WHERE delivery_unknown_target = 'main' AND delivery_unknown_at <> '';
        UPDATE offers SET canal2_delivery_unknown_at = delivery_unknown_at
         WHERE delivery_unknown_target = 'canal2' AND delivery_unknown_at <> '';
        UPDATE offers SET discord_delivery_unknown_at = delivery_unknown_at
         WHERE delivery_unknown_target = 'discord' AND delivery_unknown_at <> '';
        INSERT INTO _sql_schema_migrations (id) VALUES (12);
      `);
    }
    if (currentVersion < 13) {
      this.sqlExec(`
        ALTER TABLE offers ADD COLUMN main_sold_out_next_attempt_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN canal2_sold_out_next_attempt_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN main_restock_next_attempt_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN canal2_restock_next_attempt_at TEXT NOT NULL DEFAULT '';
        INSERT INTO _sql_schema_migrations (id) VALUES (13);
        CREATE INDEX IF NOT EXISTS offers_restock_retry_idx
          ON offers(status, restocked_at, main_restock_next_attempt_at,
                    canal2_restock_next_attempt_at);
      `);
    }
    if (currentVersion < 14) {
      this.sqlExec(`
        ALTER TABLE offers ADD COLUMN main_image_upgrade_attempts INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN main_image_upgrade_next_attempt_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN main_image_upgrade_error TEXT NOT NULL DEFAULT '';
        INSERT INTO _sql_schema_migrations (id) VALUES (14);
        CREATE INDEX IF NOT EXISTS offers_main_image_upgrade_idx
          ON offers(telegram_image_strategy, main_image_upgrade_next_attempt_at,
                    main_image_upgrade_attempts, first_seen_at);
      `);
    }
    if (currentVersion < 15) {
      this.sqlExec(`
        CREATE TABLE IF NOT EXISTS offer_identity_aliases (
          alias TEXT NOT NULL,
          offer_id TEXT NOT NULL,
          first_seen_at TEXT NOT NULL,
          PRIMARY KEY(alias, offer_id)
        );
        CREATE INDEX IF NOT EXISTS offer_identity_aliases_offer_idx
          ON offer_identity_aliases(offer_id);
        CREATE INDEX IF NOT EXISTS offers_main_unknown_due_idx
          ON offers(main_delivery_unknown_at, main_delivery_attempts)
          WHERE main_sent_at = '';
        INSERT OR IGNORE INTO offer_identity_aliases(alias, offer_id, first_seen_at)
          SELECT 'id:' || id, id, first_seen_at FROM offers;
        INSERT INTO _sql_schema_migrations (id) VALUES (15);
      `);
    }
    if (currentVersion < 16) {
      this.sqlExec(`
        UPDATE offers SET
          main_sold_out_synced_at = COALESCE(
            NULLIF(sold_out_at, ''), strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
          ),
          main_sold_out_error = '', main_sold_out_next_attempt_at = ''
        WHERE main_sold_out_synced_at = ''
          AND lower(main_sold_out_error) LIKE '%message to edit not found%';
        UPDATE offers SET
          canal2_sold_out_synced_at = COALESCE(
            NULLIF(sold_out_at, ''), strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
          ),
          canal2_sold_out_error = '', canal2_sold_out_next_attempt_at = ''
        WHERE canal2_sold_out_synced_at = ''
          AND lower(canal2_sold_out_error) LIKE '%message to edit not found%';
        UPDATE offers SET
          main_restock_attempts = 0, main_restock_error = '',
          main_restock_next_attempt_at = ''
        WHERE status = 'restocked_pending_sync'
          AND lower(main_restock_error) LIKE '%message to edit not found%';
        UPDATE offers SET
          canal2_restock_attempts = 0, canal2_restock_error = '',
          canal2_restock_next_attempt_at = ''
        WHERE status = 'restocked_pending_sync'
          AND lower(canal2_restock_error) LIKE '%message to edit not found%';
        UPDATE incidents SET
          status = 'resolved', resolved_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now'),
          last_attempted_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), alert_error = ''
        WHERE status = 'active' AND key IN (
          SELECT 'delivery-queue:' || id || ':main_sold_out'
          FROM offers WHERE main_sold_out_synced_at <> ''
          UNION
          SELECT 'delivery-queue:' || id || ':canal2_sold_out'
          FROM offers WHERE canal2_sold_out_synced_at <> ''
        );
        INSERT INTO _sql_schema_migrations (id) VALUES (16);
      `);
    }
    if (currentVersion < 17) {
      this.sqlExec(`
        ALTER TABLE offers ADD COLUMN discord_image_proxy_url TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN discord_image_cache_message_id TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN discord_image_cache_attempts INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE offers ADD COLUMN discord_image_cache_next_attempt_at TEXT NOT NULL DEFAULT '';
        ALTER TABLE offers ADD COLUMN discord_image_cache_error TEXT NOT NULL DEFAULT '';
        UPDATE offers SET
          would_send_canal2 = 1, status = 'partial_delivery',
          canal2_delivery_attempts = 0, canal2_delivery_error = '',
          canal2_delivery_in_flight_at = '', canal2_delivery_next_attempt_at = '',
          canal2_delivery_unknown_at = '', delivery_dead_letter_at = '',
          delivery_dead_letter_reason = '', delivery_unknown_at = '',
          delivery_unknown_target = '', delivery_quarantine_reason = ''
        WHERE link LIKE '%/campanhasdeingresso/%'
          AND would_send_main = 1 AND main_sent_at <> '' AND canal2_sent_at = ''
          AND first_seen_at >= '2026-08-03T19:30:00.000Z';
        UPDATE offers SET
          telegram_image_strategy = 'text_timeout',
          main_image_upgrade_attempts = 0,
          main_image_upgrade_next_attempt_at = '', main_image_upgrade_error = ''
        WHERE main_sent_at <> '' AND main_message_kind = 'text'
          AND first_seen_at >= '2026-08-03T19:30:00.000Z'
          AND COALESCE(NULLIF(image_url, ''), NULLIF(card_image_url, ''),
                       partner_image_url) <> '';
        CREATE INDEX IF NOT EXISTS offers_discord_image_cache_idx
          ON offers(discord_image_proxy_url, discord_image_cache_next_attempt_at,
                    discord_image_cache_attempts, first_seen_at);
        INSERT INTO _sql_schema_migrations (id) VALUES (17);
      `);
    }
    if (currentVersion < 18) {
      this.sqlExec(`
        CREATE TABLE IF NOT EXISTS discord_availability_sync (
          offer_id TEXT PRIMARY KEY,
          sold_out_synced_at TEXT NOT NULL DEFAULT '',
          sold_out_attempts INTEGER NOT NULL DEFAULT 0,
          sold_out_error TEXT NOT NULL DEFAULT '',
          sold_out_next_attempt_at TEXT NOT NULL DEFAULT '',
          restock_synced_at TEXT NOT NULL DEFAULT '',
          restock_attempts INTEGER NOT NULL DEFAULT 0,
          restock_error TEXT NOT NULL DEFAULT '',
          restock_next_attempt_at TEXT NOT NULL DEFAULT ''
        );
        UPDATE offers SET discord_image_cache_attempts = 10
         WHERE link NOT LIKE '%/campanhasdeingresso/%'
           AND discord_image_cache_message_id = '';
        INSERT OR IGNORE INTO discord_availability_sync(
          offer_id, restock_synced_at
        ) SELECT id, restocked_at FROM offers WHERE restocked_at <> '';
        CREATE INDEX IF NOT EXISTS offers_discord_feed_idx
          ON offers(discord_image_cache_message_id, discord_image_cache_next_attempt_at,
                    discord_image_cache_attempts, first_seen_at);
        INSERT INTO _sql_schema_migrations (id) VALUES (18);
      `);
    }
    if (currentVersion < 19) {
      this.sqlExec(`
        CREATE TABLE IF NOT EXISTS ticket_probe_state (
          offer_id TEXT PRIMARY KEY,
          next_at TEXT NOT NULL DEFAULT '',
          last_at TEXT NOT NULL DEFAULT '',
          last_result TEXT NOT NULL DEFAULT '',
          gone_count INTEGER NOT NULL DEFAULT 0,
          attempts INTEGER NOT NULL DEFAULT 0
        );
        INSERT OR IGNORE INTO ticket_probe_state(offer_id, next_at)
        SELECT id, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+60 seconds')
        FROM offers
        WHERE status IN ('delivered', 'partial_delivery')
          AND sold_out_at = ''
          AND main_sent_at <> ''
          AND link LIKE '%/campanhasdeingresso/%'
          AND first_seen_at >= strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 day');
        CREATE INDEX IF NOT EXISTS ticket_probe_due_idx
          ON ticket_probe_state(next_at, attempts, offer_id);
        INSERT INTO _sql_schema_migrations (id) VALUES (19);
      `);
    }
    if (currentVersion < 20) {
      this.sqlExec(`
        CREATE TABLE IF NOT EXISTS delivery_events (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          dedupe_key TEXT NOT NULL UNIQUE,
          offer_id TEXT NOT NULL,
          target TEXT NOT NULL,
          operation TEXT NOT NULL,
          state TEXT NOT NULL,
          attempt INTEGER NOT NULL DEFAULT 0,
          generation INTEGER NOT NULL DEFAULT 1,
          occurred_at TEXT NOT NULL,
          external_id TEXT NOT NULL DEFAULT '',
          error TEXT NOT NULL DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS delivery_events_offer_idx
          ON delivery_events(offer_id, occurred_at DESC, id DESC);
        CREATE INDEX IF NOT EXISTS delivery_events_state_idx
          ON delivery_events(state, occurred_at DESC, id DESC);
        INSERT OR IGNORE INTO delivery_events(
          dedupe_key, offer_id, target, operation, state, attempt, generation,
          occurred_at, external_id, error
        )
        SELECT id || '|main|snapshot|' || main_delivery_attempts || '|' ||
               delivery_generation || '|' ||
               CASE WHEN main_sent_at <> '' THEN 'sent'
                    WHEN main_delivery_unknown_at <> '' THEN 'unknown'
                    ELSE 'failed' END,
               id, 'main', 'snapshot',
               CASE WHEN main_sent_at <> '' THEN 'sent'
                    WHEN main_delivery_unknown_at <> '' THEN 'unknown'
                    ELSE 'failed' END,
               main_delivery_attempts, delivery_generation,
               COALESCE(NULLIF(main_sent_at, ''), NULLIF(main_delivery_unknown_at, ''), first_seen_at),
               CAST(main_message_id AS TEXT), main_delivery_error
        FROM offers
        WHERE main_sent_at <> '' OR main_delivery_unknown_at <> '' OR main_delivery_error <> ''
        UNION ALL
        SELECT id || '|canal2|snapshot|' || canal2_delivery_attempts || '|' ||
               delivery_generation || '|' ||
               CASE WHEN canal2_sent_at <> '' THEN 'sent'
                    WHEN canal2_delivery_unknown_at <> '' THEN 'unknown'
                    ELSE 'failed' END,
               id, 'canal2', 'snapshot',
               CASE WHEN canal2_sent_at <> '' THEN 'sent'
                    WHEN canal2_delivery_unknown_at <> '' THEN 'unknown'
                    ELSE 'failed' END,
               canal2_delivery_attempts, delivery_generation,
               COALESCE(NULLIF(canal2_sent_at, ''), NULLIF(canal2_delivery_unknown_at, ''), first_seen_at),
               CAST(canal2_message_id AS TEXT), canal2_delivery_error
        FROM offers
        WHERE canal2_sent_at <> '' OR canal2_delivery_unknown_at <> '' OR canal2_delivery_error <> ''
        UNION ALL
        SELECT id || '|discord|snapshot|' || discord_delivery_attempts || '|' ||
               delivery_generation || '|' ||
               CASE WHEN discord_sent_at <> '' THEN 'sent'
                    WHEN discord_delivery_unknown_at <> '' THEN 'unknown'
                    ELSE 'failed' END,
               id, 'discord', 'snapshot',
               CASE WHEN discord_sent_at <> '' THEN 'sent'
                    WHEN discord_delivery_unknown_at <> '' THEN 'unknown'
                    ELSE 'failed' END,
               discord_delivery_attempts, delivery_generation,
               COALESCE(NULLIF(discord_sent_at, ''), NULLIF(discord_delivery_unknown_at, ''), first_seen_at),
               discord_message_id, discord_delivery_error
        FROM offers
        WHERE discord_sent_at <> '' OR discord_delivery_unknown_at <> '' OR discord_delivery_error <> ''
        UNION ALL
        SELECT id || '|comment|snapshot|' || comment_delivery_attempts || '|' ||
               delivery_generation || '|' ||
               CASE WHEN comment_sent_at <> '' THEN 'sent'
                    WHEN comment_delivery_unknown_at <> '' THEN 'unknown'
                    ELSE 'failed' END,
               id, 'comment', 'snapshot',
               CASE WHEN comment_sent_at <> '' THEN 'sent'
                    WHEN comment_delivery_unknown_at <> '' THEN 'unknown'
                    ELSE 'failed' END,
               comment_delivery_attempts, delivery_generation,
               COALESCE(NULLIF(comment_sent_at, ''), NULLIF(comment_delivery_unknown_at, ''), first_seen_at),
               CAST(discussion_message_id AS TEXT), comment_delivery_error
        FROM offers
        WHERE comment_sent_at <> '' OR comment_delivery_unknown_at <> '' OR comment_delivery_error <> '';
        INSERT INTO _sql_schema_migrations (id) VALUES (20);
      `);
    }
    if (currentVersion < 21) {
      this.sqlExec(`
        CREATE INDEX IF NOT EXISTS offers_comment_inflight_v21
          ON offers(delivery_generation, comment_delivery_in_flight_at)
          WHERE comment_delivery_in_flight_at <> ''
            AND comment_sent_at = ''
            AND comment_delivery_unknown_at = '';
        CREATE INDEX IF NOT EXISTS offers_comment_due_v21
          ON offers(delivery_generation, comment_delivery_next_attempt_at, first_seen_at)
          WHERE discussion_message_id > 0
            AND comment_sent_at = ''
            AND comment_delivery_in_flight_at = ''
            AND comment_delivery_unknown_at = ''
            AND status NOT IN (
              'discarded', 'delivery_quarantined', 'shadow_candidate',
              'baseline', 'shadow_sold_out'
            );
        DROP INDEX IF EXISTS ticket_probe_due_idx;
        UPDATE ticket_probe_state
          SET next_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
          WHERE next_at > '' AND (
            next_at NOT GLOB '????-??-??T??:??:??*Z' OR
            length(next_at) NOT BETWEEN 20 AND 24 OR
            julianday(next_at) IS NULL
          );
        CREATE INDEX IF NOT EXISTS ticket_probe_due_v21
          ON ticket_probe_state(next_at, attempts, offer_id)
          WHERE next_at > '';
        INSERT OR IGNORE INTO discord_availability_sync(offer_id)
          SELECT id FROM offers
          WHERE status = 'sold_out' OR restocked_at <> '';
        CREATE INDEX IF NOT EXISTS discord_avail_sold_due_v21
          ON discord_availability_sync(
            sold_out_next_attempt_at, sold_out_attempts, offer_id
          ) WHERE sold_out_synced_at = '';
        CREATE INDEX IF NOT EXISTS discord_avail_restock_due_v21
          ON discord_availability_sync(
            restock_next_attempt_at, restock_attempts, offer_id
          ) WHERE restock_synced_at = '';
        INSERT INTO _sql_schema_migrations (id) VALUES (21);
      `);
    }
    if (currentVersion < 22) {
      this.sqlExec(`
        CREATE INDEX IF NOT EXISTS offers_soldout_main_due_v22
          ON offers(
            sold_out_at, main_sold_out_attempts,
            main_sold_out_next_attempt_at, id
          ) WHERE status = 'sold_out'
            AND main_message_id > 0
            AND main_sold_out_synced_at = '';
        CREATE INDEX IF NOT EXISTS offers_soldout_canal2_due_v22
          ON offers(
            sold_out_at, canal2_sold_out_attempts,
            canal2_sold_out_next_attempt_at, id
          ) WHERE status = 'sold_out'
            AND main_message_id > 0
            AND would_send_canal2 = 1
            AND canal2_message_id > 0
            AND canal2_sold_out_synced_at = '';
        CREATE INDEX IF NOT EXISTS offers_restock_main_due_v22
          ON offers(
            restocked_at, main_restock_attempts,
            main_restock_next_attempt_at, id
          ) WHERE status = 'restocked_pending_sync'
            AND main_message_id > 0
            AND main_restock_synced_at = '';
        CREATE INDEX IF NOT EXISTS offers_restock_canal2_due_v22
          ON offers(
            restocked_at, canal2_restock_attempts,
            canal2_restock_next_attempt_at, id
          ) WHERE status = 'restocked_pending_sync'
            AND would_send_canal2 = 1
            AND canal2_message_id > 0
            AND canal2_restock_synced_at = '';
        CREATE INDEX IF NOT EXISTS offers_restock_finalize_v22
          ON offers(restocked_at, id)
          WHERE status = 'restocked_pending_sync'
            AND main_restock_synced_at <> '';
        INSERT INTO _sql_schema_migrations (id) VALUES (22);
      `);
    }
    if (currentVersion < 23) {
      this.sqlExec(`
        CREATE TABLE IF NOT EXISTS beeper_delivery_queue (
          offer_id TEXT PRIMARY KEY,
          attempts INTEGER NOT NULL DEFAULT 0,
          next_attempt_at TEXT NOT NULL DEFAULT '',
          in_flight_at TEXT NOT NULL DEFAULT '',
          sent_at TEXT NOT NULL DEFAULT '',
          last_error TEXT NOT NULL DEFAULT '',
          pending_message_id TEXT NOT NULL DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS beeper_delivery_due_v23
          ON beeper_delivery_queue(next_attempt_at, attempts, offer_id)
          WHERE sent_at = '' AND in_flight_at = '';
        INSERT INTO _sql_schema_migrations (id) VALUES (23);
      `);
    }
    if (currentVersion < 24) {
      this.sqlExec(`
        DELETE FROM beeper_delivery_queue
         WHERE sent_at = ''
           AND NOT EXISTS (
             SELECT 1 FROM offers
              WHERE offers.id = beeper_delivery_queue.offer_id
                AND (
                  lower(offers.link) LIKE '%/campanhasdeingresso/%' OR
                  lower(offers.category) LIKE '%campanhasdeingresso%'
                )
           );
        CREATE INDEX IF NOT EXISTS beeper_delivery_inflight_v24
          ON beeper_delivery_queue(in_flight_at, offer_id)
          WHERE sent_at = '' AND in_flight_at <> '';
        INSERT INTO _sql_schema_migrations (id) VALUES (24);
      `);
    }
    if (currentVersion < 25) {
      this.sqlExec(`
        CREATE INDEX IF NOT EXISTS offers_discord_image_cache_due_v25
          ON offers(
            discord_image_cache_next_attempt_at,
            discord_image_cache_attempts,
            first_seen_at DESC,
            id
          ) WHERE would_send_main = 1
            AND link NOT LIKE '%/campanhasdeingresso/%'
            AND discord_image_cache_message_id = ''
            AND discord_image_proxy_url = ''
            AND status NOT IN (
              'baseline', 'discarded', 'shadow_sold_out', 'sold_out'
            );
        CREATE INDEX IF NOT EXISTS offers_main_image_upgrade_due_v25
          ON offers(
            main_image_upgrade_next_attempt_at,
            main_image_upgrade_attempts,
            first_seen_at DESC,
            id
          ) WHERE telegram_image_strategy = 'text_timeout'
            AND main_message_kind = 'text'
            AND main_message_id > 0
            AND COALESCE(
              NULLIF(telegram_photo_file_id, ''), NULLIF(image_url, ''),
              NULLIF(card_image_url, ''), partner_image_url
            ) <> '';
        CREATE INDEX IF NOT EXISTS beeper_delivery_pending_v25
          ON beeper_delivery_queue(offer_id)
          WHERE sent_at = '';
        DROP INDEX IF EXISTS offers_main_image_upgrade_idx;
        DROP INDEX IF EXISTS offers_discord_image_cache_idx;
        DROP INDEX IF EXISTS offers_discord_feed_idx;
        INSERT INTO _sql_schema_migrations (id) VALUES (25);
      `);
    }
    if (currentVersion < 26) {
      this.sqlExec(`
        CREATE INDEX IF NOT EXISTS offers_link_first_seen_v26
          ON offers(link, first_seen_at, id);
        INSERT INTO _sql_schema_migrations (id) VALUES (26);
      `);
    }
    if (currentVersion < 27) {
      this.sqlExec(`
        CREATE TABLE IF NOT EXISTS offer_availability_events (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          offer_id TEXT NOT NULL,
          kind TEXT NOT NULL CHECK (kind IN ('sold_out', 'restocked')),
          occurred_at TEXT NOT NULL,
          UNIQUE (offer_id, kind, occurred_at)
        );
        CREATE INDEX IF NOT EXISTS offer_availability_events_recent_v27
          ON offer_availability_events(occurred_at DESC, id DESC);
        CREATE TRIGGER IF NOT EXISTS offer_availability_sold_out_v27
          AFTER UPDATE OF sold_out_at, status ON offers
          WHEN NEW.sold_out_at <> ''
            AND NEW.sold_out_at <> OLD.sold_out_at
            AND NEW.status IN ('sold_out', 'shadow_sold_out')
          BEGIN
            INSERT OR IGNORE INTO offer_availability_events(offer_id, kind, occurred_at)
              VALUES (NEW.id, 'sold_out', NEW.sold_out_at);
          END;
        CREATE TRIGGER IF NOT EXISTS offer_availability_restocked_v27
          AFTER UPDATE OF restocked_at, status ON offers
          WHEN NEW.restocked_at <> ''
            AND NEW.restocked_at <> OLD.restocked_at
            AND OLD.status IN ('sold_out', 'shadow_sold_out')
          BEGIN
            INSERT OR IGNORE INTO offer_availability_events(offer_id, kind, occurred_at)
              VALUES (NEW.id, 'restocked', NEW.restocked_at);
          END;
        INSERT INTO _sql_schema_migrations (id) VALUES (27);
      `);
    }
    if (currentVersion < 28) {
      this.sqlExec(`
        ALTER TABLE offers ADD COLUMN group_items_json TEXT NOT NULL DEFAULT '';
        INSERT INTO _sql_schema_migrations (id) VALUES (28);
      `);
    }
    if (currentVersion < 29) {
      // No query plan uses these four indexes (checked with EXPLAIN QUERY PLAN
      // against every offers query), yet every insert and every update of their
      // columns paid one Durable Object row write each.
      this.sqlExec(`
        DROP INDEX IF EXISTS offers_comment_idx;
        DROP INDEX IF EXISTS offers_discord_idx;
        DROP INDEX IF EXISTS offers_detail_repair_idx;
        DROP INDEX IF EXISTS offers_main_unknown_due_idx;
        INSERT INTO _sql_schema_migrations (id) VALUES (29);
      `);
    }
  }

  metadataValue(key) {
    if (this.metadataCache.has(key)) return this.metadataCache.get(key);
    const rows = this.sqlExec("SELECT value FROM metadata WHERE key = ?", key)
      .toArray();
    const value = rows[0]?.value || "";
    this.metadataCache.set(key, value);
    return value;
  }

  setMetadata(key, value) {
    const normalized = String(value || "");
    this.sqlExec(
      `INSERT INTO metadata(key, value) VALUES (?, ?)
       ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
      key,
      normalized,
    );
    this.metadataCache.set(key, normalized);
    this.metadataPersistedAt.set(key, Date.now());
  }

  // Carimbo de tempo: fica na memória e vai ao disco no máximo a cada
  // RUNTIME_STAMP_PERSIST_SECONDS (padrão 300). 10/12/2026: metade das linhas
  // gravadas pelo DO eram carimbos regravados a cada ciclo de 30 s. Depois de
  // um reinício o valor lido do disco pode estar até esse intervalo atrasado.
  setMetadataLazy(key, value, now = Date.now()) {
    const normalized = String(value || "");
    const persistedAt = this.metadataPersistedAt.get(key);
    const intervalMs = envNumber(this.env, "RUNTIME_STAMP_PERSIST_SECONDS", 300, 0, 3_600) * 1_000;
    if (persistedAt !== undefined && now - persistedAt < intervalMs) {
      this.metadataCache.set(key, normalized);
      return false;
    }
    this.setMetadata(key, normalized);
    return true;
  }

  // Folga para um carimbo lido do disco: logo depois de um reinício do DO, antes
  // da primeira gravação desta instância, o valor pode estar até
  // RUNTIME_STAMP_PERSIST_SECONDS atrasado (setMetadataLazy). Com a instância
  // aquecida a folga é zero, então um bot travado continua sendo detectado igual.
  diskStampSlackMs(key) {
    if (this.metadataPersistedAt.has(key)) return 0;
    return envNumber(this.env, "RUNTIME_STAMP_PERSIST_SECONDS", 300, 0, 3_600) * 1_000;
  }

  // Snapshot runtime:*: conteúdo novo vai ao disco na hora; se só mudaram
  // carimbos (chaves terminadas em At/Ms), segue a regra de setMetadataLazy.
  persistRuntimeMetadata(key, snapshot) {
    const content = runtimeContentSignature(snapshot);
    const serialized = JSON.stringify(snapshot);
    if (this.runtimeContentPersisted.get(key) === content) this.setMetadataLazy(key, serialized);
    else this.setMetadata(key, serialized);
    this.runtimeContentPersisted.set(key, content);
  }

  setMetadataIfChanged(key, value) {
    const normalized = String(value || "");
    if (this.metadataValue(key) === normalized) return false;
    this.setMetadata(key, normalized);
    return true;
  }

  recordDeliveryLedgerEvent(event) {
    try {
      const recorded = writeDeliveryEvent(this.sqlExec.bind(this), event);
      if (recorded) {
        trimDeliveryEvents(this.sqlExec.bind(this), event.offerId, 240);
      }
      return recorded;
    } catch (error) {
      // O ledger is observabilidade auxiliar: uma falha nele nunca pode
      // interromper a entrega já confirmada ou transformar um resultado em
      // retry duplicado.
      logEvent("warn", "uol_delivery_ledger_write_failed", {
        error: sanitizeError(error),
      });
      return false;
    }
  }

  runtimeSnapshot(name) {
    if (this.runtimeSnapshotCache.has(name)) return this.runtimeSnapshotCache.get(name);
    if (name === "api" || name === "ticket_listing") {
      const critical = parseRuntimeSnapshot(this.metadataValue("runtime:critical_sources"));
      const nested = name === "api" ? critical.api : critical.ticketListing;
      if (nested && typeof nested === "object") {
        this.runtimeSnapshotCache.set("critical_sources", critical);
        this.runtimeSnapshotCache.set(name, nested);
        return nested;
      }
    }
    const snapshot = parseRuntimeSnapshot(this.metadataValue(`runtime:${name}`));
    this.runtimeSnapshotCache.set(name, snapshot);
    return snapshot;
  }

  setRuntimeSnapshot(name, snapshot) {
    const normalized = snapshot && typeof snapshot === "object" ? snapshot : {};
    this.persistRuntimeMetadata(`runtime:${name}`, normalized);
    this.runtimeSnapshotCache.set(name, normalized);
  }

  setStableRuntimeSnapshot(name, snapshot, timestampKey = "lastCheckedAt") {
    const previous = parseRuntimeSnapshot(this.metadataValue(`runtime:${name}`));
    const comparable = value => {
      const { [timestampKey]: ignored, ...content } = value;
      return JSON.stringify(content);
    };
    const changed = comparable(previous) !== comparable(snapshot);
    if (changed || shouldTouchObservation(previous[timestampKey], snapshot[timestampKey], 15)) {
      this.setRuntimeSnapshot(name, snapshot);
      return true;
    }
    // Live diagnostics retain current freshness, while restarts use the last
    // durable checkpoint (at most 15 minutes old).
    this.runtimeSnapshotCache.set(name, snapshot);
    return false;
  }

  setCriticalSourceSnapshot({ api = {}, ticketListing = {} } = {}) {
    const normalized = {
      api: api && typeof api === "object" ? api : {},
      ticketListing: ticketListing && typeof ticketListing === "object"
        ? ticketListing
        : {},
    };
    this.persistRuntimeMetadata("runtime:critical_sources", normalized);
    this.runtimeSnapshotCache.set("critical_sources", normalized);
    this.runtimeSnapshotCache.set("api", normalized.api);
    this.runtimeSnapshotCache.set("ticket_listing", normalized.ticketListing);
  }

  freshTicketListingCards(now = new Date(), maxAgeSeconds = 45) {
    const snapshot = this.runtimeSnapshot("ticket_listing");
    const successAt = Date.parse(String(snapshot.lastSuccessAt || ""));
    const nowMs = now instanceof Date ? now.getTime() : Date.parse(String(now || ""));
    const ageMs = nowMs - successAt;
    if (
      snapshot.lastError || !Array.isArray(snapshot.cards) || !snapshot.cards.length ||
      !Number.isFinite(successAt) || !Number.isFinite(nowMs) || ageMs < 0 ||
      ageMs > Math.max(1, Number(maxAgeSeconds) || 45) * 1_000
    ) return [];
    return compactTicketListingCards(snapshot.cards);
  }

  async ticketListingForMaintenance(now = new Date(), fetchImpl = fetch) {
    const cards = this.freshTicketListingCards(now, 45);
    if (cards.length) {
      const snapshot = this.runtimeSnapshot("ticket_listing");
      const completedAt = String(snapshot.lastSuccessAt || now.toISOString());
      return {
        status: "fulfilled",
        value: {
          cards,
          startedAt: completedAt,
          completedAt,
          elapsedMs: Number(snapshot.lastElapsedMs || 0),
          reused: true,
        },
      };
    }
    return settled(timedCards(
      () => fetchListing(fetchImpl, TICKET_LIST_URL, "_uol_ticket_listing_ts"),
    ));
  }

  runtimeValue(name, key, legacyKey = "") {
    const value = this.runtimeSnapshot(name)[key];
    if (value !== undefined && value !== null) return String(value);
    return legacyKey ? this.metadataValue(legacyKey) : "";
  }

  recordSourceCards(source, cards, observedAt) {
    if (source !== "api" && source !== "listing") return;
    const firstColumn = source === "api" ? "api_first_seen_at" : "listing_first_seen_at";
    const lastColumn = source === "api" ? "api_last_seen_at" : "listing_last_seen_at";
    const touchMinutes = envNumber(this.env, "OFFER_LAST_SEEN_TOUCH_MINUTES", 15, 1, 1_440);
    for (const card of cards.filter(isTicketCampaign)) {
      const previous = this.sqlExec(
        `SELECT link, title, ${lastColumn} AS last_seen_at
         FROM source_observations WHERE offer_key = ? LIMIT 1`,
        card.id,
      ).toArray()[0];
      const contentChanged = previous && (
        String(previous.link || "") !== String(card.link || "") ||
        (card.previewTitle && String(previous.title || "") !== String(card.previewTitle))
      );
      if (
        previous && !contentChanged &&
        !shouldTouchObservation(previous.last_seen_at, observedAt, touchMinutes)
      ) continue;
      this.sqlExec(
        `INSERT INTO source_observations(
           offer_key, link, title, ${firstColumn}, ${lastColumn}
         ) VALUES (?, ?, ?, ?, ?)
         ON CONFLICT(offer_key) DO UPDATE SET
           link = excluded.link,
           title = CASE WHEN excluded.title <> '' THEN excluded.title ELSE source_observations.title END,
           ${firstColumn} = CASE
             WHEN source_observations.${firstColumn} = '' OR
                  excluded.${firstColumn} < source_observations.${firstColumn}
               THEN excluded.${firstColumn}
             ELSE source_observations.${firstColumn}
           END,
           ${lastColumn} = excluded.${lastColumn}`,
        card.id,
        card.link,
        card.previewTitle,
        observedAt,
        observedAt,
      );
    }
  }

  updateSourceHealth({
    listingResult,
    ticketListingResult,
    apiResult,
    mainListingCards,
    ticketListingCards,
    apiCards,
    now,
  }) {
    const previous = this.runtimeSnapshot("source_health");
    const mainListingSucceeded = listingResult.status === "fulfilled";
    const ticketListingSucceeded = ticketListingResult.status === "fulfilled";
    const listingSucceeded = mainListingSucceeded && ticketListingSucceeded;
    const apiSuccessAt = Date.parse(apiResult.successAt || "");
    const apiSucceeded = apiResult.status === "fulfilled" && apiCards.length > 0 &&
      Number.isFinite(apiSuccessAt) && apiSuccessAt <= Date.now() &&
      Date.now() - apiSuccessAt <= 120_000;
    const minimum = envNumber(this.env, "MIN_HEALTHY_LISTING_OFFERS", 5, 1, 48);
    const mainListingHealthy = mainListingSucceeded && mainListingCards.length >= minimum;
    const ticketListingHealthy = ticketListingSucceeded;
    const listingHealthy = mainListingHealthy && ticketListingHealthy;
    const previousMainCount = Number(
      previous.mainListingPreviousCount ?? this.metadataValue("main_listing_previous_count") ?? 0,
    );
    const previousTicketCount = Number(
      previous.ticketListingPreviousCount ?? this.metadataValue("ticket_listing_previous_count") ?? 0,
    );
    const mainSharpDrop = mainListingSucceeded && previousMainCount >= 10 &&
      mainListingCards.length < Math.ceil(previousMainCount * 0.5);
    const ticketSharpDrop = ticketListingSucceeded && previousTicketCount >= 3 &&
      ticketListingCards.length < Math.ceil(previousTicketCount * 0.5);
    const listingFailureStreak = listingHealthy
      ? 0
      : Number(previous.listingFailureStreak ?? this.metadataValue("listing_failure_streak") ?? 0) + 1;
    const sharpDrop = mainSharpDrop || ticketSharpDrop;
    const listingDropStreak = sharpDrop
      ? Number(previous.listingDropStreak ?? this.metadataValue("listing_drop_streak") ?? 0) + 1
      : 0;
    const listingCards = mergeOfferCards(ticketListingCards, mainListingCards);
    const comparison = compareOfferSources(apiCards, listingCards);
    const divergent = listingSucceeded && apiSucceeded && comparison.apiTickets > 0 &&
      comparison.listingTickets > 0 && comparison.matchedApi === 0;
    const sourceDivergenceStreak = divergent
      ? Number(previous.sourceDivergenceStreak ?? this.metadataValue("source_divergence_streak") ?? 0) + 1
      : 0;
    const signature = sourceSnapshotSignature(listingCards);
    const previousSignature = previous.listingSnapshotSignature ??
      this.metadataValue("listing_snapshot_signature");
    this.setRuntimeSnapshot("source_health", {
      listingPreviousCount: listingCards.length,
      mainListingPreviousCount: mainListingCards.length,
      ticketListingPreviousCount: ticketListingCards.length,
      listingFailureStreak,
      listingDropStreak,
      sourceDivergenceStreak,
      sourceLastComparison: comparison,
      listingSnapshotSignature: signature,
      listingSnapshotChangedAt: signature && signature !== previousSignature
        ? now.toISOString()
        : previous.listingSnapshotChangedAt || this.metadataValue("listing_snapshot_changed_at"),
      fullSourceSuccessAt: listingHealthy && apiSucceeded
        ? new Date(apiSuccessAt).toISOString()
        : previous.fullSourceSuccessAt || this.metadataValue("full_source_success_at"),
    });
    return {
      comparison,
      mainListingHealthy,
      ticketListingHealthy,
      mainSharpDrop,
      ticketSharpDrop,
    };
  }

  getSourceComparison() {
    const cutoff = new Date(Date.now() - 30 * 86_400_000).toISOString();
    const rows = this.sqlExec(
      `SELECT offer_key, title, api_first_seen_at, listing_first_seen_at
       FROM source_observations
       WHERE link LIKE '%/campanhasdeingresso/%'
         AND (api_last_seen_at >= ? OR listing_last_seen_at >= ?)
       ORDER BY MAX(api_first_seen_at, listing_first_seen_at) DESC
       LIMIT 200`,
      cutoff,
      cutoff,
    ).toArray();
    const sourceHealth = this.runtimeSnapshot("source_health");
    let current = sourceHealth.sourceLastComparison || {};
    if (!Object.keys(current).length) {
      current = parseRuntimeSnapshot(this.metadataValue("source_last_comparison"));
    }
    return {
      ...summarizeSourceComparison(rows),
      current,
      listingFailureStreak: Number(
        sourceHealth.listingFailureStreak ?? this.metadataValue("listing_failure_streak") ?? 0,
      ),
      listingDropStreak: Number(
        sourceHealth.listingDropStreak ?? this.metadataValue("listing_drop_streak") ?? 0,
      ),
      divergenceStreak: Number(
        sourceHealth.sourceDivergenceStreak ?? this.metadataValue("source_divergence_streak") ?? 0,
      ),
      fullSuccessAt: sourceHealth.fullSourceSuccessAt || this.metadataValue("full_source_success_at"),
      listingSnapshotChangedAt: sourceHealth.listingSnapshotChangedAt ||
        this.metadataValue("listing_snapshot_changed_at"),
    };
  }

  imageCacheKey(offer) {
    return String(
      offer?.imageUrl || offer?.cardImageUrl || offer?.partnerImageUrl || "",
    ).trim().slice(0, 1_500);
  }

  cachedTelegramPhoto(imageKey) {
    if (!imageKey) return null;
    return this.sqlExec(
      "SELECT file_id, file_unique_id FROM telegram_image_cache WHERE image_key = ? LIMIT 1",
      imageKey,
    ).toArray()[0] || null;
  }

  imageStrategyAvailability(now = new Date()) {
    const result = { file_id: true, remote_url: true, discord_proxy: true, upload: true };
    const rows = this.sqlExec("SELECT strategy, state, opened_until FROM image_strategy_health")
      .toArray();
    for (const row of rows) {
      const openedUntil = Date.parse(row.opened_until || "");
      if (row.state === "open" && Number.isFinite(openedUntil) && openedUntil > now.getTime()) {
        result[row.strategy] = false;
      } else if (row.state === "open") {
        this.sqlExec(
          "UPDATE image_strategy_health SET state = 'half_open' WHERE strategy = ?",
          row.strategy,
        );
      }
    }
    return result;
  }

  recordImageDelivery(offerId, imageKey, delivery, now = new Date()) {
    const nowIso = now.toISOString();
    const threshold = envNumber(this.env, "IMAGE_CIRCUIT_FAILURE_THRESHOLD", 3, 2, 20);
    const defaultCooldownMinutes = envNumber(this.env, "IMAGE_CIRCUIT_COOLDOWN_MINUTES", 10, 1, 120);
    const remoteUrlCooldownMinutes = envNumber(this.env, "IMAGE_REMOTE_URL_COOLDOWN_MINUTES", 360, 1, 1440);
    for (const attempt of delivery.imageAttempts || []) {
      const cooldownMinutes = imageCircuitCooldownMinutes(attempt.strategy, {
        defaultMinutes: defaultCooldownMinutes, remoteUrlMinutes: remoteUrlCooldownMinutes,
      });
      const row = this.sqlExec(
        "SELECT consecutive_failures FROM image_strategy_health WHERE strategy = ?",
        attempt.strategy,
      ).toArray()[0];
      const next = nextImageCircuitState({
        consecutiveFailures: Number(row?.consecutive_failures || 0),
      }, attempt, { now, threshold, cooldownMinutes });
      if (attempt.ok) {
        this.sqlExec(
          `UPDATE image_strategy_health SET state = 'closed', consecutive_failures = 0,
             opened_until = '', last_success_at = ?, last_error = '' WHERE strategy = ?`,
          nowIso,
          attempt.strategy,
        );
        continue;
      }
      this.sqlExec(
        `UPDATE image_strategy_health SET state = ?, consecutive_failures = ?,
           opened_until = ?, last_failure_at = ?, last_error = ? WHERE strategy = ?`,
        next.state,
        next.consecutiveFailures,
        next.openedUntil,
        nowIso,
        sanitizeError(attempt.error),
        attempt.strategy,
      );
      if (attempt.strategy === "file_id" && imageKey) {
        this.sqlExec(
          "DELETE FROM telegram_image_cache WHERE image_key = ?",
          imageKey,
        );
      }
    }
    if (delivery.photoFileId && imageKey) {
      this.sqlExec(
        `INSERT INTO telegram_image_cache(
           image_key, file_id, file_unique_id, created_at, last_used_at, use_count
         ) VALUES (?, ?, ?, ?, ?, 1)
         ON CONFLICT(image_key) DO UPDATE SET
           file_id = excluded.file_id, file_unique_id = excluded.file_unique_id,
           last_used_at = excluded.last_used_at, use_count = telegram_image_cache.use_count + 1,
           failure_count = 0, last_error = ''`,
        imageKey,
        delivery.photoFileId,
        delivery.photoFileUniqueId || "",
        nowIso,
        nowIso,
      );
    }
    this.sqlExec(
      `UPDATE offers SET telegram_photo_file_id = ?, telegram_photo_file_unique_id = ?,
         telegram_image_strategy = ? WHERE id = ?`,
      delivery.photoFileId || "",
      delivery.photoFileUniqueId || "",
      delivery.imageStrategy || "",
      offerId,
    );
  }

  telegramOfferWithImageState(offer, overrides = {}) {
    const imageKey = this.imageCacheKey(offer);
    const cached = this.cachedTelegramPhoto(imageKey);
    return {
      imageKey,
      offer: {
        ...offer,
        ...overrides,
        telegramPhotoFileId: cached?.file_id || "",
        imageStrategies: this.imageStrategyAvailability(),
      },
    };
  }

  async discordImageProxyForOffer(row, offer) {
    const storedProxy = String(row?.discord_image_proxy_url || "").trim();
    if (storedProxy) return storedProxy;

    const usesImageCache = !isTicketCampaign(offer);
    let messageId = String(
      usesImageCache ? row?.discord_image_cache_message_id : row?.discord_message_id,
    ).trim();
    let webhookUrl = String(
      usesImageCache
        ? this.env.DISCORD_IMAGE_CACHE_WEBHOOK_URL
        : this.env.DISCORD_WEBHOOK_URL,
    ).trim();
    let proxyUrl = "";
    let cacheMessageId = String(row?.discord_image_cache_message_id || "").trim();

    if (usesImageCache) {
      if (!webhookUrl) return "";
      if (!messageId) {
        const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
        if (Number(row?.discord_image_cache_attempts || 0) >= maxAttempts) return "";
        const cached = await cacheDiscordOfferImage(this.env, offer);
        messageId = cached.messageId;
        cacheMessageId = cached.messageId;
        proxyUrl = cached.imageProxyUrl;
      }
    }

    if (!proxyUrl && messageId) {
      proxyUrl = await getDiscordMessageImageProxy(
        this.env,
        messageId,
        fetch,
        webhookUrl,
      );
    }
    if (!proxyUrl) throw new Error("discord_image_proxy_missing");

    this.sqlExec(
      `UPDATE offers SET discord_image_proxy_url = ?,
         discord_image_cache_message_id = CASE WHEN ? <> '' THEN ?
           ELSE discord_image_cache_message_id END,
         discord_image_cache_error = '', discord_image_cache_next_attempt_at = ''
       WHERE id = ?`,
      proxyUrl,
      cacheMessageId,
      cacheMessageId,
      row.id,
    );
    return proxyUrl;
  }

  async enrichDiscordOfferForCard(offer) {
    if (isTicketCampaign(offer)) return offer;
    if (cleanText(offer?.description) || cleanText(offer?.validity)) return offer;
    const detail = await fetchDiscordOfferDetail(offer);
    return mergeDiscordOfferDetail(offer, detail);
  }

  async primePendingDiscordImageCache(now = new Date(), limit = 2) {
    if (!discordConfiguration(this.env).imageCacheConfigured) {
      return { primed: 0, failed: 0 };
    }
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    const rows = this.sqlExec(
      `SELECT * FROM offers INDEXED BY offers_discord_image_cache_due_v25
       WHERE would_send_main = 1
         AND link NOT LIKE '%/campanhasdeingresso/%'
         AND discord_image_cache_message_id = ''
         AND discord_image_proxy_url = ''
         AND status NOT IN ('baseline', 'discarded', 'shadow_sold_out', 'sold_out')
         AND discord_image_cache_attempts < ?
         AND discord_image_cache_next_attempt_at <= ?
       ORDER BY first_seen_at DESC LIMIT ?`,
      maxAttempts,
      now.toISOString(),
      Math.max(1, Math.min(16, Number(limit || 4))),
    ).toArray();
    let primed = 0;
    let failed = 0;
    for (const row of rows) {
      const attempts = Number(row.discord_image_cache_attempts || 0) + 1;
      try {
        const offer = await this.enrichDiscordOfferForCard(rowToOffer(row));
        const cached = await cacheDiscordOfferImage(this.env, offer);
        this.sqlExec(
          `UPDATE offers SET discord_image_cache_attempts = ?,
             discord_image_cache_message_id = ?,
             discord_image_proxy_url = COALESCE(NULLIF(?, ''), discord_image_proxy_url),
             discord_image_cache_error = '', discord_image_cache_next_attempt_at = ''
           WHERE id = ?`,
          attempts,
          cached.messageId,
          cached.imageProxyUrl || "",
          row.id,
        );
        primed += 1;
      } catch (error) {
        this.sqlExec(
          `UPDATE offers SET discord_image_cache_attempts = ?,
             discord_image_cache_error = ?, discord_image_cache_next_attempt_at = ?
           WHERE id = ?`,
          attempts,
          sanitizeError(error),
          deliveryRetryAt(error, attempts, now),
          row.id,
        );
        failed += 1;
      }
    }
    return { primed, failed };
  }

  async upgradeTimedOutMainImages(now = new Date(), limit = 4) {
    if (this.mainImageUpgradeInFlight) {
      return { upgraded: 0, failed: 0, skipped: true };
    }
    this.mainImageUpgradeInFlight = true;
    try {
      if (this.currentDeliveryMode() !== "live") return { upgraded: 0, failed: 0 };
      const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
      const rows = this.sqlExec(
        `SELECT * FROM offers INDEXED BY offers_main_image_upgrade_due_v25
         WHERE telegram_image_strategy = 'text_timeout'
           AND main_message_kind = 'text'
           AND main_message_id > 0
           AND main_image_upgrade_attempts < ?
           AND COALESCE(NULLIF(telegram_photo_file_id, ''), NULLIF(image_url, ''),
                        NULLIF(card_image_url, ''), partner_image_url) <> ''
           AND main_image_upgrade_next_attempt_at <= ?
         ORDER BY CASE
           WHEN discord_image_proxy_url <> '' THEN 0
           WHEN discord_message_id <> '' THEN 1
           ELSE 2
         END, first_seen_at DESC
         LIMIT ?`,
        maxAttempts,
        now.toISOString(),
        Math.max(1, Math.min(16, Number(limit || 4))),
      ).toArray().filter((row) => lateImageUpgradeDue(row, now, maxAttempts));
      let upgraded = 0;
      let failed = 0;

      for (const row of rows) {
        const attempts = Number(row.main_image_upgrade_attempts || 0) + 1;
        const originalOffer = rowToOffer(row);
        const telegramState = this.telegramOfferWithImageState(originalOffer);
        let deliveryOffer = telegramState.offer;
        let usedDiscordProxy = false;
        try {
          const proxyUrl = await this.discordImageProxyForOffer(row, originalOffer);
          if (proxyUrl) {
            deliveryOffer = {
              ...telegramState.offer,
              imageUrl: proxyUrl,
              telegramImageRemoteStrategy: "discord_proxy",
            };
            usedDiscordProxy = true;
          }
        } catch (error) {
          logEvent("warn", "uol_discord_image_proxy_unavailable", {
            offerId: row.id,
            error: sanitizeError(error),
          });
        }
        try {
          let result;
          try {
            result = await editMainOfferMedia(this.env, {
              messageId: Number(row.main_message_id),
              offer: deliveryOffer,
              telegramPhotoFileId: telegramState.offer.telegramPhotoFileId,
            });
          } catch (proxyError) {
            if (!usedDiscordProxy) throw proxyError;
            this.sqlExec(
              "UPDATE offers SET discord_image_proxy_url = '' WHERE id = ?",
              row.id,
            );
            result = await editMainOfferMedia(this.env, {
              messageId: Number(row.main_message_id),
              offer: telegramState.offer,
              telegramPhotoFileId: telegramState.offer.telegramPhotoFileId,
            });
          }
          this.recordImageDelivery(row.id, telegramState.imageKey, result, now);
          this.sqlExec(
            `UPDATE offers SET main_message_kind = 'photo',
               main_image_upgrade_attempts = ?, main_image_upgrade_next_attempt_at = '',
               main_image_upgrade_error = '' WHERE id = ?`,
            attempts,
            row.id,
          );
          upgraded += 1;
        } catch (error) {
          const message = sanitizeError(error);
          if (message.toLowerCase().includes("message is not modified")) {
            this.sqlExec(
              `UPDATE offers SET main_message_kind = 'photo',
                 telegram_image_strategy = 'edit_confirmed_not_modified',
                 main_image_upgrade_attempts = ?, main_image_upgrade_next_attempt_at = '',
                 main_image_upgrade_error = '' WHERE id = ?`,
              attempts,
              row.id,
            );
            upgraded += 1;
            continue;
          }
          this.sqlExec(
            `UPDATE offers SET main_image_upgrade_attempts = ?,
               main_image_upgrade_next_attempt_at = ?, main_image_upgrade_error = ?
             WHERE id = ?`,
            attempts,
            deliveryRetryAt(error, attempts, now),
            `${isAmbiguousDeliveryError(error) ? "ambiguous:" : ""}${message}`.slice(0, 240),
            row.id,
          );
          failed += 1;
        }
      }
      return { upgraded, failed };
    } finally {
      this.mainImageUpgradeInFlight = false;
    }
  }

  getImageDeliveryHealth() {
    const now = Date.now();
    const strategies = this.sqlExec(
      `SELECT strategy, state, consecutive_failures, opened_until,
              last_failure_at, last_success_at, last_error
       FROM image_strategy_health ORDER BY strategy`,
    ).toArray().map((row) => ({
      ...row,
      state: row.state === "open" && Date.parse(row.opened_until || "") <= now
        ? "half_open"
        : row.state,
    }));
    const cache = this.sqlExec(
      "SELECT COUNT(*) AS count, COALESCE(SUM(use_count), 0) AS uses FROM telegram_image_cache",
    ).one();
    const delivery = this.sqlExec(
      `SELECT
         SUM(CASE WHEN main_sent_at <> '' AND main_message_kind = 'photo' THEN 1 ELSE 0 END)
           AS photo_sent,
         SUM(CASE WHEN main_sent_at <> '' AND main_message_kind = 'text' THEN 1 ELSE 0 END)
           AS text_sent,
         SUM(CASE WHEN main_sent_at <> '' AND main_message_kind = 'text'
                   AND telegram_image_strategy = 'text_timeout'
                  THEN 1 ELSE 0 END) AS pending_upgrade,
         SUM(CASE WHEN discord_image_proxy_url <> '' THEN 1 ELSE 0 END) AS proxy_cached
       FROM offers`,
    ).one();
    return {
      cacheEntries: Number(cache.count || 0),
      cacheUses: Number(cache.uses || 0),
      photoSent: Number(delivery.photo_sent || 0),
      textSent: Number(delivery.text_sent || 0),
      pendingUpgrade: Number(delivery.pending_upgrade || 0),
      discordProxyCached: Number(delivery.proxy_cached || 0),
      strategies,
    };
  }

  async fetchAllApi() {
    return fetchOffersFromApi(this.env, fetch);
  }

  fetchTicketCode(code) {
    return fetchTicketCodeOffer(code);
  }

  // Hidden (Story-only) campaigns are found only by probing codes, so this is
  // not optional maintenance: it keeps running while other optional work waits
  // for the account quota, and stops only near the real daily write limit.
  // On 10/12/2026 the optional-work guard paused it for 19 h and an Ivete
  // Sangalo campaign (qde) was never announced.
  ticketCodeDiscoveryBudgetAllowed() {
    const usage = this.storageUsageSnapshot();
    const ceiling = envNumber(this.env, "TICKET_CODE_DISCOVERY_WRITE_CEILING", 95_000, 0, 100_000);
    return usage.primaryAllowed !== false && Number(usage.accountRowsWritten || 0) < ceiling;
  }

  scheduleTicketCodeDiscovery() {
    if (this.env.TICKET_CODE_DISCOVERY_ENABLED !== "true" ||
        !this.ticketCodeDiscoveryBudgetAllowed() || !this.metadataValue("initialized_at")) return;
    if (this.ticketCodeDiscoveryInFlight) return this.ticketCodeDiscoveryInFlight;
    const previous = this.runtimeSnapshot("ticket_code_discovery");
    const anchors = [...(this.runtimeSnapshot("api").codeAnchors || []),
      ...(this.runtimeSnapshot("ticket_listing").cards || [])];
    const plan = planTicketCodeScan(previous, buildTicketCodeCandidates(anchors), Date.now());
    if (!plan && !unresolvedTicketCodeEntries(previous).length) return;
    const task = this.storageContext.run(undefined, () => this.withStorageCycle("recovery", async () => {
      let snapshot = previous;
      if (plan) {
        // Persist allowance and retry deadline before starting any network I/O.
        this.setRuntimeSnapshot("ticket_code_discovery", plan.state);
        const results = await runBounded(plan.selected, 2, async code => {
          try { return await this.fetchTicketCode(code); }
          catch { return { status: "unknown", reason: "fetch_failed", requests: 2 }; }
        });
        const completedAt = Date.now();
        for (const result of results) {
          if (result.status === "found" && result.card) result.fingerprint = await ticketCodeCardFingerprint(result.card);
        }
        snapshot = recordTicketCodeResults(plan.state, plan.selected, results, completedAt);
        this.setRuntimeSnapshot("ticket_code_discovery", snapshot);
      }
      // Keep verified cards durable until existing enrichment/delivery queues
      // have accepted them, including recovery after a process restart.
      const unresolved = unresolvedTicketCodeEntries(snapshot);
      const cards = unresolved.map(entry => entry.card);
      let inserted = 0;
      if (cards.length) {
        const present = new Set(cards.flatMap(card => offerIdentityKeys(card.link)));
        const resolution = this.resolveListingCards(cards, new Date().toISOString(), "pending_enrichment", {
          availabilityIdentityKeys: present, restockIdentityKeys: present,
        });
        inserted = resolution.inserted;
        for (const entry of unresolved) {
          const resolved = resolution.cards.find(card => card.link === entry.card.link);
          if (resolved?.id) {
            entry.resolvedId = resolved.id;
            entry.resolvedFingerprint = entry.fingerprint;
            entry.resolvedAvailabilityEpoch = Number(entry.availabilityEpoch || 0);
          }
        }
        this.setRuntimeSnapshot("ticket_code_discovery", snapshot);
        const cardsById = new Map(resolution.cards.map(card => [card.id, card]));
        await this.processPending(cardsById, new Date(), { priorityIds: resolution.insertedIds });
        const delivered = await this.withStorageStage("delivery", () => this.processDeliveryQueue(new Date(), {
          priorityIds: resolution.insertedIds, waitForMainImage: true, targetNames: ["main", "canal2"],
        }));
        this.scheduleDiscordDelivery({ rows: delivered.selectedRows,
          recoveryRows: delivered.recentSecondaryRows, source: "ticket-code-discovery" });
        this.scheduleCriticalBeeperDelivery("ticket-code-discovery");
      }
      logEvent("info", "uol_ticket_code_discovery", { attempted: snapshot.attempted,
        found: snapshot.found, newOffers: inserted, requestsUsed: snapshot.requestsUsed,
        error: snapshot.lastError });
    })).catch(() => {
      logEvent("warn", "uol_ticket_code_discovery_failed", { error: "discovery_processing_failed" });
    }).finally(() => { this.ticketCodeDiscoveryInFlight = null; });
    this.ticketCodeDiscoveryInFlight = task;
    this.ctx.waitUntil(task);
    return task;
  }

  scheduleMainSourceRecovery() {
    if (!this.storageUsageSnapshot().maintenanceAllowed) return;
    if (this.mainRecoveryInFlight) return this.mainRecoveryInFlight;
    const task = this.storageContext.run(undefined, () => this.withStorageCycle("recovery", async () => {
      const result = await this.fetchMainListingShared();
      if (!result.cards.length) return;
      const fingerprint = await buildApiSnapshotFingerprint(result.cards);
      if (fingerprint === this.metadataValue("runtime:recovery_snapshot_fingerprint")) return;
      const initialized = Boolean(this.metadataValue("initialized_at"));
      const resolution = this.resolveListingCards(result.cards, result.completedAt,
        initialized ? "pending_enrichment" : "baseline");
      if (!initialized) this.setMetadata("initialized_at", result.completedAt);
      if (initialized) {
        const cards = new Map(resolution.cards.map((card) => [card.id, card]));
        for (let offset = 0; offset < resolution.insertedIds.length; offset += SQLITE_BOUND_PARAMETER_CHUNK) {
          await this.processPending(cards, new Date(), {
            priorityIds: resolution.insertedIds.slice(offset, offset + SQLITE_BOUND_PARAMETER_CHUNK),
          });
        }
        const delivered = await this.withStorageStage("delivery", () => this.processDeliveryQueue(new Date(), {
          priorityIds: resolution.insertedIds, waitForMainImage: true, targetNames: ["main", "canal2"],
        }));
        this.scheduleDiscordDelivery({ rows: delivered.selectedRows, recoveryRows: delivered.recentSecondaryRows, source: "source-recovery" });
        this.scheduleCriticalBeeperDelivery("source-recovery");
      }
      this.setMetadata("runtime:recovery_snapshot_fingerprint", fingerprint);
      // Recovery records presence only; complete periodic snapshots own absence.
    })).catch((error) => {
      logEvent("warn", "uol_source_recovery_failed", { error: sanitizeError(error) });
    }).finally(() => { this.mainRecoveryInFlight = null; });
    this.mainRecoveryInFlight = task;
    this.ctx.waitUntil(task);
    return task;
  }

  async fetchMainListingShared({ maxAgeMs = 0 } = {}) {
    if (this.mainListingInFlight) return this.mainListingInFlight;
    const cached = this.mainListingResult;
    if (maxAgeMs > 0 && cached && Date.now() - Date.parse(cached.completedAt) <= maxAgeMs) return cached;
    this.mainListingInFlight = timedCards(() => fetchListing(fetch, LIST_URL, "_uol_main_shared_ts", 10_000));
    try {
      const result = await this.mainListingInFlight;
      this.mainListingResult = result;
      return result;
    } finally { this.mainListingInFlight = null; }
  }

  async fetchTicketListing(fetchImpl = fetch) {
    return fetchListing(fetchImpl, TICKET_LIST_URL, "_uol_ticket_critical_ts", 10_000);
  }

  currentDeliveryMode() {
    const override = this.metadataValue("delivery_mode_override");
    if (override === "live" || override === "shadow") return override;
    return deliveryMode(this.env);
  }

  currentDeliveryGeneration() {
    return Math.max(1, Number(this.metadataValue("delivery_mode_generation") || 1));
  }

  setDeliveryMode(mode) {
    const normalized = String(mode || "").trim().toLowerCase();
    if (normalized !== "live" && normalized !== "shadow") {
      throw new Error("delivery_mode_invalid");
    }
    const previous = this.currentDeliveryMode();
    if (previous === normalized) {
      return {
        ok: true,
        mode: normalized,
        generation: this.currentDeliveryGeneration(),
        quarantined: 0,
      };
    }
    const generation = this.currentDeliveryGeneration() + 1;
    this.setMetadata("delivery_mode_override", normalized);
    this.setMetadata("delivery_mode_generation", generation);
    let quarantined = 0;
    if (normalized === "shadow") {
      const result = this.sqlExec(
        `UPDATE offers
         SET status = 'delivery_quarantined',
             delivery_quarantine_reason = 'mode_changed_to_shadow'
         WHERE status IN (
           'delivery_pending', 'partial_delivery', 'delivery_blocked_configuration',
           'delivery_dead_letter', 'delivery_unknown'
         )
         RETURNING id`,
      ).toArray();
      quarantined = result.length;
    }
    return {
      ok: true,
      mode: normalized,
      generation,
      quarantined,
    };
  }

  // Madrugada (QUIET_HOURS_BRT, padrão 0-6): sem oferta nos últimos 30 min e sem
  // entrega recente pendente, o próximo alarme vai para daqui a
  // QUIET_INTERVAL_SECONDS (padrão 1 h), nunca depois do fim da janela. Se algo
  // aparecer, o ciclo seguinte volta a 30 s. O rearme de 30 s feito no início do
  // alarme continua valendo quando este passo falha.
  async applyQuietCadence(result, nowMs = Date.now()) {
    if (Number(result?.newOffers || 0) > 0 || Number(result?.mainSent || 0) > 0) {
      this.lastOfferActivityAt = nowMs;
    }
    const window = quietWindow(nowMs, this.env);
    if (!window.quiet) return false;
    if (nowMs - Number(this.lastOfferActivityAt || 0) < 30 * 60_000) return false;
    const recentCutoff = new Date(nowMs - 2 * 3_600_000).toISOString();
    const pending = this.sqlExec(
      `SELECT 1 FROM offers
       WHERE status IN ('delivery_pending', 'partial_delivery') AND first_seen_at >= ?
       LIMIT 1`,
      recentCutoff,
    ).toArray().length;
    if (pending) return false;
    const current = await this.ctx.storage.getAlarm();
    // Um pedido imediato (wake) feito durante o ciclo tem prioridade.
    if (current != null && current < nowMs + 20_000) return false;
    const target = Math.min(nowMs + quietIntervalSeconds(this.env) * 1_000, window.endsAt);
    if (current != null && current >= target) return false;
    await this.ctx.storage.setAlarm(Math.max(nowMs + 1_000, target));
    return true;
  }

  async ensureAlarm() {
    const interval = envNumber(this.env, "ALARM_INTERVAL_SECONDS", 30, 10, 3_600) * 1_000;
    const now = Date.now();
    let alarm = await this.ctx.storage.getAlarm();
    if (alarm == null || alarm < now - interval * 2) {
      const reason = alarm == null ? "missing" : "overdue";
      alarm = now + interval;
      await this.ctx.storage.setAlarm(alarm);
      this.setMetadata("alarm_last_rearmed_at", new Date(now).toISOString());
      this.setMetadata("alarm_last_rearmed_reason", reason);
    } else if (this.versionCycleDue(alarm, now, interval)) {
      // Versão nova com o próximo ciclo ainda longe (madrugada de 1 h, #192): roda
      // um ciclo já, para a versão começar a trabalhar e a verificação pós-deploy
      // não esperar até 1 h. Uma vez por instância; depois o ritmo volta ao normal.
      this.versionCycleRequested = true;
      alarm = now + 1_000;
      await this.ctx.storage.setAlarm(alarm);
    }
    return new Date(alarm).toISOString();
  }

  versionCycleDue(alarm, now, interval) {
    if (this.versionCycleRequested || alarm <= now + interval) return false;
    const current = String(this.env.WORKER_VERSION?.id || "").trim();
    const lastCycle = String(this.storageUsage?.primaryLastVersionId || "").trim();
    return Boolean(current && lastCycle && current !== lastCycle);
  }

  async ensureMaintenanceAlarm(urgent = false) {
    const interval = envNumber(this.env, "MAINTENANCE_INTERVAL_SECONDS", 60, 10, 3_600) * 1_000;
    const lastPeriodic = Date.parse(this.metadataValue("maintenance_periodic_started_at") || "");
    const target = urgent || !Number.isFinite(lastPeriodic)
      ? Date.now()
      : Math.max(Date.now(), lastPeriodic + interval);
    return new Date(target).toISOString();
  }

  async ensureTelegramWebhook() {
    const now = Date.now();
    const previous = this.runtimeSnapshot("webhook");
    const lastChecked = Date.parse(
      previous.checkedAt || this.metadataValue("telegram_webhook_checked_at") || "",
    );
    if (Number.isFinite(lastChecked) && now - lastChecked < 5 * 60_000) return true;

    const expectedUrl = `${String(this.env.PUBLIC_BASE_URL || "").replace(/\/+$/, "")}/telegram-webhook`;
    let info = await getTelegramWebhookInfo(this.env);
    const needsRepair = info.url !== expectedUrl || (
      info.pendingUpdateCount > 0 && Boolean(info.lastErrorMessage)
    );
    if (needsRepair) {
      await registerTelegramWebhook(this.env);
      info = await getTelegramWebhookInfo(this.env);
    }
    const checkedAt = new Date(now).toISOString();
    this.setRuntimeSnapshot("webhook", {
      checkedAt,
      registeredAt: needsRepair
        ? checkedAt
        : previous.registeredAt || this.metadataValue("telegram_webhook_registered_at") || checkedAt,
      urlMatches: info.url === expectedUrl,
      pendingUpdates: info.pendingUpdateCount,
      lastError: info.lastErrorMessage,
    });
    return true;
  }

  insertRun(run) {
    this.sqlExec(
      `INSERT INTO runs(
        started_at, finished_at, source, outcome, offers_seen, new_offers,
        enriched, would_send_main, would_send_canal2, sold_out_detected,
        main_sent, canal2_sent, delivery_failed,
        sold_out_main_edited, sold_out_canal2_edited, error
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      run.startedAt,
      run.finishedAt,
      run.source,
      run.outcome,
      run.offersSeen,
      run.newOffers,
      run.enriched,
      run.wouldSendMain,
      run.wouldSendCanal2,
      run.soldOutDetected,
      run.mainSent,
      run.canal2Sent,
      run.deliveryFailed,
      run.soldOutMainEdited,
      run.soldOutCanal2Edited,
      run.error,
    );
    this.sqlExec(
      "DELETE FROM runs WHERE id <= (SELECT id FROM runs ORDER BY id DESC LIMIT 1 OFFSET 240)",
    );
  }

  failedRunStreak() {
    const snapshot = this.runtimeSnapshot("api");
    if (snapshot.runFailureStreak !== undefined) {
      return Number(snapshot.runFailureStreak || 0);
    }
    const rows = this.sqlExec(
      "SELECT outcome, error FROM runs ORDER BY id DESC LIMIT 12",
    ).toArray();
    let streak = 0;
    for (const row of rows) {
      if (row.outcome !== "failed" && !row.error) break;
      streak += 1;
    }
    return streak;
  }

  recentTicketDeliveryIssues(now) {
    let monitoringStartedAt = this.metadataValue("ops_monitor_started_at");
    if (!monitoringStartedAt) {
      monitoringStartedAt = now.toISOString();
      this.setMetadata("ops_monitor_started_at", monitoringStartedAt);
      return [];
    }
    // Theater tickets wait 90 s for grouping and Discord goes first, so the
    // comment and the photo edit routinely land 8-12 min after the post. A
    // shorter grace opened an incident that healed by itself (18/11).
    const graceMinutes = envNumber(this.env, "OPS_TICKET_GRACE_MINUTES", 15, 1, 60);
    const graceCutoff = new Date(now.getTime() - graceMinutes * 60_000).toISOString();
    // Photo upgrades back off for hours before giving up, so look back two days.
    const recentCutoff = [
      new Date(now.getTime() - 48 * 60 * 60_000).toISOString(),
      monitoringStartedAt,
    ].sort().at(-1);
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    // Only photos the bot gave up on: text that is not intentionally text
    // (text_fast) and that the late upgrade will no longer retry, because its
    // attempts ran out or there is no image to use. A photo still being retried
    // and a missing comment heal by themselves and are not alerts (18/11).
    return this.sqlExec(
      `SELECT id, COALESCE(NULLIF(title, ''), preview_title) AS title
       FROM offers
       WHERE link LIKE '%/campanhasdeingresso/%'
         AND main_sent_at <> ''
         AND main_message_id > 0
         AND first_seen_at >= ?
         AND first_seen_at <= ?
         AND main_message_kind <> 'photo'
         AND telegram_image_strategy <> 'text_fast'
         AND NOT (
           telegram_image_strategy = 'text_timeout'
           AND main_image_upgrade_attempts < ?
           AND COALESCE(NULLIF(telegram_photo_file_id, ''), NULLIF(image_url, ''),
                        NULLIF(card_image_url, ''), partner_image_url) <> ''
         )
       ORDER BY first_seen_at DESC
       LIMIT 12`,
      recentCutoff,
      graceCutoff,
      maxAttempts,
    ).toArray().map((row) => ({ id: row.id, title: row.title }));
  }

  deliveryQueueIssues(now = new Date()) {
    const mainGraceSeconds = envNumber(
      this.env,
      "OPS_MAIN_DELIVERY_GRACE_SECONDS",
      45,
      15,
      600,
    );
    const mainGraceCutoff = new Date(now.getTime() - mainGraceSeconds * 1_000).toISOString();
    const cutoff = debtCutoff(this.env, now.getTime());
    const ambiguousRetrySeconds = envNumber(
      this.env,
      "MAIN_AMBIGUOUS_RETRY_SECONDS",
      30,
      15,
      300,
    );
    const ambiguousRetryCutoff = new Date(
      now.getTime() - ambiguousRetrySeconds * 1_000,
    ).toISOString();
    const queueIssues = this.sqlExec(
      `SELECT id, COALESCE(NULLIF(title, ''), preview_title) AS title, status,
              link, first_seen_at,
              delivery_unknown_target, delivery_dead_letter_reason,
              delivery_unknown_at, delivery_dead_letter_at,
              canal2_delivery_unknown_at, discord_delivery_unknown_at,
              main_delivery_error, main_delivery_unknown_at,
              canal2_delivery_error, discord_delivery_error,
              comment_delivery_error, comment_delivery_unknown_at
       FROM offers
       WHERE status IN (
         'delivery_dead_letter', 'delivery_unknown', 'delivery_blocked_configuration'
       ) OR comment_delivery_unknown_at <> ''
          OR (
            would_send_main = 1 AND main_sent_at = '' AND decision_at <> ''
            AND decision_at <= ?
            AND status NOT IN ('discarded', 'shadow_candidate', 'shadow_sold_out')
            AND NOT (status = 'delivery_quarantined' AND
              delivery_quarantine_reason = 'unknown_closed_unverified:main')
          )
       ORDER BY first_seen_at DESC
       LIMIT 20`,
      mainGraceCutoff,
    ).toArray().map((row) => {
      const commentUnknown = Boolean(row.comment_delivery_unknown_at);
      const target = commentUnknown
        ? "comment"
        : row.delivery_unknown_target || (
            row.main_delivery_error ? "main"
              : row.canal2_delivery_error ? "canal2"
                : row.discord_delivery_error ? "discord" : "delivery"
          );
      if (
        target === "main" && row.main_delivery_unknown_at &&
        row.main_delivery_unknown_at > ambiguousRetryCutoff
      ) {
        return null;
      }
      const slowMain = !commentUnknown && ![
        "delivery_dead_letter", "delivery_unknown", "delivery_blocked_configuration",
      ].includes(row.status);
      // Theatre offers are held on purpose (theater-group.js) so dates of the same
      // show go out as one message; the grace only starts when that hold ends.
      // Without this, a check during the hold opened a false critical incident
      // (17/11, "não chegou ao canal principal no prazo", resolved by itself).
      const theaterHold = slowMain ? theaterHoldUntil(row, this.env) : 0;
      if (theaterHold > 0 && now.getTime() < theaterHold + mainGraceSeconds * 1_000) {
        return null;
      }
      const aged = commentUnknown
        ? isAgedDebt(cutoff, row.comment_delivery_unknown_at)
        : row.status === "delivery_dead_letter"
          ? isAgedDebt(cutoff, row.delivery_dead_letter_at)
          : row.status === "delivery_unknown" && isAgedDebt(cutoff, row.delivery_unknown_at,
            row.main_delivery_unknown_at, row.canal2_delivery_unknown_at, row.discord_delivery_unknown_at);
      return {
        id: row.id,
        title: row.title,
        target,
        aged,
        state: slowMain
          ? "main_delivery_slow"
          : commentUnknown
          ? "unknown"
          : row.status.replace(/^delivery_/, ""),
        error: commentUnknown
          ? row.comment_delivery_error
          : row.main_delivery_error || row.canal2_delivery_error ||
            row.discord_delivery_error || row.delivery_dead_letter_reason,
      };
    }).filter(Boolean);

    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    const maintenanceIssues = this.sqlExec(
      `SELECT id, COALESCE(NULLIF(title, ''), preview_title) AS title, status,
              would_send_canal2, canal2_message_id,
              main_restock_synced_at, main_restock_attempts, main_restock_error,
              canal2_restock_synced_at, canal2_restock_attempts, canal2_restock_error,
              main_sold_out_synced_at, main_sold_out_attempts, main_sold_out_error,
              canal2_sold_out_synced_at, canal2_sold_out_attempts, canal2_sold_out_error,
              comment_sent_at, discussion_message_id,
              comment_delivery_attempts, comment_delivery_error,
              sold_out_at, restocked_at, decision_at
       FROM offers
       WHERE
         (status = 'restocked_pending_sync' AND (
           (main_restock_synced_at = '' AND main_restock_attempts >= ?) OR
           (would_send_canal2 = 1 AND canal2_message_id > 0 AND
             canal2_restock_synced_at = '' AND canal2_restock_attempts >= ?)
         )) OR
         (status = 'sold_out' AND (
           (main_sold_out_synced_at = '' AND main_sold_out_attempts >= ?) OR
           (would_send_canal2 = 1 AND canal2_message_id > 0 AND
             canal2_sold_out_synced_at = '' AND canal2_sold_out_attempts >= ?)
         )) OR
         (comment_sent_at = '' AND discussion_message_id > 0 AND
           comment_delivery_attempts >= ? AND
           comment_delivery_error <> 'historical_unknown_closed')
       ORDER BY first_seen_at DESC
       LIMIT 20`,
      maxAttempts,
      maxAttempts,
      maxAttempts,
      maxAttempts,
      maxAttempts,
    ).toArray().map((row) => {
      if (!row.comment_sent_at && Number(row.discussion_message_id || 0) > 0 &&
          Number(row.comment_delivery_attempts || 0) >= maxAttempts &&
          row.comment_delivery_error !== "historical_unknown_closed") {
        return {
          id: row.id,
          title: row.title,
          target: "comment",
          state: "dead_letter",
          aged: isAgedDebt(cutoff, row.decision_at),
          error: row.comment_delivery_error || "comment_delivery_attempts_exhausted",
        };
      }
      if (row.status === "restocked_pending_sync") {
        const canal2 = row.would_send_canal2 && Number(row.canal2_message_id || 0) > 0 &&
          !row.canal2_restock_synced_at && Number(row.canal2_restock_attempts || 0) >= maxAttempts;
        return {
          id: row.id,
          title: row.title,
          target: canal2 ? "canal2_restock" : "main_restock",
          state: "dead_letter",
          error: canal2
            ? row.canal2_restock_error || "canal2_restock_attempts_exhausted"
            : row.main_restock_error || "main_restock_attempts_exhausted",
        };
      }
      const canal2 = row.would_send_canal2 && Number(row.canal2_message_id || 0) > 0 &&
        !row.canal2_sold_out_synced_at && Number(row.canal2_sold_out_attempts || 0) >= maxAttempts;
      return {
        id: row.id,
        title: row.title,
        target: canal2 ? "canal2_sold_out" : "main_sold_out",
        state: "dead_letter",
        error: canal2
          ? row.canal2_sold_out_error || "canal2_sold_out_attempts_exhausted"
          : row.main_sold_out_error || "main_sold_out_attempts_exhausted",
      };
    });

    return [...queueIssues, ...maintenanceIssues]
      .filter((issue, index, all) => all.findIndex(
        (candidate) => candidate.id === issue.id && candidate.target === issue.target,
      ) === index)
      .slice(0, 20);
  }

  operationsNotificationSummary() {
    const raw = this.metadataValue("ops_ntfy_outbox");
    const state = raw ? JSON.parse(raw) : {};
    const counts = {};
    for (const event of state.events || []) {
      const status = event.status;
      if (["pending", "reserved", "accepted", "uncertain", "permanent", "exhausted"].includes(status)) {
        counts[status] = (counts[status] || 0) + 1;
      }
    }
    return counts;
  }

  operationsNotificationDiagnostics() {
    const raw = this.metadataValue("ops_ntfy_outbox");
    const state = raw ? JSON.parse(raw) : {};
    const reasons = {};
    const allowedReasons = new Set([
      "http_accepted", "timeout", "network_error", "rate_limited",
      "server_error", "http_rejected",
      "request_invalid", "fetch_invocation_error", "fetch_rejected", "response_invalid",
      "transport_unconfigured", "transport_retired",
    ]);
    const outcomes = (state.events || []).filter(event => event.lastAttemptAt)
      .sort((left, right) => String(right.lastAttemptAt).localeCompare(String(left.lastAttemptAt)))
      .slice(0, 20).map(event => {
        // Earlier records did not retain the reason. Never infer it from status.
        const reason = allowedReasons.has(event.lastReason) ? event.lastReason : "unknown";
        reasons[reason] = (reasons[reason] || 0) + 1;
        const result = {
          reason,
          attemptedAt: Number.isFinite(Date.parse(event.lastAttemptAt)) ? event.lastAttemptAt : "",
        };
        if (Number.isInteger(event.lastHttpStatus) && event.lastHttpStatus >= 100 && event.lastHttpStatus <= 599) {
          result.httpStatus = event.lastHttpStatus;
        }
        return result;
      });
    const now = Date.now();
    const attempts = (state.attempts || []).filter(attempt => {
      const at = Date.parse(attempt?.at);
      return Number.isFinite(at) && at > now - 86_400_000 && at <= now;
    });
    const oldestAttempt = Math.min(...attempts.map(attempt => Date.parse(attempt.at)));
    return {
      reasons, outcomes, window: 20,
      budget: {
        attempts24h: attempts.length,
        ordinaryAttempts24h: attempts.filter(attempt => !attempt.privileged).length,
        oldestAttemptExpiresAt: Number.isFinite(oldestAttempt)
          ? new Date(oldestAttempt + 86_400_000).toISOString() : "",
      },
    };
  }

  // One-time switch from the public ntfy.sh topic to the private saquettoOS
  // bridge. Queued alerts and open episodes belong to the old transport: retire
  // them so the first healthy send is a new fact, never a burst of stale ones.
  migrateOperationsTransport(now = new Date()) {
    if (this.metadataValue("ops_notify_transport") === OPERATIONS_TRANSPORT_VERSION) return;
    const raw = this.metadataValue("ops_ntfy_outbox");
    const retired = retireOperationsBacklog(raw ? JSON.parse(raw) : undefined, now);
    if (retired.changed) this.setMetadataIfChanged("ops_ntfy_outbox", JSON.stringify(retired.state));
    const keys = this.sqlExec(
      `SELECT key FROM metadata
       WHERE key LIKE 'ops_ntfy_episode:%' OR key LIKE 'ops_ntfy_critical:%'`,
    ).toArray().map((row) => row.key);
    for (const key of keys) this.setMetadataIfChanged(key, "");
    this.setMetadata("ops_notify_transport", OPERATIONS_TRANSPORT_VERSION);
  }

  loadOperationsOutbox(now = new Date()) {
    const raw = this.metadataValue("ops_ntfy_outbox");
    const parsed = raw ? JSON.parse(raw) : undefined;
    const loaded = normalizeOperationsOutbox(parsed, now, {
      recoverReserved: !this.operationsOutboxLoaded,
    });
    this.operationsOutboxLoaded = true;
    if (loaded.changed) this.setMetadataIfChanged("ops_ntfy_outbox", JSON.stringify(loaded.state));
    return loaded.state;
  }

  enqueueOperationalAlert(signal, recovered = false, now = new Date(), escalated = false) {
    // Critical incidents turn readiness red, and the gcp-box ready monitor
    // already announces that state and its recovery through the same bridge.
    // Sending them here too would duplicate the alert on the phone.
    if (signal.severity === "critical" && this.env?.OPS_NTFY_SKIP_CRITICAL === "true") return false;
    const episodeKey = `ops_ntfy_episode:${signal.key}`;
    let episode = this.metadataValue(episodeKey);
    // Warnings that heal by themselves go into the daily digest, not the phone.
    // Without an opening episode their recovery is not sent either.
    if (!recovered && !escalated &&
        operationalAlertRoute(signal, digestKinds(this.env?.OPS_DIGEST_KINDS)) === "digest") return false;
    if (!recovered && !escalated) {
      episode = crypto.randomUUID();
    } else if (!episode) {
      // The previous transport owns historical incidents. Do not replay them.
      return false;
    }
    const criticalKey = `ops_ntfy_critical:${signal.key}`;
    if (escalated && this.metadataValue(criticalKey) === episode) return false;
    const kind = String(signal.key || "monitor").split(":")[0];
    const queued = enqueueOperationsEvent(this.loadOperationsOutbox(now), {
      id: `${episode}:${recovered ? "recovered" : escalated ? "critical" : "opened"}`,
      kind,
      key: signal.key,
      severity: signal.severity,
      recovered,
    }, now);
    if (!queued.enqueued && queued.reason !== "duplicate") {
      // A full outbox may delay a recovery notice but must never keep a
      // recovered incident open or abort the whole health pass.
      if (recovered) return false;
      throw new Error("operations_outbox_capacity");
    }
    if (queued.changed) this.setMetadataIfChanged("ops_ntfy_outbox", JSON.stringify(queued.state));
    if (!recovered) this.setMetadataIfChanged(episodeKey, episode);
    if (!recovered && signal.severity === "critical") this.setMetadataIfChanged(criticalKey, episode);
    return queued.enqueued;
  }

  // Send-time text for an alert: what happened, which offer, what to do. Read
  // from the incident (and the offer title) so the outbox stays metadata only.
  operationalAlertText(event, now = new Date()) {
    if (event?.kind === "digest") return this.operationalDigestLines(now);
    const key = String(event?.key || "");
    if (!key) return [];
    const incident = this.sqlExec(
      "SELECT summary FROM incidents WHERE key = ?", key,
    ).toArray()[0];
    let title = "";
    if (["ticket-delivery", "offer-dismissed", "whatsapp-dismissed"].includes(event.kind)) {
      title = this.sqlExec(
        "SELECT COALESCE(NULLIF(title, ''), preview_title) AS title FROM offers WHERE id = ?",
        key.slice(event.kind.length + 1),
      ).toArray()[0]?.title || "";
    }
    return operationalAlertDetail(event.kind, {
      summary: incident?.summary || "", title,
    });
  }

  // One line per digest-routed incident seen in the last 24 h.
  operationalDigestLines(now = new Date()) {
    const since = new Date(now.getTime() - 24 * 60 * 60_000).toISOString();
    const rows = this.sqlExec(
      `SELECT key, status, severity, summary, first_detected_at, last_detected_at
       FROM incidents WHERE last_detected_at >= ? ORDER BY last_detected_at DESC LIMIT 40`,
      since,
    ).toArray().filter((row) =>
      operationalAlertRoute(row, digestKinds(this.env?.OPS_DIGEST_KINDS)) === "digest");
    if (!rows.length) return [];
    const lines = rows.slice(0, 10).map((row) =>
      `${row.status === "active" ? "• ativo" : "• resolvido"}: ${String(row.summary || row.key).slice(0, 90)}`);
    if (rows.length > 10) lines.push(`• e mais ${rows.length - 10}`);
    return [`${rows.length} aviso(s) que não pediam ação nas últimas 24 h:`, ...lines];
  }

  // Once a day at 12:00 UTC (09:00 BRT): one digest of the warnings that did
  // not page. One metadata write per day; nothing is sent when there are none.
  enqueueOperationalDigest(now = new Date()) {
    const day = now.toISOString().slice(0, 10);
    if (now.getUTCHours() < 12 || this.metadataValue("ops_digest_day") === day) return false;
    this.setMetadataIfChanged("ops_digest_day", day);
    if (!this.operationalDigestLines(now).length) return false;
    const queued = enqueueOperationsEvent(this.loadOperationsOutbox(now), {
      id: `digest-${day}:opened`, kind: "digest", severity: "info", recovered: false,
    }, now);
    if (queued.changed) this.setMetadataIfChanged("ops_ntfy_outbox", JSON.stringify(queued.state));
    return queued.enqueued;
  }

  async drainOperationalAlerts(now = new Date()) {
    if(!this.saquettoosPush)this.saquettoosPush=createSaquettoOSPush({get:()=>this.metadataValue('saquettoos_push_outbox'),set:v=>this.setMetadataIfChanged('saquettoos_push_outbox',v),env:this.env,channel:'operations'});
    if (this.operationsDrainInFlight) return;
    // Without the private bridge there is nowhere to send: leave the queue
    // intact (stale entries expire) instead of burning the attempt budget.
    if (!operationsTransport(this.env)) return;
    this.operationsDrainInFlight = true;
    try {
      // One bounded request per operational tick. Reservation is durable before
      // the external POST. A crash/timeout is uncertain, never a blind retry.
      const reserved = reserveNextOperationsEvent(this.loadOperationsOutbox(now), now);
      if (reserved.changed) this.setMetadataIfChanged("ops_ntfy_outbox", JSON.stringify(reserved.state));
      if (!reserved.event) return;
      let detail = [];
      try { detail = this.operationalAlertText(reserved.event, now); } catch { detail = []; }
      try{const n=buildOperationalNotification(reserved.event, detail);this.saquettoosPush.enqueue({id:reserved.event.id,title:n.title,body:n.body});}catch{this.setMetadataIfChanged('saquettoos_push_error','enqueue_failed');}
      const outcome = await sendOperationalNotification({ ...reserved.event, detail }, this.env);
      const finished = completeOperationsEvent(
        this.loadOperationsOutbox(new Date()), reserved.event.id, outcome, new Date(),
      );
      if (finished.changed) this.setMetadataIfChanged("ops_ntfy_outbox", JSON.stringify(finished.state));
    } finally {
      this.ctx.waitUntil(this.saquettoosPush.drain().catch(()=>{}));
      this.operationsDrainInFlight = false;
    }
  }

  // Operator-triggered end-to-end check of the alert bridge. It bypasses the
  // outbox (no incident, no budget use) and returns only fixed outcome labels.
  async sendOperationalTest(now = new Date()) {
    const outcome = await sendOperationalNotification({
      id: `test-${now.getTime()}`,
      kind: "monitor",
      severity: "info",
      test: true,
    }, this.env);
    return { ok: outcome.status === "accepted", ...outcome };
  }

  resolveIncidentWithoutAlert(key, now = new Date()) {
    this.sqlExec(
      `UPDATE incidents SET status = 'resolved', resolved_at = ?,
         last_attempted_at = ?, alert_error = ''
       WHERE key = ? AND status = 'active'`,
      now.toISOString(),
      now.toISOString(),
      key,
    );
  }

  operationalHealthDue(now = new Date()) {
    const intervalSeconds = envNumber(
      this.env,
      "OPS_HEALTH_INTERVAL_SECONDS",
      OPS_HEALTH_INTERVAL_SECONDS,
      60,
      3_600,
    );
    const lastCheckedAt = Date.parse(this.metadataValue("ops_health_checked_at") || "");
    return !Number.isFinite(lastCheckedAt) ||
      now.getTime() - lastCheckedAt >= intervalSeconds * 1_000;
  }

  operationalRecoveryObservedAt(row, { api, apiContract, sourceHealth, webhook, queueSlo }, now) {
    const at = now.getTime();
    const fresh = (value) => {
      const observedAt = Date.parse(value || "");
      return Number.isFinite(observedAt) && observedAt > Date.parse(row.last_detected_at) &&
        observedAt <= at && at - observedAt <= 10 * 60_000 ? observedAt : null;
    };
    const apiError = api.lastError ?? this.metadataValue("api_last_error");
    const apiFailureStreak = Number(api.failureStreak ?? this.metadataValue("api_failure_streak") ?? 0);
    if (row.key === "ticket-api") {
      return !apiError && apiFailureStreak === 0
        ? fresh(api.lastSuccessAt || this.metadataValue("api_last_success_at")) : null;
    }
    if (row.key === "ticket-api-contract") {
      return apiContract.ok === true && apiContract.degraded !== true && !apiError && apiFailureStreak === 0
        ? fresh(apiContract.lastCheckedAt) : null;
    }
    if (row.key === "ticket-api-expiry") {
      const expiresAt = Date.parse(authorizationExpiresAt(this.env.UOL_API_AUTHORIZATION));
      return expiresAt > at + 14 * 86_400_000 ? at : null;
    }
    if (row.key === "failed-scans") {
      return api.lastOutcome && api.lastOutcome !== "failed" && !api.lastRunError &&
        Number(api.runFailureStreak) === 0 ? fresh(api.lastCompletedAt) : null;
    }
    if (row.key === "source-health") {
      return !apiError && !api.lastRunError && apiFailureStreak === 0 &&
        Number(sourceHealth.listingFailureStreak) === 0 &&
        Number(sourceHealth.listingDropStreak) === 0 && Number(sourceHealth.sourceDivergenceStreak) === 0
        ? fresh(sourceHealth.fullSourceSuccessAt || this.metadataValue("full_source_success_at")) : null;
    }
    if (row.key === "telegram-webhook") {
      const matches = webhook.urlMatches ?? this.metadataValue("telegram_webhook_url_matches") === "true";
      const pending = Number(webhook.pendingUpdates ?? this.metadataValue("telegram_webhook_pending_updates"));
      const error = webhook.lastError ?? this.metadataValue("telegram_webhook_last_error");
      return matches && pending === 0 && !error && !this.metadataValue("telegram_webhook_check_error")
        ? fresh(webhook.checkedAt || this.metadataValue("telegram_webhook_checked_at")) : null;
    }
    // These values are queried from current durable delivery state. A missing
    // issue (age cutoff/LIMIT), missing offer, or an uncertain result is not proof.
    if (row.key === "delivery-slo") {
      return queueSlo.criticalPending === 0 && queueSlo.secondaryPending === 0 ? at : null;
    }
    if (row.key.startsWith("ticket-delivery:")) {
      const offer = this.sqlExec(
        `SELECT main_sent_at, main_message_kind, telegram_image_strategy, comment_sent_at
         FROM offers WHERE id = ?`, row.key.slice("ticket-delivery:".length),
      ).toArray()[0];
      // The alert is about the photo only; a missing comment is not an incident.
      return offer?.main_sent_at &&
        (offer.main_message_kind === "photo" || offer.telegram_image_strategy === "text_fast") ? at : null;
    }
    if (row.key.startsWith("delivery-queue:")) {
      const separator = row.key.lastIndexOf(":");
      const target = row.key.slice(separator + 1);
      if (target === "delivery") {
        const offer = this.sqlExec(
          `SELECT link, category, status, would_send_canal2,
                  main_sent_at, canal2_sent_at, discord_sent_at,
                  delivery_unknown_at, delivery_unknown_target,
                  main_delivery_unknown_at, canal2_delivery_unknown_at,
                  discord_delivery_unknown_at, comment_delivery_unknown_at
           FROM offers WHERE id = ?`, row.key.slice("delivery-queue:".length, separator),
        ).toArray()[0];
        if (!offer || offer.status === "delivery_unknown" || [
          "delivery_unknown_at", "delivery_unknown_target", "main_delivery_unknown_at",
          "canal2_delivery_unknown_at", "discord_delivery_unknown_at", "comment_delivery_unknown_at",
        ].some(field => offer[field])) return null;
        const configuration = deliveryConfiguration(
          this.env, telegramConfiguration(this.env), discordConfiguration(this.env),
        );
        return classifyDeliveryRow(offer, configuration, {
          ticket: isTicketCampaign(offer), now,
        }).state === "complete" ? at : null;
      }
      const receiptColumn = {
        main: "main_sent_at", canal2: "canal2_sent_at", discord: "discord_sent_at", comment: "comment_sent_at",
        main_restock: "main_restock_synced_at", canal2_restock: "canal2_restock_synced_at",
        main_sold_out: "main_sold_out_synced_at", canal2_sold_out: "canal2_sold_out_synced_at",
      }[target];
      if (!receiptColumn) return null;
      const offer = this.sqlExec(
        `SELECT ${receiptColumn} AS receipt, status, main_delivery_unknown_at, comment_delivery_unknown_at,
                comment_delivery_error
         FROM offers WHERE id = ?`, row.key.slice("delivery-queue:".length, separator),
      ).toArray()[0];
      if (!offer && ["main", "canal2", "discord"].includes(target)) {
        // A completed offer may have been pruned before its recovery window.
        // Only the latest attempt's explicit resolution can replace that row.
        const receipt = this.sqlExec(
          `SELECT state, external_id, occurred_at FROM delivery_events
           WHERE offer_id = ? AND target = ? AND operation = 'delivery'
           ORDER BY generation DESC, attempt DESC, occurred_at DESC, id DESC LIMIT 1`,
          row.key.slice("delivery-queue:".length, separator), target,
        ).toArray()[0];
        const receiptAt = Date.parse(receipt?.occurred_at || "");
        return receipt?.state === "resolved_sent" && String(receipt.external_id || "").trim() &&
          receiptAt > Date.parse(row.last_detected_at) && receiptAt <= at ? at : null;
      }
      // A comment closed by the owner has no receipt by design; that closure is the recovery.
      const closedComment = target === "comment" && offer?.comment_delivery_error === "historical_unknown_closed";
      return (offer?.receipt || closedComment) && offer.status !== "delivery_unknown" &&
        !offer.main_delivery_unknown_at && !offer.comment_delivery_unknown_at ? at : null;
    }
    return null;
  }

  operationalRecoveryStable(row, snapshots, now) {
    const key = `ops_ntfy_recovery:${row.key}`;
    const observedAt = this.operationalRecoveryObservedAt(row, snapshots, now);
    if (observedAt === null) {
      this.setMetadataIfChanged(key, "");
      return false;
    }
    const previous = parseRuntimeSnapshot(this.metadataValue(key));
    const at = now.getTime();
    // Five minutes and a second, distinct affirmative observation are required.
    // A gap over ten minutes starts a new window, including after eviction.
    if (!Number.isFinite(previous.since) || !Number.isFinite(previous.lastCheckedAt) ||
        at < previous.lastCheckedAt || at - previous.lastCheckedAt > 10 * 60_000) {
      this.setMetadataIfChanged(key, JSON.stringify({ since: at, observedAt, lastCheckedAt: at }));
      return false;
    }
    if (observedAt <= previous.observedAt) return false;
    this.setMetadataIfChanged(key, JSON.stringify({ ...previous, observedAt, lastCheckedAt: at }));
    return at - previous.since >= 5 * 60_000;
  }

  // Fila de avisos cheia não pode parar o lote nem a passada de saúde.
  noticeDismissal(signal, now) {
    try { this.enqueueOperationalAlert(signal, false, now); }
    catch (error) { logEvent("error", "uol_dismissal_notice_failed", { key: signal.key, error: sanitizeError(error) }); }
  }

  // Entrega esgotada ou incerta que ninguém resolveu no prazo: sai da fila sem reenviar e fica no histórico.
  dismissStuckBeeperDeliveries(now = new Date()) {
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    const cutoff = debtCutoff(this.env, now.getTime());
    const rows = this.sqlExec(
      `SELECT q.offer_id, q.attempts, q.last_error, o.delivery_generation,
              COALESCE(NULLIF(o.title, ''), o.preview_title) AS title,
              (SELECT e.occurred_at FROM delivery_events e
                WHERE e.offer_id = q.offer_id AND e.target = 'beeper'
                ORDER BY e.occurred_at DESC LIMIT 1) AS debt_at
         FROM beeper_delivery_queue AS q INDEXED BY beeper_delivery_pending_v25
         LEFT JOIN offers AS o ON o.id = q.offer_id
        WHERE q.sent_at = '' AND q.in_flight_at = '' AND q.attempts >= ?
          AND q.last_error <> 'closed_unverified'
        ORDER BY q.offer_id ASC
        LIMIT 8`,
      maxAttempts,
    ).toArray().filter((row) => isAgedDebt(cutoff, row.debt_at));
    for (const row of rows) {
      this.sqlExec(
        `UPDATE beeper_delivery_queue SET next_attempt_at = '', last_error = 'closed_unverified'
          WHERE offer_id = ? AND sent_at = '' AND in_flight_at = ''`,
        row.offer_id,
      );
      this.recordDeliveryLedgerEvent({ dedupeKey: `${row.offer_id}|beeper|closed_unverified`,
        offerId: row.offer_id, target: "beeper", operation: "delivery", state: "closed_unverified",
        attempt: Number(row.attempts || 0), generation: Number(row.delivery_generation || 1),
        occurredAt: now.toISOString(), error: String(row.last_error || "") });
      this.noticeDismissal({ key: `whatsapp-dismissed:${row.offer_id}`, severity: "warning",
        summary: "WhatsApp sem confirmação foi dispensado, sem reenvio. Confira no grupo",
        details: String(row.title || row.offer_id).slice(0, 180) }, now);
    }
    if (rows.length) {
      const diagnostics = this.beeperQueueDiagnostics(maxAttempts, now);
      this.updateBeeperRuntimeSnapshot({ pending: diagnostics.pending, exhausted: diagnostics.exhausted,
        unknown: diagnostics.unknown, lastErrorCode: "" });
    }
    return rows.length;
  }

  async processOperationalHealth(now = new Date()) {
    this.dismissStuckBeeperDeliveries(now);
    const api = this.runtimeSnapshot("api");
    const apiContract = this.runtimeSnapshot("api_contract");
    const sourceHealth = this.runtimeSnapshot("source_health");
    const webhook = this.runtimeSnapshot("webhook");
    const apiFailureStreak = Number(
      api.failureStreak ?? this.metadataValue("api_failure_streak") ?? 0,
    );
    const fullSourceSuccessAt = Date.parse(
      sourceHealth.fullSourceSuccessAt || this.metadataValue("full_source_success_at") || "",
    );
    const secondsSinceFullSourceSuccess = Number.isFinite(fullSourceSuccessAt)
      ? Math.max(0, (now.getTime() - fullSourceSuccessAt) / 1_000)
      : 0;
    const current = sourceHealth.sourceLastComparison ||
      parseRuntimeSnapshot(this.metadataValue("source_last_comparison"));
    const sourceDetails = `API ${current.apiTickets || 0}, HTML ${current.listingTickets || 0}, ` +
      `cobertura ${current.apiCoveragePercent ?? 0}%`;
    const queueSlo = this.deliveryQueueSlo(now);
    const queueBreach = (
      queueSlo.criticalPending > 0 && queueSlo.oldestAgeMs >= 45_000
    ) || (
      queueSlo.secondaryPending > 0 && queueSlo.oldestAgeMs >= 10 * 60_000
    );
    const previousQueueBreachStreak = Number(
      this.metadataValue("delivery_slo_breach_streak") || 0,
    );
    const queueSloBreachStreak = queueBreach ? previousQueueBreachStreak + 1 : 0;
    this.setMetadataIfChanged(
      "delivery_slo_breach_streak",
      queueSloBreachStreak,
    );
    const webhookChecked = Boolean(
      webhook.checkedAt || this.metadataValue("telegram_webhook_checked_at"),
    );
    const existing = new Map(this.sqlExec(
      "SELECT * FROM incidents",
    ).toArray().map((row) => [row.key, row]));
    const listingFailureStreak = Number(
      sourceHealth.listingFailureStreak ?? this.metadataValue("listing_failure_streak") ?? 0,
    );
    const listingDropStreak = Number(
      sourceHealth.listingDropStreak ?? this.metadataValue("listing_drop_streak") ?? 0,
    );
    const sourceDivergenceStreak = Number(
      sourceHealth.sourceDivergenceStreak ??
        this.metadataValue("source_divergence_streak") ?? 0,
    );
    // How long the source breach has lasted, kept in memory only (no write per
    // pass). An eviction restarts the count, which only delays a warning.
    const sourceBreach = listingFailureStreak >= 3 || listingDropStreak >= 3 ||
      sourceDivergenceStreak >= 5 || secondsSinceFullSourceSuccess >= 180;
    if (!sourceBreach) this.sourceBreachSince = null;
    else if (!Number.isFinite(this.sourceBreachSince)) this.sourceBreachSince = now.getTime();
    const sourceBreachSeconds = sourceBreach
      ? Math.max(0, (now.getTime() - this.sourceBreachSince) / 1_000) : 0;
    const signals = buildIncidentSignals({
      apiError: api.lastError ?? this.metadataValue("api_last_error"),
      apiFailureStreak,
      apiContract,
      apiAuthorizationExpiresAt: authorizationExpiresAt(this.env.UOL_API_AUTHORIZATION),
      webhookUrlMatches: !webhookChecked ||
        (webhook.urlMatches ?? this.metadataValue("telegram_webhook_url_matches") === "true"),
      webhookPendingUpdates: Number(
        webhook.pendingUpdates ?? this.metadataValue("telegram_webhook_pending_updates") ?? 0,
      ),
      webhookError: webhook.lastError || this.metadataValue("telegram_webhook_last_error") ||
        this.metadataValue("telegram_webhook_check_error"),
      failedRunStreak: this.failedRunStreak(),
      listingFailureStreak,
      listingDropStreak,
      sourceDivergenceStreak,
      secondsSinceFullSourceSuccess,
      sourceDetails,
      sourceBreachSeconds,
      sourceHealthActive: existing.get("source-health")?.status === "active",
      ticketIssues: this.recentTicketDeliveryIssues(now),
      deliveryIssues: this.deliveryQueueIssues(now),
      queueSlo,
      queueSloBreachStreak,
      now,
    });
    const activeKeys = new Set(signals.map((signal) => signal.key));
    const nowIso = now.toISOString();
    let alerted = 0;
    let recovered = 0;

    try {
      for (const signal of signals) {
        const row = existing.get(signal.key);
        const newlyActive = !row || row.status !== "active";
        // Enqueue first; synchronous SQL updates commit before any external I/O.
        // Existing active incidents are baseline, not new notifications.
        if (newlyActive) {
          if (this.enqueueOperationalAlert(signal, false, now)) alerted += 1;
        } else if (signal.severity === "critical" && row.severity !== "critical") {
          // Escalation is a new fact with its own deduplicated identity. Never
          // replay the opening event, including an uncertain opening result.
          if (this.enqueueOperationalAlert(signal, false, now, true)) alerted += 1;
        }
        this.setMetadataIfChanged(`ops_ntfy_recovery:${signal.key}`, "");
        this.sqlExec(
          `INSERT INTO incidents(
             key, status, severity, summary, details, first_detected_at, last_detected_at
           ) VALUES (?, 'active', ?, ?, ?, ?, ?)
           ON CONFLICT(key) DO UPDATE SET
             status = 'active', severity = excluded.severity, summary = excluded.summary,
             details = excluded.details, last_detected_at = excluded.last_detected_at,
             resolved_at = '', occurrence_count = incidents.occurrence_count + 1`,
          signal.key, signal.severity, signal.summary, signal.details, nowIso, nowIso,
        );
      }

      for (const row of existing.values()) {
        if (row.status !== "active" || activeKeys.has(row.key)) continue;
        if (!this.operationalRecoveryStable(row, { api, apiContract, sourceHealth, webhook, queueSlo }, now)) continue;
        const signal = {
          key: row.key,
          severity: row.severity,
          summary: row.summary,
          details: row.details,
        };
        // Recovery is a separate durable event, so resolving the incident cannot
        // discard a rejected notification. Historical alerts are not replayed.
        this.enqueueOperationalAlert(signal, true, now);
        this.sqlExec(
          `UPDATE incidents SET status = 'resolved', resolved_at = ?,
            last_attempted_at = ?, alert_error = '' WHERE key = ?`,
          nowIso, nowIso, row.key,
        );
        this.setMetadataIfChanged(`ops_ntfy_recovery:${row.key}`, "");
        recovered += 1;
      }
      try { this.enqueueOperationalDigest(now); } catch { /* the digest never blocks health */ }
      this.setMetadataLazy("ops_health_checked_at", nowIso);
    } finally {
      // Queue pressure cannot prevent already accepted notification work from
      // advancing. A new incident is retried once capacity is available.
      await this.drainOperationalAlerts(now);
    }
    return { active: signals.length, alerted, recovered };
  }

  insertCard(card, nowIso, status) {
    const firstObservedAt = String(card.observedAt || nowIso);
    this.sqlExec(
      `INSERT OR IGNORE INTO offers(
        id, link, preview_title, title, category, card_image_url,
        partner_image_url, partner_name, first_seen_at, last_seen_at, status
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      card.id,
      card.link,
      card.previewTitle,
      card.previewTitle,
      card.category,
      card.cardImageUrl,
      card.partnerImageUrl,
      card.partnerName,
      firstObservedAt,
      nowIso,
      status,
    );
    this.recordIdentityAliases(card.id, card.id, card.link, firstObservedAt);
  }

  identityAliases(id, link) {
    const sourceKey = offerSourceKey(link);
    return [...new Set([
      String(id || "").trim() ? `id:${String(id).trim()}` : "",
      ...offerIdentityKeys(link),
      sourceKey ? `source:${sourceKey}` : "",
    ].filter(Boolean))];
  }

  recordIdentityAliases(offerId, sourceId, link, firstSeenAt) {
    const aliases = this.identityAliases(sourceId, link);
    if (!offerId || !aliases.length) return;
    const values = aliases.map(() => "(?, ?, ?)").join(", ");
    this.sqlExec(
      `INSERT OR IGNORE INTO offer_identity_aliases(alias, offer_id, first_seen_at)
       VALUES ${values}`,
      ...aliases.flatMap((alias) => [alias, offerId, firstSeenAt]),
    );
  }

  queryIdentityRows(candidateAliases) {
    const aliases = [...new Set(candidateAliases || [])].filter(Boolean);
    if (!aliases.length) return [];
    const rows = [];
    for (let offset = 0; offset < aliases.length; offset += IDENTITY_QUERY_CHUNK_SIZE) {
      const chunk = aliases.slice(offset, offset + IDENTITY_QUERY_CHUNK_SIZE);
      rows.push(...this.sqlExec(
        `SELECT
           o.id, o.link, o.status, o.status_before_sold_out, o.main_sent_at,
           o.canal2_sent_at, o.first_seen_at, o.last_seen_at, o.discard_reason,
           a.alias AS matched_alias,
           CASE
             WHEN a.alias LIKE 'id:%' THEN 0
             WHEN a.alias LIKE 'slug:%' THEN 1
             ELSE 2
           END AS alias_priority
         FROM offer_identity_aliases AS a
         JOIN offers AS o ON o.id = a.offer_id
         WHERE a.alias IN (${chunk.map(() => "?").join(", ")})
         ORDER BY alias_priority ASC, o.first_seen_at DESC, o.id ASC
         LIMIT 4096`,
        ...chunk,
      ).toArray());
    }
    return rows;
  }

  identityRowsForCardRows(rows, card, aliases) {
    const allowed = new Set(aliases || []);
    const byId = new Map();
    for (const row of rows || []) {
      if (!allowed.has(row.matched_alias)) continue;
      if (!offerIdentityCompatible({ id: row.id, link: row.link }, card)) continue;
      const previous = byId.get(row.id);
      if (!previous ||
          Number(row.alias_priority || 0) < Number(previous.alias_priority || 0) ||
          (Number(row.alias_priority || 0) === Number(previous.alias_priority || 0) &&
            String(row.first_seen_at).localeCompare(String(previous.first_seen_at)) > 0)) {
        byId.set(row.id, row);
      }
    }
    return [...byId.values()].sort((left, right) => (
      Number(left.alias_priority || 0) - Number(right.alias_priority || 0) ||
      String(right.first_seen_at).localeCompare(String(left.first_seen_at)) ||
      String(left.id).localeCompare(String(right.id))
    )).slice(0, 32);
  }

  findIdentityRows(card) {
    const aliases = this.identityAliases(card.id, card.link);
    if (!aliases.length) return [];
    const exactAliases = aliases.filter((alias) => !alias.startsWith("source:"));
    const exactRows = this.identityRowsForCardRows(
      this.queryIdentityRows(exactAliases),
      card,
      exactAliases,
    );
    return exactRows.length
      ? exactRows
      : this.identityRowsForCardRows(
          this.queryIdentityRows(aliases.filter((alias) => alias.startsWith("source:"))),
          card,
          aliases.filter((alias) => alias.startsWith("source:")),
        );
  }

  identityLookupKey(card) {
    return `${String(card?.id || "")}\u0000${String(card?.link || "")}`;
  }

  findIdentityRowsForCards(cards) {
    const descriptors = (cards || []).map((card) => {
      const aliases = this.identityAliases(card.id, card.link);
      return {
        card,
        aliases,
        exactAliases: aliases.filter((alias) => !alias.startsWith("source:")),
        sourceAliases: aliases.filter((alias) => alias.startsWith("source:")),
      };
    });
    const exactRows = this.queryIdentityRows(
      descriptors.flatMap((descriptor) => descriptor.exactAliases),
    );
    const result = new Map();
    const missingSource = [];
    for (const descriptor of descriptors) {
      const rows = this.identityRowsForCardRows(
        exactRows,
        descriptor.card,
        descriptor.exactAliases,
      );
      if (rows.length) result.set(this.identityLookupKey(descriptor.card), rows);
      else missingSource.push(descriptor);
    }
    if (missingSource.length) {
      const sourceRows = this.queryIdentityRows(
        missingSource.flatMap((descriptor) => descriptor.sourceAliases),
      );
      for (const descriptor of missingSource) {
        result.set(
          this.identityLookupKey(descriptor.card),
          this.identityRowsForCardRows(sourceRows, descriptor.card, descriptor.sourceAliases),
        );
      }
    }
    return result;
  }

  chooseIdentityKeeper(rows) {
    return [...rows].sort((a, b) => {
      const aSent = Boolean(a.main_sent_at || a.canal2_sent_at);
      const bSent = Boolean(b.main_sent_at || b.canal2_sent_at);
      if (aSent !== bSent) return aSent ? -1 : 1;
      const aBaseline = a.status === "baseline";
      const bBaseline = b.status === "baseline";
      if (aBaseline !== bBaseline) return aBaseline ? -1 : 1;
      return String(a.first_seen_at).localeCompare(String(b.first_seen_at));
    })[0];
  }

  reconcileIdentityAliases() {
    const rows = this.sqlExec(
      `SELECT id, link, status, first_seen_at, main_sent_at, canal2_sent_at
       FROM offers
       WHERE status <> 'discarded' AND NOT (status = 'delivery_quarantined'
         AND delivery_quarantine_reason = 'unknown_closed_unverified:main')`,
    ).toArray();
    const groups = new Map();
    for (const row of rows) {
      const sourceKey = offerSourceKey(row.link);
      if (!sourceKey) continue;
      const group = groups.get(sourceKey) || [];
      group.push(row);
      groups.set(sourceKey, group);
    }

    let reconciled = 0;
    for (const group of groups.values()) {
      let remaining = [...group];
      while (remaining.length) {
        const anchor = remaining.shift();
        const direct = [
          anchor,
          ...remaining.filter((candidate) => offerIdentityCompatible(anchor, candidate)),
        ];
        const keeper = this.chooseIdentityKeeper(direct);
        const component = direct.filter(
          (candidate) => offerIdentityCompatible(keeper, candidate),
        );
        const componentIds = new Set(component.map((candidate) => candidate.id));
        remaining = remaining.filter((candidate) => !componentIds.has(candidate.id));
        if (component.length < 2) continue;
        for (const duplicate of component) {
          if (duplicate.id === keeper.id) continue;
          this.sqlExec(
            `UPDATE offers SET
               status = 'discarded',
               decision_at = CASE WHEN decision_at = '' THEN datetime('now') ELSE decision_at END,
               would_send_main = 0,
               would_send_canal2 = 0,
               discard_reason = 'duplicada_identidade',
               missing_since = '',
               absence_count = 0
             WHERE id = ?`,
            duplicate.id,
          );
          reconciled += 1;
        }
      }
    }
    return reconciled;
  }

  repairConflictingOfferLinks(card, nowIso) {
    let repaired = 0;
    let currentUrl;
    try {
      currentUrl = new URL(card.link);
    } catch {
      return repaired;
    }
    const conflicts = this.sqlExec(
      `SELECT id, link FROM offers
       WHERE link = ? AND id <> ?
       ORDER BY first_seen_at ASC
       LIMIT 16`,
      card.link,
      card.id,
    ).toArray();
    for (const row of conflicts) {
      if (offerIdentityCompatible({ id: row.id, link: row.link }, card)) continue;
      const restoredId = String(row.id || "").replace(/--\d{12,14}$/u, "");
      if (!restoredId) continue;
      const restoredUrl = new URL(currentUrl.href);
      const segments = restoredUrl.pathname.split("/").filter(Boolean);
      segments[segments.length - 1] = restoredId;
      restoredUrl.pathname = `/${segments.join("/")}`;
      const cursor = this.sqlExec(
        "UPDATE offers SET link = ? WHERE id = ? AND link = ?",
        restoredUrl.href,
        row.id,
        card.link,
      );
      if (Number(cursor.rowsWritten || 0) > 0) {
        this.recordIdentityAliases(row.id, row.id, restoredUrl.href, nowIso);
        repaired += 1;
      }
    }
    return repaired;
  }

  async backfillTitleValidityKeys() {
    const rows = this.sqlExec(
      `SELECT id, preview_title, title, validity, description
       FROM offers
       WHERE title_validity_key = ''
         AND (title <> '' OR preview_title <> '')
         AND validity <> ''
       ORDER BY first_seen_at DESC
       LIMIT 300`,
    ).toArray();
    for (const row of rows) {
      const keys = await buildDedupeKeys({
        title: row.title || row.preview_title,
        validity: row.validity,
        description: row.description,
      });
      this.sqlExec(
        "UPDATE offers SET title_validity_key = ? WHERE id = ?",
        keys.titleValidityKey,
        row.id,
      );
    }
    return rows.length;
  }

  resolveListingCards(
    cards,
    nowIso,
    newStatus,
    { availabilityIdentityKeys = null, restockIdentityKeys = null } = {},
  ) {
    // offers.last_seen_at só alimenta a vitrine do catálogo e a espera de 7 dias
    // para reaproveitar um ID; a frescura das fontes usa source_observations
    // (OFFER_LAST_SEEN_TOUCH_MINUTES). Tocar cada oferta a cada 15 min custava
    // ~100 linhas escritas por toque (09/12/2026).
    const lastSeenTouchMinutes = offerRowTouchMinutes(this.env);
    const lastSeenTouchCutoff = new Date(
      Date.parse(nowIso) - lastSeenTouchMinutes * 60_000,
    ).toISOString();
    for (const card of cards) this.repairConflictingOfferLinks(card, nowIso);
    const identityRowsByCard = this.findIdentityRowsForCards(cards);
    const resolved = [];
    const resolvedIds = new Set();
    let inserted = 0;
    const insertedIds = [];
    for (const card of cards) {
      const identityRows = identityRowsByCard.get(this.identityLookupKey(card)) || [];
      const activeRows = identityRows.filter((row) => row.status !== "discarded");
      const existing = activeRows.length ? this.chooseIdentityKeeper(activeRows) : null;

      if (existing) {
        if (resolvedIds.has(existing.id)) continue;
        const authoritativePresence = availabilityIdentityKeys &&
          offerIdentityKeys(card.link).some((key) => availabilityIdentityKeys.has(key));
        const availabilitySet = authoritativePresence
          ? ", missing_since = '', absence_count = 0"
          : "";
        const availabilityWhere = authoritativePresence
          ? " OR missing_since <> '' OR absence_count <> 0"
          : "";
        this.sqlExec(
          `UPDATE offers SET
             link = ?, preview_title = ?, category = ?, card_image_url = ?,
             partner_image_url = ?, partner_name = ?,
             last_seen_at = CASE WHEN last_seen_at < ? THEN ? ELSE last_seen_at END
             ${availabilitySet}
           WHERE id = ?
             AND (
               link <> ? OR preview_title <> ? OR category <> ? OR
               card_image_url <> ? OR partner_image_url <> ? OR partner_name <> ? OR
               last_seen_at < ?${availabilityWhere}
             )`,
          card.link,
          card.previewTitle,
          card.category,
          card.cardImageUrl,
          card.partnerImageUrl,
          card.partnerName,
          lastSeenTouchCutoff,
          nowIso,
          existing.id,
          card.link,
          card.previewTitle,
          card.category,
          card.cardImageUrl,
          card.partnerImageUrl,
          card.partnerName,
          lastSeenTouchCutoff,
        );
        this.recordIdentityAliases(existing.id, card.id, card.link, nowIso);
        if (authoritativePresence && isTicketCampaign(card)) {
          this.clearTicketAbsenceProbe(existing.id);
        }
        if (
          restockIdentityKeys &&
          offerIdentityKeys(card.link).some((key) => restockIdentityKeys.has(key)) &&
          ["sold_out", "shadow_sold_out"].includes(existing.status)
        ) {
          const restockedStatus = existing.status === "shadow_sold_out"
            ? "shadow_candidate"
            : existing.main_sent_at
              ? "restocked_pending_sync"
              : existing.status_before_sold_out || "delivery_pending";
          this.sqlExec(
            `UPDATE offers SET status = ?, sold_out_at = '', restocked_at = ?,
               delivery_generation = ?,
               missing_since = '', absence_count = 0,
               main_restock_synced_at = '', canal2_restock_synced_at = '',
               main_restock_attempts = 0, canal2_restock_attempts = 0,
               main_restock_error = '', canal2_restock_error = '',
               main_restock_next_attempt_at = '', canal2_restock_next_attempt_at = ''
             WHERE id = ?`,
            restockedStatus,
            nowIso,
            this.currentDeliveryGeneration(),
            existing.id,
          );
          this.sqlExec(
            `INSERT INTO discord_availability_sync(offer_id)
             VALUES (?)
             ON CONFLICT(offer_id) DO UPDATE SET
               restock_synced_at = '', restock_attempts = 0,
               restock_error = '', restock_next_attempt_at = ''`,
            existing.id,
          );
        }
        resolved.push({ ...card, id: existing.id });
        resolvedIds.add(existing.id);
        continue;
      }

      // Um ID terminal já conhecido não volta a ser novidade só porque uma
      // fonte mais lenta ainda o mantém no payload.
      const terminal = identityRows.find((row) => row.id === card.id);
      if (terminal) {
        // Older versions discarded distinct public URLs when their visible
        // content matched another benefit. The exact page being visible again
        // is authoritative evidence that it is independently redeemable.
        if (
          terminal.status === "discarded" &&
          terminal.discard_reason === "duplicada_conteudo"
        ) {
          this.sqlExec(
            `UPDATE offers SET
               link = ?, preview_title = ?, title = ?, category = ?,
               card_image_url = ?, partner_image_url = ?, partner_name = ?,
               last_seen_at = ?, status = ?, decision_at = '',
               would_send_main = 0, would_send_canal2 = 0, discard_reason = '',
               dedupe_key = '', loose_dedupe_key = '', title_validity_key = '',
               detail_quality = '', detail_attempts = 0, detail_error = '',
               delivery_mode = '', delivery_quarantine_reason = ''
             WHERE id = ? AND status = 'discarded'
               AND discard_reason = 'duplicada_conteudo'`,
            card.link,
            card.previewTitle,
            card.previewTitle,
            card.category,
            card.cardImageUrl,
            card.partnerImageUrl,
            card.partnerName,
            nowIso,
            newStatus,
            card.id,
          );
          this.recordIdentityAliases(card.id, card.id, card.link, nowIso);
          resolved.push(card);
          resolvedIds.add(card.id);
          inserted += 1;
          insertedIds.push(card.id);
          continue;
        }
        const lastSeenAt = Date.parse(terminal?.last_seen_at || "");
        const reuseCooldownHours = envNumber(
          this.env,
          "REUSED_ID_COOLDOWN_HOURS",
          168,
          24,
          2_160,
        );
        const reusable = terminal?.status === "discarded" && Number.isFinite(lastSeenAt) &&
          Date.parse(nowIso) - lastSeenAt >= reuseCooldownHours * 3_600_000;
        this.sqlExec(
          "UPDATE offers SET last_seen_at = ? WHERE id = ? AND last_seen_at < ?",
          nowIso,
          terminal.id,
          lastSeenTouchCutoff,
        );
        if (reusable) {
          const cycle = nowIso.replace(/\D/g, "").slice(0, 12);
          const reusedCard = { ...card, id: `${card.id}--${cycle}` };
          this.insertCard(reusedCard, nowIso, newStatus);
          resolved.push(reusedCard);
          resolvedIds.add(reusedCard.id);
          inserted += 1;
          insertedIds.push(reusedCard.id);
          continue;
        }
        resolvedIds.add(card.id);
        continue;
      }

      this.insertCard(card, nowIso, newStatus);
      resolved.push(card);
      resolvedIds.add(card.id);
      inserted += 1;
      insertedIds.push(card.id);
    }
    return { cards: resolved, inserted, insertedIds };
  }

  async processPending(cardsById, now, { priorityIds = [] } = {}) {
    const priority = [...new Set(priorityIds)].slice(0, SQLITE_BOUND_PARAMETER_CHUNK);
    const batchSize = priority.length ||
      envNumber(this.env, "DETAIL_BATCH_SIZE", 4, 1, 8);
    const priorityOrder = priority.length
      ? `CASE WHEN id IN (${priority.map(() => "?").join(", ")}) THEN 0 ELSE 1 END,`
      : "";
    const pendingRows = this.sqlExec(
      `SELECT id, link, preview_title, category, card_image_url,
              partner_image_url, partner_name, detail_attempts,
              main_message_id, main_message_kind
       FROM offers
       WHERE status = 'pending_enrichment'
       ORDER BY ${priorityOrder} detail_attempts ASC, first_seen_at ASC
       LIMIT ?`,
      ...priority,
      batchSize,
    ).toArray();

    const cards = pendingRows.map((row) => cardsById.get(row.id) || {
      id: row.id,
      link: row.link,
      previewTitle: row.preview_title,
      category: row.category,
      cardImageUrl: row.card_image_url,
      partnerImageUrl: row.partner_image_url,
      partnerName: row.partner_name,
    });
    const enriched = cards.map((card) => {
      try {
        return (card.apiDetail ? prepareImmediateApiOffer(card) : null) || prepareImmediateListingOffer(card);
      } catch (failure) { return { id: card.id, failure }; }
    });
    let wouldSendMain = 0;
    let wouldSendCanal2 = 0;

    for (let index = 0; index < enriched.length; index += 1) {
      const offer = enriched[index];
      const previousAttempts = Number(pendingRows[index]?.detail_attempts || 0);
      const attempts = previousAttempts + 1;
      try {
        if (offer.failure) throw offer.failure;
        if (!offer.detailOk && attempts < 3) {
          this.sqlExec(
            `UPDATE offers
             SET detail_attempts = ?, detail_error = ?, detail_quality = ?
             WHERE id = ?`,
            attempts,
            offer.detailError,
            offer.quality,
            offer.id,
          );
          continue;
        }

        const keys = await buildDedupeKeys(offer);
        const resendThreshold = new Date(
          now.getTime() -
            envNumber(this.env, "RECENT_RESEND_BLOCK_HOURS", 168, 1, 720) * 3_600_000,
        ).toISOString();
        const sourceKey = offerSourceKey(offer.link);
        const [sourcePartner, sourceCode] = sourceKey.split("|");
        // instr em vez de LIKE: o SQLite do Durable Object recusa padrão LIKE acima de 50 bytes.
      const sourceClause = sourceKey ? "AND instr(LOWER(link), ?) > 0" : "";
        const duplicateCandidates = this.sqlExec(
          `SELECT id, link FROM offers
           WHERE id <> ?
             ${sourceClause}
             AND (
               (dedupe_key <> '' AND dedupe_key IN (?, ?))
               OR (loose_dedupe_key <> '' AND loose_dedupe_key IN (?, ?))
               OR (title_validity_key <> '' AND title_validity_key = ?)
             )
             AND (
               main_sent_at >= ?
               OR status = 'baseline'
               OR (
                 decision_at >= ?
                 AND status IN (
                   'delivery_pending', 'partial_delivery', 'shadow_candidate',
                   'delivery_unknown', 'delivery_quarantined'
                 )
               )
             )
           ORDER BY first_seen_at DESC, id ASC
           LIMIT 32`,
          offer.id,
          ...(sourceKey ? [`/${sourcePartner}/${sourceCode}-`] : []),
          keys.dedupeKey,
          keys.legacyDedupeKey,
          keys.looseDedupeKey,
          keys.legacyLooseDedupeKey,
          keys.titleValidityKey,
          resendThreshold,
          resendThreshold,
        ).toArray();
        const duplicate = duplicateCandidates.find((candidate) => {
          if (!sourceKey) return true;
          return offerSourceKey(candidate.link) === sourceKey;
        });

        const decision = duplicate
          ? {
              eligible: false,
              discardReason: "duplicada_conteudo",
              wouldSendMain: false,
              wouldSendCanal2: false,
            }
          : decideShadowDelivery(offer, {
              now,
              maxValidFromAgeHours: envNumber(this.env, "MAX_VALID_FROM_AGE_HOURS", 36, 1, 720),
            });
        const currentMode = this.currentDeliveryMode();
        const deliveryGeneration = this.currentDeliveryGeneration();
        const status = decision.eligible
          ? (currentMode === "live" ? "delivery_pending" : "shadow_candidate")
          : "discarded";
        const decisionAt = now.toISOString();
        this.sqlExec(
          `UPDATE offers SET
            title = ?, image_url = ?, validity = ?, description = ?,
            dedupe_key = ?, loose_dedupe_key = ?, title_validity_key = ?,
            detail_quality = ?,
            detail_attempts = ?, detail_error = ?, decision_at = ?,
            would_send_main = ?, would_send_canal2 = ?, discard_reason = ?,
            status = ?, delivery_mode = ?, delivery_generation = ?,
            delivery_quarantine_reason = ''
           WHERE id = ?`,
          offer.title,
          offer.imageUrl,
          offer.validity,
          offer.description,
          keys.dedupeKey,
          keys.looseDedupeKey,
          keys.titleValidityKey,
          offer.quality,
          attempts,
          offer.detailError,
          decisionAt,
          decision.wouldSendMain ? 1 : 0,
          decision.wouldSendCanal2 ? 1 : 0,
          decision.discardReason,
          status,
          currentMode,
          deliveryGeneration,
          offer.id,
        );
        wouldSendMain += decision.wouldSendMain ? 1 : 0;
        wouldSendCanal2 += decision.wouldSendCanal2 ? 1 : 0;
      } catch (error) {
        this.recordEnrichmentFailure(offer.id, attempts, error, now);
      }
    }

    return {
      enriched: enriched.length,
      wouldSendMain,
      wouldSendCanal2,
    };
  }

  // Uma oferta com erro vai para o fim da fila e, depois de várias tentativas, é dispensada com aviso.
  // Falha do armazenamento vale para todas: sobe, para não dispensar oferta boa.
  recordEnrichmentFailure(id, attempts, error, now) {
    const message = sanitizeError(error);
    if (/quota|exceeded|rows (read|written)|SQLITE_(FULL|BUSY|IOERR)/i.test(message)) throw error;
    const dismissed = attempts >= ENRICHMENT_MAX_FAILURES ? 1 : 0;
    this.sqlExec(
      `UPDATE offers SET detail_attempts = ?, detail_error = ?,
         status = CASE WHEN ? THEN 'discarded' ELSE status END,
         discard_reason = CASE WHEN ? THEN 'erro_processamento' ELSE discard_reason END,
         decision_at = CASE WHEN ? THEN ? ELSE decision_at END
       WHERE id = ? AND status = 'pending_enrichment'`,
      attempts, message.slice(0, 240), dismissed, dismissed, dismissed, now.toISOString(), id,
    );
    logEvent("error", "uol_offer_processing_failed", { offerId: id, attempt: attempts, dismissed: Boolean(dismissed), error: message });
    if (dismissed) {
      this.noticeDismissal({ key: `offer-dismissed:${id}`, severity: "warning",
        summary: "Uma oferta foi dispensada por erro no processamento", details: `${id}: ${message}`.slice(0, 240) }, now);
    }
  }

  refreshDeliveryStatus(id, now = new Date()) {
    const row = typeof id === "object" ? id : this.sqlExec(
      "SELECT * FROM offers WHERE id = ? LIMIT 1",
      id,
    ).toArray()[0];
    if (!row) return null;
    const configuration = deliveryConfiguration(
      this.env,
      telegramConfiguration(this.env),
      discordConfiguration(this.env),
    );
    const classification = classifyDeliveryRow(row, configuration, {
      ticket: isTicketCampaign(rowToOffer(row)),
      maxAttempts: envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50),
      inFlightStaleSeconds: envNumber(
        this.env,
        "DELIVERY_IN_FLIGHT_STALE_SECONDS",
        60,
        30,
        600,
      ),
      now,
    });
    if (classification.state === "closed_unverified") {
      return { row, classification, unknownTargets: [] };
    }
    const unknownTargets = [
      // Configuration changes do not resolve a previous ambiguous transport result.
      ...["main", "canal2", "discord"].filter(target => row[`${target}_delivery_unknown_at`]),
      ...(row.delivery_unknown_at ? String(row.delivery_unknown_target || "").split(",") : []),
      ...(classification.unknownTargets || []),
      ...(classification.state === "unknown" ? classification.targets || [] : []),
      classification.state === "unknown" ? classification.target || "" : "",
    ].filter(Boolean).filter(
      (target, index, values) => values.indexOf(target) === index,
    );
    const fields = {
      status: row.status,
      delivery_dead_letter_at: row.delivery_dead_letter_at || "",
      delivery_dead_letter_reason: row.delivery_dead_letter_reason || "",
      delivery_unknown_at: row.delivery_unknown_at || "",
      delivery_unknown_target: row.delivery_unknown_target || "",
    };
    if (unknownTargets.length) {
      fields.status = "delivery_unknown";
      fields.delivery_unknown_at ||= now.toISOString();
      fields.delivery_unknown_target = unknownTargets.join(",");
    } else if (classification.state === "dead_letter") {
      fields.status = "delivery_dead_letter";
      fields.delivery_dead_letter_at ||= now.toISOString();
      fields.delivery_dead_letter_reason = "delivery_attempts_exhausted";
    } else if (classification.state === "blocked_configuration") {
      fields.status = "delivery_blocked_configuration";
      fields.delivery_dead_letter_reason = "delivery_configuration_incomplete";
    } else {
      fields.status = classification.state === "complete" ? "delivered" :
        row.main_sent_at ? "partial_delivery" : "delivery_pending";
      fields.delivery_dead_letter_at = "";
      fields.delivery_dead_letter_reason = "";
      fields.delivery_unknown_at = "";
      fields.delivery_unknown_target = "";
    }
    const reconciledStatus = fields.status;
    if (Object.entries(fields).some(([key, value]) => (row[key] || "") !== value)) {
      this.sqlExec(
        `UPDATE offers SET status = ?, delivery_dead_letter_at = ?,
           delivery_dead_letter_reason = ?, delivery_unknown_at = ?,
           delivery_unknown_target = ? WHERE id = ?`,
        fields.status, fields.delivery_dead_letter_at, fields.delivery_dead_letter_reason,
        fields.delivery_unknown_at, fields.delivery_unknown_target, row.id,
      );
    }
    if (reconciledStatus !== row.status) {
      this.recordDeliveryLedgerEvent({
        offerId: row.id,
        target: "aggregate",
        operation: "reconciliation",
        state: reconciledStatus,
        attempt: 0,
        generation: row.delivery_generation,
        occurredAt: now.toISOString(),
      });
    }
    return { row, classification, unknownTargets };
  }

  deliveryQueueSlo(now = new Date()) {
    const rows = this.sqlExec(
      `SELECT status, first_seen_at, decision_at, main_sent_at,
              main_delivery_attempts, main_delivery_next_attempt_at,
              main_delivery_in_flight_at, main_delivery_unknown_at,
              delivery_unknown_target, delivery_unknown_at,
              delivery_generation, would_send_main
       FROM offers
       WHERE status IN (
         'delivery_pending', 'partial_delivery', 'delivery_unknown',
         'delivery_dead_letter', 'delivery_blocked_configuration'
       )
       ORDER BY first_seen_at ASC
       LIMIT 128`,
    ).toArray();
    return summarizeQueueSlo(rows, now, {
      mainDeliveryReady: telegramConfiguration(this.env).mainReady,
      maxAttempts: envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50),
      inFlightStaleSeconds: envNumber(this.env, "DELIVERY_IN_FLIGHT_STALE_SECONDS", 60, 30, 600),
      currentGeneration: this.currentDeliveryGeneration(),
    });
  }

  // Retorna a linha (já atualizada) a entregar, ou null quando a oferta foi
  // absorvida por outra mais antiga da mesma peça e não deve ser enviada.
  mergeTheaterGroup(candidate, now, generation) {
    const current = this.sqlExec(
      "SELECT * FROM offers WHERE id = ? LIMIT 1", candidate.id,
    ).toArray()[0];
    if (!current) return null;
    if (current.group_items_json) {
      return parseGroupedOffers(current.group_items_json) ? current : null;
    }
    if (current.main_sent_at || current.discord_sent_at || current.canal2_sent_at ||
        Number(current.main_delivery_attempts || 0) > 0 ||
        Number(current.discord_delivery_attempts || 0) > 0) {
      return current;
    }
    const key = theaterGroupKey(current);
    if (!key) return current;
    const horizon = new Date(
      Date.parse(current.first_seen_at) - 15 * 60_000,
    ).toISOString();
    const siblings = this.sqlExec(
      `SELECT * FROM offers
       WHERE id <> ? AND delivery_generation = ? AND delivery_mode = 'live'
         AND status = 'delivery_pending' AND group_items_json = ''
         AND main_sent_at = '' AND canal2_sent_at = '' AND discord_sent_at = ''
         AND main_delivery_attempts = 0 AND discord_delivery_attempts = 0
         AND main_delivery_in_flight_at = '' AND discord_delivery_in_flight_at = ''
         AND lower(link) LIKE '%/campanhasdeingresso/%'
         AND first_seen_at >= ?`,
      current.id, generation, horizon,
    ).toArray().filter(row => isGroupableOffer(row) &&
      isTheaterLink(row.link) === isTheaterLink(current.link) && theaterGroupKey(row) === key);
    if (!siblings.length) return current;
    const members = [current, ...siblings];
    const ordered = members.sort((left, right) => (
      String(left.first_seen_at).localeCompare(String(right.first_seen_at)) ||
      String(left.id).localeCompare(String(right.id))
    ));
    // No teatro a mais antiga lidera e as demais aguardam. Show nunca espera: quem chega à vez
    // lidera e leva as outras junto, porque o link precisa sair o quanto antes.
    if (isTheaterLink(current.link) && ordered[0].id !== current.id) return null;
    const group = buildGroupedOffers(ordered);
    const nowIso = now.toISOString();
    this.sqlExec(
      "UPDATE offers SET group_items_json = ? WHERE id = ? AND group_items_json = ''",
      JSON.stringify(group), current.id,
    );
    for (const follower of ordered.filter((row) => row.id !== current.id)) {
      this.sqlExec(
        `UPDATE offers SET group_items_json = ?, main_sent_at = ?,
           canal2_sent_at = CASE WHEN would_send_canal2 = 1 THEN ? ELSE canal2_sent_at END,
           discord_sent_at = CASE WHEN link LIKE '%/campanhasdeingresso/%' THEN ? ELSE discord_sent_at END
         WHERE id = ? AND group_items_json = '' AND main_sent_at = ''`,
        JSON.stringify({ mergedInto: current.id }), nowIso, nowIso, nowIso, follower.id,
      );
      this.refreshDeliveryStatus(follower.id, now);
      this.recordDeliveryLedgerEvent({
        offerId: follower.id, target: "aggregate", operation: "delivery",
        state: "merged_into_group", attempt: 0, generation, occurredAt: nowIso,
        dedupeKey: `${follower.id}|group|${current.id}|${generation}`,
      });
    }
    this.trackGroupLeader(current.id, nowIso);
    logEvent("info", "uol_theater_group_merged", {
      leaderId: current.id, members: ordered.length,
    });
    return this.sqlExec("SELECT * FROM offers WHERE id = ? LIMIT 1", current.id).toArray()[0];
  }

  // Líderes dos últimos 7 dias, para acompanhar o esgotamento de cada data sem varrer a tabela.
  groupLeaders() {
    try { const value = JSON.parse(this.metadataValue("grouped_leaders") || "[]"); return Array.isArray(value) ? value : []; }
    catch { return []; }
  }

  trackGroupLeader(id, at) {
    const cutoff = new Date(Date.parse(at) - 7 * 86_400_000).toISOString();
    const kept = this.groupLeaders().filter((entry) => entry.id !== id && entry.at >= cutoff);
    this.setMetadata("grouped_leaders", JSON.stringify([...kept, { id, at }].slice(-60)));
  }

  // Copia para o post agrupado o estado de cada data. Grava só quando muda.
  syncGroupedItemStates() {
    const groups = [];
    for (const entry of this.groupLeaders()) {
      const leader = this.sqlExec("SELECT * FROM offers WHERE id = ? LIMIT 1", entry.id).toArray()[0];
      let group = null;
      try { group = JSON.parse(leader?.group_items_json || "null"); } catch {}
      if (!Array.isArray(group?.items) || group.items.length < 2) continue;
      const ids = group.items.map((item) => item.id);
      const states = new Map(this.sqlExec(
        `SELECT id, status, sold_out_at FROM offers WHERE id IN (${ids.map(() => "?").join(", ")})`, ...ids,
      ).toArray().map((row) => [row.id, row]));
      const items = group.items.map(({ soldOutAt: _previous, ...item }) => {
        const state = states.get(item.id);
        return state?.status === "sold_out" ? { ...item, soldOutAt: state.sold_out_at } : item;
      });
      const next = { ...group, items };
      if (JSON.stringify(next) !== leader.group_items_json) {
        leader.group_items_json = JSON.stringify(next);
        this.sqlExec("UPDATE offers SET group_items_json = ? WHERE id = ?", leader.group_items_json, leader.id);
      }
      groups.push({ leader, group: next });
    }
    return groups;
  }

  // Reedita o post agrupado quando alguma data esgota ou volta. O WhatsApp não permite edição.
  async publishGroupedAvailability() {
    let edited = 0;
    for (const { leader, group } of this.syncGroupedItemStates()) {
      const signature = groupSignature(group.items);
      if (signature === (group.published || "o".repeat(group.items.length)) || !leader.main_message_id) continue;
      if (edited >= 2) break;
      edited += 1;
      const offer = rowToOffer(leader);
      const proxyUrl = String(leader.discord_image_proxy_url || "").trim();
      const view = proxyUrl ? { ...offer, imageUrl: proxyUrl } : offer;
      // No canal principal a edição mantém o convite aos comentários.
      const edits = [["main", () => editMainOfferMessage(this.env,
        { messageId: leader.main_message_id, messageKind: leader.main_message_kind, offer: view })]];
      if (String(this.env.CANAL2_ID || "") && Number(leader.canal2_message_id) > 0) {
        edits.push(["canal2", () => editSoldOutMessage(this.env, { chatId: String(this.env.CANAL2_ID),
          messageId: leader.canal2_message_id, messageKind: leader.main_message_kind, offer: view, soldOutAt: "" })]);
      }
      if (leader.discord_message_id && String(this.env.DISCORD_WEBHOOK_URL || "").trim()) {
        edits.push(["discord", async () => editDiscordOffer(this.env, { messageId: leader.discord_message_id,
          offer: { ...await this.enrichDiscordOfferForCard(offer), ...(proxyUrl ? { imageUrl: proxyUrl } : {}) },
          webhookUrl: this.env.DISCORD_WEBHOOK_URL })]);
      }
      let failed = false;
      for (const [target, run] of edits) {
        try { await run(); }
        catch (error) {
          if (isTelegramMessageMissingError(error)) continue;
          failed = true;
          logEvent("warn", "uol_group_availability_edit_failed", { offerId: leader.id, target, error: sanitizeError(error) });
        }
      }
      const attempts = failed ? Number(group.editAttempts || 0) + 1 : 0;
      // Depois de cinco falhas desiste deste estado, para não insistir para sempre.
      const done = !failed || attempts >= 5;
      this.sqlExec("UPDATE offers SET group_items_json = ? WHERE id = ?", JSON.stringify({ ...group,
        ...(done ? { published: signature, editAttempts: 0 } : { editAttempts: attempts }) }), leader.id);
    }
    return edited;
  }

  // O Discord processa o embed de forma assíncrona: a resposta do envio quase
  // sempre vem sem proxy_url. Sem ele o Telegram (que não alcança a imagem da UOL
  // por URL nem por upload) espera 60s e cai para texto. Buscar a mensagem já
  // publicada traz o proxy a tempo da próxima tentativa do canal principal.
  async resolveTicketDiscordProxies(rows) {
    const pending = rows.filter((row) => !row.main_sent_at &&
      String(row.discord_message_id || "").trim() &&
      !String(row.discord_image_proxy_url || "").trim() &&
      isTicketCampaign(rowToOffer(row)));
    await Promise.all(pending.map(async (row) => {
      try {
        const proxyUrl = await getDiscordMessageImageProxy(this.env, row.discord_message_id);
        if (!proxyUrl) return;
        this.sqlExec(
          "UPDATE offers SET discord_image_proxy_url = ? WHERE id = ? AND discord_image_proxy_url = ''",
          proxyUrl, row.id,
        );
        row.discord_image_proxy_url = proxyUrl;
      } catch (error) {
        logEvent("warn", "uol_discord_image_proxy_unavailable", {
          offerId: row.id, error: sanitizeError(error),
        });
      }
    }));
  }

  async processDeliveryQueue(
    now,
    {
      priorityIds = [],
      rows = null,
      waitForMainImage = true,
      targetNames = [],
    } = {},
  ) {
    if (this.currentDeliveryMode() !== "live") {
      return { mainSent: 0, canal2Sent: 0, discordSent: 0, failed: 0 };
    }
    const telegram = telegramConfiguration(this.env);
    const discord = discordConfiguration(this.env);
    const configuration = deliveryConfiguration(this.env, telegram, discord);
    const generation = this.currentDeliveryGeneration();
    const priorityList = [...new Set(priorityIds)].slice(0, SQLITE_BOUND_PARAMETER_CHUNK);
    const priority = new Set(priorityList);
    const requestedTargets = [...new Set(targetNames)].filter(
      (target) => ["main", "canal2", "discord"].includes(target),
    );
    const effectiveTargets = requestedTargets.length ? requestedTargets : ["main", "canal2", "discord"];
    const queueSlo = this.deliveryQueueSlo(now);
    const budget = chooseDeliveryBudget({
      storageReadBudget: this.storageUsageSnapshot(now),
      queueSlo,
      configuredBatch: envNumber(this.env, "DELIVERY_BATCH_SIZE", 4, 1, 8),
      configuredConcurrency: envNumber(this.env, "DELIVERY_CONCURRENCY", 6, 1, 6),
      priorityCount: priority.size,
    });
    const hasRecentSuppliedRows = Array.isArray(rows) && rows.some(
      (row) => isRecentDeliveryDecision(row, now),
    );
    const prioritySecondaryOnly = budget.reason === "quota_reserve" && (
      (budget.allowPrioritySecondary && priority.size > 0) ||
      hasRecentSuppliedRows
    );
    if (
      budget.deferSecondary &&
      requestedTargets.length &&
      !requestedTargets.includes("main") &&
      !prioritySecondaryOnly &&
      budget.reason !== "quota_reserve"
    ) {
      return {
        mainSent: 0,
        canal2Sent: 0,
        discordSent: 0,
        failed: 0,
        deferred: true,
        deferredReason: budget.reason,
      };
    }
    const batchSize = Math.max(
      budget.batchSize,
      Math.min(100, priority.size),
    );
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    const inFlightStaleSeconds = envNumber(
      this.env,
      "DELIVERY_IN_FLIGHT_STALE_SECONDS",
      60,
      30,
      600,
    );
    // Bind the priority set once, even when budget eligibility and ordering both
    // reference it. A full priority batch must stay below SQLite's binding cap.
    const priorityCte = priorityList.length
      ? "WITH queue_priority AS (SELECT value AS id FROM json_each(?))"
      : "";
    const priorityOrder = priorityList.length
      ? "CASE WHEN id IN (SELECT id FROM queue_priority) THEN 0 ELSE 1 END,"
      : "";
    const recentPriorityOrder = budget.reason === "quota_reserve"
      ? "CASE WHEN decision_at >= ? AND decision_at <= ? THEN 0 ELSE 1 END,"
      : "";
    const recentPriorityArguments = budget.reason === "quota_reserve"
      ? [
          new Date(now.getTime() - RECENT_DELIVERY_PRIORITY_MS).toISOString(),
          now.toISOString(),
        ]
      : [];
    // Rank genuinely eligible targets before applying LIMIT. Aggregate terminal
    // rows remain available for reconciliation but cannot monopolize the batch.
    const candidateTargets = effectiveTargets
      .filter(target => target === "main" || !budget.deferSecondary || budget.reason === "quota_reserve")
      .filter(target => configuration[target]?.ready && configuration[target]?.enabled !== false);
    const eligibleArguments = [];
    const eligibleClauses = candidateTargets.map(target => {
      let budgetClause = "";
      if (target !== "main" && budget.deferSecondary) {
        const exceptions = [];
        if (budget.allowPrioritySecondary && priorityList.length) {
          exceptions.push("id IN (SELECT id FROM queue_priority)");
        }
        exceptions.push("(decision_at >= ? AND decision_at <= ?)");
        eligibleArguments.push(...recentPriorityArguments);
        budgetClause = `(${exceptions.join(" OR ")}) AND `;
      }
      eligibleArguments.push(maxAttempts, now.toISOString());
      const dependency = target === "canal2" ? "would_send_canal2 = 1 AND main_sent_at <> '' AND "
        : target === "discord" ? "link LIKE '%/campanhasdeingresso/%' AND " : "would_send_main = 1 AND ";
      return `(${budgetClause}${dependency}${target}_sent_at = ''
        AND ${target}_delivery_unknown_at = ''
        AND NOT (delivery_unknown_target = '${target}' AND delivery_unknown_at <> '')
        AND ${target}_delivery_in_flight_at = ''
        AND ${target}_delivery_attempts < ?
        AND (${target}_delivery_next_attempt_at = '' OR ${target}_delivery_next_attempt_at <= ?))`;
    });
    const eligibleOrder = eligibleClauses.length
      ? `CASE WHEN ${eligibleClauses.join(" OR ")} THEN 0 ELSE 1 END,`
      : "";
    const candidateLimit = Math.min(256, Math.max(batchSize * 8, priorityList.length + 32));
    const candidates = rows || this.sqlExec(
      `${priorityCte} SELECT * FROM offers
       WHERE status IN (
         'delivery_pending', 'partial_delivery', 'delivery_blocked_configuration',
         'delivery_dead_letter', 'delivery_unknown'
       )
         AND delivery_generation = ?
       ORDER BY ${eligibleOrder} ${priorityOrder} ${recentPriorityOrder} first_seen_at ASC
       LIMIT ?`,
      ...(priorityList.length ? [JSON.stringify(priorityList)] : []),
      generation,
      ...eligibleArguments,
      ...recentPriorityArguments,
      candidateLimit,
    ).toArray();
    // Looking up recent rows is required before deciding whether a quota-only
    // secondary call can proceed. Preserve the deferred response contract when
    // neither the request nor any loaded row has an allowed exception.
    if (
      budget.deferSecondary && requestedTargets.length &&
      !requestedTargets.includes("main") && !prioritySecondaryOnly &&
      !candidates.some(row => budget.reason === "quota_reserve" && isRecentDeliveryDecision(row, now))
    ) {
      return {
        mainSent: 0, canal2Sent: 0, discordSent: 0, failed: 0,
        deferred: true, deferredReason: budget.reason,
      };
    }
    const actionable = [];

    for (let candidate of candidates) {
      try {
        // Datas do mesmo evento viram uma única mensagem em lista. Só teatro espera as demais;
        // show agrupa o que já chegou junto, sem atraso.
        if (isGroupableOffer(candidate)) {
          if (isTheaterHeld(candidate, now, this.env)) continue;
          candidate = this.mergeTheaterGroup(candidate, now, generation);
          if (!candidate) continue;
        }
        const row = candidate;
        const rowIsPriority = priority.has(row.id);
        const rowIsRecentPriority = budget.reason === "quota_reserve" &&
          isRecentDeliveryDecision(row, now);
        const priorityMayUseSecondary = !budget.deferSecondary || (
          budget.reason === "quota_reserve" && (
            (rowIsPriority && budget.allowPrioritySecondary) ||
            rowIsRecentPriority
          )
        );
        const rowTargets = budget.deferSecondary && !priorityMayUseSecondary
          ? effectiveTargets.includes("main") ? ["main"] : []
          : effectiveTargets;
        if (!rowTargets.length) continue;
        const classification = classifyDeliveryRow(row, configuration, {
          ticket: isTicketCampaign(rowToOffer(row)),
          maxAttempts,
          inFlightStaleSeconds,
          targetNames: rowTargets,
          now,
        });
        for (const target of classification.staleUnknownTargets || []) {
          const columns = {
            main: ["main_delivery_in_flight_at", "main_delivery_unknown_at"],
            canal2: ["canal2_delivery_in_flight_at", "canal2_delivery_unknown_at"],
            discord: ["discord_delivery_in_flight_at", "discord_delivery_unknown_at"],
          }[target];
          if (!columns) continue;
          this.sqlExec(
            `UPDATE offers SET ${columns[0]} = '', ${columns[1]} = ?,
               status = 'delivery_unknown', delivery_unknown_at = ?,
               delivery_unknown_target = ? WHERE id = ? AND delivery_generation = ?
                 AND ${columns[0]} = ? AND ${target}_delivery_attempts = ?`,
            now.toISOString(),
            now.toISOString(),
            target,
            row.id, generation, row[columns[0]], row[`${target}_delivery_attempts`],
          );
        }
        if (classification.state === "actionable") {
          actionable.push({
            row,
            classification,
            recentPriority: rowIsRecentPriority,
            targetNames: rowTargets,
          });
        } else {
          // Aggregate status is always computed against every required target,
          // even when this invocation owns only the critical or maintenance set.
          this.refreshDeliveryStatus(classification.staleUnknownTargets?.length ? row.id : row, now);
        }
      } catch (error) {
        logEvent("error", "uol_delivery_candidate_failed", { offerId: candidate?.id || "", error: sanitizeError(error) });
      }
    }

    let mainSent = 0;
    let canal2Sent = 0;
    let discordSent = 0;
    let failed = 0;

    const deliverableStatuses = new Set([
      "delivery_pending", "partial_delivery", "delivery_blocked_configuration",
      "delivery_dead_letter", "delivery_unknown",
    ]);
    const eligibleRow = (row) => row && deliverableStatuses.has(row.status) &&
      row.delivery_mode === "live" && Number(row.delivery_generation) === generation;
    const claimWhere = (target) => `id = ? AND delivery_generation = ?
      AND ${target}_delivery_attempts = ? AND ${target}_delivery_in_flight_at = ?`;
    const claimArgs = (claim) => [claim.id, generation, claim.attempts, claim.attemptedAt];
    const beginAttempt = (rowId, target, previousAttempts, attemptedAt) => {
      // Recheck all dispatch eligibility immediately before the synchronous
      // compare-and-set. A selected snapshot may predate another invocation.
      if (this.currentDeliveryMode() !== "live" ||
          this.currentDeliveryGeneration() !== generation) return null;
      const row = this.sqlExec("SELECT * FROM offers WHERE id = ? LIMIT 1", rowId).toArray()[0];
      if (!eligibleRow(row) || (target === "main" && !row.would_send_main)) return null;
      const freshConfiguration = deliveryConfiguration(
        this.env, telegramConfiguration(this.env), discordConfiguration(this.env),
      );
      const freshTarget = classifyDeliveryRow(row, freshConfiguration, {
        ticket: isTicketCampaign(rowToOffer(row)), maxAttempts, inFlightStaleSeconds,
        targetNames: [target], now: new Date(attemptedAt),
      }).actionable.find(item => item.target === target);
      if (!freshTarget || freshTarget.attempts !== previousAttempts ||
          (target === "canal2" && !Number(row.main_message_id || 0))) return null;
      const attempts = previousAttempts + 1;
      // Only this atomic compare-and-set grants permission to call transport.
      const claimed = this.sqlExec(
        `UPDATE offers SET ${target}_delivery_attempts = ?, ${target}_delivery_error = '',
           ${target}_delivery_in_flight_at = ?, ${target}_delivery_next_attempt_at = ''
         WHERE id = ? AND delivery_generation = ? AND delivery_mode = 'live'
           AND status IN ('delivery_pending', 'partial_delivery', 'delivery_blocked_configuration',
             'delivery_dead_letter', 'delivery_unknown')
           AND ${target}_delivery_attempts = ? AND ${target}_delivery_in_flight_at = ''
           AND ${target}_sent_at = '' AND ${target}_delivery_unknown_at = ''
           AND NOT (delivery_unknown_at <> '' AND
             instr(',' || delivery_unknown_target || ',', ',' || ? || ',') > 0)
           AND (${target}_delivery_next_attempt_at = '' OR ${target}_delivery_next_attempt_at <= ?)
         RETURNING id`,
        attempts, attemptedAt, rowId, generation, previousAttempts, target, attemptedAt,
      ).toArray()[0];
      if (!claimed) return null;
      this.recordDeliveryLedgerEvent({
        offerId: rowId, target, operation: "delivery", state: "attempt_started",
        attempt: attempts, generation, occurredAt: attemptedAt,
        dedupeKey: `${rowId}|${target}|delivery|${generation}|${attempts}|${attemptedAt}|started`,
      });
      return { id: rowId, target, attempts, attemptedAt };
    };
    const recordOutcome = (claim, state, details = {}) => this.recordDeliveryLedgerEvent({
      offerId: claim.id, target: claim.target, operation: "delivery", state,
      attempt: claim.attempts, generation, occurredAt: new Date().toISOString(),
      dedupeKey: `${claim.id}|${claim.target}|delivery|${generation}|${claim.attempts}|${claim.attemptedAt}|${state}`,
      ...details,
    });
    const recordFailure = (claim, error) => {
      const { target, attempts } = claim;
      const message = sanitizeError(error);
      const unknown = isAmbiguousDeliveryError(error);
      const occurredAt = new Date().toISOString();
      const updated = unknown
        ? this.sqlExec(
          `UPDATE offers SET ${target}_delivery_error = ?, ${target}_delivery_in_flight_at = '',
             ${target}_delivery_next_attempt_at = '', ${target}_delivery_unknown_at = ?,
             status = 'delivery_unknown', delivery_unknown_at = ?, delivery_unknown_target = ?
           WHERE ${claimWhere(target)} RETURNING id`,
          `ambiguous:${message}`.slice(0, 240), occurredAt, occurredAt, target, ...claimArgs(claim),
        ).toArray().length
        : this.sqlExec(
          `UPDATE offers SET ${target}_delivery_error = ?, ${target}_delivery_in_flight_at = '',
             ${target}_delivery_next_attempt_at = ?
           WHERE ${claimWhere(target)} RETURNING id`,
          message, deliveryRetryAt(error, attempts), ...claimArgs(claim),
        ).toArray().length;
      recordOutcome(claim, updated ? (unknown ? "unknown" : "failed") : "late_failure", {
        occurredAt, error: unknown ? `ambiguous:${message}` : message,
      });
      // Non-ticket offers are not worth a critical incident: when the Telegram
      // outcome is ambiguous, close the offer without resending (a resend could
      // duplicate it) and without an alert (owner decision, 19/11/2026).
      // Tickets keep the unknown state, so they still reach the owner.
      if (updated && unknown && target === "main") {
        try {
          const unknownRow = this.sqlExec(
            "SELECT * FROM offers WHERE id = ? LIMIT 1", claim.id,
          ).toArray()[0];
          if (unknownRow && !isTicketCampaign(rowToOffer(unknownRow))) {
            this.closeUnknownMain(claim.id, {
              evidenceReference: "operator:auto-non-ticket-ambiguous",
              expectedGeneration: generation,
              expectedAttempt: attempts,
              expectedUnknownAt: occurredAt,
            }, occurredAt);
          }
        } catch (closeError) {
          // Other debt or a conflict: it stays unknown, as before.
          logEvent("warn", "uol_non_ticket_unknown_close_skipped", {
            offerId: claim.id, error: sanitizeError(closeError),
          });
        }
      }
      return updated ? (unknown ? "unknown" : "retry") : "stale";
    };
    const preserveAcceptedReceipt = (claim, externalId, error, committed) => {
      // Once transport returns a receipt, storage errors cannot grant another
      // transport attempt. Keep the receipt independently of the offer update.
      try {
        recordOutcome(claim, "late_sent", {
          externalId: String(externalId), error: sanitizeError(error),
        });
      } catch {}
      if (!committed) {
        const occurredAt = new Date().toISOString();
        try {
          this.sqlExec(
            `UPDATE offers SET ${claim.target}_delivery_error = 'ambiguous:receipt_persistence_failed',
               ${claim.target}_delivery_in_flight_at = '', ${claim.target}_delivery_next_attempt_at = '',
               ${claim.target}_delivery_unknown_at = ?, status = 'delivery_unknown',
               delivery_unknown_at = ?, delivery_unknown_target = ?
             WHERE ${claimWhere(claim.target)} AND ${claim.target}_sent_at = '' RETURNING id`,
            occurredAt, occurredAt, claim.target, ...claimArgs(claim),
          ).toArray();
        } catch {
          // The original in-flight claim remains the durable replay barrier
          // when even quarantine storage is unavailable.
        }
      }
      logEvent("warn", "uol_delivery_receipt_persistence_failed", {
        offerId: claim.id, target: claim.target, committed, error: sanitizeError(error),
      });
    };

    actionable.sort((left, right) => (
      Number(priority.has(right.row.id)) - Number(priority.has(left.row.id)) ||
      Number(right.recentPriority) - Number(left.recentPriority) ||
      String(left.row.first_seen_at).localeCompare(String(right.row.first_seen_at))
    ));
    const concurrency = budget.concurrency;
    const batch = actionable.slice(0, batchSize);
    await this.resolveTicketDiscordProxies(batch.map((entry) => entry.row));
    const selected = batch.map(({ row, classification, targetNames }) => {
      const offer = rowToOffer(row);
      const imageProxyUrl = String(row.discord_image_proxy_url || "").trim();
      return {
        row,
        classification,
        targetNames,
        offer,
        telegramState: this.telegramOfferWithImageState(
          offer,
          imageProxyUrl ? {
            imageUrl: imageProxyUrl,
            telegramImageRemoteStrategy: "discord_proxy",
          } : {},
        ),
      };
    });
    const stillCurrent = () => this.currentDeliveryMode() === "live" &&
      this.currentDeliveryGeneration() === generation;

    // Primeiro despacha todos os destinos principais com concorrência pequena.
    // Assim uma rajada não deixa a oferta N esperando Discord/Canal 2 da N-1.
    const allowedTargets = requestedTargets;
    if (!allowedTargets.length || allowedTargets.includes("main")) {
      await runBounded(selected, concurrency, async (entry) => {
      if (!stillCurrent()) return;
      const target = entry.classification.actionable.find((item) => item.target === "main");
      if (!target) return;
      const attempts = target.attempts + 1;
      const claim = beginAttempt(entry.row.id, "main", target.attempts, new Date().toISOString());
      if (!claim) return;
      const mainOffer = waitForMainImage
        ? mainImageDeliveryOffer(
            entry.telegramState.offer,
            new Date(),
            envNumber(this.env, "MAIN_IMAGE_WAIT_SECONDS", 60, 1, 300),
            photoMutationSafetySeconds(
              envNumber(this.env, "MAIN_IMAGE_WAIT_SECONDS", 60, 1, 300),
              envNumber(this.env, "MAIN_PHOTO_WINDOW_SECONDS", 45, 1, 300),
              TELEGRAM_MUTATION_TIMEOUT_SECONDS,
            ),
          )
        : { ...entry.telegramState.offer, deferTextFallback: false };
      let acceptedMessageId = "";
      let receiptCommitted = false;
      try {
        const result = await sendMainOffer(this.env, mainOffer);
        if (result.deferred) {
          const deferred = deferredMainDeliveryState(
            target.attempts,
            mainOffer.imageDeadlineAt,
            new Date(),
          );
          const updated = this.sqlExec(
            `UPDATE offers SET main_delivery_attempts = ?,
               main_delivery_error = '', main_delivery_in_flight_at = '',
               main_delivery_next_attempt_at = ? WHERE ${claimWhere('main')} RETURNING id`,
            deferred.attempts, deferred.nextAttemptAt, ...claimArgs(claim),
          ).toArray().length;
          if (!updated) { recordOutcome(claim, 'late_deferred'); return; }
          this.recordImageDelivery(entry.row.id, entry.telegramState.imageKey, result);
          this.recordDeliveryLedgerEvent({
            offerId: entry.row.id,
            target: "main",
            operation: "image",
            state: "deferred",
            attempt: attempts,
            generation,
            occurredAt: new Date().toISOString(),
          });
          return;
        }
        if (!result.messageId) {
          throw Object.assign(new Error("telegram_main_message_id_missing"), { ambiguous: true });
        }
        acceptedMessageId = result.messageId;
        const sentAt = new Date().toISOString();
        const updated = this.sqlExec(
          `UPDATE offers SET main_message_id = ?, main_message_kind = ?, main_sent_at = ?,
             main_delivery_error = '', main_delivery_in_flight_at = '',
             main_delivery_next_attempt_at = '', main_delivery_unknown_at = '',
             main_image_upgrade_next_attempt_at = ?
           WHERE ${claimWhere('main')} RETURNING id`,
          result.messageId,
          result.messageKind,
          sentAt,
          result.imageStrategy === "text_timeout"
            ? new Date(
                Date.now() + envNumber(this.env, "ALARM_INTERVAL_SECONDS", 30, 10, 3_600) * 1_000,
              ).toISOString()
            : "",
          ...claimArgs(claim),
        ).toArray().length;
        if (!updated) { recordOutcome(claim, "late_sent", { externalId: String(result.messageId) }); return; }
        receiptCommitted = true;
        mainSent += 1;
        this.recordImageDelivery(entry.row.id, entry.telegramState.imageKey, result);
        this.recordDeliveryLedgerEvent({
          offerId: entry.row.id,
          target: "main",
          operation: "delivery",
          state: "sent",
          attempt: attempts,
          generation,
          occurredAt: sentAt,
          externalId: String(result.messageId),
        });
      } catch (error) {
        if (acceptedMessageId) preserveAcceptedReceipt(claim, acceptedMessageId, error, receiptCommitted);
        else recordFailure(claim, error);
        failed += 1;
      }
      });
    }

    // Cópias do Canal 2 dependem somente da confirmação do principal e também
    // são processadas antes do Discord, que nunca entra no caminho crítico.
    if (!allowedTargets.length || allowedTargets.includes("canal2")) {
      await runBounded(selected, concurrency, async (entry) => {
      if (!stillCurrent()) return;
      if (!entry.targetNames.includes("canal2")) return;
      const row = this.sqlExec(
        "SELECT * FROM offers WHERE id = ? LIMIT 1",
        entry.row.id,
      ).toArray()[0];
      if (!row) return;
      const target = classifyDeliveryRow(row, configuration, {
        ticket: isTicketCampaign(rowToOffer(row)),
        maxAttempts,
        inFlightStaleSeconds,
        targetNames: ["canal2"],
        now: new Date(),
      }).actionable.find((item) => item.target === "canal2");
      if (!target || !Number(row.main_message_id || 0) || !row.main_sent_at) return;
      const attempts = target.attempts + 1;
      const claim = beginAttempt(row.id, "canal2", target.attempts, new Date().toISOString());
      if (!claim) return;
      let acceptedMessageId = "";
      let receiptCommitted = false;
      try {
        const result = await forwardToCanal2(this.env, Number(row.main_message_id));
        if (!result.messageId) {
          throw Object.assign(
            new Error("telegram_canal2_message_id_missing"),
            { ambiguous: true },
          );
        }
        acceptedMessageId = result.messageId;
        const updated = this.sqlExec(
          `UPDATE offers SET canal2_message_id = ?, canal2_sent_at = ?,
             canal2_delivery_error = '', canal2_delivery_in_flight_at = '',
             canal2_delivery_next_attempt_at = '', canal2_delivery_unknown_at = ''
           WHERE ${claimWhere('canal2')} RETURNING id`,
          result.messageId,
          new Date().toISOString(),
          ...claimArgs(claim),
        ).toArray().length;
        if (!updated) { recordOutcome(claim, "late_sent", { externalId: String(result.messageId) }); return; }
        receiptCommitted = true;
        canal2Sent += 1;

        this.recordDeliveryLedgerEvent({
          offerId: row.id,
          target: "canal2",
          operation: "delivery",
          state: "sent",
          attempt: attempts,
          generation,
          occurredAt: new Date().toISOString(),
          externalId: String(result.messageId),
        });
      } catch (error) {
        if (acceptedMessageId) preserveAcceptedReceipt(claim, acceptedMessageId, error, receiptCommitted);
        else recordFailure(claim, error);
        failed += 1;
      }
      });
    }

    if (!allowedTargets.length || allowedTargets.includes("discord")) {
      await runBounded(selected, concurrency, async (entry) => {
      if (!stillCurrent()) return;
      if (!entry.targetNames.includes("discord")) return;
      const row = this.sqlExec(
        "SELECT * FROM offers WHERE id = ? LIMIT 1",
        entry.row.id,
      ).toArray()[0];
      if (!row) return;
      const target = classifyDeliveryRow(row, configuration, {
        ticket: isTicketCampaign(rowToOffer(row)),
        maxAttempts,
        inFlightStaleSeconds,
        targetNames: ["discord"],
        now: new Date(),
      }).actionable.find((item) => item.target === "discord");
      if (!target) return;
      const attempts = target.attempts + 1;
      const claim = beginAttempt(row.id, "discord", target.attempts, new Date().toISOString());
      if (!claim) return;
      let acceptedMessageId = "";
      let receiptCommitted = false;
      try {
        const result = await sendDiscordOffer(this.env, rowToOffer(row));
        if (!result.messageId) {
          throw Object.assign(new Error("discord_message_id_missing"), { ambiguous: true });
        }
        acceptedMessageId = result.messageId;
        const updated = this.sqlExec(
          `UPDATE offers SET discord_message_id = ?, discord_sent_at = ?,
             discord_image_proxy_url = COALESCE(NULLIF(?, ''), discord_image_proxy_url),
             main_image_upgrade_next_attempt_at = CASE
               WHEN main_message_kind = 'text' AND telegram_image_strategy = 'text_timeout'
               THEN '' ELSE main_image_upgrade_next_attempt_at END,
             discord_delivery_error = '', discord_delivery_in_flight_at = '',
             discord_delivery_next_attempt_at = '', discord_delivery_unknown_at = ''
           WHERE ${claimWhere('discord')} RETURNING id`,
          result.messageId,
          new Date().toISOString(),
          result.imageProxyUrl || "",
          ...claimArgs(claim),
        ).toArray().length;
        if (!updated) { recordOutcome(claim, "late_sent", { externalId: String(result.messageId) }); return; }
        receiptCommitted = true;
        discordSent += 1;

        this.recordDeliveryLedgerEvent({
          offerId: row.id,
          target: "discord",
          operation: "delivery",
          state: "sent",
          attempt: attempts,
          generation,
          occurredAt: new Date().toISOString(),
          externalId: String(result.messageId),
        });
        try {
          this.enqueueBeeperOffer(row);
        } catch (error) {
          try {
            this.setMetadata("beeper_delivery_backfill_completed_at", "");
          } catch {}
          logEvent("warn", "uol_beeper_enqueue_failed", {
            offerId: row.id,
            error: sanitizeError(error),
          });
        }
      } catch (error) {
        if (acceptedMessageId) preserveAcceptedReceipt(claim, acceptedMessageId, error, receiptCommitted);
        else recordFailure(claim, error);
        failed += 1;
      }
      });
    }

    for (const entry of selected) {
      if (!stillCurrent()) break;
      const current = this.sqlExec("SELECT * FROM offers WHERE id = ? LIMIT 1", entry.row.id).toArray()[0];
      if (eligibleRow(current)) this.refreshDeliveryStatus(current, new Date());
    }

    const selectedIds = new Set(selected.map((entry) => entry.row.id));
    const recentSecondaryRows = budget.reason === "quota_reserve" &&
      requestedTargets.includes("main")
      ? candidates.filter((row) => {
          if (selectedIds.has(row.id) || !isRecentDeliveryDecision(row, now)) return false;
          const offer = rowToOffer(row);
          if (!isTicketCampaign(offer)) return false;
          const discordState = classifyDeliveryRow(row, configuration, {
            ticket: true,
            maxAttempts,
            inFlightStaleSeconds,
            targetNames: ["discord"],
            now,
          });
          return discordState.state === "actionable" &&
            discordState.actionable.some((target) => target.target === "discord");
        }).slice(0, batchSize)
      : [];

    return {
      mainSent,
      canal2Sent,
      discordSent,
      failed,
      selectedRows: selected.map((entry) => entry.row),
      recentSecondaryRows,
    };
  }

  ensureBeeperDeliveryActivation(now = new Date()) {
    const configuration = beeperGatewayConfiguration(this.env);
    const stateKey = "beeper_delivery_enabled_state";
    const previousState = this.metadataValue(stateKey);
    if (!configuration.enabled) {
      if (previousState !== "disabled") this.setMetadata(stateKey, "disabled");
      return { enabled: false, queued: 0 };
    }
    if (previousState === "disabled") {
      this.setMetadata("beeper_delivery_activated_at", now.toISOString());
      this.setMetadata("beeper_delivery_backfill_completed_at", now.toISOString());
      this.setMetadata(stateKey, "enabled");
      return { enabled: true, queued: 0 };
    }
    if (previousState !== "enabled") this.setMetadata(stateKey, "enabled");
    let activatedAt = this.metadataValue("beeper_delivery_activated_at");
    if (!activatedAt) {
      activatedAt = now.toISOString();
      this.setMetadata("beeper_delivery_activated_at", activatedAt);
    }
    if (this.metadataValue("beeper_delivery_backfill_completed_at")) {
      return { enabled: true, queued: 0 };
    }
    const inserted = this.sqlExec(
      `INSERT OR IGNORE INTO beeper_delivery_queue(offer_id)
       SELECT id FROM offers
       WHERE first_seen_at >= ?
         AND discord_sent_at <> ''
         AND group_items_json NOT LIKE '%mergedInto%'
         AND NOT ${beeperLinkExcludedSql("link")}
         AND (
           lower(link) LIKE '%/campanhasdeingresso/%' OR
           lower(category) LIKE '%campanhasdeingresso%'
         )`,
      activatedAt,
    );
    this.setMetadata("beeper_delivery_backfill_completed_at", now.toISOString());
    return { enabled: true, queued: Number(inserted.rowsWritten || 0) };
  }

  enqueueBeeperOffer(row) {
    const configuration = beeperGatewayConfiguration(this.env);
    if (!configuration.enabled || !row?.id || isBeeperLinkExcluded(row.link) ||
        String(row.group_items_json || "").includes("mergedInto") ||
        !isTicketCampaign(rowToOffer(row))) {
      return false;
    }
    const inserted = this.sqlExec(
      "INSERT OR IGNORE INTO beeper_delivery_queue(offer_id) VALUES (?)",
      row.id,
    );
    const queued = Number(inserted.rowsWritten || 0) > 0;
    if (queued) {
      const previous = this.runtimeSnapshot("beeper");
      this.updateBeeperRuntimeSnapshot({
        enabled: true,
        configured: configuration.configured,
        pending: Number(previous.pending || 0) + 1,
      });
    }
    return queued;
  }

  async refreshBeeperGatewayHealth(now = new Date()) {
    const configuration = beeperGatewayConfiguration(this.env);
    if (!configuration.enabled || !configuration.configured) return;
    const previous = this.runtimeSnapshot("beeper");
    const checked = Date.parse(previous.checkedAt || "");
    if (Number.isFinite(checked) && now.getTime() - checked < 5 * 60_000) return;
    if (this.beeperHealthInFlight) return this.beeperHealthInFlight;
    this.beeperHealthInFlight = (async () => {
      const gateway = await probeBeeperGateway(this.env);
      this.updateBeeperRuntimeSnapshot({
        gatewayOk: gateway.ok, gatewayStatus: gateway.status,
        gatewayCode: gateway.code, checkedAt: gateway.checkedAt,
        transport: gateway.transport, deliveryConfirmation: gateway.deliveryConfirmation,
      });
    })();
    try { await this.beeperHealthInFlight; }
    finally { this.beeperHealthInFlight = null; }
  }

  updateBeeperRuntimeSnapshot(patch = {}) {
    const previous = this.runtimeSnapshot("beeper");
    const next = { ...previous, ...patch };
    const stable = (snapshot) => JSON.stringify({
      enabled: snapshot.enabled === true,
      configured: snapshot.configured === true,
      gatewayOk: snapshot.gatewayOk === true,
      gatewayStatus: Number(snapshot.gatewayStatus || 0),
      gatewayCode: String(snapshot.gatewayCode || ""),
      transport: String(snapshot.transport || ""),
      deliveryConfirmation: String(snapshot.deliveryConfirmation || ""),
      filterActive: snapshot.filterActive === true,
      pending: Number(snapshot.pending || 0),
      exhausted: Number(snapshot.exhausted || 0),
      unknown: Number(snapshot.unknown || 0),
      lastErrorCode: String(snapshot.lastErrorCode || ""),
    });
    const checked = Date.parse(next.checkedAt || "");
    const persisted = Date.parse(this.metadataValue("beeper_health_persisted_at") || "");
    const checkpoint = Number.isFinite(checked) &&
      (!Number.isFinite(persisted) || checked - persisted >= 5 * 60_000);
    const changed = stable(previous) !== stable(next) || checkpoint;
    if (changed) {
      this.setRuntimeSnapshot("beeper", next);
      if (checkpoint) this.setMetadata("beeper_health_persisted_at", next.checkedAt);
      this.readinessCache = null;
    }
    else this.runtimeSnapshotCache.set("beeper", next);
    return { changed, snapshot: next };
  }

  applyBeeperDeliveryRecoveryFilter(configuration) {
    const ids = configuration.offerIds || [];
    const fingerprint = ids.join(",");
    const previous = this.metadataValue(BEEPER_RECOVERY_METADATA_KEY);
    if (!fingerprint) {
      if (previous) this.setMetadata(BEEPER_RECOVERY_METADATA_KEY, "");
      return { applied: false, queued: 0, reset: 0 };
    }
    if (previous === fingerprint) return { applied: false, queued: 0, reset: 0 };
    const placeholders = ids.map(() => "?").join(", ");
    const inserted = this.sqlExec(
      `INSERT OR IGNORE INTO beeper_delivery_queue(offer_id)
       SELECT id FROM offers
        WHERE id IN (${placeholders})
          AND NOT ${beeperLinkExcludedSql("link")}
          AND (
            lower(link) LIKE '%/campanhasdeingresso/%' OR
            lower(category) LIKE '%campanhasdeingresso%'
          )`,
      ...ids,
    );
    let reset = 0;
    for (const offerId of ids) {
      const cursor = this.sqlExec(
        `UPDATE beeper_delivery_queue
            SET attempts = 0, next_attempt_at = '', in_flight_at = '', last_error = ''
          WHERE offer_id = ? AND sent_at = ''
            AND EXISTS (SELECT 1 FROM offers o WHERE o.id = beeper_delivery_queue.offer_id
              AND NOT ${beeperLinkExcludedSql("o.link")})`,
        offerId,
      );
      reset += Number(cursor.rowsWritten || 0);
    }
    this.setMetadata(BEEPER_RECOVERY_METADATA_KEY, fingerprint);
    return {
      applied: true,
      queued: Number(inserted.rowsWritten || 0),
      reset,
    };
  }

  applyBeeperResponseReplayPolicy() {
    if (this.metadataValue(BEEPER_RESPONSE_REPLAY_METADATA_KEY) ===
        BEEPER_RESPONSE_REPLAY_POLICY) {
      return { applied: false, reset: 0 };
    }
    const cursor = this.sqlExec(
      `UPDATE beeper_delivery_queue
          SET attempts = 0, next_attempt_at = '', in_flight_at = ''
        WHERE sent_at = ''
          AND EXISTS (SELECT 1 FROM offers o WHERE o.id = beeper_delivery_queue.offer_id
            AND NOT ${beeperLinkExcludedSql("o.link")})
          AND last_error = 'ambiguous:beeper_send_response_ambiguous'`,
    );
    const reset = Number(cursor.rowsWritten || 0);
    this.setMetadata(
      BEEPER_RESPONSE_REPLAY_METADATA_KEY,
      BEEPER_RESPONSE_REPLAY_POLICY,
    );
    return { applied: true, reset };
  }

  beeperQueueDiagnostics(maxAttempts, now = new Date()) {
    const rows = this.sqlExec(
      `SELECT q.offer_id, q.attempts, q.next_attempt_at, q.in_flight_at,
              q.last_error,
              CASE WHEN q.attempts >= ? OR q.last_error LIKE 'ambiguous:%' THEN (
                SELECT e.occurred_at FROM delivery_events e
                 WHERE e.offer_id = q.offer_id AND e.target = 'beeper'
                 ORDER BY e.occurred_at DESC LIMIT 1
              ) ELSE '' END AS debt_at,
              CASE WHEN (
                lower(COALESCE(o.link, '')) LIKE '%/campanhasdeingresso/%' OR
                lower(COALESCE(o.category, '')) LIKE '%campanhasdeingresso%'
              )
                THEN 1 ELSE 0 END AS ticket
         FROM beeper_delivery_queue AS q INDEXED BY beeper_delivery_pending_v25
         LEFT JOIN offers AS o ON o.id = q.offer_id
        WHERE q.sent_at = '' AND ${beeperPendingDeliverySql("o.link")}
        ORDER BY q.offer_id ASC
        LIMIT 512`,
      maxAttempts,
    ).toArray();
    const cutoff = debtCutoff(this.env, now);
    const aged = rows.filter((row) => isAgedDebt(cutoff, row.debt_at));
    return {
      agedExhausted: aged.filter((row) => Number(row.attempts || 0) >= maxAttempts).length,
      agedUnknown: aged.filter((row) => String(row.last_error || "").startsWith("ambiguous:")).length,
      pending: rows.length,
      exhausted: rows.filter((row) => Number(row.attempts || 0) >= maxAttempts).length,
      unknown: rows.filter((row) => String(row.last_error || "").startsWith("ambiguous:"))
        .length,
      inFlight: rows.filter((row) => Boolean(row.in_flight_at)).length,
      nonTicket: rows.filter((row) => Number(row.ticket || 0) !== 1).length,
      truncated: rows.length >= 512,
      pendingIds: rows.map((row) => String(row.offer_id || "")),
      exhaustedIds: rows.filter((row) => Number(row.attempts || 0) >= maxAttempts)
        .map((row) => String(row.offer_id || "")),
    };
  }

  beeperQueueHasDueWork(now = new Date(), maxAttempts = 10) {
    const due = this.sqlExec(
      `SELECT q.offer_id
         FROM beeper_delivery_queue AS q INDEXED BY beeper_delivery_due_v23
         JOIN offers AS o ON o.id = q.offer_id
        WHERE q.sent_at = '' AND q.in_flight_at = ''
          AND q.next_attempt_at <= ? AND q.attempts < ?
          AND NOT ${beeperLinkExcludedSql("o.link")}
        ORDER BY q.next_attempt_at ASC
        LIMIT 1`,
      now.toISOString(),
      maxAttempts,
    ).toArray()[0];
    if (due?.offer_id) return true;
    const staleSeconds = envNumber(
      this.env,
      "DELIVERY_IN_FLIGHT_STALE_SECONDS",
      30,
      15,
      3_600,
    );
    const staleCutoff = new Date(now.getTime() - staleSeconds * 1_000).toISOString();
    return Boolean(this.sqlExec(
      `SELECT q.offer_id
         FROM beeper_delivery_queue AS q INDEXED BY beeper_delivery_inflight_v24
         JOIN offers AS o ON o.id = q.offer_id
        WHERE q.sent_at = '' AND q.in_flight_at <> '' AND q.in_flight_at <= ?
          AND NOT ${beeperLinkExcludedSql("o.link")}
        ORDER BY q.in_flight_at ASC, q.offer_id ASC
        LIMIT 1`,
      staleCutoff,
    ).toArray()[0]?.offer_id);
  }

  beeperCriticalDeliveryDue(
    now = new Date(),
    configuration = beeperGatewayConfiguration(this.env),
    maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50),
  ) {
    if (!configuration.enabled) return false;
    const responseReplayPending = configuration.configured &&
      this.metadataValue(BEEPER_RESPONSE_REPLAY_METADATA_KEY) !==
        BEEPER_RESPONSE_REPLAY_POLICY;
    const recoveryFingerprint = configuration.offerIds.join(",");
    const recoveryPending = configuration.configured && configuration.filterActive &&
      this.metadataValue(BEEPER_RECOVERY_METADATA_KEY) !== recoveryFingerprint;
    return responseReplayPending || recoveryPending ||
      this.beeperQueueHasDueWork(now, maxAttempts);
  }

  async processCriticalBeeperDeliveryQueue(now = new Date(), limit = 4) {
    const configuration = beeperGatewayConfiguration(this.env);
    if (!configuration.enabled) {
      return { sent: 0, failed: 0, queued: 0, blocked: false, skipped: true };
    }
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    if (!this.beeperCriticalDeliveryDue(now, configuration, maxAttempts)) {
      return { sent: 0, failed: 0, queued: 0, blocked: false, skipped: true };
    }
    if (this.beeperDeliveryInFlight) {
      return { sent: 0, failed: 0, queued: 0, blocked: false, inProgress: true };
    }
    this.beeperDeliveryInFlight = true;
    try {
      return await this.processBeeperDeliveryQueue(now, limit);
    } finally {
      this.beeperDeliveryInFlight = false;
    }
  }

  async processBeeperDeliveryQueue(now = new Date(), limit = 4) {
    const activation = this.ensureBeeperDeliveryActivation(now);
    const configuration = beeperGatewayConfiguration(this.env);
    if (!configuration.enabled) {
      this.updateBeeperRuntimeSnapshot({
        enabled: false,
        configured: true,
        gatewayOk: true,
        gatewayStatus: 0,
        gatewayCode: "disabled",
        filterActive: false,
        checkedAt: now.toISOString(),
      });
      return { sent: 0, failed: 0, queued: 0, blocked: false };
    }
    if (!configuration.configured) {
      this.updateBeeperRuntimeSnapshot({
        enabled: true,
        configured: false,
        gatewayOk: false,
        gatewayStatus: 0,
        gatewayCode: "unconfigured",
        filterActive: configuration.filterActive,
        checkedAt: now.toISOString(),
      });
      return { sent: 0, failed: 0, queued: activation.queued, blocked: true };
    }
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    const responseReplay = this.applyBeeperResponseReplayPolicy();
    if (responseReplay.reset > 0) {
      logEvent("warn", "uol_beeper_response_replay_recovered", {
        reset: responseReplay.reset,
      });
    }
    const recovery = this.applyBeeperDeliveryRecoveryFilter(configuration);
    let recoveryDiagnostics = null;
    if (recovery.applied) {
      recoveryDiagnostics = this.beeperQueueDiagnostics(maxAttempts);
      logEvent("info", "uol_beeper_recovery_filter_applied", {
        offerIds: configuration.offerIds,
        queued: recovery.queued,
        reset: recovery.reset,
        pendingIds: recoveryDiagnostics.pendingIds,
        exhaustedIds: recoveryDiagnostics.exhaustedIds,
        nonTicket: recoveryDiagnostics.nonTicket,
        truncated: recoveryDiagnostics.truncated,
      });
    }

    const staleSeconds = envNumber(
      this.env,
      "DELIVERY_IN_FLIGHT_STALE_SECONDS",
      30,
      15,
      3_600,
    );
    const staleCutoff = new Date(now.getTime() - staleSeconds * 1_000).toISOString();
    const recovered = this.sqlExec(
      `UPDATE beeper_delivery_queue
          SET in_flight_at = '', next_attempt_at = '',
              last_error = CASE WHEN last_error = ''
                THEN 'beeper_in_flight_recovered' ELSE last_error END
        WHERE sent_at = '' AND in_flight_at <> '' AND in_flight_at <= ?
          AND EXISTS (SELECT 1 FROM offers o WHERE o.id = beeper_delivery_queue.offer_id
            AND NOT ${beeperLinkExcludedSql("o.link")})`,
      staleCutoff,
    );
    if (Number(recovered.rowsWritten || 0) > 0) {
      logEvent("warn", "uol_beeper_in_flight_recovered", {
        count: Number(recovered.rowsWritten || 0),
      });
    }

    const filterClause = configuration.filterActive
      ? `AND q.offer_id IN (${configuration.offerIds.map(() => "?").join(", ")})`
      : "";
    const queueIndexHint = configuration.filterActive
      ? ""
      : " INDEXED BY beeper_delivery_due_v23";
    const rows = this.sqlExec(
      `SELECT o.*, q.attempts AS beeper_attempts
       FROM beeper_delivery_queue AS q${queueIndexHint}
       JOIN offers AS o ON o.id = q.offer_id
       WHERE q.sent_at = '' AND q.in_flight_at = ''
         AND q.attempts < ?
         AND q.next_attempt_at <= ?
         AND NOT ${beeperLinkExcludedSql("o.link")}
         AND (
           lower(o.link) LIKE '%/campanhasdeingresso/%' OR
           lower(o.category) LIKE '%campanhasdeingresso%'
         )
         ${filterClause}
       ORDER BY q.next_attempt_at ASC, o.first_seen_at ASC
       LIMIT ?`,
      maxAttempts,
      now.toISOString(),
      ...configuration.offerIds,
      Math.max(1, Math.min(16, Number(limit || 4))),
    ).toArray();
    const previousGateway = this.runtimeSnapshot("beeper");
    if (rows.length) {
      const gateway = await probeBeeperGateway(this.env);
      const gatewayState = this.updateBeeperRuntimeSnapshot({
        enabled: true,
        configured: true,
        gatewayOk: gateway.ok,
        gatewayStatus: gateway.status,
        gatewayCode: gateway.code,
        transport: gateway.transport, deliveryConfirmation: gateway.deliveryConfirmation,
        filterActive: configuration.filterActive,
        pending: Math.max(Number(previousGateway.pending || 0), rows.length),
        checkedAt: gateway.checkedAt,
      });
      if (gatewayState.changed) {
        logEvent(gateway.ok ? "info" : "warn", "uol_beeper_gateway_state", {
          ok: gateway.ok,
          status: gateway.status,
          code: gateway.code,
        });
      }
      if (!gateway.ok) {
        return { sent: 0, failed: 0, queued: activation.queued, blocked: true };
      }
    } else {
      this.updateBeeperRuntimeSnapshot({
        enabled: true,
        configured: true,
        filterActive: configuration.filterActive,
      });
    }
    let sent = 0;
    let failed = 0;
    for (const row of rows) {
      const attempts = Number(row.beeper_attempts || 0) + 1;
      const attemptedAt = new Date().toISOString();
      this.sqlExec(
        `UPDATE beeper_delivery_queue SET attempts = ?, in_flight_at = ?,
           next_attempt_at = '', last_error = '' WHERE offer_id = ?`,
        attempts,
        attemptedAt,
        row.id,
      );
      logEvent("info", "uol_beeper_delivery_attempt", {
        offerId: row.id,
        attempt: attempts,
      });
      this.recordDeliveryLedgerEvent({
        offerId: row.id,
        target: "beeper",
        operation: "delivery",
        state: "attempt_started",
        attempt: attempts,
        generation: Number(row.delivery_generation || 0),
        occurredAt: attemptedAt,
      });
      try {
        const result = await sendBeeperOffer(this.env, rowToOffer(row), {
          idempotencyKey: beeperDeliveryIdempotencyKey(
            row.id,
            beeperDestinationKey(this.env),
          ),
        });
        this.sqlExec(
          `UPDATE beeper_delivery_queue SET sent_at = ?, in_flight_at = '',
             next_attempt_at = '', last_error = '', pending_message_id = ?
           WHERE offer_id = ?`,
          new Date().toISOString(),
          result.pendingMessageId,
          row.id,
        );
        logEvent("info", "uol_beeper_delivery_accepted", {
          offerId: row.id,
          attempt: attempts,
          replayed: result.replayed,
          transport: result.transport, deliveryState: result.deliveryState,
        });
        this.recordDeliveryLedgerEvent({
          offerId: row.id,
          target: "beeper",
          operation: "delivery",
          state: "accepted",
          attempt: attempts,
          generation: Number(row.delivery_generation || 0),
          occurredAt: new Date().toISOString(),
          externalId: result.pendingMessageId,
        });
        sent += 1;
      } catch (error) {
        const deliveryUnknown = Boolean(error?.ambiguous);
        const errorCode = beeperDeliveryErrorCode(error);
        // A malformed successful response is safe to replay with the same key:
        // the gateway has already persisted its receipt. A gateway-declared
        // delivery_unknown is terminal because it deliberately locks that key.
        const replayableResponse = deliveryUnknown &&
          errorCode === "beeper_send_response_ambiguous";
        const terminalFailure = (deliveryUnknown && !replayableResponse) ||
          error?.retryable === false;
        this.sqlExec(
          `UPDATE beeper_delivery_queue SET attempts = ?, in_flight_at = '',
             next_attempt_at = ?, last_error = ? WHERE offer_id = ?`,
          terminalFailure ? maxAttempts : attempts,
          terminalFailure ? "" : deliveryRetryAt(error, attempts, now),
          `${deliveryUnknown ? "ambiguous:" : terminalFailure ? "terminal:" : ""}${errorCode}`
            .slice(0, 240),
          row.id,
        );
        logEvent("warn", "uol_beeper_delivery_failed", {
          offerId: row.id,
          attempt: attempts,
          code: errorCode,
          ambiguous: deliveryUnknown,
          exhausted: terminalFailure || attempts >= maxAttempts,
        });
        this.recordDeliveryLedgerEvent({
          offerId: row.id,
          target: "beeper",
          operation: "delivery",
          state: deliveryUnknown ? "unknown" : "failed",
          attempt: attempts,
          generation: Number(row.delivery_generation || 0),
          occurredAt: new Date().toISOString(),
          error: errorCode,
        });
        failed += 1;
      }
    }
    if (recoveryDiagnostics || sent || failed) {
      const diagnostics = sent || failed
        ? this.beeperQueueDiagnostics(maxAttempts)
        : recoveryDiagnostics;
      this.updateBeeperRuntimeSnapshot({
        pending: diagnostics.pending,
        exhausted: diagnostics.exhausted,
        unknown: diagnostics.unknown,
        lastErrorCode: failed ? "beeper_delivery_failed" : "",
      });
    }
    return { sent, failed, queued: activation.queued, blocked: false };
  }

  async processDiscussionComments(limit = 4) {
    if (this.currentDeliveryMode() !== "live") return { sent: 0, failed: 0 };
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    const generation = this.currentDeliveryGeneration();
    const now = new Date();
    this.sqlExec(
      `UPDATE offers SET comment_delivery_unknown_at = ?,
         comment_delivery_error = CASE
           WHEN comment_delivery_error = '' THEN 'ambiguous:comment_delivery_interrupted'
           ELSE comment_delivery_error
         END
       WHERE comment_delivery_in_flight_at <> ''
         AND comment_sent_at = ''
         AND comment_delivery_unknown_at = ''
         AND delivery_generation = ?
         AND status NOT IN (
           'discarded', 'delivery_quarantined', 'shadow_candidate',
           'baseline', 'shadow_sold_out'
         )`,
      now.toISOString(),
      generation,
    );
    const rows = this.sqlExec(
      `SELECT * FROM offers
       WHERE discussion_message_id > 0
         AND comment_sent_at = ''
         AND comment_delivery_attempts < ?
         AND comment_delivery_in_flight_at = ''
         AND comment_delivery_unknown_at = ''
         AND delivery_generation = ?
         AND status NOT IN (
           'discarded', 'delivery_quarantined', 'shadow_candidate',
           'baseline', 'shadow_sold_out'
         )
         AND (
           comment_delivery_next_attempt_at = '' OR comment_delivery_next_attempt_at <= ?
         )
       ORDER BY first_seen_at ASC
       LIMIT ?`,
      maxAttempts,
      generation,
      now.toISOString(),
      Math.min(8, Math.max(1, Number(limit || 4))),
    ).toArray();
    let sent = 0;
    let failed = 0;
    for (const row of rows) {
      const chunks = buildDiscussionCommentChunks(rowToOffer(row));
      let sentCount = Number(row.comment_chunks_sent || 0);
      let attempts = Number(row.comment_delivery_attempts || 0);
      let interrupted = false;
      let messageIds = [];
      try {
        messageIds = JSON.parse(row.comment_message_ids || "[]");
      } catch {
        messageIds = [];
      }
      try {
        for (let index = sentCount; index < chunks.length; index += 1) {
          if (
            this.currentDeliveryMode() !== "live" ||
            this.currentDeliveryGeneration() !== generation
          ) {
            interrupted = true;
            break;
          }
          if (attempts >= maxAttempts) {
            this.sqlExec(
              "UPDATE offers SET comment_delivery_error = ? WHERE id = ?",
              "comment_delivery_attempts_exhausted",
              row.id,
            );
            failed += 1;
            interrupted = true;
            break;
          }
          attempts += 1;
          this.sqlExec(
            `UPDATE offers SET comment_delivery_attempts = ?,
               comment_delivery_error = '', comment_delivery_in_flight_at = ?,
               comment_delivery_next_attempt_at = ''
             WHERE id = ?`,
            attempts,
            new Date().toISOString(),
            row.id,
          );
          this.recordDeliveryLedgerEvent({
            offerId: row.id,
            target: "comment",
            operation: "comment",
            state: "attempt_started",
            attempt: attempts,
            generation,
            occurredAt: new Date().toISOString(),
          });
          const result = await sendDiscussionComment(
            this.env,
            chunks[index],
            Number(row.discussion_message_id),
          );
          if (!result.messageId) {
            throw Object.assign(new Error("telegram_comment_message_id_missing"), {
              ambiguous: true,
            });
          }
          messageIds.push(result.messageId);
          sentCount = index + 1;
          this.sqlExec(
            `UPDATE offers SET comment_message_ids = ?, comment_chunks_sent = ?,
               comment_delivery_in_flight_at = '' WHERE id = ?`,
            JSON.stringify(messageIds),
            sentCount,
            row.id,
          );
          this.recordDeliveryLedgerEvent({
            offerId: row.id,
            target: "comment",
            operation: "comment",
            state: "chunk_sent",
            attempt: attempts,
            generation,
            occurredAt: new Date().toISOString(),
            externalId: String(result.messageId),
          });
        }
        if (interrupted) continue;
        this.sqlExec(
          `UPDATE offers SET comment_sent_at = ?, comment_delivery_error = '',
             comment_delivery_in_flight_at = '', comment_delivery_next_attempt_at = ''
           WHERE id = ?`,
          new Date().toISOString(),
          row.id,
        );
        this.recordDeliveryLedgerEvent({
          offerId: row.id,
          target: "comment",
          operation: "comment",
          state: "sent",
          attempt: attempts,
          generation,
          occurredAt: new Date().toISOString(),
          externalId: String(messageIds.at(-1) || ""),
        });
        sent += 1;
      } catch (error) {
        const message = sanitizeError(error);
        if (isAmbiguousDeliveryError(error)) {
          const unknownAt = new Date().toISOString();
          this.sqlExec(
            `UPDATE offers SET comment_delivery_error = ?,
               comment_delivery_in_flight_at = '', comment_delivery_unknown_at = ?
             WHERE id = ?`,
            `ambiguous:${message}`.slice(0, 240),
            unknownAt,
            row.id,
          );
          this.recordDeliveryLedgerEvent({
            offerId: row.id,
            target: "comment",
            operation: "comment",
            state: "unknown",
            attempt: attempts,
            generation,
            occurredAt: unknownAt,
            error: `ambiguous:${message}`,
          });
          // Owner decision (19-20/11/2026): an ordinary offer's uncertain Telegram
          // result is closed, never resent and never alerted. Tickets stay uncertain.
          try {
            if (!isTicketCampaign(rowToOffer(row))) this.closeUnknownComment(row, unknownAt);
          } catch (closeError) {
            logEvent("warn", "uol_non_ticket_comment_close_skipped", {
              offerId: row.id, error: sanitizeError(closeError),
            });
          }
        } else {
          const failedAt = new Date().toISOString();
          this.sqlExec(
            `UPDATE offers SET comment_delivery_error = ?,
               comment_delivery_in_flight_at = '', comment_delivery_next_attempt_at = ?
             WHERE id = ?`,
            message,
            deliveryRetryAt(error, attempts),
            row.id,
          );
          this.recordDeliveryLedgerEvent({
            offerId: row.id,
            target: "comment",
            operation: "comment",
            state: "failed",
            attempt: attempts,
            generation,
            occurredAt: failedAt,
            error: message,
          });
        }
        failed += 1;
      }
    }
    return { sent, failed };
  }

  reconcileDiscussionForwards() {
    const pending = this.sqlExec(
      `SELECT origin_message_id, discussion_message_id
       FROM pending_discussion_forwards
       ORDER BY received_at ASC
       LIMIT 32`,
    ).toArray();
    let matched = 0;
    for (const forward of pending) {
      const offer = this.sqlExec(
        "SELECT id FROM offers WHERE main_message_id = ? LIMIT 1",
        Number(forward.origin_message_id),
      ).toArray()[0];
      if (!offer?.id) continue;
      this.sqlExec(
        "UPDATE offers SET discussion_message_id = ? WHERE id = ?",
        Number(forward.discussion_message_id),
        offer.id,
      );
      this.sqlExec(
        "DELETE FROM pending_discussion_forwards WHERE origin_message_id = ?",
        Number(forward.origin_message_id),
      );
      matched += 1;
    }
    this.sqlExec(
      "DELETE FROM pending_discussion_forwards WHERE received_at < datetime('now', '-7 days')",
    );
    return matched;
  }

  async processSoldOutSync(now, { onlyIds = [] } = {}) {
    if (this.currentDeliveryMode() !== "live") {
      return { mainEdited: 0, canal2Edited: 0, failed: 0 };
    }
    const telegram = telegramConfiguration(this.env);
    const configuration = deliveryConfiguration(
      this.env,
      telegram,
      discordConfiguration(this.env),
    );
    // Antes de editar a oferta líder, o post agrupado precisa conhecer o estado de cada data.
    if (this.currentDeliveryMode() === "live") {
      try { await this.publishGroupedAvailability(); }
      catch (error) { logEvent("error", "uol_group_availability_failed", { error: sanitizeError(error) }); }
    }
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    const selectedIds = [...new Set(onlyIds)].filter(Boolean).slice(0, 16);
    const onlyIdsClause = selectedIds.length
      ? `AND id IN (${selectedIds.map(() => "?").join(", ")})`
      : "";
    let selectedRowIds;
    if (selectedIds.length) {
      selectedRowIds = this.sqlExec(
        `SELECT id
         FROM offers
         WHERE status = 'sold_out'
           AND main_message_id > 0
           AND (
             (
               main_sold_out_synced_at = '' AND main_sold_out_attempts < ? AND
               (main_sold_out_next_attempt_at = '' OR main_sold_out_next_attempt_at <= ?)
             )
             OR (
               would_send_canal2 = 1
               AND canal2_message_id > 0
               AND canal2_sold_out_synced_at = ''
               AND canal2_sold_out_attempts < ?
               AND (
                 canal2_sold_out_next_attempt_at = '' OR
                 canal2_sold_out_next_attempt_at <= ?
               )
             )
           )
           ${onlyIdsClause}
         ORDER BY sold_out_at ASC
         LIMIT 4`,
        maxAttempts,
        now.toISOString(),
        maxAttempts,
        now.toISOString(),
        ...selectedIds,
      ).toArray().map((row) => row.id);
    } else {
      const mainRows = this.sqlExec(
        `SELECT id, sold_out_at
         FROM offers INDEXED BY offers_soldout_main_due_v22
         WHERE status = 'sold_out'
           AND main_message_id > 0
           AND main_sold_out_synced_at = ''
           AND main_sold_out_attempts < ?
           AND (
             main_sold_out_next_attempt_at = '' OR
             main_sold_out_next_attempt_at <= ?
           )
         ORDER BY sold_out_at ASC
         LIMIT 4`,
        maxAttempts,
        now.toISOString(),
      ).toArray();
      const canal2Rows = this.sqlExec(
        `SELECT id, sold_out_at
         FROM offers INDEXED BY offers_soldout_canal2_due_v22
         WHERE status = 'sold_out'
           AND main_message_id > 0
           AND would_send_canal2 = 1
           AND canal2_message_id > 0
           AND canal2_sold_out_synced_at = ''
           AND canal2_sold_out_attempts < ?
           AND (
             canal2_sold_out_next_attempt_at = '' OR
             canal2_sold_out_next_attempt_at <= ?
           )
         ORDER BY sold_out_at ASC
         LIMIT 4`,
        maxAttempts,
        now.toISOString(),
      ).toArray();
      selectedRowIds = [];
      const selectedRowIdSet = new Set();
      for (const row of [...mainRows, ...canal2Rows].sort((left, right) =>
        String(left.sold_out_at || "").localeCompare(String(right.sold_out_at || ""))
      )) {
        if (selectedRowIdSet.has(row.id)) continue;
        selectedRowIdSet.add(row.id);
        selectedRowIds.push(row.id);
        if (selectedRowIds.length === 4) break;
      }
    }
    const selectedRowsById = selectedRowIds.length
      ? new Map(this.sqlExec(
        `SELECT * FROM offers
         WHERE id IN (${selectedRowIds.map(() => "?").join(", ")})`,
        ...selectedRowIds,
      ).toArray().map((row) => [row.id, row]))
      : new Map();
    const rows = selectedRowIds.map((id) => selectedRowsById.get(id)).filter(Boolean);
    let mainEdited = 0;
    let canal2Edited = 0;
    let messageMissing = 0;
    let failed = 0;

    for (const row of rows) {
      const originalOffer = rowToOffer(row);
      const proxyUrl = String(row.discord_image_proxy_url || "").trim();
      const offer = proxyUrl ? { ...originalOffer, imageUrl: proxyUrl } : originalOffer;
      if (
        configuration.main.ready && !row.main_sold_out_synced_at &&
        Number(row.main_sold_out_attempts || 0) < maxAttempts
      ) {
        const attempts = Number(row.main_sold_out_attempts || 0) + 1;
        this.sqlExec(
          `UPDATE offers SET
            main_sold_out_attempts = ?, main_sold_out_error = ''
           WHERE id = ?`,
          attempts,
          row.id,
        );
        this.recordDeliveryLedgerEvent({
          offerId: row.id,
          target: "main",
          operation: "sold_out",
          state: "attempt_started",
          attempt: attempts,
          generation: row.delivery_generation,
          occurredAt: now.toISOString(),
        });
        try {
          const editResult = await editSoldOutMessage(this.env, {
            chatId: String(this.env.TELEGRAM_CHAT_ID || ""),
            messageId: row.main_message_id,
            messageKind: row.main_message_kind,
            offer,
            soldOutAt: row.sold_out_at || now.toISOString(),
          });
          this.sqlExec(
            `UPDATE offers SET
              main_sold_out_synced_at = ?, main_sold_out_error = '',
              main_sold_out_next_attempt_at = '', main_message_kind = ?
             WHERE id = ?`,
            now.toISOString(),
            editResult.messageKind || row.main_message_kind,
            row.id,
          );
          this.recordDeliveryLedgerEvent({
            offerId: row.id,
            target: "main",
            operation: "sold_out",
            state: "synced",
            attempt: attempts,
            generation: row.delivery_generation,
            occurredAt: now.toISOString(),
            externalId: String(row.main_message_id),
          });
          mainEdited += 1;
        } catch (error) {
          if (isTelegramMessageMissingError(error)) {
            this.sqlExec(
              `UPDATE offers SET main_sold_out_synced_at = ?,
                 main_sold_out_error = '', main_sold_out_next_attempt_at = ''
               WHERE id = ?`,
              now.toISOString(),
              row.id,
            );
            messageMissing += 1;
            logEvent("warn", "uol_telegram_sold_out_message_missing", {
              offerId: row.id,
              target: "main",
            });
            this.recordDeliveryLedgerEvent({
              offerId: row.id,
              target: "main",
              operation: "sold_out",
              state: "resolved_missing",
              attempt: attempts,
              generation: row.delivery_generation,
              occurredAt: now.toISOString(),
              externalId: String(row.main_message_id),
            });
            this.resolveIncidentWithoutAlert(
              `delivery-queue:${row.id}:main_sold_out`,
              now,
            );
          } else {
            const retryState = isAmbiguousDeliveryError(error) ? "unknown" : "failed";
            this.sqlExec(
              `UPDATE offers SET main_sold_out_error = ?,
                 main_sold_out_next_attempt_at = ? WHERE id = ?`,
              sanitizeError(error),
              deliveryRetryAt(error, attempts, now),
              row.id,
            );
            this.recordDeliveryLedgerEvent({
              offerId: row.id,
              target: "main",
              operation: "sold_out",
              state: retryState,
              attempt: attempts,
              generation: row.delivery_generation,
              occurredAt: now.toISOString(),
              externalId: String(row.main_message_id),
              error: sanitizeError(error),
            });
            failed += 1;
          }
        }
      }

      if (
        configuration.canal2.enabled && configuration.canal2.ready &&
        Boolean(row.would_send_canal2) &&
        Number(row.canal2_message_id || 0) > 0 &&
        !row.canal2_sold_out_synced_at &&
        Number(row.canal2_sold_out_attempts || 0) < maxAttempts
      ) {
        const attempts = Number(row.canal2_sold_out_attempts || 0) + 1;
        this.sqlExec(
          `UPDATE offers SET
            canal2_sold_out_attempts = ?, canal2_sold_out_error = ''
           WHERE id = ?`,
          attempts,
          row.id,
        );
        this.recordDeliveryLedgerEvent({
          offerId: row.id,
          target: "canal2",
          operation: "sold_out",
          state: "attempt_started",
          attempt: attempts,
          generation: row.delivery_generation,
          occurredAt: now.toISOString(),
        });
        try {
          await editSoldOutMessage(this.env, {
            chatId: String(this.env.CANAL2_ID || ""),
            messageId: row.canal2_message_id,
            messageKind: row.main_message_kind,
            offer,
            soldOutAt: row.sold_out_at || now.toISOString(),
          });
          this.sqlExec(
            `UPDATE offers SET
              canal2_sold_out_synced_at = ?, canal2_sold_out_error = '',
              canal2_sold_out_next_attempt_at = ''
             WHERE id = ?`,
            now.toISOString(),
            row.id,
          );
          this.recordDeliveryLedgerEvent({
            offerId: row.id,
            target: "canal2",
            operation: "sold_out",
            state: "synced",
            attempt: attempts,
            generation: row.delivery_generation,
            occurredAt: now.toISOString(),
            externalId: String(row.canal2_message_id),
          });
          canal2Edited += 1;
        } catch (error) {
          if (isTelegramMessageMissingError(error)) {
            this.sqlExec(
              `UPDATE offers SET canal2_sold_out_synced_at = ?,
                 canal2_sold_out_error = '', canal2_sold_out_next_attempt_at = ''
               WHERE id = ?`,
              now.toISOString(),
              row.id,
            );
            messageMissing += 1;
            logEvent("warn", "uol_telegram_sold_out_message_missing", {
              offerId: row.id,
              target: "canal2",
            });
            this.recordDeliveryLedgerEvent({
              offerId: row.id,
              target: "canal2",
              operation: "sold_out",
              state: "resolved_missing",
              attempt: attempts,
              generation: row.delivery_generation,
              occurredAt: now.toISOString(),
              externalId: String(row.canal2_message_id),
            });
            this.resolveIncidentWithoutAlert(
              `delivery-queue:${row.id}:canal2_sold_out`,
              now,
            );
          } else {
            // Re-editar a mesma mensagem é idempotente. Não enviamos um aviso
            // substituto sem outbox, pois uma resposta ambígua poderia duplicá-lo.
            this.sqlExec(
              `UPDATE offers SET canal2_sold_out_error = ?,
                 canal2_sold_out_next_attempt_at = ? WHERE id = ?`,
              sanitizeError(error),
              deliveryRetryAt(error, attempts, now),
              row.id,
            );
            this.recordDeliveryLedgerEvent({
              offerId: row.id,
              target: "canal2",
              operation: "sold_out",
              state: isAmbiguousDeliveryError(error) ? "unknown" : "failed",
              attempt: attempts,
              generation: row.delivery_generation,
              occurredAt: now.toISOString(),
              externalId: String(row.canal2_message_id),
              error: sanitizeError(error),
            });
            failed += 1;
          }
        }
      }
    }
    return { mainEdited, canal2Edited, messageMissing, failed };
  }

  repairKnownMaintenanceDeadLetters(now, maxAttempts) {
    const rows = this.sqlExec(
      `SELECT id, status,
              main_sold_out_synced_at, main_sold_out_attempts, main_sold_out_error,
              canal2_sold_out_synced_at, canal2_sold_out_attempts, canal2_sold_out_error
       FROM offers
       WHERE status = 'sold_out'
         AND (
           main_sold_out_attempts >= ? OR canal2_sold_out_attempts >= ?
         )
       ORDER BY sold_out_at ASC
       LIMIT 32`,
      maxAttempts,
      maxAttempts,
    ).toArray();
    let mainMarkedSynced = 0;
    let canal2Requeued = 0;
    const repairedAt = now.toISOString();
    for (const row of rows) {
      const repair = classifyKnownMaintenanceRepair(row, maxAttempts);
      if (repair.main === "mark_synced") {
        this.sqlExec(
          `UPDATE offers SET main_sold_out_synced_at = ?,
             main_sold_out_error = '', main_sold_out_next_attempt_at = ''
           WHERE id = ? AND status = 'sold_out'
             AND main_sold_out_synced_at = ''
             AND main_sold_out_attempts >= ?
             AND lower(main_sold_out_error) LIKE '%message is not modified%'`,
          repairedAt,
          row.id,
          maxAttempts,
        );
        mainMarkedSynced += 1;
      }
      if (repair.canal2 === "retry") {
        this.sqlExec(
          `UPDATE offers SET canal2_sold_out_attempts = 0,
             canal2_sold_out_error = '', canal2_sold_out_next_attempt_at = ''
           WHERE id = ? AND status = 'sold_out'
             AND canal2_sold_out_synced_at = ''
             AND canal2_sold_out_attempts >= ?
             AND lower(canal2_sold_out_error)
               LIKE '%there is no caption in the message to edit%'`,
          row.id,
          maxAttempts,
        );
        canal2Requeued += 1;
      }
    }
    if (mainMarkedSynced || canal2Requeued) {
      logEvent("warn", "uol_telegram_maintenance_repairs_applied", {
        mainMarkedSynced,
        canal2Requeued,
      });
    }
    return { mainMarkedSynced, canal2Requeued };
  }

  async processDiscordAvailabilitySync(now = new Date(), limit = 4, { onlyIds = [] } = {}) {
    if (this.currentDeliveryMode() !== "live") {
      return { soldOutEdited: 0, restockEdited: 0, messageMissing: 0, failed: 0 };
    }
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    const selectedIds = [...new Set(onlyIds)].filter(Boolean).slice(0, 16);
    const onlyIdsClause = selectedIds.length
      ? `AND o.id IN (${selectedIds.map(() => "?").join(", ")})`
      : "";
    const batchLimit = Math.max(1, Math.min(16, Number(limit || 4)));
    const projection = `o.id, o.link, o.preview_title, o.title, o.category,
              o.partner_name, o.validity, o.description,
              o.card_image_url, o.partner_image_url, o.image_url,
              o.first_seen_at, o.delivery_generation,
              o.discord_image_proxy_url, o.discord_message_id,
              o.discord_image_cache_message_id, o.status, o.sold_out_at, o.restocked_at, o.group_items_json,
              d.sold_out_synced_at AS discord_sold_out_synced_at,
              d.sold_out_attempts AS discord_sold_out_attempts,
              d.sold_out_error AS discord_sold_out_error,
              d.sold_out_next_attempt_at AS discord_sold_out_next_attempt_at,
              d.restock_synced_at AS discord_restock_synced_at,
              d.restock_attempts AS discord_restock_attempts,
              d.restock_error AS discord_restock_error,
              d.restock_next_attempt_at AS discord_restock_next_attempt_at`;
    const soldOutRows = this.sqlExec(
      `SELECT ${projection}
       FROM discord_availability_sync AS d INDEXED BY discord_avail_sold_due_v21
       JOIN offers AS o ON o.id = d.offer_id
       WHERE d.sold_out_synced_at = ''
         AND d.sold_out_attempts < ?
         AND d.sold_out_next_attempt_at <= ?
         AND o.status = 'sold_out'
         AND (o.discord_message_id <> '' OR o.discord_image_cache_message_id <> '')
         ${onlyIdsClause}
       ORDER BY o.sold_out_at ASC
       LIMIT ?`,
      maxAttempts,
      now.toISOString(),
      ...selectedIds,
      batchLimit,
    ).toArray();
    const restockRows = this.sqlExec(
      `SELECT ${projection}
       FROM discord_availability_sync AS d INDEXED BY discord_avail_restock_due_v21
       JOIN offers AS o ON o.id = d.offer_id
       WHERE d.restock_synced_at = ''
         AND d.restock_attempts < ?
         AND d.restock_next_attempt_at <= ?
         AND o.restocked_at <> ''
         AND o.status <> 'sold_out'
         AND (o.discord_message_id <> '' OR o.discord_image_cache_message_id <> '')
         ${onlyIdsClause}
       ORDER BY o.restocked_at ASC
       LIMIT ?`,
      maxAttempts,
      now.toISOString(),
      ...selectedIds,
      batchLimit,
    ).toArray();
    const rowsById = new Map();
    for (const row of [...soldOutRows, ...restockRows].sort((left, right) => {
      const leftAt = left.status === "sold_out" ? left.sold_out_at : left.restocked_at;
      const rightAt = right.status === "sold_out" ? right.sold_out_at : right.restocked_at;
      return String(leftAt || "").localeCompare(String(rightAt || ""));
    })) {
      if (!rowsById.has(row.id)) rowsById.set(row.id, row);
    }
    const rows = [...rowsById.values()].slice(0, batchLimit);
    let soldOutEdited = 0;
    let restockEdited = 0;
    let messageMissing = 0;
    let failed = 0;

    for (const row of rows) {
      const baseOffer = rowToOffer(row);
      const ticket = isTicketCampaign(baseOffer);
      const messageId = String(
        ticket ? row.discord_message_id : row.discord_image_cache_message_id,
      ).trim();
      const webhookUrl = String(
        ticket
          ? this.env.DISCORD_WEBHOOK_URL
          : this.env.DISCORD_IMAGE_CACHE_WEBHOOK_URL,
      ).trim();
      if (!messageId || !webhookUrl) continue;
      const originalOffer = await this.enrichDiscordOfferForCard(baseOffer);
      const proxyUrl = String(row.discord_image_proxy_url || "").trim();
      const offer = proxyUrl ? { ...originalOffer, imageUrl: proxyUrl } : originalOffer;
      const soldOut = row.status === "sold_out";
      const prefix = soldOut ? "sold_out" : "restock";
      const attempts = Number(row[`discord_${prefix}_attempts`] || 0) + 1;
      this.sqlExec(
        `INSERT INTO discord_availability_sync(offer_id, ${prefix}_attempts)
         VALUES (?, ?)
         ON CONFLICT(offer_id) DO UPDATE SET
           ${prefix}_attempts = excluded.${prefix}_attempts, ${prefix}_error = ''`,
        row.id,
        attempts,
      );
      this.recordDeliveryLedgerEvent({
        offerId: row.id,
        target: "discord",
        operation: prefix,
        state: "attempt_started",
        attempt: attempts,
        generation: row.delivery_generation,
        occurredAt: now.toISOString(),
        externalId: messageId,
      });
      try {
        await editDiscordOffer(this.env, {
          messageId,
          offer,
          soldOutAt: soldOut ? row.sold_out_at || now.toISOString() : "",
          webhookUrl,
        });
        this.sqlExec(
          `UPDATE discord_availability_sync SET ${prefix}_synced_at = ?,
             ${prefix}_error = '', ${prefix}_next_attempt_at = '' WHERE offer_id = ?`,
          now.toISOString(),
          row.id,
        );
        this.recordDeliveryLedgerEvent({
          offerId: row.id,
          target: "discord",
          operation: prefix,
          state: "synced",
          attempt: attempts,
          generation: row.delivery_generation,
          occurredAt: now.toISOString(),
          externalId: messageId,
        });
        if (soldOut) soldOutEdited += 1;
        else restockEdited += 1;
      } catch (error) {
        const missing = Number(error?.httpStatus || error?.status || 0) === 404;
        if (missing) {
          this.sqlExec(
            `UPDATE discord_availability_sync SET ${prefix}_synced_at = ?,
               ${prefix}_error = '', ${prefix}_next_attempt_at = '' WHERE offer_id = ?`,
            now.toISOString(),
            row.id,
          );
          this.recordDeliveryLedgerEvent({
            offerId: row.id,
            target: "discord",
            operation: prefix,
            state: "resolved_missing",
            attempt: attempts,
            generation: row.delivery_generation,
            occurredAt: now.toISOString(),
            externalId: messageId,
          });
          messageMissing += 1;
          continue;
        }
        this.sqlExec(
          `UPDATE discord_availability_sync SET ${prefix}_error = ?,
             ${prefix}_next_attempt_at = ? WHERE offer_id = ?`,
          sanitizeError(error),
          deliveryRetryAt(error, attempts, now),
          row.id,
        );
        this.recordDeliveryLedgerEvent({
          offerId: row.id,
          target: "discord",
          operation: prefix,
          state: isAmbiguousDeliveryError(error) ? "unknown" : "failed",
          attempt: attempts,
          generation: row.delivery_generation,
          occurredAt: now.toISOString(),
          externalId: messageId,
          error: sanitizeError(error),
        });
        failed += 1;
      }
    }
    return { soldOutEdited, restockEdited, messageMissing, failed };
  }

  async processRestockSync(now) {
    try { this.syncGroupedItemStates(); }
    catch (error) { logEvent("error", "uol_group_availability_failed", { error: sanitizeError(error) }); }
    if (this.currentDeliveryMode() !== "live") {
      return { mainEdited: 0, canal2Edited: 0, failed: 0 };
    }
    const liveGeneration = this.currentDeliveryGeneration();
    const telegram = telegramConfiguration(this.env);
    const configuration = deliveryConfiguration(
      this.env,
      telegram,
      discordConfiguration(this.env),
    );
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    const mainRows = this.sqlExec(
      `SELECT id, restocked_at FROM offers
       INDEXED BY offers_restock_main_due_v22
       WHERE status = 'restocked_pending_sync'
         AND main_message_id > 0
         AND main_restock_synced_at = ''
         AND main_restock_attempts < ?
         AND (
           main_restock_next_attempt_at = '' OR
           main_restock_next_attempt_at <= ?
         )
       ORDER BY restocked_at ASC
       LIMIT 4`,
      maxAttempts,
      now.toISOString(),
    ).toArray();
    const canal2Rows = this.sqlExec(
      `SELECT id, restocked_at FROM offers
       INDEXED BY offers_restock_canal2_due_v22
       WHERE status = 'restocked_pending_sync'
         AND would_send_canal2 = 1
         AND canal2_message_id > 0
         AND canal2_restock_synced_at = ''
         AND canal2_restock_attempts < ?
         AND (
           canal2_restock_next_attempt_at = '' OR
           canal2_restock_next_attempt_at <= ?
         )
       ORDER BY restocked_at ASC
       LIMIT 4`,
      maxAttempts,
      now.toISOString(),
    ).toArray();
    const finalizeCanal2Clause = configuration.canal2.enabled
      ? `AND (
           would_send_canal2 = 0 OR canal2_message_id <= 0 OR
           canal2_restock_synced_at <> ''
         )`
      : "";
    const finalizeRows = this.sqlExec(
      `SELECT id, restocked_at FROM offers
       INDEXED BY offers_restock_finalize_v22
       WHERE status = 'restocked_pending_sync'
         AND main_restock_synced_at <> ''
         ${finalizeCanal2Clause}
       ORDER BY restocked_at ASC
       LIMIT 4`,
    ).toArray();
    const selectedRowIds = [];
    const selectedRowIdSet = new Set();
    for (const row of [...mainRows, ...canal2Rows, ...finalizeRows].sort((left, right) =>
      String(left.restocked_at || "").localeCompare(String(right.restocked_at || ""))
    )) {
      if (selectedRowIdSet.has(row.id)) continue;
      selectedRowIdSet.add(row.id);
      selectedRowIds.push(row.id);
      if (selectedRowIds.length === 4) break;
    }
    const selectedRowsById = selectedRowIds.length
      ? new Map(this.sqlExec(
        `SELECT * FROM offers
         WHERE id IN (${selectedRowIds.map(() => "?").join(", ")})`,
        ...selectedRowIds,
      ).toArray().map((row) => [row.id, row]))
      : new Map();
    const rows = selectedRowIds.map((id) => selectedRowsById.get(id)).filter(Boolean);
    let mainEdited = 0, canal2Edited = 0, mainReposted = 0, canal2Reposted = 0, failed = 0;
    const live = () => this.currentDeliveryMode() === "live" &&
      this.currentDeliveryGeneration() === liveGeneration;
    // The attempt and error marker are the owner of this exact restock cycle.
    const updateOwned = (row, target, attempt, marker, assignments, values = []) => this.sqlExec(
      `UPDATE offers SET ${assignments}
       WHERE id = ? AND delivery_generation = ? AND restocked_at = ?
         AND status = 'restocked_pending_sync' AND ${target}_restock_synced_at = ''
         AND ${target}_restock_attempts = ? AND ${target}_restock_error = ?
         AND (${target}_restock_next_attempt_at = '' OR ${target}_restock_next_attempt_at <= ?)
       RETURNING id`,
      ...values, row.id, row.delivery_generation, row.restocked_at, attempt, marker, now.toISOString(),
    ).toArray().length === 1;
    const record = (row, target, attempt, state, externalId, error = "", marker = "") =>
      this.recordDeliveryLedgerEvent({
        dedupeKey: [row.id, target, "restock", row.delivery_generation, row.restocked_at,
          attempt, marker, state, externalId].join("|"),
        offerId: row.id, target, operation: "restock", state, attempt,
        generation: row.delivery_generation, occurredAt: new Date().toISOString(),
        externalId: String(externalId || ""), error,
      });
    const syncTarget = async (row, target, offer, mainMessageId) => {
      const oldMessageId = Number(row[`${target}_message_id`] || 0);
      const attempts = Number(row[`${target}_restock_attempts`] || 0) + 1;
      const skipped = { synced: false, messageId: oldMessageId, replacementFailed: false };
      if (!live() || attempts > maxAttempts ||
          String(row[`${target}_restock_error`] || "").startsWith("ambiguous:restock_repost")) return skipped;
      const claimed = updateOwned(row, target, attempts - 1,
        String(row[`${target}_restock_error`] || ""),
        `${target}_restock_attempts = ?, ${target}_restock_error = ''`, [attempts]);
      if (!claimed) return skipped;
      record(row, target, attempts, "attempt_started", oldMessageId);
      let editError;
      try {
        await editMainOfferMessage(this.env, {
          ...(target === "canal2" ? { chatId: String(this.env.CANAL2_ID || "") } : {}),
          messageId: oldMessageId, messageKind: row.main_message_kind, offer,
        });
        const applied = updateOwned(row, target, attempts, "",
          `${target}_restock_synced_at = ?, ${target}_restock_next_attempt_at = ''`,
          [now.toISOString()]);
        record(row, target, attempts, applied ? "synced" : "late_synced", oldMessageId);
        if (applied) {
          if (target === "main") mainEdited++; else canal2Edited++;
        }
        return { ...skipped, synced: applied };
      } catch (error) { editError = error; }
      if (!isTelegramMessageMissingError(editError)) {
        const applied = updateOwned(row, target, attempts, "",
          `${target}_restock_error = ?, ${target}_restock_next_attempt_at = ?`,
          [sanitizeError(editError), deliveryRetryAt(editError, attempts, now)]);
        record(row, target, attempts, applied
          ? isAmbiguousDeliveryError(editError) ? "unknown" : "failed"
          : "late_failure", oldMessageId, sanitizeError(editError));
        failed++;
        return skipped;
      }

      const marker = `ambiguous:restock_repost_reserved:${crypto.randomUUID()}`;
      let reserved = false, postStarted = false, replacement, telegramState;
      try {
        if (!live()) return { ...skipped, replacementFailed: true };
        if (target === "main") {
          telegramState = this.telegramOfferWithImageState(offer, { deferTextFallback: false });
        }
        // A crash from this point remains uncertain and exhausted, never retryable.
        reserved = updateOwned(row, target, attempts, "",
          `${target}_restock_attempts = ?, ${target}_restock_error = ?, ${target}_restock_next_attempt_at = ''`,
          [maxAttempts, marker]);
        if (!reserved) return { ...skipped, replacementFailed: true };
        record(row, target, attempts, "repost_reserved", oldMessageId, marker, marker);
        postStarted = true;
        replacement = target === "main"
          ? await sendMainOffer(this.env, telegramState.offer)
          : await forwardToCanal2(this.env, mainMessageId);
        if (!replacement.messageId) {
          throw Object.assign(new Error("telegram_restock_message_id_missing"), { ambiguous: true });
        }
        const replacedAt = new Date().toISOString();
        const assignments = target === "main"
          ? `main_message_id = ?, main_message_kind = ?, main_sent_at = ?,
             main_restock_synced_at = ?, main_restock_error = '', main_restock_next_attempt_at = '',
             discussion_message_id = 0, comment_sent_at = '', comment_chunks_sent = 0,
             comment_message_ids = '[]', comment_delivery_attempts = 0, comment_delivery_error = '',
             comment_delivery_in_flight_at = '', comment_delivery_next_attempt_at = '', comment_delivery_unknown_at = ''`
          : `canal2_message_id = ?, canal2_sent_at = ?, canal2_restock_synced_at = ?,
             canal2_restock_error = '', canal2_restock_next_attempt_at = ''`;
        const values = target === "main"
          ? [Number(replacement.messageId), replacement.messageKind, replacedAt, replacedAt]
          : [Number(replacement.messageId), replacedAt, replacedAt];
        const applied = updateOwned(row, target, maxAttempts, marker,
          `${assignments}, ${target}_restock_attempts = ?`, [...values, attempts]);
        record(row, target, attempts, applied ? "reposted" : "late_reposted",
          replacement.messageId, "", marker);
        if (!applied) return { ...skipped, replacementFailed: true };
        if (target === "main") {
          mainReposted++;
          // The message receipt is durable before ancillary image bookkeeping.
          try { this.recordImageDelivery(row.id, telegramState.imageKey, replacement, now); }
          catch (error) { logEvent("warn", "uol_restock_image_record_failed", { offerId: row.id, error: sanitizeError(error) }); }
        } else canal2Reposted++;
        logEvent("warn", "uol_telegram_restock_reposted", {
          offerId: row.id, target, messageId: Number(replacement.messageId),
        });
        return { synced: true, messageId: Number(replacement.messageId), replacementFailed: false };
      } catch (error) {
        // A known Telegram rejection may retry. Local failures after possible
        // acceptance must preserve the reservation, including SQL write failure.
        const ambiguous = Boolean(replacement?.messageId) || isAmbiguousDeliveryError(error) ||
          (postStarted && error?.ambiguous !== false);
        let applied = false;
        try {
          applied = updateOwned(row, target, reserved ? maxAttempts : attempts, reserved ? marker : "",
            `${target}_restock_attempts = ?, ${target}_restock_error = ?, ${target}_restock_next_attempt_at = ?`,
            [ambiguous ? maxAttempts : attempts,
              ambiguous && reserved ? marker : `restock_repost:${sanitizeError(error)}`.slice(0, 240),
              ambiguous ? "" : deliveryRetryAt(error, attempts, now)]);
        } catch { /* The pre-POST marker remains the durable conservative outcome. */ }
        record(row, target, attempts, applied ? ambiguous ? "unknown" : "failed" : "late_failure",
          replacement?.messageId || oldMessageId, sanitizeError(error), marker);
        failed++;
        return { ...skipped, replacementFailed: true };
      }
    };

    for (const row of rows) {
      const offer = rowToOffer(row);
      let mainSynced = Boolean(row.main_restock_synced_at);
      let canal2Synced = Boolean(row.canal2_restock_synced_at);
      let mainMessageId = Number(row.main_message_id || 0);
      let mainReplacementFailed = !mainSynced &&
        String(row.main_restock_error || "").startsWith("ambiguous:restock_repost");
      if (configuration.main.ready && mainMessageId > 0 && !mainSynced) {
        const result = await syncTarget(row, "main", offer, mainMessageId);
        mainSynced = result.synced;
        mainMessageId = result.messageId;
        mainReplacementFailed ||= result.replacementFailed;
      }
      const canal2Required = Boolean(row.would_send_canal2 && configuration.canal2.enabled &&
        Number(row.canal2_message_id || 0) > 0);
      if (canal2Required && configuration.canal2.ready && !canal2Synced && !mainReplacementFailed) {
        const result = await syncTarget(row, "canal2", offer, mainMessageId);
        canal2Synced = result.synced;
      }
      if (mainSynced && (!canal2Required || canal2Synced)) {
        const resumeStatus = row.status_before_sold_out === "partial_delivery" ? "partial_delivery" : "delivered";
        this.sqlExec(
          `UPDATE offers SET status = ?, status_before_sold_out = '', missing_since = '', absence_count = 0
           WHERE id = ? AND delivery_generation = ? AND restocked_at = ?
             AND status = 'restocked_pending_sync' AND main_restock_synced_at <> ''
             ${canal2Required ? "AND canal2_restock_synced_at <> ''" : ""}`,
          resumeStatus, row.id, row.delivery_generation, row.restocked_at,
        );
      }
    }
    return { mainEdited, canal2Edited, mainReposted, canal2Reposted, failed };
  }

  async processTicketAvailabilityProbes(
    now = new Date(),
    { fetchImpl = fetch, controlCards = null } = {},
  ) {
    const empty = {
      probed: 0,
      controlProbed: 0,
      confirmed: 0,
      fallback: 0,
      soldOutMainEdited: 0,
      soldOutCanal2Edited: 0,
      soldOutDiscordEdited: 0,
      messageMissing: 0,
      failed: 0,
    };
    if (this.currentDeliveryMode() !== "live") return empty;
    const dailyLimit = envNumber(
      this.env,
      "TICKET_SOLD_OUT_PROBE_DAILY_LIMIT",
      256,
      0,
      10_000,
    );
    const budget = ticketProbeBudget({
      used: this.storageUsage.ticketProbeCount,
      dailyLimit,
      perScanLimit: envNumber(this.env, "TICKET_SOLD_OUT_PROBES_PER_SCAN", 1, 0, 4),
    });
    if (!budget.allowed) return empty;
    const maxAttempts = envNumber(this.env, "TICKET_SOLD_OUT_PROBE_MAX_ATTEMPTS", 2, 2, 2);
    const rows = this.sqlExec(
      `SELECT o.id, o.link, o.status, o.sold_out_at,
              s.next_at AS ticket_probe_next_at,
              s.last_at AS ticket_probe_last_at,
              s.last_result AS ticket_probe_last_result,
              s.gone_count AS ticket_probe_gone_count,
              s.attempts AS ticket_probe_attempts
       FROM ticket_probe_state AS s INDEXED BY ticket_probe_due_v21
       JOIN offers AS o ON o.id = s.offer_id
       WHERE o.status IN ('delivered', 'partial_delivery')
         AND o.sold_out_at = ''
         AND o.missing_since <> ''
         AND o.link LIKE '%/campanhasdeingresso/%'
         AND s.next_at > ''
         AND s.next_at <= ?
         AND s.attempts < ?
         AND (s.last_result = 'listing_absence_pending' OR s.gone_count > 0)
       ORDER BY s.next_at ASC, s.attempts ASC, s.offer_id ASC
       LIMIT ?`,
      now.toISOString(),
      maxAttempts,
      budget.batchSize,
    ).toArray();
    const result = { ...empty };
    const activeControlCards = Array.isArray(controlCards)
      ? compactTicketListingCards(controlCards)
      : this.freshTicketListingCards(now, 45);

    for (const row of rows) {
      if (protectedTicketCodeIds(this.runtimeSnapshot("ticket_code_discovery"), now.getTime()).includes(row.id)) {
        this.clearTicketAbsenceProbe(row.id);
        continue;
      }
      if (Number(this.storageUsage.ticketProbeCount || 0) >= dailyLimit) break;
      const rowIdentityKeys = new Set(offerIdentityKeys(row.link));
      const control = activeControlCards.find((card) =>
        offerIdentityKeys(card.link).every((key) => !rowIdentityKeys.has(key))
      );
      const usedBefore = Number(this.storageUsage.ticketProbeCount || 0);
      const controlUrl = usedBefore + 2 <= dailyLimit ? control?.link || "" : "";
      const probe = await probeTicketOfferWithControl(
        row.link,
        controlUrl,
        fetchImpl,
      );
      this.storageUsage.ticketProbeCount = usedBefore + Number(probe.requests || 1);
      result.probed += 1;
      if (probe.controlProbed) result.controlProbed += 1;
      if (protectedTicketCodeIds(this.runtimeSnapshot("ticket_code_discovery"), Date.now()).includes(row.id)) {
        this.clearTicketAbsenceProbe(row.id);
        continue;
      }

      const attempts = Number(row.ticket_probe_attempts || 0) + 1;
      const state = nextTicketProbeState({
        result: probe.result,
        goneCount: row.ticket_probe_gone_count,
        attempts: row.ticket_probe_attempts,
        now,
        confirmGoneCount: 2,
        maxAttempts,
        confirmDelaySeconds: 5,
      });
      const lastResult = `${probe.result}:${probe.reason}`.slice(0, 120);

      if (state.action !== "confirm") {
        this.sqlExec(
          `UPDATE ticket_probe_state SET next_at = ?, last_at = ?,
             last_result = ?, gone_count = ?, attempts = ?
           WHERE offer_id = ?
             AND EXISTS (
               SELECT 1 FROM offers
               WHERE offers.id = ticket_probe_state.offer_id
                 AND offers.status IN ('delivered', 'partial_delivery')
                 AND offers.sold_out_at = ''
             )`,
          state.nextAt,
          now.toISOString(),
          lastResult,
          state.goneCount,
          attempts,
          row.id,
        );
        if (state.action === "fallback") result.fallback += 1;
        continue;
      }

      const soldOutAt = now.toISOString();
      const updated = this.sqlExec(
        `UPDATE offers SET sold_out_at = ?, status_before_sold_out = status,
           status = 'sold_out', missing_since = ?, absence_count = 2,
           restocked_at = '', main_restock_synced_at = '', canal2_restock_synced_at = '',
           main_restock_attempts = 0, canal2_restock_attempts = 0,
           main_restock_error = '', canal2_restock_error = '',
           main_restock_next_attempt_at = '', canal2_restock_next_attempt_at = '',
           main_sold_out_synced_at = '', canal2_sold_out_synced_at = '',
           main_sold_out_attempts = 0, canal2_sold_out_attempts = 0,
           main_sold_out_error = '', canal2_sold_out_error = '',
           main_sold_out_next_attempt_at = '', canal2_sold_out_next_attempt_at = ''
        WHERE id = ? AND status IN ('delivered', 'partial_delivery')
           AND sold_out_at = ''`,
        soldOutAt,
        soldOutAt,
        row.id,
      );
      if (Number(updated?.rowsWritten || 0) < 1) continue;
      this.sqlExec(
        `UPDATE ticket_probe_state SET next_at = '', last_at = ?,
           last_result = ?, gone_count = ?, attempts = ? WHERE offer_id = ?`,
        soldOutAt,
        lastResult,
        state.goneCount,
        attempts,
        row.id,
      );
      this.sqlExec(
        `INSERT INTO discord_availability_sync(offer_id)
         VALUES (?)
         ON CONFLICT(offer_id) DO UPDATE SET
           sold_out_synced_at = '', sold_out_attempts = 0,
           sold_out_error = '', sold_out_next_attempt_at = ''`,
        row.id,
      );
      result.confirmed += 1;
      const telegram = await this.processSoldOutSync(now, { onlyIds: [row.id] });
      result.soldOutMainEdited += telegram.mainEdited;
      result.soldOutCanal2Edited += telegram.canal2Edited;
      result.messageMissing += telegram.messageMissing || 0;
      result.failed += telegram.failed;
      const discord = await this.processDiscordAvailabilitySync(now, 1, {
        onlyIds: [row.id],
      });
      result.soldOutDiscordEdited += discord.soldOutEdited;
      result.messageMissing += discord.messageMissing || 0;
      result.failed += discord.failed;
    }
    return result;
  }

  evaluateSoldOut(activeIds, now, category = "all") {
    const lookbackDays = envNumber(this.env, "SOLD_OUT_LOOKBACK_DAYS", 3, 1, 30);
    const minMisses = envNumber(this.env, "SOLD_OUT_MIN_MISSES", 2, 1, 20);
    const minAbsenceMinutes = envNumber(
      this.env,
      "SOLD_OUT_MIN_ABSENCE_MINUTES",
      15,
      1,
      1_440,
    );
    const threshold = new Date(now.getTime() - lookbackDays * 86_400_000).toISOString();
    const categoryClause = category === "ticket"
      ? "AND link LIKE '%/campanhasdeingresso/%'"
      : category === "main"
        ? "AND link NOT LIKE '%/campanhasdeingresso/%'"
        : "";
    const candidates = this.sqlExec(
      `SELECT id, link, status, missing_since, absence_count
       FROM offers
       WHERE status IN ('shadow_candidate', 'delivered', 'partial_delivery')
         AND sold_out_at = ''
         AND decision_at >= ?
         ${categoryClause}`,
      threshold,
    ).toArray();
    let soldOutDetected = 0;

    for (const candidate of candidates) {
      const ticketCandidate = isTicketCampaign(candidate);
      if (activeIds.has(candidate.id)) {
        if (ticketCandidate) this.clearTicketAbsenceProbe(candidate.id);
        if (candidate.missing_since || Number(candidate.absence_count || 0) > 0) {
          this.sqlExec(
            "UPDATE offers SET missing_since = '', absence_count = 0 WHERE id = ?",
            candidate.id,
          );
        }
        continue;
      }

      const previousCount = Number(candidate.absence_count || 0);
      if (!candidate.missing_since) {
        this.sqlExec(
          "UPDATE offers SET missing_since = ?, absence_count = 1 WHERE id = ?",
          now.toISOString(),
          candidate.id,
        );
        continue;
      }

      const missingSince = new Date(candidate.missing_since);
      const absentMinutes = Number.isNaN(missingSince.getTime())
        ? 0
        : (now.getTime() - missingSince.getTime()) / 60_000;
      const nextCount = Math.min(minMisses, previousCount + 1);
      if (nextCount !== previousCount) {
        this.sqlExec(
          "UPDATE offers SET absence_count = ? WHERE id = ?",
          nextCount,
          candidate.id,
        );
      }
      if (nextCount >= minMisses && absentMinutes >= minAbsenceMinutes) {
        if (ticketCandidate) {
          // A listagem só abre a confirmação. Para ingressos, apenas duas
          // respostas diretas "gone" podem editar os canais como esgotados.
          this.scheduleTicketAbsenceProbe(
            candidate.id,
            ticketProbeNextAt(this.env, now),
          );
          continue;
        }
        const soldOutStatus = candidate.status === "shadow_candidate"
          ? "shadow_sold_out"
          : "sold_out";
        this.sqlExec(
          `UPDATE offers SET sold_out_at = ?, status_before_sold_out = ?, status = ?,
             restocked_at = '', main_restock_synced_at = '', canal2_restock_synced_at = '',
             main_restock_attempts = 0, canal2_restock_attempts = 0,
             main_restock_error = '', canal2_restock_error = '',
             main_restock_next_attempt_at = '', canal2_restock_next_attempt_at = '',
             main_sold_out_synced_at = '', canal2_sold_out_synced_at = '',
             main_sold_out_attempts = 0, canal2_sold_out_attempts = 0,
             main_sold_out_error = '', canal2_sold_out_error = '',
             main_sold_out_next_attempt_at = '', canal2_sold_out_next_attempt_at = ''
           WHERE id = ?`,
          now.toISOString(),
          candidate.status,
          soldOutStatus,
          candidate.id,
        );
        this.sqlExec(
          `INSERT INTO discord_availability_sync(offer_id)
           VALUES (?)
           ON CONFLICT(offer_id) DO UPDATE SET
             sold_out_synced_at = '', sold_out_attempts = 0,
             sold_out_error = '', sold_out_next_attempt_at = ''`,
          candidate.id,
        );
        soldOutDetected += 1;
      }
    }
    return soldOutDetected;
  }

  pruneOffers(now, activeIds = new Set()) {
    const cleanupDay = now.toISOString().slice(0, 10);
    if (this.metadataValue("offers_cleanup_day") === cleanupDay) return;

    const retentionDays = envNumber(this.env, "OFFER_RETENTION_DAYS", 30, 7, 365);
    const maxOffers = envNumber(this.env, "MAX_STATE_OFFERS", 300, 50, 2_000);
    const cutoff = new Date(now.getTime() - retentionDays * 86_400_000).toISOString();
    const active = new Set([...activeIds].filter(Boolean));
    const terminalRows = this.sqlExec(
      `SELECT id, first_seen_at FROM offers
       WHERE status IN ('baseline', 'discarded', 'delivered', 'shadow_sold_out', 'sold_out')
         AND delivery_unknown_at = '' AND delivery_dead_letter_at = ''
         AND main_delivery_unknown_at = '' AND canal2_delivery_unknown_at = ''
         AND discord_delivery_unknown_at = '' AND comment_delivery_unknown_at = ''
         AND main_delivery_in_flight_at = '' AND canal2_delivery_in_flight_at = ''
         AND discord_delivery_in_flight_at = '' AND comment_delivery_in_flight_at = ''
         AND NOT (comment_sent_at = '' AND (discussion_message_id > 0 OR
           (main_sent_at <> '' AND lower(link) LIKE '%/campanhasdeingresso/%')))
         AND NOT (status = 'sold_out' AND (
           (main_message_id > 0 AND main_sold_out_synced_at = '') OR
           (would_send_canal2 = 1 AND canal2_message_id > 0 AND canal2_sold_out_synced_at = '')))
         AND NOT (restocked_at <> '' AND (
           (main_message_id > 0 AND main_restock_synced_at = '') OR
           (would_send_canal2 = 1 AND canal2_message_id > 0 AND canal2_restock_synced_at = '')))
         AND NOT EXISTS (SELECT 1 FROM beeper_delivery_queue q
           WHERE q.offer_id = offers.id AND ${beeperPendingDeliverySql("offers.link")})
         AND NOT EXISTS (SELECT 1 FROM discord_availability_sync d
           WHERE d.offer_id = offers.id AND (
             (offers.status = 'sold_out' AND d.sold_out_synced_at = '') OR
             (offers.restocked_at <> '' AND d.restock_synced_at = '')))
         AND NOT EXISTS (SELECT 1 FROM incidents i WHERE i.status = 'active' AND (
           i.key = 'ticket-delivery:' || offers.id OR
           substr(i.key, 1, length('delivery-queue:' || offers.id || ':')) =
             'delivery-queue:' || offers.id || ':'))
       ORDER BY first_seen_at DESC, id ASC`,
    ).toArray();
    const removable = terminalRows.filter((row) => !active.has(row.id));
    const cutoffMs = Date.parse(cutoff);
    const expired = removable.filter((row) => Date.parse(row.first_seen_at) < cutoffMs);
    const expiredIds = new Set(expired.map((row) => row.id));
    const retained = removable.filter((row) => !expiredIds.has(row.id));
    const overflow = retained.slice(Math.max(0, maxOffers));
    const idsToDelete = [...new Set([
      ...expired.map((row) => row.id),
      ...overflow.map((row) => row.id),
    ])];

    // Retain visible cards, unfinished deliveries and active incident evidence
    // through the stable recovery window before age/count cleanup.
    // Delete in bounded chunks because public listings can exceed SQLite's
    // parameter limit; an oversized NOT IN clause used to abort maintenance.
    for (let offset = 0; offset < idsToDelete.length; offset += SQLITE_BOUND_PARAMETER_CHUNK) {
      const chunk = idsToDelete.slice(offset, offset + SQLITE_BOUND_PARAMETER_CHUNK);
      this.sqlExec(
        `DELETE FROM offers WHERE id IN (${chunk.map(() => "?").join(", ")})`,
        ...chunk,
      );
    }
    this.sqlExec(
      `DELETE FROM source_observations
       WHERE api_last_seen_at < ? AND listing_last_seen_at < ?`,
      cutoff,
      cutoff,
    );
    const imageCutoff = new Date(now.getTime() - 90 * 86_400_000).toISOString();
    this.sqlExec(
      "DELETE FROM telegram_image_cache WHERE last_used_at < ?",
      imageCutoff,
    );
    this.sqlExec(
      `DELETE FROM telegram_image_cache WHERE image_key IN (
         SELECT image_key FROM telegram_image_cache
         ORDER BY last_used_at DESC LIMIT -1 OFFSET 500
       )`,
    );
    this.sqlExec(
      `DELETE FROM offer_identity_aliases
       WHERE offer_id NOT IN (SELECT id FROM offers)`,
    );
    this.sqlExec(
      `DELETE FROM delivery_events
       WHERE offer_id NOT IN (SELECT id FROM offers)
         AND NOT EXISTS (SELECT 1 FROM incidents i WHERE i.status = 'active' AND (
           i.key = 'ticket-delivery:' || delivery_events.offer_id OR
           substr(i.key, 1, length('delivery-queue:' || delivery_events.offer_id || ':')) =
             'delivery-queue:' || delivery_events.offer_id || ':'))`,
    );
    this.sqlExec(
      `DELETE FROM ticket_probe_state
       WHERE offer_id NOT IN (SELECT id FROM offers)`,
    );
    this.sqlExec(
      `DELETE FROM discord_availability_sync
       WHERE offer_id NOT IN (SELECT id FROM offers)`,
    );
    this.sqlExec(
      `DELETE FROM beeper_delivery_queue
       WHERE offer_id NOT IN (SELECT id FROM offers)`,
    );
    this.setMetadata("offers_cleanup_day", cleanupDay);
  }


  recentApiCardsForHealth(now = new Date()) {
    const touchMinutes = envNumber(
      this.env,
      "OFFER_LAST_SEEN_TOUCH_MINUTES",
      15,
      1,
      1_440,
    );
    const cutoff = new Date(
      now.getTime() - observationFreshnessMinutes(touchMinutes) * 60_000,
    ).toISOString();
    const api = this.runtimeSnapshot("api");
    const apiOffers = Number(
      api.lastOffersSeen ?? this.metadataValue("api_last_offers_seen") ?? 0,
    );
    const apiError = cleanText(api.lastError ?? this.metadataValue("api_last_error"));
    const apiSuccessAt = api.lastSuccessAt || this.metadataValue("api_last_success_at");
    const healthCards = Array.isArray(api.healthCards) ? api.healthCards : [];
    const apiSuccessMs = Date.parse(apiSuccessAt);
    const cutoffMs = Date.parse(cutoff);
    if (
      apiOffers > 0 && !apiError && healthCards.length &&
      Number.isFinite(apiSuccessMs) && Number.isFinite(cutoffMs) && apiSuccessMs >= cutoffMs
    ) {
      return healthCards.map((card) => ({
        ...card,
        category: card.category || "campanhasdeingresso",
        cardImageUrl: "",
        partnerImageUrl: "",
        partnerName: "",
      }));
    }
    return this.sqlExec(
      `SELECT offer_key AS id, link, title AS preview_title
       FROM source_observations
       WHERE api_last_seen_at >= ?
       ORDER BY api_last_seen_at DESC
       LIMIT 200`,
      cutoff,
    ).toArray().map((row) => ({
      id: row.id,
      link: row.link,
      previewTitle: row.preview_title,
      category: "campanhasdeingresso",
      cardImageUrl: "",
      partnerImageUrl: "",
      partnerName: "",
    }));
  }

  async scan(source = "alarm") {
    return this.withStorageCycle("primary", () => this.scanWithStorageCycle(source));
  }

  async scanWithStorageCycle(source = "alarm") {
    if (this.scanInFlight) {
      return { ok: false, outcome: "scan_in_progress", source };
    }
    this.scanInFlight = true;
    // Qualquer erro, inclusive na preparação, precisa soltar a trava; senão nenhuma varredura volta a rodar.
    try { return await this.runScan(source); } finally { this.scanInFlight = false; }
  }

  async runScan(source) {
    const storageReadStartedAt = Number(this.storageUsage.rowsRead || 0);
    const startedAt = new Date();
    const previousApi = this.runtimeSnapshot("api");
    const previousTicketListing = this.runtimeSnapshot("ticket_listing");
    let apiLastSuccessAt = previousApi.lastSuccessAt || this.metadataValue("api_last_success_at");
    let apiFailureStreak = Number(
      previousApi.failureStreak ?? this.metadataValue("api_failure_streak") ?? 0,
    );
    let fastLastCompletedAt = previousApi.fastLastCompletedAt ||
      this.metadataValue("api_fast_last_completed_at");
    let fastLastElapsedMs = Number(
      previousApi.fastLastElapsedMs ?? this.metadataValue("api_fast_last_elapsed_ms") ?? 0,
    );
    let fastLastNewOffers = Number(
      previousApi.fastLastNewOffers ?? this.metadataValue("api_fast_last_new_offers") ?? 0,
    );
    let fastLastMainSent = Number(
      previousApi.fastLastMainSent ?? this.metadataValue("api_fast_last_main_sent") ?? 0,
    );
    let runFailureStreak = Number(previousApi.runFailureStreak || 0);
    let apiContract = null;
    let apiCards = [];
    let ticketListingCards = [];
    let ticketListingIdentityKeys = new Set();
    let discoveryCards = [];
    let apiHealthCards = Array.isArray(previousApi.healthCards)
      ? previousApi.healthCards
      : [];
    let discoverySnapshotFingerprint = "";
    let discoverySnapshotChanged = false;
    let ticketListingLastSuccessAt = previousTicketListing.lastSuccessAt || "";
    let ticketListingFailureStreak = Number(previousTicketListing.failureStreak || 0);
    const run = {
      startedAt: startedAt.toISOString(),
      finishedAt: "",
      source,
      outcome: "failed",
      offersSeen: 0,
      newOffers: 0,
      enriched: 0,
      wouldSendMain: 0,
      wouldSendCanal2: 0,
      soldOutDetected: 0,
      mainSent: 0,
      canal2Sent: 0,
      deliveryFailed: 0,
      soldOutMainEdited: 0,
      soldOutCanal2Edited: 0,
      soldOutDiscordEdited: 0,
      restockMainEdited: 0,
      restockCanal2Edited: 0,
      discordSent: 0,
      commentsSent: 0,
      ticketProbes: 0,
      ticketProbeConfirmed: 0,
      ticketProbeFallback: 0,
      ticketProbeMainEdited: 0,
      ticketProbeCanal2Edited: 0,
      ticketProbeDiscordEdited: 0,
      apiOffersSeen: 0,
      apiElapsedMs: 0,
      ticketListingOffersSeen: 0,
      ticketListingElapsedMs: 0,
      apiFastProcessed: 0,
      apiFastMainSent: 0,
      apiFastElapsedMs: 0,
      htmlReconciled: false,
      mainAmbiguousReleased: 0,
      apiError: "",
      ticketListingError: "",
      error: "",
    };

    try {
      const mode = this.currentDeliveryMode();
      if (mode === "live" && !this.metadataValue("live_started_at")) {
        this.setMetadata("live_started_at", startedAt.toISOString());
      }
      // Ambiguous Telegram mutations remain quarantined until a receipt or an
      // explicit, evidence-backed resolution arrives. Elapsed time is no proof.
      const [apiResult, ticketListingResult] = await Promise.all([
        settled(timedCards(() => this.fetchAllApi())),
        settled(timedCards(() => this.fetchTicketListing())),
      ]);
      run.apiElapsedMs = apiResult.status === "fulfilled" ? apiResult.value.elapsedMs : 0;
      run.ticketListingElapsedMs = ticketListingResult.status === "fulfilled"
        ? ticketListingResult.value.elapsedMs
        : 0;
      apiContract = apiResult.status === "fulfilled"
        ? apiResult.value.cards?.contract || null
        : apiResult.reason?.contract || null;
      apiCards = apiResult.status === "fulfilled"
        ? apiResult.value.cards.map((card) => ({
            ...card,
            observedAt: apiResult.value.completedAt,
          }))
        : [];
      ticketListingCards = ticketListingResult.status === "fulfilled"
        ? ticketListingResult.value.cards.map((card) => ({
            ...card,
            observedAt: ticketListingResult.value.completedAt,
          }))
        : [];
      ticketListingIdentityKeys = new Set(
        ticketListingCards.flatMap((card) => offerIdentityKeys(card.link)),
      );
      discoveryCards = mergeOfferCards(apiCards, ticketListingCards);
      run.apiOffersSeen = apiCards.length;
      run.ticketListingOffersSeen = ticketListingCards.length;
      run.offersSeen = discoveryCards.length;
      if (apiResult.status === "rejected") {
        run.apiError = sanitizeError(apiResult.reason);
      } else if (!apiCards.length) {
        run.apiError = "uol_api_sem_ofertas";
      } else if (apiContract?.degraded) {
        run.apiError = `uol_api_contract_degraded:${apiContract.reason}:` +
          `total=${apiContract.total}:valid=${apiContract.valid}`;
      }
      if (run.apiError) this.scheduleMainSourceRecovery();
      if (ticketListingResult.status === "rejected") {
        run.ticketListingError = sanitizeError(ticketListingResult.reason);
        ticketListingFailureStreak += 1;
      } else if (!ticketListingCards.length) {
        run.ticketListingError = "uol_ticket_listing_sem_ofertas";
        ticketListingFailureStreak += 1;
      } else {
        ticketListingLastSuccessAt = ticketListingResult.value.completedAt;
        ticketListingFailureStreak = 0;
      }
      if (apiCards.length) {
        apiLastSuccessAt = apiResult.value.completedAt;
        apiFailureStreak = apiContract?.degraded ? apiFailureStreak + 1 : 0;
        apiHealthCards = buildApiHealthSnapshot(apiCards);
      } else {
        apiFailureStreak += 1;
      }
      if (discoveryCards.length) {
        discoverySnapshotFingerprint = await buildApiSnapshotFingerprint(discoveryCards);
        const previousFingerprint = this.metadataValue("runtime:critical_snapshot_fingerprint");
        discoverySnapshotChanged = !/^[a-f0-9]{64}$/.test(previousFingerprint) ||
          previousFingerprint !== discoverySnapshotFingerprint;
      }

      const initializedAt = this.metadataValue("initialized_at");
      if (!initializedAt && discoveryCards.length) {
        this.resolveListingCards(discoveryCards, startedAt.toISOString(), "baseline", {
          availabilityIdentityKeys: ticketListingIdentityKeys,
        });
        await this.backfillTitleValidityKeys();
        this.setMetadata("initialized_at", startedAt.toISOString());
        run.outcome = "baseline_created";
      } else if (initializedAt && discoveryCards.length && discoverySnapshotChanged) {
        const fastStartedAt = Date.now();
        const fastNow = new Date();
        const resolution = this.resolveListingCards(
          discoveryCards,
          fastNow.toISOString(),
          "pending_enrichment",
          {
            availabilityIdentityKeys: ticketListingIdentityKeys,
            restockIdentityKeys: ticketListingIdentityKeys,
          },
        );
        const cardsById = new Map(resolution.cards.map((card) => [card.id, card]));
        for (let offset = 0; offset < resolution.insertedIds.length; offset += SQLITE_BOUND_PARAMETER_CHUNK) {
          const processed = await this.processPending(cardsById, fastNow, {
            priorityIds: resolution.insertedIds.slice(offset, offset + SQLITE_BOUND_PARAMETER_CHUNK),
          });
          run.enriched += processed.enriched;
          run.wouldSendMain += processed.wouldSendMain;
          run.wouldSendCanal2 += processed.wouldSendCanal2;
          run.apiFastProcessed += processed.enriched;
        }
        const catchUp = await this.processPending(cardsById, fastNow);
        run.enriched += catchUp.enriched;
        run.wouldSendMain += catchUp.wouldSendMain;
        run.wouldSendCanal2 += catchUp.wouldSendCanal2;
        run.apiFastProcessed += catchUp.enriched;
        run.newOffers = resolution.inserted;
        const deliveryBatches = resolution.insertedIds.length
          ? Array.from(
              { length: Math.ceil(resolution.insertedIds.length / 100) },
              (_, index) => resolution.insertedIds.slice(index * 100, index * 100 + 100),
            )
          : [[]];
        for (const priorityIds of deliveryBatches) {
          const delivered = await this.withStorageStage(
            "delivery",
            () => this.processDeliveryQueue(new Date(), {
              priorityIds,
              waitForMainImage: true,
              targetNames: ["main", "canal2"],
            }),
          );
          run.mainSent += delivered.mainSent;
          run.canal2Sent += delivered.canal2Sent;
          run.deliveryFailed += delivered.failed;
          this.scheduleDiscordDelivery({
            priorityIds,
            rows: delivered.selectedRows,
            recoveryRows: delivered.recentSecondaryRows,
            source,
          });
        }
        run.apiFastMainSent = run.mainSent;
        run.apiFastElapsedMs = Date.now() - fastStartedAt;
        fastLastCompletedAt = new Date().toISOString();
        fastLastElapsedMs = run.apiFastElapsedMs;
        fastLastNewOffers = resolution.inserted;
        fastLastMainSent = run.apiFastMainSent;
        if (run.mainSent > 0) run.outcome = "telegram_delivered";
        else if (run.deliveryFailed > 0) run.outcome = "telegram_delivery_partial";
        else if (run.newOffers > 0) {
          run.outcome = mode === "live" ? "live_decisions_recorded" : "shadow_decisions_recorded";
        } else run.outcome = "no_change";
      } else if (initializedAt && discoveryCards.length) {
        // As fontes críticas continuam em 30s, mas uma fotografia idêntica não
        // precisa reler/enriquecer toda a listagem. Entregas pendentes,
        // probes de ingressos e recuperações continuam independentes.
        const delivered = await this.withStorageStage(
          "delivery",
          () => this.processDeliveryQueue(new Date(), {
            waitForMainImage: true,
            targetNames: ["main", "canal2"],
          }),
        );
        run.mainSent = delivered.mainSent;
        run.canal2Sent = delivered.canal2Sent;
        run.deliveryFailed += delivered.failed;
        this.scheduleDiscordDelivery({
          rows: delivered.selectedRows,
          recoveryRows: delivered.recentSecondaryRows,
          source,
        });
        run.outcome = run.mainSent > 0
          ? "telegram_delivered"
          : run.deliveryFailed > 0
            ? "telegram_delivery_partial"
            : "no_change";
      } else {
        // Even with both critical discovery sources degraded, retry already-
        // persisted main deliveries. General HTML fallback remains independent.
        const catchUp = await this.processPending(new Map(), new Date());
        run.enriched += catchUp.enriched;
        run.wouldSendMain += catchUp.wouldSendMain;
        run.wouldSendCanal2 += catchUp.wouldSendCanal2;
        const delivered = await this.withStorageStage(
          "delivery",
          () => this.processDeliveryQueue(new Date(), {
            waitForMainImage: true,
            targetNames: ["main", "canal2"],
          }),
        );
        run.mainSent = delivered.mainSent;
        run.canal2Sent = delivered.canal2Sent;
        run.deliveryFailed += delivered.failed;
        this.scheduleDiscordDelivery({
          rows: delivered.selectedRows,
          recoveryRows: delivered.recentSecondaryRows,
          source,
        });
        run.outcome = run.mainSent > 0 ? "telegram_delivered" : "api_degraded";
      }
      const ticketProbes = await this.withStorageStage(
        "tickets",
        () => this.processTicketAvailabilityProbes(new Date(), {
          controlCards: ticketListingCards,
        }),
      );
      run.ticketProbes = ticketProbes.probed;
      run.ticketProbeConfirmed = ticketProbes.confirmed;
      run.ticketProbeFallback = ticketProbes.fallback;
      run.ticketProbeMainEdited = ticketProbes.soldOutMainEdited;
      run.ticketProbeCanal2Edited = ticketProbes.soldOutCanal2Edited;
      run.ticketProbeDiscordEdited = ticketProbes.soldOutDiscordEdited;
      run.soldOutMainEdited += ticketProbes.soldOutMainEdited;
      run.soldOutCanal2Edited += ticketProbes.soldOutCanal2Edited;
      run.soldOutDiscordEdited += ticketProbes.soldOutDiscordEdited;
      run.deliveryFailed += ticketProbes.failed;
      if (ticketProbes.confirmed > 0) run.outcome = "ticket_sold_out_confirmed";
      if (apiCards.length && discoverySnapshotChanged) {
        try {
          this.recordSourceCards("api", apiCards, apiLastSuccessAt);
        } catch (error) {
          logEvent("warn", "uol_source_observation_failed", {
            source: "api",
            error: sanitizeError(error),
          });
        }
      }
      if (discoverySnapshotFingerprint) {
        this.setMetadataIfChanged(
          "runtime:critical_snapshot_fingerprint",
          discoverySnapshotFingerprint,
        );
      }
    } catch (error) {
      run.error = sanitizeError(error);
      run.outcome = "failed";
      await this.deliverPendingAfterFailure(run, source);
    } finally {
      run.finishedAt = new Date().toISOString();
      runFailureStreak = run.error || run.outcome === "failed" ? runFailureStreak + 1 : 0;
      this.scanInFlight = false;
      try {
        const apiSnapshot = {
          lastCompletedAt: run.finishedAt,
          lastOutcome: run.outcome,
          lastRunError: run.error,
          lastOffersSeen: run.apiOffersSeen,
          lastSuccessfulOffersSeen: apiCards.length && !apiContract?.degraded
            ? run.apiOffersSeen
            : Math.max(
                run.apiOffersSeen,
                Number(
                  previousApi.lastSuccessfulOffersSeen ?? previousApi.lastOffersSeen ??
                    this.metadataValue("api_last_offers_seen") ?? 0,
                ),
              ),
          lastElapsedMs: run.apiElapsedMs,
          lastError: run.apiError,
          lastSuccessAt: apiLastSuccessAt,
          failureStreak: apiFailureStreak,
          fastLastCompletedAt,
          fastLastElapsedMs,
          fastLastNewOffers,
          fastLastMainSent,
          discoverySnapshotChanged,
          discoverySnapshotFingerprint,
          healthCards: apiHealthCards,
          // Unlike the health snapshot, keep publication order for bounded
          // nearby-code discovery. Never infer recency from title sorting.
          codeAnchors: apiCards.length ? apiCards.slice(0, 50).map(card => ({ link: card.link })) : [],
          runFailureStreak,
        };
        const ticketListingSnapshot = {
          lastStartedAt: startedAt.toISOString(),
          lastCompletedAt: run.finishedAt,
          lastOffersSeen: run.ticketListingOffersSeen,
          lastSuccessfulOffersSeen: ticketListingCards.length
            ? run.ticketListingOffersSeen
            : Number(
                previousTicketListing.lastSuccessfulOffersSeen ??
                  previousTicketListing.lastOffersSeen ?? 0,
              ),
          lastElapsedMs: run.ticketListingElapsedMs,
          lastError: run.ticketListingError,
          lastSuccessAt: ticketListingLastSuccessAt,
          failureStreak: ticketListingFailureStreak,
          cards: ticketListingCards.length
            ? compactTicketListingCards(ticketListingCards)
            : [],
        };
        this.setCriticalSourceSnapshot({
          api: apiSnapshot,
          ticketListing: ticketListingSnapshot,
        });
        if (apiContract) {
          this.setStableRuntimeSnapshot("api_contract", {
            ...apiContract,
            lastCheckedAt: run.finishedAt,
          });
        }
        const lastPersistedRun = this.sqlExec(
          "SELECT outcome, error, finished_at FROM runs ORDER BY id DESC LIMIT 1",
        ).toArray()[0] || null;
        if (shouldPersistRunSummary(run, lastPersistedRun, run.finishedAt)) {
          this.insertRun(run);
        }
      } catch (error) {
        logEvent("warn", "uol_api_poll_telemetry_failed", {
          error: sanitizeError(error),
        });
      }
      try {
        run.storageRowsRead = this.completeStorageUsageCycle(
          "primary",
          storageReadStartedAt,
          {
            completedAt: run.finishedAt,
            versionId: this.env.WORKER_VERSION?.id,
            successful: !run.error && !run.apiError && !run.ticketListingError &&
              apiCards.length > 0 && ticketListingCards.length > 0,
          },
        );
      } catch (error) {
        logEvent("error", "uol_storage_usage_persist_failed", {
          cycle: "primary",
          error: sanitizeError(error),
        });
      }
    }

    logEvent(run.error ? "error" : "info", "uol_telegram_api_poll", {
      source: run.source,
      outcome: run.outcome,
      apiOffersSeen: run.apiOffersSeen,
      apiElapsedMs: run.apiElapsedMs,
      ticketListingOffersSeen: run.ticketListingOffersSeen,
      ticketListingElapsedMs: run.ticketListingElapsedMs,
      newOffers: run.newOffers,
      apiFastProcessed: run.apiFastProcessed,
      apiFastMainSent: run.apiFastMainSent,
      apiFastElapsedMs: run.apiFastElapsedMs,
      ticketProbes: run.ticketProbes,
      ticketProbeConfirmed: run.ticketProbeConfirmed,
      mainAmbiguousReleased: run.mainAmbiguousReleased,
      deliveryFailed: run.deliveryFailed,
      apiError: run.apiError,
      ticketListingError: run.ticketListingError,
      fallbackOffersSeen: run.fallbackOffersSeen || 0,
      fallbackElapsedMs: run.fallbackElapsedMs || 0,
      fallbackError: run.fallbackError || "",
      error: run.error,
    });
    return { ok: !run.error, ...run };
  }

  async runMaintenanceTick(source = "alarm") {
    return this.withStorageCycle(
      "maintenance",
      () => this.runMaintenanceTickWithStorageCycle(source),
    );
  }

  async runMaintenanceTickWithStorageCycle(source = "alarm") {
    // One cached metadata read after eviction; idle notifications add no recurring writes.
    // Relay retries are idempotent hints, never destination sends or source GETs.
    this.ctx.waitUntil(this.instagramWake.drain().catch(() => {}));
    if (this.maintenanceInFlight) {
      return { ok: false, outcome: "maintenance_in_progress" };
    }
    const deferred = this.runtimeSnapshot("maintenance");
    if (source === "alarm" && deferred.deferred && Date.parse(deferred.retryAt || "") > Date.now() &&
        deferred.accountUsageRevision === (this.accountUsageRevision || this.runtimeValue("account_storage_usage", "observedAt"))) {
      return { ok: true, outcome: "maintenance_deferred", retryAt: deferred.retryAt,
        retryReason: deferred.deferredReason };
    }
    const intervalMs = envNumber(this.env, "MAINTENANCE_INTERVAL_SECONDS", 60, 10, 3_600) * 1_000;
    const lastPeriodic = Date.parse(this.metadataValue("maintenance_periodic_started_at") || "");
    if (source === "alarm" && Number.isFinite(lastPeriodic) && Date.now() - lastPeriodic < intervalMs) {
      // Critical queues are independently processed by every primary scan.
      return { ok: true, outcome: "maintenance_coalesced", retryAt: new Date(lastPeriodic + intervalMs).toISOString() };
    }
    const storageReadStartedAt = Number(this.storageUsage.rowsRead || 0);
    this.maintenanceInFlight = true;
    try {
    // Include quota failures during setup, before the telemetry try/finally.
    const startedAt = new Date();
    const budget = this.storageUsageSnapshot(startedAt);
    if (!budget.maintenanceAllowed) {
      const storageContext = this.storageContext.getStore();
      if (storageContext) storageContext.stage = "guard";
      this.storageUsage.maintenanceSkipped += 1;
      const guardReason = budget.writeGuardReason ||
        (budget.optionalWorkDeferred ? budget.optionalWorkReason : "storage_read_budget_guard");
      const hardReserveActive = Number(budget.rowsRead || 0) >=
        Number(budget.limit || 0) - DURABLE_OBJECT_CRITICAL_READ_RESERVE;
      const result = {
        ok: false,
        outcome: guardReason,
        error: budget.writeGuardReason ||
          (budget.optionalWorkDeferred ? budget.optionalWorkReason : "durable_object_rows_read_reserve_active"),
        accountRowsWritten: budget.accountRowsWritten,
        globalFresh: budget.globalFresh,
        rowsRead: budget.rowsRead,
        limit: budget.limit,
        criticalReserve: budget.criticalReserve,
        retryAt: maintenanceRetryAt({
          now: startedAt,
          resetAt: budget.resetAt,
          skipped: this.storageUsage.maintenanceSkipped,
          deferUntilReset: hardReserveActive,
        }),
        retryReason: guardReason,
      };
      this.maintenanceInFlight = false;
      try {
        this.setRuntimeSnapshot("maintenance", {
          lastStartedAt: startedAt.toISOString(),
          lastCompletedAt: new Date().toISOString(),
          lastElapsedMs: Date.now() - startedAt.getTime(),
          lastError: "",
          lastOutcome: result.outcome,
          retryAt: result.retryAt,
          deferred: true,
          deferredReason: result.retryReason,
          accountUsageRevision: this.accountUsageRevision || this.runtimeValue("account_storage_usage", "observedAt"),
        });
        this.completeStorageUsageCycle("maintenance", storageReadStartedAt);
      } catch (error) {
        logEvent("error", "uol_storage_usage_persist_failed", {
          cycle: "maintenance_guard",
          error: sanitizeError(error),
        });
      }
      logEvent("warn", "uol_telegram_maintenance", result);
      return result;
    }
    this.setMetadataLazy("maintenance_periodic_started_at", startedAt.toISOString());
    const result = {
      ok: true,
      reason: source === "alarm" ? "periodic" : "manual",
      outcome: "no_change",
      htmlReconciled: false,
      htmlLedgerReconciled: false,
      htmlLedgerReason: "not_due",
      newOffers: 0,
      canal2Sent: 0,
      discordSent: 0,
      commentsSent: 0,
      soldOutDetected: 0,
      soldOutMainEdited: 0,
      soldOutCanal2Edited: 0,
      soldOutDiscordEdited: 0,
      restockMainEdited: 0,
      restockCanal2Edited: 0,
      restockMainReposted: 0,
      restockCanal2Reposted: 0,
      restockDiscordEdited: 0,
      soldOutMessageMissing: 0,
      maintenanceRepairs: 0,
      deliveryFailed: 0,
      beeperSent: 0,
      beeperQueued: 0,
      beeperBlocked: false,
      mainImagesUpgraded: 0,
      imageCachesPrimed: 0,
      ticketListingReused: false,
      error: "",
    };
    let activeOfferIds = new Set();
    let completeListingSnapshot = false;

    try {
      const now = new Date();
      try { await this.drainHunterIntake(); }
      catch { logEvent("warn", "uol_hunter_drain_failed", { error: "processing_deferred" }); }
      const operationalHealthDue = this.operationalHealthDue(now);
      if (operationalHealthDue) await this.refreshBeeperGatewayHealth(now);
      const initializedAt = this.metadataValue("initialized_at");
      const identityPolicyPending = Boolean(initializedAt) &&
        this.metadataValue(IDENTITY_POLICY_METADATA_KEY) !== IDENTITY_POLICY_VERSION;
      const api = this.runtimeSnapshot("api");
      const html = this.runtimeSnapshot("html");
      const apiError = api.lastError ?? this.metadataValue("api_last_error");
      const apiOffers = Number(
        api.lastOffersSeen ?? this.metadataValue("api_last_offers_seen") ?? 0,
      );
      const lastHtmlStartedAt = html.lastStartedAt ||
        this.metadataValue("html_reconciliation_last_started_at");
      const configuredHtmlIntervalSeconds = envNumber(
        this.env,
        "HTML_RECONCILIATION_INTERVAL_SECONDS",
        60,
        30,
        3_600,
      );
      const htmlIntervalSeconds = this.storageUsage.maintenanceSkipped > 0
        ? Math.max(300, configuredHtmlIntervalSeconds)
        : configuredHtmlIntervalSeconds;
      const htmlDue = identityPolicyPending || htmlReconciliationDue({
        source,
        apiStatus: apiError || apiOffers <= 0 ? "rejected" : "fulfilled",
        apiOffers,
        initialized: Boolean(initializedAt),
        lastStartedAt: lastHtmlStartedAt,
        intervalSeconds: htmlIntervalSeconds,
      });

      if (htmlDue) {
        result.htmlReconciled = true;
        const [listingResult, ticketListingResult] = await Promise.all([
          settled(this.withStorageStage("html", () => this.fetchMainListingShared({ maxAgeMs: source === "alarm" ? 15_000 : 0 }))),
          this.ticketListingForMaintenance(now),
        ]);
        result.ticketListingReused = Boolean(ticketListingResult.value?.reused);
        const htmlCompletedAt = new Date().toISOString();
        const mainListingCards = listingResult.status === "fulfilled"
          ? listingResult.value.cards
          : [];
        const ticketListingCards = ticketListingResult.status === "fulfilled"
          ? ticketListingResult.value.cards
          : [];
        const listingCards = mergeOfferCards(ticketListingCards, mainListingCards);
        const listingSnapshotFetched = listingResult.status === "fulfilled" &&
          ticketListingResult.status === "fulfilled";
        activeOfferIds = new Set(listingCards.map((card) => card.id));
        const recentApiCards = this.recentApiCardsForHealth(now);
        const currentApi = this.runtimeSnapshot("api");
        const sourceHealth = this.updateSourceHealth({
          listingResult,
          ticketListingResult,
          // Historical cards can compare sources; only a current successful API
          // observation can advance recovery, using its original timestamp.
          apiResult: { status: !currentApi.lastError && !currentApi.lastRunError &&
              Number(currentApi.lastOffersSeen) > 0 ? "fulfilled" : "rejected",
            successAt: currentApi.lastSuccessAt },
          mainListingCards,
          ticketListingCards,
          apiCards: recentApiCards,
          now,
        });
        this.setRuntimeSnapshot("html", {
          lastStartedAt: now.toISOString(),
          lastCompletedAt: htmlCompletedAt,
          mainLastOffersSeen: mainListingCards.length,
          mainLastSuccessfulOffersSeen: sourceHealth.mainListingHealthy &&
              !sourceHealth.mainSharpDrop
            ? mainListingCards.length
            : Number(
                html.mainLastSuccessfulOffersSeen ?? html.mainLastOffersSeen ??
                  this.metadataValue("main_listing_last_offers_seen") ?? 0,
              ),
          mainLastError: listingResult.status === "rejected"
            ? sanitizeError(listingResult.reason)
            : "",
          mainLastSuccessAt: listingResult.status === "fulfilled"
            ? listingResult.value.completedAt
            : html.mainLastSuccessAt || this.metadataValue("main_listing_last_success_at"),
          mainLastElapsedMs: listingResult.status === "fulfilled"
            ? listingResult.value.elapsedMs
            : Number(html.mainLastElapsedMs ?? this.metadataValue("main_listing_last_elapsed_ms") ?? 0),
          ticketLastOffersSeen: ticketListingCards.length,
          ticketLastSuccessfulOffersSeen: sourceHealth.ticketListingHealthy &&
              !sourceHealth.ticketSharpDrop && ticketListingCards.length > 0
            ? ticketListingCards.length
            : Number(
                html.ticketLastSuccessfulOffersSeen ?? html.ticketLastOffersSeen ??
                  this.metadataValue("ticket_listing_last_offers_seen") ?? 0,
              ),
          ticketLastError: ticketListingResult.status === "rejected"
            ? sanitizeError(ticketListingResult.reason)
            : "",
          ticketLastSuccessAt: ticketListingResult.status === "fulfilled"
            ? ticketListingResult.value.completedAt
            : html.ticketLastSuccessAt || this.metadataValue("ticket_listing_last_success_at"),
          ticketLastElapsedMs: ticketListingResult.status === "fulfilled"
            ? ticketListingResult.value.elapsedMs
            : Number(
              html.ticketLastElapsedMs ?? this.metadataValue("ticket_listing_last_elapsed_ms") ?? 0,
            ),
        });

        const listingSnapshotComplete = listingSnapshotFetched && listingCards.length > 0 &&
          sourceHealth.mainListingHealthy && sourceHealth.ticketListingHealthy &&
          !sourceHealth.mainSharpDrop && !sourceHealth.ticketSharpDrop;
        const htmlSnapshotFingerprint = listingSnapshotComplete
          ? await buildApiSnapshotFingerprint(listingCards)
          : "";
        const htmlSnapshotDecision = shouldReconcileHtmlSnapshot({
          fingerprint: htmlSnapshotFingerprint,
          previousFingerprint: identityPolicyPending
            ? ""
            : this.metadataValue("runtime:html_snapshot_fingerprint"),
          lastReconciledAt: this.metadataValue("runtime:html_snapshot_reconciled_at"),
          now,
          refreshIntervalSeconds: envNumber(
            this.env,
            "HTML_SNAPSHOT_REFRESH_INTERVAL_SECONDS",
            900,
            300,
            3_600,
          ),
          complete: listingSnapshotComplete,
          initialized: Boolean(initializedAt),
        });
        result.htmlLedgerReason = htmlSnapshotDecision.reason;

        if (listingCards.length && htmlSnapshotDecision.reconcile) {
          result.htmlLedgerReconciled = true;
          if (listingResult.status === "fulfilled") {
            this.recordSourceCards("listing", mainListingCards, listingResult.value.completedAt);
          }
          if (ticketListingResult.status === "fulfilled") {
            this.recordSourceCards(
              "listing",
              ticketListingCards,
              ticketListingResult.value.completedAt,
            );
          }
          if (!initializedAt) {
            const listingIdentityKeys = new Set(
              [
                ...mainListingCards.filter((card) => !isTicketCampaign(card)),
                ...ticketListingCards,
              ].flatMap((card) => offerIdentityKeys(card.link)),
            );
            this.resolveListingCards(listingCards, now.toISOString(), "baseline", {
              availabilityIdentityKeys: listingIdentityKeys,
            });
            this.setMetadata("initialized_at", now.toISOString());
          } else {
            const listingIdentityKeys = new Set(
              [
                ...mainListingCards.filter((card) => !isTicketCampaign(card)),
                ...ticketListingCards,
              ].flatMap((card) => offerIdentityKeys(card.link)),
            );
            const resolution = this.resolveListingCards(
              listingCards,
              now.toISOString(),
              "pending_enrichment",
              {
                availabilityIdentityKeys: listingIdentityKeys,
                restockIdentityKeys: listingIdentityKeys,
              },
            );
            result.newOffers = resolution.inserted;
            const cardsById = new Map(resolution.cards.map((card) => [card.id, card]));
            for (let offset = 0; offset < resolution.insertedIds.length; offset += SQLITE_BOUND_PARAMETER_CHUNK) {
              await this.processPending(cardsById, now, {
                priorityIds: resolution.insertedIds.slice(offset, offset + SQLITE_BOUND_PARAMETER_CHUNK),
              });
            }
            await this.processPending(cardsById, now);
            if (sourceHealth.mainListingHealthy && !sourceHealth.mainSharpDrop) {
              const mainIdentityKeys = new Set(
                mainListingCards.flatMap((card) => offerIdentityKeys(card.link)),
              );
              const mainResolvedIds = new Set(
                resolution.cards
                  .filter((card) => !isTicketCampaign(card))
                  .filter((card) => offerIdentityKeys(card.link).some(
                    (key) => mainIdentityKeys.has(key),
                  ))
                  .map((card) => card.id),
              );
              result.soldOutDetected += this.evaluateSoldOut(mainResolvedIds, now, "main");
            }
            if (sourceHealth.ticketListingHealthy && !sourceHealth.ticketSharpDrop) {
              const ticketIdentityKeys = new Set(
                ticketListingCards.flatMap((card) => offerIdentityKeys(card.link)),
              );
              const ticketResolvedIds = new Set(
                resolution.cards
                  .filter(isTicketCampaign)
                  .filter((card) => offerIdentityKeys(card.link).some(
                    (key) => ticketIdentityKeys.has(key),
                  ))
                  .map((card) => card.id),
              );
              for (const id of protectedTicketCodeIds(this.runtimeSnapshot("ticket_code_discovery"), now.getTime())) {
                ticketResolvedIds.add(id);
              }
              result.soldOutDetected += this.evaluateSoldOut(ticketResolvedIds, now, "ticket");
            }
          }
          if (listingSnapshotComplete) {
            this.setMetadataIfChanged(
              "runtime:html_snapshot_fingerprint",
              htmlSnapshotFingerprint,
            );
            this.setMetadataIfChanged(
              "runtime:html_snapshot_reconciled_at",
              now.toISOString(),
            );
            this.setMetadataIfChanged(
              IDENTITY_POLICY_METADATA_KEY,
              IDENTITY_POLICY_VERSION,
            );
            completeListingSnapshot = true;
          }
        }
      }

      const discordDelivery = await this.withStorageStage(
        "delivery",
        () => this.processDeliveryQueue(new Date(), {
          targetNames: ["discord"],
        }),
      );
      result.discordSent = discordDelivery.discordSent;
      result.deliveryFailed += discordDelivery.failed;

      const imageCaches = await this.withStorageStage(
        "images",
        () => this.primePendingDiscordImageCache(new Date()),
      );
      result.imageCachesPrimed = imageCaches.primed;
      result.deliveryFailed += imageCaches.failed;

      const imageUpgrades = await this.withStorageStage(
        "images",
        () => this.upgradeTimedOutMainImages(new Date()),
      );
      result.mainImagesUpgraded = imageUpgrades.upgraded;
      result.deliveryFailed += imageUpgrades.failed;

      const canal2Delivery = await this.withStorageStage(
        "delivery",
        () => this.processDeliveryQueue(new Date(), {
          targetNames: ["canal2"],
        }),
      );
      result.canal2Sent = canal2Delivery.canal2Sent;
      result.deliveryFailed += canal2Delivery.failed;

      this.reconcileDiscussionForwards();
      const comments = await this.withStorageStage(
        "comments",
        () => this.processDiscussionComments(2),
      );
      result.commentsSent = comments.sent;
      result.deliveryFailed += comments.failed;
      const restock = await this.withStorageStage(
        "maintenanceLedger",
        () => this.processRestockSync(new Date()),
      );
      result.restockMainEdited = restock.mainEdited;
      result.restockCanal2Edited = restock.canal2Edited;
      result.restockMainReposted = restock.mainReposted;
      result.restockCanal2Reposted = restock.canal2Reposted;
      result.deliveryFailed += restock.failed;
      if (operationalHealthDue) {
        const maintenanceRepairs = this.repairKnownMaintenanceDeadLetters(
          new Date(),
          envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50),
        );
        result.maintenanceRepairs = maintenanceRepairs.mainMarkedSynced +
          maintenanceRepairs.canal2Requeued;
      }
      const soldOut = await this.withStorageStage(
        "maintenanceLedger",
        () => this.processSoldOutSync(new Date()),
      );
      result.soldOutMainEdited = soldOut.mainEdited;
      result.soldOutCanal2Edited = soldOut.canal2Edited;
      result.soldOutMessageMissing = soldOut.messageMissing;
      result.deliveryFailed += soldOut.failed;
      const discordAvailability = await this.withStorageStage(
        "maintenanceLedger",
        () => this.processDiscordAvailabilitySync(new Date()),
      );
      result.soldOutDiscordEdited = discordAvailability.soldOutEdited;
      result.restockDiscordEdited = discordAvailability.restockEdited;
      result.soldOutMessageMissing += discordAvailability.messageMissing;
      result.deliveryFailed += discordAvailability.failed;
      if (completeListingSnapshot) this.pruneOffers(new Date(), activeOfferIds);

      try {
        await this.ensureTelegramWebhook();
        this.setMetadataIfChanged("telegram_webhook_check_error", "");
      } catch (error) {
        this.setMetadataIfChanged("telegram_webhook_check_error", sanitizeError(error));
      }
      if (operationalHealthDue) {
        try {
          await this.processOperationalHealth(new Date());
          this.setMetadataIfChanged("ops_health_error", "");
        } catch (error) {
          this.setMetadataIfChanged("ops_health_error", sanitizeError(error));
        }
      }
      if (
        result.newOffers || result.canal2Sent || result.imageCachesPrimed ||
        result.discordSent || result.beeperSent || result.beeperQueued ||
        result.commentsSent || result.soldOutDetected ||
        result.soldOutMainEdited || result.soldOutCanal2Edited ||
        result.soldOutDiscordEdited || result.restockDiscordEdited ||
        result.restockMainEdited || result.restockCanal2Edited ||
        result.restockMainReposted || result.restockCanal2Reposted ||
        result.soldOutMessageMissing || result.maintenanceRepairs
      ) {
        result.outcome = "maintenance_applied";
      }
    } catch (error) {
      result.ok = false;
      result.outcome = "failed";
      result.error = sanitizeError(error);
    } finally {
      const completedAt = new Date();
      this.maintenanceInFlight = false;
      try {
        this.setRuntimeSnapshot("maintenance", {
          lastStartedAt: startedAt.toISOString(),
          lastCompletedAt: completedAt.toISOString(),
          lastElapsedMs: completedAt.getTime() - startedAt.getTime(),
          lastError: result.error,
          lastOutcome: result.outcome,
          retryAt: "",
          deferred: false,
          deferredReason: "",
        });
      } catch (error) {
        logEvent("warn", "uol_maintenance_telemetry_failed", {
          error: sanitizeError(error),
        });
      }
      try {
        result.storageRowsRead = this.completeStorageUsageCycle(
          "maintenance",
          storageReadStartedAt,
        );
      } catch (error) {
        logEvent("error", "uol_storage_usage_persist_failed", {
          cycle: "maintenance",
          error: sanitizeError(error),
        });
      }
    }
    logEvent(result.error ? "error" : "info", "uol_telegram_maintenance", result);
    return result;
    } finally {
      this.maintenanceInFlight = false;
    }
  }

  // A descoberta falhou; o que já estava pronto sai mesmo assim. As reservas atômicas impedem repetir envio.
  async deliverPendingAfterFailure(run, source) {
    try {
      const delivered = await this.withStorageStage("delivery", () => this.processDeliveryQueue(new Date(), {
        waitForMainImage: true, targetNames: ["main", "canal2"],
      }));
      run.mainSent += delivered.mainSent;
      run.canal2Sent += delivered.canal2Sent;
      run.deliveryFailed += delivered.failed;
      this.scheduleDiscordDelivery({ rows: delivered.selectedRows, recoveryRows: delivered.recentSecondaryRows, source });
    } catch (error) {
      logEvent("error", "uol_delivery_after_failed_scan", { error: sanitizeError(error) });
    }
  }

  async alarm() {
    const budget = this.storageUsageSnapshot();
    const configuredIntervalSeconds = envNumber(
      this.env,
      "ALARM_INTERVAL_SECONDS",
      30,
      10,
      3_600,
    );
    const recommendedIntervalSeconds = Number(budget.recommendedPollIntervalSeconds);
    const pollIntervalSeconds = Number.isFinite(recommendedIntervalSeconds) &&
      recommendedIntervalSeconds > 0
      ? recommendedIntervalSeconds
      : configuredIntervalSeconds;
    const resetAt = Date.parse(String(budget.resetAt || ""));
    const cadenceTarget = budget.primaryAllowed
      ? Date.now() + pollIntervalSeconds * 1_000
      : (Number.isFinite(resetAt) ? resetAt + 1_000 : Date.now() + configuredIntervalSeconds * 1_000);
    let result = null;

    // Rearmar antes de qualquer leitura SQL. Mesmo se a leitura seguinte
    // falhar por cota, o próximo disparo já existe e pode retomar após reset.
    await this.ctx.storage.setAlarm(Math.max(Date.now() + 1_000, cadenceTarget));
    if (!budget.primaryAllowed) {
      logEvent("error", "uol_primary_storage_read_budget_guard", {
        rowsRead: budget.rowsRead,
        limit: budget.limit,
        resetAt: budget.resetAt,
      });
      return;
    }
    try {
      // Este alarme possui uma única responsabilidade: descobrir na API,
      // persistir a decisão e enviar o destino principal imediatamente.
      result = await this.scan("alarm");
    } catch (error) {
      logEvent("error", "uol_telegram_shadow_alarm_unhandled", {
        error: sanitizeError(error),
      });
    }
    // WhatsApp é uma entrega crítica, mas permanece fora do tempo de resposta
    // do polling. O waitUntil mantém a tentativa viva sem atrasar a coleta.
    this.scheduleCriticalBeeperDelivery("alarm");
    this.scheduleTicketCodeDiscovery();
    try {
      // The former coordinator waited for this RPC and doubled billed DO wall time.
      // The method coalesces these checks to the configured 60-second cadence.
      await this.runMaintenanceTick("alarm");
    } catch (error) {
      logEvent("error", "uol_telegram_maintenance_failed", {
        error: sanitizeError(error),
      });
    }
    try {
      await this.applyQuietCadence(result);
    } catch (error) {
      logEvent("warn", "uol_quiet_cadence_failed", { error: sanitizeError(error) });
    }
  }

  reconcileUnknownMainFromForward(message, origin) {
    const forwardedUrls = telegramOfferUrls(message).slice(0, 16);
    const originSeconds = Number(origin?.date);
    const messageId = Number(origin?.message_id);
    if (!forwardedUrls.length || !Number.isSafeInteger(originSeconds) || originSeconds <= 0 ||
        !Number.isSafeInteger(messageId) || messageId <= 0) return "";
    const originTimestamp = originSeconds * 1_000;
    if (!Number.isFinite(new Date(originTimestamp).getTime())) return "";
    const generation = this.currentDeliveryGeneration();
    const aliases = [...new Set(forwardedUrls.flatMap(url => this.identityAliases("", url)))];
    const ids = [...new Set(forwardedUrls.flatMap(url =>
      offerIdentityKeys(url).filter(key => key.startsWith("slug:"))
        .map(key => key.slice("slug:".length))))];
    if (!ids.length || !aliases.length) return "";
    const rows = this.sqlExec(
      `SELECT * FROM offers
       WHERE main_sent_at = ''
         AND delivery_generation = ? AND delivery_mode = 'live'
         AND would_send_main = 1 AND main_delivery_attempts > 0
         AND status IN ('delivery_pending', 'partial_delivery', 'delivery_unknown',
           'delivery_dead_letter', 'delivery_blocked_configuration')
         AND (id IN (${ids.map(() => "?").join(",")}) OR id IN (
           SELECT offer_id FROM offer_identity_aliases
           WHERE alias IN (${aliases.map(() => "?").join(",")})
         ))
         AND (
           main_delivery_in_flight_at <> '' OR
           main_delivery_unknown_at <> '' OR
           (delivery_unknown_at <> '' AND
             instr(',' || delivery_unknown_target || ',', ',main,') > 0)
         )`,
      generation, ...ids, ...aliases,
    ).toArray();
    const matches = rows.flatMap(row => {
      if (!forwardedUrls.some(url => offerIdentityCompatible(row.link, url))) return [];
      const attemptedAt = row.main_delivery_in_flight_at || this.sqlExec(
        `SELECT occurred_at FROM delivery_events
         WHERE offer_id = ? AND target = 'main' AND operation = 'delivery'
           AND state = 'attempt_started' AND generation = ? AND attempt = ?
         ORDER BY occurred_at DESC, id DESC LIMIT 1`,
        row.id, generation, row.main_delivery_attempts,
      ).toArray()[0]?.occurred_at;
      const attemptTimestamp = Date.parse(attemptedAt || "");
      // Telegram dates have second precision. Accept the start second, but
      // never use receipt arrival time to associate an old channel post.
      if (!Number.isFinite(attemptTimestamp) || attemptTimestamp <= 0 ||
          originSeconds < Math.floor(attemptTimestamp / 1_000) ||
          originSeconds > Math.floor(attemptTimestamp / 1_000) +
            TELEGRAM_MUTATION_TIMEOUT_SECONDS + 30) return [];
      return [{ row, attemptedAt }];
    });
    if (matches.length !== 1) return "";
    const { row, attemptedAt } = matches[0];
    const remainingUnknownTargets = String(row.delivery_unknown_target || "")
      .split(",").map(value => value.trim()).filter(value => value && value !== "main");
    const sentAt = new Date(originTimestamp).toISOString();
    const updated = this.sqlExec(
      `UPDATE offers SET main_message_id = ?, main_message_kind = ?, main_sent_at = ?,
         main_delivery_error = '', main_delivery_in_flight_at = '',
         main_delivery_next_attempt_at = '', main_delivery_unknown_at = '',
         delivery_unknown_target = ?, delivery_unknown_at = ?
       WHERE id = ? AND delivery_generation = ? AND delivery_mode = 'live'
         AND status = ? AND main_sent_at = '' AND main_message_id = ?
         AND main_delivery_attempts = ? AND main_delivery_in_flight_at = ?
         AND main_delivery_unknown_at = ? AND delivery_unknown_target = ?
         AND delivery_unknown_at = ? RETURNING id`,
      messageId,
      Array.isArray(message?.photo) && message.photo.length ? "photo" : "text",
      sentAt,
      remainingUnknownTargets.join(","),
      remainingUnknownTargets.length ? row.delivery_unknown_at : "",
      row.id, generation, row.status, row.main_message_id,
      row.main_delivery_attempts, row.main_delivery_in_flight_at,
      row.main_delivery_unknown_at, row.delivery_unknown_target, row.delivery_unknown_at,
    ).toArray()[0];
    if (!updated) return "";
    this.recordDeliveryLedgerEvent({
      offerId: row.id, target: "main", operation: "delivery", state: "resolved_sent",
      attempt: row.main_delivery_attempts, generation, occurredAt: sentAt,
      externalId: String(messageId),
      dedupeKey: `${row.id}|main|delivery|${generation}|${row.main_delivery_attempts}|${attemptedAt}|resolved_sent`,
    });
    this.refreshDeliveryStatus(row.id, new Date());
    logEvent("info", "uol_telegram_unknown_main_reconciled", {
      offerId: row.id,
      messageId: Number(origin.message_id),
    });
    return row.id;
  }

  async handleTelegramUpdate(update) {
    const message = update?.message;
    const origin = message?.forward_origin;
    const expectedGroup = String(this.env.GRUPO_COMENTARIO_ID || "").trim();
    const expectedChannel = String(this.env.TELEGRAM_CHAT_ID || "").trim();
    if (
      !message?.is_automatic_forward ||
      String(message?.chat?.id || "") !== expectedGroup ||
      origin?.type !== "channel" ||
      String(origin?.chat?.id || "") !== expectedChannel ||
      !Number(origin?.message_id) ||
      !Number(message?.message_id)
    ) {
      return { ok: true, matched: false };
    }
    if (isInstagramStoryCaption(message?.caption)) {
      return { ok: true, matched: false, outcome: "ignored_story_forward" };
    }
    const reconciledOfferId = this.reconcileUnknownMainFromForward(message, origin);
    this.sqlExec(
      `INSERT INTO pending_discussion_forwards(
         origin_message_id, discussion_message_id, received_at
       ) VALUES (?, ?, ?)
       ON CONFLICT(origin_message_id) DO UPDATE SET
         discussion_message_id = excluded.discussion_message_id,
         received_at = excluded.received_at`,
      Number(origin.message_id),
      Number(message.message_id),
      new Date().toISOString(),
    );
    const matched = this.reconcileDiscussionForwards();
    if (!matched) {
      return { ok: true, matched: false, queued: true, reconciledOfferId };
    }
    return { ok: true, matched: true, queued: true, reconciledOfferId };
  }

  async runNow() {
    const result = await this.scan("manual");
    const imageUpgrades = await this.withDetachedStorageCycle(
      "delivery",
      "images",
      () => this.upgradeTimedOutMainImages(new Date(), 16),
    );
    result.mainImagesUpgraded = Number(imageUpgrades.upgraded || 0);
    result.deliveryFailed += Number(imageUpgrades.failed || 0);
    const alarmScheduledAt = await this.ensureAlarm();
    const maintenanceResult = await this.runMaintenanceTick("manual");
    const maintenanceAlarmScheduledAt = await this.ensureMaintenanceAlarm(false);
    return {
      ...result,
      alarmScheduledAt,
      maintenanceAlarmScheduledAt,
      maintenanceOutcome: maintenanceResult.outcome,
    };
  }

  recordOrphanDiscordReceipt(id, payload, resolvedAt) {
    const evidenceReference = String(payload?.evidenceReference || "").trim();
    if (!/^operator:[a-z0-9][a-z0-9:._-]{0,150}$/u.test(evidenceReference)) {
      throw new Error("delivery_resolution_evidence_required");
    }
    const { expectedGeneration, expectedAttempt, expectedIncidentLastDetectedAt } = payload || {};
    if (!Number.isSafeInteger(expectedGeneration) || expectedGeneration <= 0) {
      throw new Error("delivery_resolution_expected_generation_invalid");
    }
    if (!Number.isSafeInteger(expectedAttempt) || expectedAttempt <= 0) {
      throw new Error("delivery_resolution_expected_attempt_invalid");
    }
    const incidentAt = Date.parse(expectedIncidentLastDetectedAt);
    if (typeof expectedIncidentLastDetectedAt !== "string" ||
        !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/u.test(expectedIncidentLastDetectedAt) ||
        !Number.isFinite(incidentAt) || new Date(incidentAt).toISOString() !== expectedIncidentLastDetectedAt) {
      throw new Error("delivery_resolution_expected_incident_last_detected_at_invalid");
    }
    const messageId = String(payload?.messageId || "").trim();
    if ((typeof payload?.messageId === "number" && !Number.isSafeInteger(payload.messageId)) ||
        !/^[1-9]\d{0,19}$/u.test(messageId)) {
      throw new Error("delivery_resolution_message_id_invalid");
    }
    const dedupeKey = `${id}|discord|orphan_receipt|${expectedIncidentLastDetectedAt}|${messageId}`;
    const result = this.ctx.storage.transactionSync(() => {
      if (this.sqlExec("SELECT id FROM offers WHERE id = ? LIMIT 1", id).toArray()[0]) {
        throw new Error("delivery_resolution_conflict");
      }
      const incident = this.sqlExec(
        "SELECT status, last_detected_at FROM incidents WHERE key = ? LIMIT 1", `delivery-queue:${id}:discord`,
      ).toArray()[0];
      if (!incident || incident.last_detected_at !== expectedIncidentLastDetectedAt) {
        throw new Error("delivery_resolution_conflict");
      }
      const events = () => this.sqlExec(
        `SELECT dedupe_key, target, operation, state, generation, attempt, external_id, occurred_at
         FROM delivery_events WHERE offer_id = ? ORDER BY id DESC LIMIT 3`, id,
      ).toArray();
      const sameProof = rows => rows.length === 2 && [
        { key: `${dedupeKey}|delivery`, operation: "delivery", state: "resolved_sent", externalId: messageId },
        { key: `${dedupeKey}|audit`, operation: "reconciliation", state: "receipt_recorded", externalId: evidenceReference },
      ].every(expected => rows.some(event => event.dedupe_key === expected.key && event.target === "discord" &&
        event.operation === expected.operation && event.state === expected.state &&
        event.generation === expectedGeneration && event.attempt === expectedAttempt &&
        event.external_id === expected.externalId && Date.parse(event.occurred_at) > incidentAt));
      const response = idempotent => ({ ok: true, id, target: "discord", outcome: "sent",
        status: "receipt_recorded", archived: true, generationSource: "operator_evidence",
        retryAllowed: false, idempotent });
      const prior = events();
      if (prior.length) {
        if (!sameProof(prior)) throw new Error("delivery_resolution_conflict");
        return response(true);
      }
      if (incident.status !== "active" || Date.parse(resolvedAt) <= incidentAt) {
        throw new Error("delivery_resolution_conflict");
      }
      // The offer is gone: generation/attempt identify the operator's verified
      // evidence, not a surviving offer CAS. Incident CAS anchors this repair.
      for (const event of [
        { dedupeKey: `${dedupeKey}|delivery`, operation: "delivery", state: "resolved_sent", externalId: messageId },
        { dedupeKey: `${dedupeKey}|audit`, operation: "reconciliation", state: "receipt_recorded", externalId: evidenceReference },
      ]) writeDeliveryEvent(this.sqlExec.bind(this), { ...event, offerId: id, target: "discord",
        generation: expectedGeneration, attempt: expectedAttempt, occurredAt: resolvedAt });
      if (!sameProof(events())) throw new Error("delivery_resolution_ledger_required");
      return response(false);
    });
    this.readinessCache = null;
    return result;
  }

  // Closes an uncertain discussion comment without resending it. Without the
  // acknowledgement the incident stays active forever: recovery waits for a
  // comment receipt that a closed comment never gets (/readyz stayed 503 on 20/11).
  closeUnknownComment(row, resolvedAt) {
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    this.sqlExec(
      `UPDATE offers SET comment_delivery_attempts = ?,
         comment_delivery_error = 'historical_unknown_closed',
         comment_delivery_in_flight_at = '', comment_delivery_next_attempt_at = '',
         comment_delivery_unknown_at = '' WHERE id = ?`,
      maxAttempts,
      row.id,
    );
    this.recordDeliveryLedgerEvent({ dedupeKey: crypto.randomUUID(),
      offerId: row.id,
      target: "comment",
      operation: "comment",
      state: "closed",
      attempt: maxAttempts,
      generation: row.delivery_generation,
      occurredAt: resolvedAt,
      error: "historical_unknown_closed",
    });
    this.sqlExec(
      `UPDATE incidents SET status = 'administratively_acknowledged'
       WHERE key = ? AND status = 'active'`, `delivery-queue:${row.id}:comment`,
    );
    this.readinessCache = null;
  }

  closeUnknownMain(id, payload, resolvedAt) {
    const evidenceReference = String(payload?.evidenceReference || "").trim();
    if (!/^operator:[a-z0-9][a-z0-9:._-]{0,150}$/u.test(evidenceReference)) {
      throw new Error("delivery_resolution_evidence_required");
    }
    const { expectedGeneration, expectedAttempt, expectedUnknownAt } = payload || {};
    if (!Number.isSafeInteger(expectedGeneration) || expectedGeneration <= 0) {
      throw new Error("delivery_resolution_expected_generation_invalid");
    }
    if (!Number.isSafeInteger(expectedAttempt) || expectedAttempt <= 0) {
      throw new Error("delivery_resolution_expected_attempt_invalid");
    }
    const unknownTimestamp = Date.parse(expectedUnknownAt);
    if (typeof expectedUnknownAt !== "string" ||
        !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/u.test(expectedUnknownAt) ||
        !Number.isFinite(unknownTimestamp) || new Date(unknownTimestamp).toISOString() !== expectedUnknownAt) {
      throw new Error("delivery_resolution_expected_unknown_at_invalid");
    }
    const dedupeKey = `${id}|main|delivery|${expectedGeneration}|${expectedAttempt}|${expectedUnknownAt}|closed_unverified`;
    const result = this.ctx.storage.transactionSync(() => {
      const row = this.sqlExec("SELECT * FROM offers WHERE id = ? LIMIT 1", id).toArray()[0];
      if (!row) throw new Error("delivery_offer_not_found");
      const legacyUnknownTargets = String(row.delivery_unknown_target || "")
        .split(",").map(value => value.trim()).filter(Boolean);
      const unknownAt = row.main_delivery_unknown_at ||
        (legacyUnknownTargets.includes("main") ? row.delivery_unknown_at : "");
      if (!unknownAt) throw new Error("delivery_target_not_unknown");
      if (row.delivery_generation !== expectedGeneration ||
          row.main_delivery_attempts !== expectedAttempt || unknownAt !== expectedUnknownAt) {
        throw new Error("delivery_resolution_conflict");
      }
      const closedEvent = () => this.sqlExec(
        `SELECT offer_id, target, operation, state, generation, attempt, external_id
         FROM delivery_events WHERE dedupe_key = ? LIMIT 1`, dedupeKey,
      ).toArray()[0];
      const eventMatches = event => event?.offer_id === id && event.target === "main" &&
        event.operation === "delivery" && event.state === "closed_unverified" &&
        event.generation === expectedGeneration && event.attempt === expectedAttempt &&
        event.external_id === evidenceReference;
      const response = idempotent => ({ ok: true, id, target: "main", outcome: "closed",
        status: "closed_unverified", deliveryConfirmed: false, retryAllowed: false, idempotent });
      if (row.status === "delivery_quarantined" &&
          row.delivery_quarantine_reason === "unknown_closed_unverified:main") {
        if (!eventMatches(closedEvent())) throw new Error("delivery_resolution_conflict");
        return response(true);
      }
      if (row.status !== "delivery_unknown" || row.delivery_quarantine_reason || !row.would_send_main) {
        throw new Error("delivery_target_not_unknown");
      }
      if (["main", "canal2", "discord", "comment"].some(target => row[`${target}_delivery_in_flight_at`])) {
        throw new Error("delivery_in_flight_requires_resolution");
      }
      const receipt = this.sqlExec(
        `SELECT id FROM delivery_events WHERE offer_id = ? AND target = 'main'
         AND operation = 'delivery' AND external_id <> ''
         AND state IN ('sent', 'late_sent', 'resolved_sent') LIMIT 1`, id,
      ).toArray()[0];
      if (row.main_sent_at || row.main_message_id || receipt) {
        throw new Error("delivery_resolution_receipt_exists");
      }
      const configuration = deliveryConfiguration(this.env,
        telegramConfiguration(this.env), discordConfiguration(this.env));
      const ticket = isTicketCampaign(rowToOffer(row));
      const beeperDebt = this.sqlExec(
        `SELECT q.offer_id FROM beeper_delivery_queue q JOIN offers o ON o.id = q.offer_id
         WHERE q.offer_id = ? AND ${beeperPendingDeliverySql("o.link")} LIMIT 1`, id,
      ).toArray()[0];
      if (legacyUnknownTargets.some(target => target !== "main") ||
          ["canal2", "discord", "comment"].some(target => row[`${target}_delivery_unknown_at`]) ||
          (row.would_send_canal2 && !row.canal2_sent_at) ||
          (ticket && configuration.discord.enabled && !row.discord_sent_at) ||
          ["canal2", "discord"].some(target => !row[`${target}_sent_at`] &&
            (row[`${target}_delivery_attempts`] || row[`${target}_delivery_error`])) ||
          (!row.comment_sent_at && (row.discussion_message_id || row.comment_chunks_sent ||
            row.comment_delivery_attempts || row.comment_delivery_error)) || beeperDebt) {
        throw new Error("delivery_resolution_other_debt");
      }
      const existingEvent = closedEvent();
      if (existingEvent) throw new Error("delivery_resolution_conflict");
      const updated = this.sqlExec(
        `UPDATE offers SET status = 'delivery_quarantined',
           delivery_quarantine_reason = 'unknown_closed_unverified:main'
         WHERE id = ? AND status = 'delivery_unknown' AND delivery_generation = ?
           AND main_delivery_attempts = ? AND main_delivery_unknown_at = ?
           AND delivery_unknown_at = ? AND delivery_unknown_target = ?
           AND main_sent_at = '' AND main_message_id = 0
           AND main_delivery_in_flight_at = '' AND canal2_delivery_in_flight_at = ''
           AND discord_delivery_in_flight_at = '' AND comment_delivery_in_flight_at = ''
         RETURNING id`, id, expectedGeneration, expectedAttempt, row.main_delivery_unknown_at,
        row.delivery_unknown_at, row.delivery_unknown_target,
      ).toArray()[0];
      if (!updated) throw new Error("delivery_resolution_conflict");
      // This audit event is mandatory. The normal observability helper deliberately
      // swallows failures; administrative closure must roll back instead.
      writeDeliveryEvent(this.sqlExec.bind(this), { dedupeKey, offerId: id, target: "main",
        operation: "delivery", state: "closed_unverified", generation: expectedGeneration,
        attempt: expectedAttempt, occurredAt: resolvedAt, externalId: evidenceReference });
      if (!eventMatches(closedEvent())) throw new Error("delivery_resolution_ledger_required");
      this.sqlExec(
        `UPDATE incidents SET status = 'administratively_acknowledged'
         WHERE key = ? AND status = 'active'`, `delivery-queue:${id}:main`,
      );
      if (this.deliveryQueueSlo(new Date(resolvedAt)).pending === 0) {
        this.sqlExec(
          `UPDATE incidents SET status = 'administratively_acknowledged'
           WHERE key = 'delivery-slo' AND status = 'active'`,
        );
      }
      return response(false);
    });
    this.readinessCache = null;
    return result;
  }

  resolveDeliveryUnknown(id, target, outcome, payload = {}) {
    const normalizedTarget = String(target || "").trim().toLowerCase();
    const normalizedOutcome = String(outcome || "").trim().toLowerCase();
    if (!["main", "canal2", "discord", "comment", "beeper"].includes(normalizedTarget)) {
      throw new Error("delivery_resolution_target_invalid");
    }
    if (!["sent", "not_sent", "closed"].includes(normalizedOutcome)) {
      throw new Error("delivery_resolution_outcome_invalid");
    }
    if (normalizedOutcome === "closed" && !["main", "comment"].includes(normalizedTarget)) {
      throw new Error("delivery_resolution_closed_comment_only");
    }
    const row = this.sqlExec(
      "SELECT * FROM offers WHERE id = ? LIMIT 1",
      String(id || "").trim(),
    ).toArray()[0];
    const resolvedAt = new Date().toISOString();
    if (!row) {
      if (normalizedTarget === "discord" && normalizedOutcome === "sent") {
        return this.recordOrphanDiscordReceipt(String(id || "").trim(), payload, resolvedAt);
      }
      throw new Error("delivery_offer_not_found");
    }
    if (normalizedTarget === "main" && normalizedOutcome === "closed") {
      return this.closeUnknownMain(row.id, payload, resolvedAt);
    }
    if (row.delivery_quarantine_reason === "unknown_closed_unverified:main") {
      throw new Error("delivery_closed_unverified");
    }

    if (normalizedTarget === "beeper") {
      const queue = this.sqlExec(
        `SELECT attempts, sent_at, last_error
           FROM beeper_delivery_queue WHERE offer_id = ? LIMIT 1`,
        row.id,
      ).toArray()[0];
      const lastError = String(queue?.last_error || "");
      const evidenceResolvable = lastError.startsWith("ambiguous:") ||
        lastError === "terminal:idempotency_conflict";
      if (
        !queue || queue.sent_at || !evidenceResolvable ||
        (normalizedOutcome === "not_sent" && !lastError.startsWith("ambiguous:"))
      ) {
        throw new Error("delivery_target_not_unknown");
      }
      const evidenceReference = String(payload?.evidenceReference || "").trim();
      if (
        normalizedOutcome === "sent" &&
        !/^[a-z0-9][a-z0-9:._-]{7,159}$/iu.test(evidenceReference)
      ) {
        throw new Error("delivery_resolution_evidence_required");
      }
      if (normalizedOutcome === "sent") {
        this.sqlExec(
          `UPDATE beeper_delivery_queue SET sent_at = ?, in_flight_at = '',
             next_attempt_at = '', last_error = ''
           WHERE offer_id = ? AND sent_at = '' AND (
             last_error LIKE 'ambiguous:%' OR
             last_error = 'terminal:idempotency_conflict'
           )`,
          resolvedAt,
          row.id,
        );
        this.recordDeliveryLedgerEvent({ dedupeKey: crypto.randomUUID(),
          offerId: row.id,
          target: "beeper",
          operation: "delivery",
          state: "resolved_sent",
          attempt: Number(queue.attempts || 0),
          generation: Number(row.delivery_generation || 0),
          occurredAt: resolvedAt,
          externalId: evidenceReference,
        });
      } else {
        this.sqlExec(
          `UPDATE beeper_delivery_queue SET attempts = 0, in_flight_at = '',
             next_attempt_at = '', last_error = ''
           WHERE offer_id = ? AND sent_at = '' AND last_error LIKE 'ambiguous:%'`,
          row.id,
        );
        this.recordDeliveryLedgerEvent({ dedupeKey: crypto.randomUUID(),
          offerId: row.id,
          target: "beeper",
          operation: "delivery",
          state: "resolved_not_sent",
          attempt: Number(queue.attempts || 0),
          generation: Number(row.delivery_generation || 0),
          occurredAt: resolvedAt,
        });
      }
      const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
      const diagnostics = this.beeperQueueDiagnostics(maxAttempts);
      this.updateBeeperRuntimeSnapshot({
        pending: diagnostics.pending,
        exhausted: diagnostics.exhausted,
        unknown: diagnostics.unknown,
        lastErrorCode: "",
      });
      return {
        ok: true,
        id: row.id,
        target: normalizedTarget,
        outcome: normalizedOutcome,
      };
    }
    const legacyUnknownTargets = String(row.delivery_unknown_target || "")
      .split(",").map((value) => value.trim()).filter(Boolean);
    const unknownAt = normalizedTarget === "comment"
      ? row.comment_delivery_unknown_at
      : row[`${normalizedTarget}_delivery_unknown_at`] ||
        (legacyUnknownTargets.includes(normalizedTarget) ? row.delivery_unknown_at : "");
    if (!unknownAt) throw new Error("delivery_target_not_unknown");
    if (normalizedTarget === "comment") {
      if (normalizedOutcome === "closed") {
        this.closeUnknownComment(row, resolvedAt);
      } else if (normalizedOutcome === "sent") {
        const suppliedIds = (Array.isArray(payload?.messageIds) ? payload.messageIds : [])
          .map(Number).filter((value) => Number.isInteger(value) && value > 0);
        if (!suppliedIds.length) throw new Error("delivery_resolution_message_ids_required");
        let existingIds = [];
        try {
          existingIds = JSON.parse(row.comment_message_ids || "[]")
            .map(Number).filter((value) => Number.isInteger(value) && value > 0);
        } catch {
          existingIds = [];
        }
        const suppliedIncludesPrefix = existingIds.every(
          (messageId, index) => suppliedIds[index] === messageId,
        );
        const messageIds = suppliedIncludesPrefix
          ? suppliedIds
          : [...existingIds, ...suppliedIds];
        const expectedChunks = buildDiscussionCommentChunks(rowToOffer(row)).length;
        if (
          messageIds.length > expectedChunks ||
          new Set(messageIds).size !== messageIds.length
        ) {
          throw new Error("delivery_resolution_message_ids_invalid");
        }
        const completed = messageIds.length === expectedChunks;
        this.sqlExec(
          `UPDATE offers SET comment_message_ids = ?, comment_chunks_sent = ?,
             comment_sent_at = ?, comment_delivery_error = ?,
             comment_delivery_in_flight_at = '', comment_delivery_next_attempt_at = '',
             comment_delivery_unknown_at = ? WHERE id = ?`,
          JSON.stringify(messageIds),
          messageIds.length,
          completed ? resolvedAt : "",
          completed ? "" : "ambiguous:partial_receipt",
          completed ? "" : unknownAt,
          row.id,
        );
        this.recordDeliveryLedgerEvent({ dedupeKey: crypto.randomUUID(), offerId: row.id, target: "comment", operation: "comment",
          state: completed ? "resolved_sent" : "resolved_partial", attempt: row.comment_delivery_attempts,
          generation: row.delivery_generation, occurredAt: resolvedAt, externalId: messageIds.join(",") });
      } else {
        this.sqlExec(
          `UPDATE offers SET comment_delivery_attempts = 0, comment_delivery_error = '',
             comment_delivery_in_flight_at = '', comment_delivery_next_attempt_at = '',
             comment_delivery_unknown_at = '' WHERE id = ?`,
          row.id,
        );
        this.recordDeliveryLedgerEvent({ dedupeKey: crypto.randomUUID(), offerId: row.id, target: "comment", operation: "comment",
          state: "resolved_not_sent", attempt: row.comment_delivery_attempts,
          generation: row.delivery_generation, occurredAt: resolvedAt });
      }
      this.readinessCache = null;
      return { ok: true, id: row.id, target: normalizedTarget, outcome: normalizedOutcome };
    }

    const messageId = String(payload?.messageId || "").trim();
    if (normalizedOutcome === "sent" && !messageId) {
      throw new Error("delivery_resolution_message_id_required");
    }
    if (normalizedOutcome === "sent" && normalizedTarget === "main") {
      const numericId = Number(messageId);
      if (!Number.isInteger(numericId) || numericId <= 0) {
        throw new Error("delivery_resolution_message_id_invalid");
      }
      const messageKind = ["photo", "text"].includes(payload?.messageKind)
        ? payload.messageKind
        : "text";
      this.sqlExec(
        `UPDATE offers SET main_message_id = ?, main_message_kind = ?, main_sent_at = ?,
           main_delivery_error = '', main_delivery_in_flight_at = '',
           main_delivery_next_attempt_at = '', main_delivery_unknown_at = '' WHERE id = ?`,
        numericId,
        messageKind,
        resolvedAt,
        row.id,
      );
    } else if (normalizedOutcome === "sent" && normalizedTarget === "canal2") {
      const numericId = Number(messageId);
      if (!Number.isInteger(numericId) || numericId <= 0) {
        throw new Error("delivery_resolution_message_id_invalid");
      }
      this.sqlExec(
        `UPDATE offers SET canal2_message_id = ?, canal2_sent_at = ?,
           canal2_delivery_error = '', canal2_delivery_in_flight_at = '',
           canal2_delivery_next_attempt_at = '', canal2_delivery_unknown_at = '' WHERE id = ?`,
        numericId,
        resolvedAt,
        row.id,
      );
    } else if (normalizedOutcome === "sent") {
      this.sqlExec(
        `UPDATE offers SET discord_message_id = ?, discord_sent_at = ?,
           discord_delivery_error = '', discord_delivery_in_flight_at = '',
           discord_delivery_next_attempt_at = '', discord_delivery_unknown_at = '' WHERE id = ?`,
        messageId,
        resolvedAt,
        row.id,
      );
    } else {
      const columns = {
        main: ["main_delivery_attempts", "main_delivery_error", "main_delivery_in_flight_at",
          "main_delivery_next_attempt_at", "main_delivery_unknown_at"],
        canal2: ["canal2_delivery_attempts", "canal2_delivery_error",
          "canal2_delivery_in_flight_at", "canal2_delivery_next_attempt_at",
          "canal2_delivery_unknown_at"],
        discord: ["discord_delivery_attempts", "discord_delivery_error",
          "discord_delivery_in_flight_at", "discord_delivery_next_attempt_at",
          "discord_delivery_unknown_at"],
      }[normalizedTarget];
      this.sqlExec(
        `UPDATE offers SET ${columns[0]} = 0, ${columns[1]} = '', ${columns[2]} = '',
           ${columns[3]} = '', ${columns[4]} = '' WHERE id = ?`,
        row.id,
      );
    }
    const remainingUnknownTargets = legacyUnknownTargets.filter(value => value !== normalizedTarget);
    this.sqlExec("UPDATE offers SET delivery_unknown_target = ?, delivery_unknown_at = ? WHERE id = ?",
      remainingUnknownTargets.join(","), remainingUnknownTargets.length ? row.delivery_unknown_at : "", row.id);
    this.recordDeliveryLedgerEvent({ dedupeKey: crypto.randomUUID(), offerId: row.id, target: normalizedTarget, operation: "delivery",
      state: normalizedOutcome === "sent" ? "resolved_sent" : "resolved_not_sent",
      attempt: row[`${normalizedTarget}_delivery_attempts`], generation: row.delivery_generation,
      occurredAt: resolvedAt, externalId: normalizedOutcome === "sent" ? messageId : "" });
    const refreshed = this.refreshDeliveryStatus(row.id, new Date());
    this.readinessCache = null;
    return {
      ok: true,
      id: row.id,
      target: normalizedTarget,
      outcome: normalizedOutcome,
      status: refreshed?.classification?.state || "",
    };
  }

  requeueDelivery(id, target = "offer") {
    if (this.currentDeliveryMode() !== "live") {
      throw new Error("delivery_requeue_requires_live_mode");
    }
    const row = this.sqlExec(
      "SELECT * FROM offers WHERE id = ? LIMIT 1",
      String(id || "").trim(),
    ).toArray()[0];
    if (!row) throw new Error("delivery_offer_not_found");
    if (row.delivery_quarantine_reason === "unknown_closed_unverified:main") {
      throw new Error("delivery_closed_unverified");
    }
    const normalizedTarget = String(target || "offer").trim().toLowerCase();
    if (["main", "canal2", "discord", "comment"].some(
      name => Boolean(row[`${name}_delivery_in_flight_at`]),
    )) throw new Error("delivery_in_flight_requires_resolution");

    if (["main_sold_out", "canal2_sold_out"].includes(normalizedTarget)) {
      const targetName = normalizedTarget === "main_sold_out" ? "main" : "canal2";
      const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
      if (this.maintenanceInFlight) throw new Error("delivery_in_flight_requires_resolution");
      if (row.status !== "sold_out" || !row.sold_out_at || !row[`${targetName}_message_id`] ||
          row[`${targetName}_sold_out_synced_at`] || row[`${targetName}_sold_out_attempts`] < maxAttempts) {
        throw new Error("delivery_maintenance_not_requeueable");
      }
      this.sqlExec(`UPDATE offers SET ${targetName}_sold_out_attempts = ?,
        ${targetName}_sold_out_error = '', ${targetName}_sold_out_next_attempt_at = '' WHERE id = ?`,
        maxAttempts - 1, row.id);
      this.recordDeliveryLedgerEvent({ dedupeKey: crypto.randomUUID(), offerId: row.id, target: targetName, operation: "sold_out",
        state: "requeued", attempt: row[`${targetName}_sold_out_attempts`], generation: row.delivery_generation,
        externalId: String(row[`${targetName}_message_id`]) });
      this.readinessCache = null;
      return { ok: true, id: row.id, target: normalizedTarget, status: row.status };
    }

    // Reabre só a troca tardia de texto por foto (editMessageMedia na mesma mensagem):
    // nunca reenvia a oferta. Dá uma única tentativa nova, como o requeue de esgotado.
    if (normalizedTarget === "main_image") {
      const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
      if (this.mainImageUpgradeInFlight) throw new Error("delivery_in_flight_requires_resolution");
      const hasImage = Boolean(String(
        row.telegram_photo_file_id || row.image_url || row.card_image_url || row.partner_image_url || "",
      ).trim());
      if (row.telegram_image_strategy !== "text_timeout" || row.main_message_kind !== "text" ||
          !(Number(row.main_message_id) > 0) || !hasImage ||
          Number(row.main_image_upgrade_attempts || 0) < maxAttempts) {
        throw new Error("delivery_main_image_not_requeueable");
      }
      this.sqlExec(`UPDATE offers SET main_image_upgrade_attempts = ?,
        main_image_upgrade_error = '', main_image_upgrade_next_attempt_at = '' WHERE id = ?`,
        maxAttempts - 1, row.id);
      this.recordDeliveryLedgerEvent({ dedupeKey: crypto.randomUUID(), offerId: row.id, target: "main", operation: "image_upgrade",
        state: "requeued", attempt: Number(row.main_image_upgrade_attempts || 0), generation: row.delivery_generation,
        externalId: String(row.main_message_id) });
      return { ok: true, id: row.id, target: normalizedTarget, status: row.status };
    }

    if (normalizedTarget === "comment") {
      if (!row.discussion_message_id || row.comment_sent_at) {
        throw new Error("delivery_comment_not_requeueable");
      }
      if (row.comment_delivery_unknown_at) {
        throw new Error("delivery_unknown_requires_resolution");
      }
      this.sqlExec(
        `UPDATE offers SET comment_delivery_attempts = 0, comment_delivery_error = '',
           comment_delivery_next_attempt_at = '', comment_delivery_in_flight_at = '',
           delivery_generation = ? WHERE id = ?`,
        this.currentDeliveryGeneration(),
        row.id,
      );
      this.recordDeliveryLedgerEvent({ dedupeKey: crypto.randomUUID(), offerId: row.id, target: "comment", operation: "comment",
        state: "requeued", attempt: row.comment_delivery_attempts, generation: this.currentDeliveryGeneration() });
      return { ok: true, id: row.id, target: "comment", status: row.status };
    }
    if (!["offer", "main", "canal2", "discord"].includes(normalizedTarget)) {
      throw new Error("delivery_requeue_target_invalid");
    }
    if (![
      "delivery_dead_letter",
      "delivery_unknown",
      "delivery_quarantined",
      "delivery_blocked_configuration",
      "partial_delivery",
    ].includes(row.status)) {
      throw new Error("delivery_offer_not_requeueable");
    }
    const legacyUnknownTargets = String(row.delivery_unknown_target || "")
      .split(",").map((value) => value.trim()).filter(Boolean);
    const unknownTargets = ["main", "canal2", "discord"].filter(
      (name) => Boolean(row[`${name}_delivery_unknown_at`]) ||
        legacyUnknownTargets.includes(name),
    );
    if (
      (normalizedTarget === "offer" && unknownTargets.length) ||
      unknownTargets.includes(normalizedTarget)
    ) {
      throw new Error("delivery_unknown_requires_resolution");
    }
    const targetColumns = {
      main: ["main_delivery_attempts", "main_delivery_error",
        "main_delivery_in_flight_at", "main_delivery_next_attempt_at"],
      canal2: ["canal2_delivery_attempts", "canal2_delivery_error",
        "canal2_delivery_in_flight_at", "canal2_delivery_next_attempt_at"],
      discord: ["discord_delivery_attempts", "discord_delivery_error",
        "discord_delivery_in_flight_at", "discord_delivery_next_attempt_at"],
    };
    const targets = normalizedTarget === "offer"
      ? ["main", "canal2", "discord"]
      : [normalizedTarget];
    const resets = targets.flatMap((name) => {
      const [attempts, error, inFlight, nextAttempt] = targetColumns[name];
      return [`${attempts} = 0`, `${error} = ''`, `${inFlight} = ''`, `${nextAttempt} = ''`];
    });
    this.sqlExec(
      `UPDATE offers SET ${resets.join(", ")}, delivery_generation = ?,
         delivery_dead_letter_at = '', delivery_dead_letter_reason = '',
         delivery_quarantine_reason = '' WHERE id = ?`,
      this.currentDeliveryGeneration(),
      row.id,
    );
    const refreshed = this.refreshDeliveryStatus(row.id, new Date());
    for (const name of targets) this.recordDeliveryLedgerEvent({ dedupeKey: crypto.randomUUID(), offerId: row.id, target: name,
      operation: "delivery", state: "requeued", attempt: row[`${name}_delivery_attempts`],
      generation: this.currentDeliveryGeneration() });
    this.readinessCache = null;
    return {
      ok: true,
      id: row.id,
      target: normalizedTarget,
      status: refreshed?.classification?.state || "",
    };
  }

  async getHealth() {
    const alarm = await this.ctx.storage.getAlarm();
    const alarmScheduledAt = alarm == null ? "" : new Date(alarm).toISOString();
    const alarmIntervalSeconds = envNumber(this.env, "ALARM_INTERVAL_SECONDS", 30, 10, 3_600);
    const maintenanceIntervalSeconds = envNumber(
      this.env,
      "MAINTENANCE_INTERVAL_SECONDS",
      60,
      10,
      3_600,
    );
    const htmlIntervalSeconds = envNumber(
      this.env,
      "HTML_RECONCILIATION_INTERVAL_SECONDS",
      60,
      30,
      3_600,
    );
    const counts = this.sqlExec(
      `SELECT
        COUNT(*) AS tracked,
        SUM(CASE WHEN status = 'baseline' THEN 1 ELSE 0 END) AS baseline,
        SUM(CASE WHEN status = 'pending_enrichment' THEN 1 ELSE 0 END) AS pending,
        SUM(CASE WHEN would_send_main = 1 THEN 1 ELSE 0 END) AS would_send_main,
        SUM(CASE WHEN would_send_canal2 = 1 THEN 1 ELSE 0 END) AS would_send_canal2,
        SUM(CASE WHEN main_sent_at <> '' THEN 1 ELSE 0 END) AS main_sent,
        SUM(CASE WHEN canal2_sent_at <> '' THEN 1 ELSE 0 END) AS canal2_sent,
        SUM(CASE WHEN discord_sent_at <> '' THEN 1 ELSE 0 END) AS discord_sent,
        SUM(CASE WHEN discord_image_cache_message_id <> '' THEN 1 ELSE 0 END)
          AS discord_offer_sent,
        SUM(CASE WHEN comment_sent_at <> '' THEN 1 ELSE 0 END) AS comments_sent,
        SUM(CASE WHEN status IN ('delivery_pending', 'partial_delivery') THEN 1 ELSE 0 END)
          AS delivery_pending,
        SUM(CASE WHEN status = 'delivery_dead_letter' THEN 1 ELSE 0 END) AS dead_letter,
        SUM(CASE WHEN status = 'delivery_unknown' THEN 1 ELSE 0 END) AS delivery_unknown,
        SUM(CASE WHEN status = 'delivery_blocked_configuration' THEN 1 ELSE 0 END)
          AS blocked_configuration,
        SUM(CASE WHEN status = 'delivery_quarantined' THEN 1 ELSE 0 END) AS quarantined,
        SUM(CASE WHEN status = 'restocked_pending_sync' THEN 1 ELSE 0 END) AS restock_pending,
        SUM(CASE WHEN status IN ('shadow_sold_out', 'sold_out') THEN 1 ELSE 0 END) AS sold_out,
        SUM(CASE WHEN main_delivery_error <> '' OR canal2_delivery_error <> ''
                  OR discord_delivery_error <> '' OR (
                    comment_delivery_error <> '' AND
                    comment_delivery_error <> 'historical_unknown_closed'
                  ) THEN 1 ELSE 0 END)
          AS delivery_errors
       FROM offers`,
    ).one();
    const lastRun = this.sqlExec(
      `SELECT started_at, finished_at, source, outcome, offers_seen, new_offers,
              enriched, would_send_main, would_send_canal2, sold_out_detected,
              main_sent, canal2_sent, delivery_failed,
              sold_out_main_edited, sold_out_canal2_edited, error
       FROM runs ORDER BY id DESC LIMIT 1`,
    ).toArray()[0] || null;
    const recentRuns = this.sqlExec(
      `SELECT started_at, finished_at, source, outcome, offers_seen, new_offers,
              enriched, would_send_main, would_send_canal2, sold_out_detected,
              main_sent, canal2_sent, delivery_failed,
              sold_out_main_edited, sold_out_canal2_edited, error
       FROM runs ORDER BY id DESC LIMIT 5`,
    ).toArray();
    const recent = this.sqlExec(
      `SELECT id, link, preview_title, title, category, status, detail_quality,
              length(description) AS description_length, detail_error,
              detail_repair_attempts, detail_repair_error, detail_repaired_at,
              first_seen_at, decision_at, would_send_main, would_send_canal2,
              discard_reason, sold_out_at, main_sent_at, canal2_sent_at,
              delivery_unknown_at, delivery_unknown_target,
              main_message_id, main_message_kind, telegram_image_strategy,
              main_image_upgrade_attempts, main_image_upgrade_error,
              discord_message_id, discord_sent_at, discord_image_proxy_url,
              discord_image_cache_message_id,
              canal2_message_id,
              main_delivery_error, canal2_delivery_error,
              comment_sent_at, comment_chunks_sent, comment_delivery_error,
              main_sold_out_synced_at, canal2_sold_out_synced_at,
              main_sold_out_attempts, main_sold_out_error,
              canal2_sold_out_attempts, canal2_sold_out_error,
              COALESCE(tp.next_at, '') AS ticket_probe_next_at,
              COALESCE(tp.last_at, '') AS ticket_probe_last_at,
              COALESCE(tp.last_result, '') AS ticket_probe_last_result,
              COALESCE(tp.gone_count, 0) AS ticket_probe_gone_count,
              COALESCE(tp.attempts, 0) AS ticket_probe_attempts
       FROM offers AS o
       LEFT JOIN ticket_probe_state AS tp ON tp.offer_id = o.id
       WHERE status <> 'baseline'
       ORDER BY first_seen_at DESC
       LIMIT 8`,
    ).toArray().map(rowToPublicDecision);
    const latencyStartedAt = this.metadataValue("ops_monitor_started_at") ||
      new Date().toISOString();
    const latencyCutoff = [
      new Date(Date.now() - 24 * 60 * 60_000).toISOString(),
      latencyStartedAt,
    ].sort().at(-1);
    const latencyRows = this.sqlExec(
      `SELECT id, preview_title, title, first_seen_at, discord_sent_at,
              main_sent_at, canal2_sent_at, comment_sent_at
       FROM offers
       WHERE first_seen_at >= ?
         AND (main_sent_at <> '' OR discord_sent_at <> '')
       ORDER BY first_seen_at DESC
       LIMIT 100`,
      latencyCutoff,
    ).toArray();
    const incidents = this.sqlExec(
      `SELECT key, status, severity, summary, first_detected_at, last_detected_at,
              last_alerted_at, resolved_at, occurrence_count, alert_error
       FROM incidents ORDER BY last_detected_at DESC LIMIT 12`,
    ).toArray();
    const sourceComparison = this.getSourceComparison();
    const imageDelivery = this.getImageDeliveryHealth();
    const api = this.runtimeSnapshot("api");
    const apiContract = this.runtimeSnapshot("api_contract");
    const ticketListing = this.runtimeSnapshot("ticket_listing");
    const html = this.runtimeSnapshot("html");
    const webhook = this.runtimeSnapshot("webhook");
    const maintenance = this.runtimeSnapshot("maintenance");
    const beeperRuntime = this.runtimeSnapshot("beeper");
    const beeperConfiguration = beeperGatewayConfiguration(this.env);
    const beeperQueue = this.beeperQueueDiagnostics(
      envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50),
    );
    const usageBudget = estimateDailyRowWrites({
      pollIntervalSeconds: alarmIntervalSeconds,
      maintenanceIntervalSeconds,
      htmlIntervalSeconds,
      observationTouchMinutes: envNumber(
        this.env,
        "OFFER_LAST_SEEN_TOUCH_MINUTES",
        15,
        1,
        1_440,
      ),
      offerTouchMinutes: offerRowTouchMinutes(this.env),
      apiCards: Math.max(
        Number(api.lastOffersSeen || 0),
        Number(api.lastSuccessfulOffersSeen || 0),
      ),
      listingCards: Math.max(
        Number(html.mainLastOffersSeen || 0),
        Number(html.mainLastSuccessfulOffersSeen || 0),
      ) + Math.max(
        Number(html.ticketLastOffersSeen || 0),
        Number(html.ticketLastSuccessfulOffersSeen || 0),
      ),
    });
    const storageReadBudget = this.storageUsageSnapshot();

    return {
      ok: true,
      worker: "uol-telegram-shadow-pilot",
      version: {
        id: String(this.env.WORKER_VERSION?.id || ""),
        tag: String(this.env.WORKER_VERSION?.tag || ""),
        timestamp: String(this.env.WORKER_VERSION?.timestamp || ""),
      },
      mode: this.currentDeliveryMode(),
      cycleDiagnostics: this.cycleDiagnostics || {},
      telegram: telegramConfiguration(this.env),
      discord: discordConfiguration(this.env),
      beeper: {
        enabled: beeperConfiguration.enabled,
        configured: beeperConfiguration.configured,
        destinationKey: beeperConfiguration.destinationKey,
        filterActive: beeperConfiguration.filterActive,
        ...currentBeeperGatewayHealth(beeperRuntime),
        transport: beeperRuntime.transport || "beeper",
        deliveryConfirmation: beeperRuntime.deliveryConfirmation || "confirmed_by_whatsapp_bridge",
        queue: {
          pending: beeperQueue.pending,
          exhausted: beeperQueue.exhausted,
          unknown: beeperQueue.unknown,
          inFlight: beeperQueue.inFlight,
          nonTicket: beeperQueue.nonTicket,
          truncated: beeperQueue.truncated,
        },
      },
      ticketCodeDiscovery: {
        enabled: this.env.TICKET_CODE_DISCOVERY_ENABLED === "true",
        lastCheckedAt: this.runtimeSnapshot("ticket_code_discovery").lastCheckedAt || "",
        lastError: this.runtimeSnapshot("ticket_code_discovery").lastError || "",
        requestsUsed: Number(this.runtimeSnapshot("ticket_code_discovery").requestsUsed || 0),
        dailyRequestLimit: TICKET_CODE_DAILY_REQUEST_LIMIT,
      },
      ticketApi: {
        ...ticketApiConfiguration(this.env),
        publicationRole: "primary",
        htmlConfirmationRequiredBeforeSend: false,
        applicationAuthorizationExpiresAt: authorizationExpiresAt(
          this.env.UOL_API_AUTHORIZATION,
        ),
        lastOffersSeen: Number(
          api.lastOffersSeen ?? this.metadataValue("api_last_offers_seen") ?? 0,
        ),
        lastElapsedMs: Number(
          api.lastElapsedMs ?? this.metadataValue("api_last_elapsed_ms") ?? 0,
        ),
        lastError: api.lastError ?? this.metadataValue("api_last_error"),
        lastSuccessAt: api.lastSuccessAt || this.metadataValue("api_last_success_at"),
        contract: {
          ok: apiContract.ok ?? null,
          degraded: apiContract.degraded === true,
          reason: apiContract.reason || "",
          total: Number(apiContract.total || 0),
          valid: Number(apiContract.valid || 0),
          invalid: Number(apiContract.invalid || 0),
          fields: Array.isArray(apiContract.fields) ? apiContract.fields : [],
          lastCheckedAt: apiContract.lastCheckedAt || "",
        },
        fastPath: {
          lastCompletedAt: api.fastLastCompletedAt ||
            this.metadataValue("api_fast_last_completed_at"),
          lastElapsedMs: Number(
            api.fastLastElapsedMs ?? this.metadataValue("api_fast_last_elapsed_ms") ?? 0,
          ),
          lastNewOffers: Number(
            api.fastLastNewOffers ?? this.metadataValue("api_fast_last_new_offers") ?? 0,
          ),
          lastMainSent: Number(
            api.fastLastMainSent ?? this.metadataValue("api_fast_last_main_sent") ?? 0,
          ),
        },
      },
      publicTicketListing: {
        url: "/?categoria=ingressosexclusivos&order=new",
        publicationRole: "critical-fallback",
        pollingIntervalSeconds: alarmIntervalSeconds,
        reconciliationIntervalSeconds: htmlIntervalSeconds,
        lastReconciliationAt: html.lastCompletedAt ||
          this.metadataValue("html_reconciliation_last_completed_at"),
        lastOffersSeen: Number(
          ticketListing.lastOffersSeen ?? html.ticketLastOffersSeen ??
            this.metadataValue("ticket_listing_last_offers_seen") ?? 0,
        ),
        lastElapsedMs: Number(
          ticketListing.lastElapsedMs ?? html.ticketLastElapsedMs ??
            this.metadataValue("ticket_listing_last_elapsed_ms") ?? 0,
        ),
        lastSuccessAt: ticketListing.lastSuccessAt || html.ticketLastSuccessAt ||
          this.metadataValue("ticket_listing_last_success_at"),
        lastError: ticketListing.lastError ?? html.ticketLastError ??
          this.metadataValue("ticket_listing_last_error"),
        failureStreak: Number(ticketListing.failureStreak || 0),
      },
      publicMainListing: {
        url: "/?order=new",
        lastOffersSeen: Number(
          html.mainLastOffersSeen ?? this.metadataValue("main_listing_last_offers_seen") ?? 0,
        ),
        lastElapsedMs: Number(
          html.mainLastElapsedMs ?? this.metadataValue("main_listing_last_elapsed_ms") ?? 0,
        ),
        lastSuccessAt: html.mainLastSuccessAt ||
          this.metadataValue("main_listing_last_success_at"),
        lastError: html.mainLastError ?? this.metadataValue("main_listing_last_error"),
      },
      authentication: {
        mode: "application-bearer",
        personalAuthorizationRequired: false,
        passwordAutomationActive: false,
      },
      discussion: {
        configured: Boolean(String(this.env.GRUPO_COMENTARIO_ID || "").trim()),
        webhookRegistered: Boolean(
          webhook.registeredAt || this.metadataValue("telegram_webhook_registered_at"),
        ),
        webhookCheckedAt: webhook.checkedAt || this.metadataValue("telegram_webhook_checked_at"),
        webhookUrlMatches: webhook.urlMatches ??
          this.metadataValue("telegram_webhook_url_matches") === "true",
        pendingUpdates: Number(
          webhook.pendingUpdates ?? this.metadataValue("telegram_webhook_pending_updates") ?? 0,
        ),
        lastError: webhook.lastError ?? this.metadataValue("telegram_webhook_last_error"),
      },
      operations: {
        checkedAt: this.metadataValue("ops_health_checked_at"),
        error: this.metadataValue("ops_health_error"),
        apiFailureStreak: Number(
          api.failureStreak ?? this.metadataValue("api_failure_streak") ?? 0,
        ),
        failedRunStreak: this.failedRunStreak(),
        activeIncidents: incidents.filter((incident) => incident.status === "active").length,
        alertUsesMainFallback: false,
        notificationTransport: operationsTransport(this.env) ? "saquettoos-ntfy" : "unconfigured",
        notificationOutbox: this.operationsNotificationSummary(),
        notificationDiagnostics: this.operationsNotificationDiagnostics(),
        incidents,
      },
      latency: buildLatencyMetrics(latencyRows),
      sourceComparison,
      imageDelivery,
      usageEstimate: {
        alarmInvocationsPerDay: Math.ceil(86_400 / alarmIntervalSeconds),
        alarmInvocationsPer30Days: Math.ceil((86_400 * 30) / alarmIntervalSeconds),
        maintenanceInvocationsPerDay: Math.ceil(86_400 / maintenanceIntervalSeconds),
        apiRequestsPerScan: 1,
        htmlRequestsPerReconciliation: 2,
        detailAndDeliveryRequestsOnlyForNewOffers: true,
        durableObjectRowsWrittenPerDay: usageBudget,
        durableObjectRowsReadToday: storageReadBudget,
      },
      retention: {
        offerDays: envNumber(this.env, "OFFER_RETENTION_DAYS", 30, 7, 365),
        maxTerminalOffers: envNumber(this.env, "MAX_STATE_OFFERS", 300, 50, 2_000),
        recentRuns: 240,
        lastCleanupDay: this.metadataValue("offers_cleanup_day"),
      },
      schedule: {
        api: `durable-object-alarm:${alarmIntervalSeconds}s`,
        maintenance: `durable-object-alarm:${maintenanceIntervalSeconds}s`,
      },
      alarmScheduledAt,
      alarmRecovery: {
        lastRearmedAt: this.metadataValue("alarm_last_rearmed_at"),
        lastRearmedReason: this.metadataValue("alarm_last_rearmed_reason"),
      },
      maintenance: {
        lastStartedAt: maintenance.lastStartedAt ||
          this.metadataValue("maintenance_last_started_at"),
        lastCompletedAt: maintenance.lastCompletedAt ||
          this.metadataValue("maintenance_last_completed_at"),
        lastElapsedMs: Number(
          maintenance.lastElapsedMs ?? this.metadataValue("maintenance_last_elapsed_ms") ?? 0,
        ),
        lastError: maintenance.lastError ?? this.metadataValue("maintenance_last_error"),
        alarmLastEnsuredAt: this.metadataValue("maintenance_alarm_last_ensured_at"),
      },
      initializedAt: this.metadataValue("initialized_at"),
      liveStartedAt: this.metadataValue("live_started_at"),
      lastScanAt: api.lastCompletedAt || lastRun?.finished_at || "",
      counts: {
        tracked: Number(counts.tracked || 0),
        baseline: Number(counts.baseline || 0),
        pending: Number(counts.pending || 0),
        wouldSendMain: Number(counts.would_send_main || 0),
        wouldSendCanal2: Number(counts.would_send_canal2 || 0),
        mainSent: Number(counts.main_sent || 0),
        canal2Sent: Number(counts.canal2_sent || 0),
        discordSent: Number(counts.discord_sent || 0),
        discordOfferSent: Number(counts.discord_offer_sent || 0),
        commentsSent: Number(counts.comments_sent || 0),
        deliveryPending: Number(counts.delivery_pending || 0),
        deadLetter: Number(counts.dead_letter || 0),
        deliveryUnknown: Number(counts.delivery_unknown || 0),
        blockedConfiguration: Number(counts.blocked_configuration || 0),
        quarantined: Number(counts.quarantined || 0),
        restockPending: Number(counts.restock_pending || 0),
        deliveryErrors: Number(counts.delivery_errors || 0),
        soldOut: Number(counts.sold_out || 0),
        beeperPending: beeperQueue.pending,
        beeperExhausted: beeperQueue.exhausted,
        beeperUnknown: beeperQueue.unknown,
      },
      lastRun,
      recentRuns,
      recent,
    };
  }

  getReleaseDebt() {
    // Complete, read-only identities for release comparisons. Public readiness
    // aggregates rows; the private snapshot also distinguishes individual targets.
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    const identities = { criticalIncidents: [], deadLetters: [], unknown: [], maintenanceDeadLetters: [] };
    const checks = { criticalIncidents: 0, deadLetters: 0, unknown: 0, maintenanceDeadLetters: 0 };
    const identity = (...parts) => JSON.stringify(parts);
    for (const row of this.sqlExec(
      "SELECT key, first_detected_at FROM incidents WHERE status = 'active' AND severity = 'critical'",
    ).toArray()) {
      checks.criticalIncidents++;
      identities.criticalIncidents.push(identity("incident", row.key,
        this.metadataValue(`ops_ntfy_episode:${row.key}`) || row.first_detected_at));
    }
    const rows = this.sqlExec(
      `SELECT * FROM offers WHERE status IN ('delivery_dead_letter', 'delivery_unknown')
        OR comment_delivery_unknown_at <> ''
        OR main_restock_attempts >= ? OR canal2_restock_attempts >= ?
        OR main_sold_out_attempts >= ? OR canal2_sold_out_attempts >= ?
        OR comment_delivery_attempts >= ?`,
      maxAttempts, maxAttempts, maxAttempts, maxAttempts, maxAttempts,
    ).toArray();
    for (const row of rows) {
      if (row.status === "delivery_dead_letter") {
        checks.deadLetters++;
        const targets = ["main", "canal2", "discord"].filter(target =>
          !row[`${target}_sent_at`] && row[`${target}_delivery_attempts`] >= maxAttempts);
        for (const target of targets.length ? targets : ["offer"]) {
          identities.deadLetters.push(identity("delivery", row.id, row.delivery_generation,
            row.delivery_dead_letter_at, target));
        }
      }
      if (row.status === "delivery_unknown") {
        checks.unknown++;
        const targets = ["main", "canal2", "discord"].filter(target => row[`${target}_delivery_unknown_at`]);
        for (const target of targets.length ? targets : [row.delivery_unknown_target || "offer"]) {
          identities.unknown.push(identity("delivery", row.id, row.delivery_generation, target,
            row[`${target}_delivery_unknown_at`] || row.delivery_unknown_at));
        }
      }
      if (row.comment_delivery_unknown_at) {
        checks.unknown++;
        identities.unknown.push(identity("comment", row.id, row.comment_delivery_unknown_at));
      }
      for (const [operation, status, epoch] of [
        ["restock", "restocked_pending_sync", row.restocked_at],
        ["sold_out", "sold_out", row.sold_out_at],
      ]) {
        if (row.status !== status) continue;
        const targets = ["main", "canal2"].filter(target =>
          (target === "main" || row.would_send_canal2 === 1 && row.canal2_message_id > 0) &&
          !row[`${target}_${operation}_synced_at`] && row[`${target}_${operation}_attempts`] >= maxAttempts);
        if (targets.length) checks.maintenanceDeadLetters++;
        for (const target of targets) identities.maintenanceDeadLetters.push(identity(operation, row.id, epoch, target));
      }
      if (!row.comment_sent_at && row.discussion_message_id > 0 &&
          row.comment_delivery_attempts >= maxAttempts && row.comment_delivery_error !== "historical_unknown_closed") {
        checks.maintenanceDeadLetters++;
        identities.maintenanceDeadLetters.push(identity("comment", row.id, row.discussion_message_id));
      }
    }
    for (const row of this.sqlExec(
      `SELECT q.offer_id, q.attempts, q.last_error FROM beeper_delivery_queue q
       LEFT JOIN offers o ON o.id = q.offer_id
       WHERE q.sent_at = '' AND ${beeperPendingDeliverySql("o.link")}`,
    ).toArray()) {
      if (row.attempts >= maxAttempts) {
        checks.deadLetters++;
        identities.deadLetters.push(identity("whatsapp", row.offer_id));
      }
      if (String(row.last_error).startsWith("ambiguous:")) {
        checks.unknown++;
        identities.unknown.push(identity("whatsapp", row.offer_id));
      }
    }
    for (const values of Object.values(identities)) values.sort();
    return { worker: "uol-telegram-shadow-pilot", versionId: String(this.env.WORKER_VERSION?.id || ""),
      checkedAt: new Date().toISOString(), checks, identities };
  }

  async getReadiness() {
    const now = Date.now();
    const intervalSeconds = envNumber(this.env, "ALARM_INTERVAL_SECONDS", 30, 10, 3_600);
    const maintenanceIntervalSeconds = envNumber(
      this.env,
      "MAINTENANCE_INTERVAL_SECONDS",
      60,
      10,
      3_600,
    );
    const htmlIntervalSeconds = envNumber(
      this.env,
      "HTML_RECONCILIATION_INTERVAL_SECONDS",
      60,
      30,
      3_600,
    );
    // A public health check is also a safe recovery point after a deploy or a
    // transient alarm failure. It only writes when the primary alarm is
    // missing/overdue; normal checks remain read-only.
    const alarmScheduledAt = await this.ensureAlarm();
    const alarm = Date.parse(alarmScheduledAt);
    const alarmFresh = Number.isFinite(alarm) && alarm >= now - intervalSeconds * 2_000;
    if (
      this.readinessCache &&
      now - Number(this.readinessCache.cachedAt || 0) < READINESS_CACHE_TTL_MS
    ) {
      const mode = this.currentDeliveryMode();
      const checks = { ...this.readinessCache.value.checks, alarmFresh };
      return {
        ...this.readinessCache.value,
        ok: readinessChecksOk(mode, checks),
        mode,
        checks,
        checkedAt: new Date(now).toISOString(),
      };
    }
    const maxAttempts = envNumber(this.env, "DELIVERY_MAX_ATTEMPTS", 10, 1, 50);
    const sourceSuccessTimes = [
      Date.parse(this.runtimeValue("api", "lastSuccessAt", "api_last_success_at")),
      Date.parse(this.runtimeValue("ticket_listing", "lastSuccessAt")),
    ].filter(Number.isFinite);
    const lastScanAt = sourceSuccessTimes.length ? Math.max(...sourceSuccessTimes) : Number.NaN;
    const scanMaxAge = scanMaxAgeMs(now, this.env, Math.max(120_000, intervalSeconds * 6_000)) +
      this.diskStampSlackMs("runtime:critical_sources");
    const scanFresh = Number.isFinite(lastScanAt) && now - lastScanAt <= scanMaxAge;
    const lastMaintenanceAt = Date.parse(
      this.runtimeValue("maintenance", "lastCompletedAt", "maintenance_last_completed_at") || "",
    );
    const maintenanceRecentlyCompleted = Number.isFinite(lastMaintenanceAt) &&
      now - lastMaintenanceAt <= scanMaxAgeMs(now, this.env, Math.max(120_000, maintenanceIntervalSeconds * 6_000)) +
        this.diskStampSlackMs("runtime:maintenance");
    const debtLimit = debtCutoff(this.env, now);
    const incidents = this.sqlExec(
      `SELECT
         SUM(CASE WHEN status = 'active' AND severity = 'critical' THEN 1 ELSE 0 END)
           AS critical,
         SUM(CASE WHEN status = 'active' THEN 1 ELSE 0 END) AS active
       FROM incidents`,
    ).one();
    const queue = this.sqlExec(
      `SELECT
         SUM(CASE WHEN status = 'delivery_dead_letter' THEN 1 ELSE 0 END) AS dead_letter,
         SUM(CASE WHEN status = 'delivery_unknown' THEN 1 ELSE 0 END) AS unknown,
         SUM(CASE WHEN status = 'delivery_blocked_configuration' THEN 1 ELSE 0 END)
           AS blocked_configuration,
         SUM(CASE WHEN comment_delivery_unknown_at <> '' THEN 1 ELSE 0 END)
           AS comment_unknown,
         SUM(CASE WHEN
           status = 'restocked_pending_sync' AND (
             (main_restock_synced_at = '' AND main_restock_attempts >= ?) OR
             (
               would_send_canal2 = 1 AND canal2_message_id > 0 AND
               canal2_restock_synced_at = '' AND canal2_restock_attempts >= ?
             )
           ) THEN 1 ELSE 0 END) AS restock_dead_letter,
         SUM(CASE WHEN
           status = 'sold_out' AND (
             (main_sold_out_synced_at = '' AND main_sold_out_attempts >= ?) OR
             (
               would_send_canal2 = 1 AND canal2_message_id > 0 AND
               canal2_sold_out_synced_at = '' AND canal2_sold_out_attempts >= ?
             )
           ) THEN 1 ELSE 0 END) AS sold_out_dead_letter,
         SUM(CASE WHEN
           comment_sent_at = '' AND discussion_message_id > 0 AND
           comment_delivery_attempts >= ? AND
           comment_delivery_error <> 'historical_unknown_closed'
           THEN 1 ELSE 0 END) AS comment_dead_letter,
         SUM(CASE WHEN status = 'delivery_dead_letter' AND delivery_dead_letter_at <> ''
           AND delivery_dead_letter_at < ? THEN 1 ELSE 0 END) AS aged_dead_letter,
         SUM(CASE WHEN status = 'delivery_unknown'
           AND MAX(delivery_unknown_at, main_delivery_unknown_at, canal2_delivery_unknown_at,
             discord_delivery_unknown_at) <> ''
           AND MAX(delivery_unknown_at, main_delivery_unknown_at, canal2_delivery_unknown_at,
             discord_delivery_unknown_at) < ? THEN 1 ELSE 0 END) AS aged_unknown,
         SUM(CASE WHEN comment_delivery_unknown_at <> '' AND comment_delivery_unknown_at < ?
           THEN 1 ELSE 0 END) AS aged_comment_unknown,
         SUM(CASE WHEN
           status = 'restocked_pending_sync' AND restocked_at <> '' AND restocked_at < ? AND (
             (main_restock_synced_at = '' AND main_restock_attempts >= ?) OR
             (
               would_send_canal2 = 1 AND canal2_message_id > 0 AND
               canal2_restock_synced_at = '' AND canal2_restock_attempts >= ?
             )
           ) THEN 1 ELSE 0 END) AS aged_restock,
         SUM(CASE WHEN
           status = 'sold_out' AND sold_out_at <> '' AND sold_out_at < ? AND (
             (main_sold_out_synced_at = '' AND main_sold_out_attempts >= ?) OR
             (
               would_send_canal2 = 1 AND canal2_message_id > 0 AND
               canal2_sold_out_synced_at = '' AND canal2_sold_out_attempts >= ?
             )
           ) THEN 1 ELSE 0 END) AS aged_sold_out,
         SUM(CASE WHEN
           comment_sent_at = '' AND discussion_message_id > 0 AND
           comment_delivery_attempts >= ? AND decision_at <> '' AND decision_at < ? AND
           comment_delivery_error <> 'historical_unknown_closed'
           THEN 1 ELSE 0 END) AS aged_comment_dead_letter
       FROM offers`,
      maxAttempts,
      maxAttempts,
      maxAttempts,
      maxAttempts,
      maxAttempts,
      debtLimit,
      debtLimit,
      debtLimit,
      debtLimit,
      maxAttempts,
      maxAttempts,
      debtLimit,
      maxAttempts,
      maxAttempts,
      maxAttempts,
      debtLimit,
    ).one();
    const telegram = telegramConfiguration(this.env);
    const beeperConfiguration = beeperGatewayConfiguration(this.env);
    const beeperRuntime = this.runtimeSnapshot("beeper");
    const beeperQueue = this.beeperQueueDiagnostics(maxAttempts);
    const configuration = deliveryConfiguration(
      this.env,
      telegram,
      discordConfiguration(this.env),
    );
    const mode = this.currentDeliveryMode();
    const modeLive = mode === "live";
    const beeperReady = !beeperConfiguration.enabled || (
      beeperConfiguration.configured && beeperRuntime.gatewayOk !== false
    );
    const deliveryConfigured = configuration.main.ready &&
      configuration.canal2.ready && configuration.discord.ready && beeperReady;
    const criticalIncidents = Number(incidents.critical || 0);
    const agedDeliveryDebt = {
      deadLetters: Number(queue.aged_dead_letter || 0) + beeperQueue.agedExhausted,
      unknown: Number(queue.aged_unknown || 0) + Number(queue.aged_comment_unknown || 0) +
        beeperQueue.agedUnknown,
      maintenanceDeadLetters: Number(queue.aged_restock || 0) + Number(queue.aged_sold_out || 0) +
        Number(queue.aged_comment_dead_letter || 0),
    };
    const deadLetters = Number(queue.dead_letter || 0) +
      beeperQueue.exhausted - agedDeliveryDebt.deadLetters;
    const unknown = Number(queue.unknown || 0) + Number(queue.comment_unknown || 0) +
      beeperQueue.unknown - agedDeliveryDebt.unknown;
    const blockedConfiguration = Number(queue.blocked_configuration || 0) +
      Number(beeperConfiguration.enabled && !beeperConfiguration.configured);
    const maintenanceDeadLetters = Number(queue.restock_dead_letter || 0) +
      Number(queue.sold_out_dead_letter || 0) + Number(queue.comment_dead_letter || 0) -
      agedDeliveryDebt.maintenanceDeadLetters;
    const storageReadBudget = this.storageUsageSnapshot(new Date(now));
    const apiSnapshot = this.runtimeSnapshot("api");
    const htmlSnapshot = this.runtimeSnapshot("html");
    const observationTouchMinutes = envNumber(
      this.env,
      "OFFER_LAST_SEEN_TOUCH_MINUTES",
      15,
      1,
      1_440,
    );
    const storageWriteBudget = estimateDailyRowWrites({
      pollIntervalSeconds: intervalSeconds,
      maintenanceIntervalSeconds,
      htmlIntervalSeconds,
      observationTouchMinutes,
      offerTouchMinutes: offerRowTouchMinutes(this.env),
      apiCards: Math.max(
        Number(apiSnapshot.lastOffersSeen || 0),
        Number(apiSnapshot.lastSuccessfulOffersSeen || 0),
      ),
      listingCards: Math.max(
        Number(htmlSnapshot.mainLastOffersSeen || 0),
        Number(htmlSnapshot.mainLastSuccessfulOffersSeen || 0),
      ) + Math.max(
        Number(htmlSnapshot.ticketLastOffersSeen || 0),
        Number(htmlSnapshot.ticketLastSuccessfulOffersSeen || 0),
      ),
    });
    const maintenanceRetryAtTimestamp = Date.parse(
      this.runtimeValue("maintenance", "retryAt") || "",
    );
    const maintenanceDeferred = storageReadBudget.maintenanceAllowed === false &&
      Number.isFinite(maintenanceRetryAtTimestamp) && maintenanceRetryAtTimestamp > now;
    const maintenanceFresh = maintenanceRecentlyCompleted || maintenanceDeferred;
    const storageReadBudgetHealthy = storageReadBudget.withinFreeTier &&
      storageReadBudget.primaryAllowed;
    const storageWriteBudgetHealthy = storageWriteBudget.withinFreeTier &&
      Number(storageReadBudget.accountRowsWritten || storageReadBudget.rowsWritten || 0) < storageWriteBudget.limit &&
      storageReadBudget.globalFresh;
    const queueSlo = this.deliveryQueueSlo(new Date(now));
    const checks = {
      alarmFresh,
      scanFresh,
      maintenanceFresh,
      maintenanceDeferred,
      deliveryConfigured,
      criticalIncidents,
      deadLetters,
      unknown,
      blockedConfiguration,
      maintenanceDeadLetters,
      storageReadBudgetHealthy,
      storageWriteBudgetHealthy,
    };
    const result = {
      ok: readinessChecksOk(mode, checks),
      worker: "uol-telegram-shadow-pilot",
      versionId: String(this.env.WORKER_VERSION?.id || ""),
      mode,
      checks,
      agedDeliveryDebt: { ...agedDeliveryDebt, graceHours: debtGraceHours(this.env) },
      beeper: {
        enabled: beeperConfiguration.enabled,
        configured: beeperConfiguration.configured,
        ...currentBeeperGatewayHealth(beeperRuntime),
        filterActive: beeperConfiguration.filterActive,
        pending: beeperQueue.pending,
        exhausted: beeperQueue.exhausted,
        unknown: beeperQueue.unknown,
      },
      queueSlo,
      storageReadBudget,
      storageWriteBudget,
      lastScanAt: Number.isFinite(lastScanAt) ? new Date(lastScanAt).toISOString() : "",
      scanMaxAgeSeconds: Math.ceil(scanMaxAge / 1_000),
      sources: {
        api: publicSourceHealth(this.runtimeSnapshot("api")),
        ticketListing: publicSourceHealth(this.runtimeSnapshot("ticket_listing"), {
          failureStreak: Math.max(0, Math.floor(Number(this.runtimeSnapshot("ticket_listing")?.failureStreak) || 0)),
        }),
      },
      checkedAt: new Date(now).toISOString(),
    };
    this.readinessCache = { cachedAt: now, value: result };
    return result;
  }

  getPublicCatalog() {
    const now = new Date();
    if (this.catalogCache?.expiresAt > now.getTime()) return {
      payload: this.catalogCache.payload, cached: true, rowsRead: 0,
      ttlSeconds: Math.floor((this.catalogCache.expiresAt - now.getTime()) / 1000),
    };
    this.rollStorageUsageDay(now);
    const before = this.storageUsage.rowsRead;
    // Optional reads are charged to the guard stage, never to the primary scan
    // estimate. This path deliberately has no persistent usage checkpoint.
    return this.storageContext.run({ stage: "guard" }, () => {
      if (!catalogBudgetAllowed(this.storageUsageSnapshot(now))) return {
        error: "catalog_budget_guard", rowsRead: this.storageUsage.rowsRead - before,
      };
      const offers = this.sqlExec(CATALOG_OFFERS_SQL, CATALOG_OFFER_LIMIT + 1).toArray();
      const stories = this.sqlExec(CATALOG_STORIES_SQL, now.toISOString(), CATALOG_STORY_LIMIT + 1).toArray();
      const payload = buildCatalog(offers, stories, { now: now.getTime(),
        api: this.runtimeSnapshot("api"), ticketListing: this.runtimeSnapshot("ticket_listing") });
      this.catalogCache = { payload, expiresAt: now.getTime() + CATALOG_TTL_SECONDS * 1000 };
      return { payload, cached: false, rowsRead: this.storageUsage.rowsRead - before, ttlSeconds: CATALOG_TTL_SECONDS };
    });
  }

  getAvailabilityEvents(cursor = null) {
    const rows = cursor
      ? this.sqlExec(
        `SELECT id, offer_id, kind, occurred_at FROM offer_availability_events
         WHERE (occurred_at, id) < (?, ?)
         ORDER BY occurred_at DESC, id DESC LIMIT ?`,
        cursor.occurredAt, cursor.id, AVAILABILITY_EVENT_PAGE_LIMIT + 1,
      ).toArray()
      : this.sqlExec(
        `SELECT id, offer_id, kind, occurred_at FROM offer_availability_events
         ORDER BY occurred_at DESC, id DESC LIMIT ?`,
        AVAILABILITY_EVENT_PAGE_LIMIT + 1,
      ).toArray();
    return buildAvailabilityEventsPage(rows);
  }

  getPublicOffers(limit = 4) {
    const requestedLimit = Number(limit || 4);
    const boundedLimit = Number.isFinite(requestedLimit)
      ? Math.min(12, Math.max(1, Math.floor(requestedLimit)))
      : 4;
    const offers = this.sqlExec(
      `SELECT id, COALESCE(NULLIF(title, ''), preview_title) AS title, link,
              COALESCE(NULLIF(image_url, ''), NULLIF(card_image_url, ''), partner_image_url)
                AS image_url,
              partner_image_url, partner_name, first_seen_at, main_sent_at
       FROM offers
       WHERE main_sent_at <> '' AND sold_out_at = ''
       ORDER BY main_sent_at DESC
       LIMIT ?`,
      boundedLimit,
    ).toArray().map((row) => ({
      id: row.id,
      title: cleanText(row.title).slice(0, 280),
      link: String(row.link || ""),
      imageUrl: String(row.image_url || ""),
      partnerImageUrl: String(row.partner_image_url || ""),
      partner: cleanText(row.partner_name).slice(0, 120),
      observedAt: row.first_seen_at,
      sentAt: row.main_sent_at,
    }));
    return {
      ok: true,
      updatedAt: offers[0]?.sentAt || "",
      offers,
    };
  }

  getPublicStories(limit = 10) {
    const requestedLimit = Number(limit || 10);
    const boundedLimit = Number.isFinite(requestedLimit)
      ? Math.min(20, Math.max(1, Math.floor(requestedLimit)))
      : 10;
    try {
      const stories = this.sqlExec(
        `SELECT story_id, link, image_url, published_at, expires_at, first_seen_at
         FROM instagram_story_outbox
         ORDER BY first_seen_at DESC
         LIMIT ?`,
        boundedLimit,
      ).toArray().map((row) => ({
        storyId: row.story_id,
        link: String(row.link || ""),
        imageUrl: String(row.image_url || ""),
        publishedAt: row.published_at,
        expiresAt: row.expires_at,
        firstSeenAt: row.first_seen_at,
      }));
      return {
        ok: true,
        updatedAt: stories[0]?.firstSeenAt || "",
        stories,
      };
    } catch {
      return { ok: true, updatedAt: "", stories: [] };
    }
  }

  deliveryTimelineForOffer(offerId, limit = 20) {
    const rows = this.sqlExec(
      `SELECT target, operation, state, attempt, generation,
              occurred_at, external_id, error, id
       FROM delivery_events
       WHERE offer_id = ?
       ORDER BY occurred_at DESC, id DESC
       LIMIT ?`,
      String(offerId || ""),
      Math.min(20, Math.max(1, Number(limit || 20))),
    ).toArray();
    return summarizeDeliveryTimeline(rows, limit);
  }

  async getDecisions(limit = 30) {
    const boundedLimit = Math.min(100, Math.max(1, Number(limit || 30)));
    return this.sqlExec(
      `SELECT id, link, preview_title, title, category, status, detail_quality,
              length(description) AS description_length, detail_error,
              detail_repair_attempts, detail_repair_error, detail_repaired_at,
              first_seen_at, decision_at, would_send_main, would_send_canal2,
              discard_reason, sold_out_at, main_sent_at, canal2_sent_at,
              delivery_unknown_at, delivery_unknown_target,
              main_message_id, main_message_kind, telegram_image_strategy,
              main_image_upgrade_attempts, main_image_upgrade_error,
              discord_message_id, discord_sent_at, discord_image_proxy_url,
              canal2_message_id,
              main_delivery_error, canal2_delivery_error,
              comment_sent_at, comment_chunks_sent, comment_delivery_error,
              main_sold_out_synced_at, canal2_sold_out_synced_at,
              main_sold_out_attempts, main_sold_out_error,
              canal2_sold_out_attempts, canal2_sold_out_error,
              COALESCE(tp.next_at, '') AS ticket_probe_next_at,
              COALESCE(tp.last_at, '') AS ticket_probe_last_at,
              COALESCE(tp.last_result, '') AS ticket_probe_last_result,
              COALESCE(tp.gone_count, 0) AS ticket_probe_gone_count,
              COALESCE(tp.attempts, 0) AS ticket_probe_attempts
       FROM offers AS o
       LEFT JOIN ticket_probe_state AS tp ON tp.offer_id = o.id
       WHERE status <> 'baseline'
       ORDER BY first_seen_at DESC
       LIMIT ?`,
      boundedLimit,
    ).toArray().map((row) => ({
      ...rowToPublicDecision(row),
      deliveryTimeline: this.deliveryTimelineForOffer(row.id),
    }));
  }

  getInventoryById(id, { receipts = false } = {}) {
    const row = this.sqlExec("SELECT * FROM offers WHERE id = ? LIMIT 1", id).toArray()[0];
    if (!row) return null;
    const deliveries = Object.fromEntries(["main", "canal2", "discord"].map(target => [target, {
      messageId: row[`${target}_message_id`], sentAt: row[`${target}_sent_at`],
      attempts: row[`${target}_delivery_attempts`], error: row[`${target}_delivery_error`],
      inFlightAt: row[`${target}_delivery_in_flight_at`], nextAttemptAt: row[`${target}_delivery_next_attempt_at`],
      unknownAt: row[`${target}_delivery_unknown_at`] || "",
    }]));
    const maintenance = Object.fromEntries(["main", "canal2"].flatMap(target =>
      ["sold_out", "restock"].map(operation => [`${target}_${operation}`, {
        messageId: row[`${target}_message_id`], messageKind: row.main_message_kind,
        attempts: row[`${target}_${operation}_attempts`], error: row[`${target}_${operation}_error`],
        syncedAt: row[`${target}_${operation}_synced_at`], nextAttemptAt: row[`${target}_${operation}_next_attempt_at`],
      }])));
    let messageIds = [];
    try { messageIds = JSON.parse(row.comment_message_ids || "[]"); } catch {}
    const deliveryTimeline = this.deliveryTimelineForOffer(row.id);
    const administrativelyClosed = row.status === "delivery_quarantined" &&
      row.delivery_quarantine_reason === "unknown_closed_unverified:main";
    return {
      id: row.id, status: row.status, generation: row.delivery_generation, mode: row.delivery_mode,
      quarantineReason: row.delivery_quarantine_reason,
      ...(administrativelyClosed ? { disposition: { state: "closed_unverified",
        deliveryConfirmed: false, retryAllowed: false,
        evidenceReference: deliveryTimeline.find(event => event.target === "main" &&
          event.state === "closed_unverified")?.externalId || "" } } : {}),
      firstSeenAt: row.first_seen_at, soldOutAt: row.sold_out_at, restockedAt: row.restocked_at,
      unknownAt: row.delivery_unknown_at, unknownTargets: row.delivery_unknown_target,
      deliveries, maintenance,
      comment: { discussionMessageId: row.discussion_message_id, messageIds,
        chunksSent: row.comment_chunks_sent, expectedChunks: buildDiscussionCommentChunks(rowToOffer(row)).length,
        sentAt: row.comment_sent_at, attempts: row.comment_delivery_attempts,
        error: row.comment_delivery_error, inFlightAt: row.comment_delivery_in_flight_at,
        unknownAt: row.comment_delivery_unknown_at, nextAttemptAt: row.comment_delivery_next_attempt_at },
      whatsapp: this.sqlExec(`SELECT attempts, sent_at, in_flight_at, next_attempt_at,
        last_error, pending_message_id FROM beeper_delivery_queue WHERE offer_id = ?`, row.id).toArray()[0] || null,
      deliveryTimeline,
      ...(receipts === true && (row.main_delivery_in_flight_at || row.main_delivery_unknown_at ||
        (row.delivery_unknown_at && String(row.delivery_unknown_target || "").split(",").includes("main")))
        ? { receiptDiagnostics: this.mainReceiptDiagnostics(row) } : {}),
    };
  }

  mainReceiptDiagnostics(row) {
    const generation = Number(row.delivery_generation);
    const attempt = Number(row.main_delivery_attempts);
    const unknownAt = row.main_delivery_unknown_at ||
      (String(row.delivery_unknown_target || "").split(",").includes("main") ? row.delivery_unknown_at : "") || "";
    const timeline = this.sqlExec(
      `SELECT target, operation, state, attempt, generation,
              occurred_at, external_id, error, id
       FROM delivery_events
       WHERE offer_id = ? AND target = 'main' AND operation = 'delivery'
         AND generation = ? AND attempt = ?
       ORDER BY occurred_at DESC, id DESC LIMIT 50`,
      row.id, generation, attempt,
    ).toArray();
    const starts = this.sqlExec(
      `SELECT MIN(occurred_at) AS earliest_at, MAX(occurred_at) AS latest_at FROM delivery_events
       WHERE offer_id = ? AND target = 'main' AND operation = 'delivery'
         AND generation = ? AND attempt = ? AND state = 'attempt_started'
         AND (? = '' OR occurred_at <= ?)`,
      row.id, generation, attempt, unknownAt, unknownAt,
    ).toArray()[0];
    const attemptStartedAt = row.main_delivery_in_flight_at || starts?.latest_at || "";
    const isoTimestamp = value => {
      if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(value)) return NaN;
      const parsed = Date.parse(value);
      return Number.isFinite(parsed) && new Date(parsed).toISOString() === value ? parsed : NaN;
    };
    const start = isoTimestamp(attemptStartedAt);
    const end = unknownAt ? isoTimestamp(unknownAt) : start;
    let window = null;
    let pendingPairs = [];
    if (Number.isSafeInteger(generation) && generation > 0 && Number.isSafeInteger(attempt) && attempt > 0 &&
        Number.isFinite(start) && Number.isFinite(end) && end >= start) {
      window = {
        timestamp: "receivedAt", from: new Date(start - 1_000).toISOString(),
        through: new Date(end + 10 * 60_000).toISOString(), limit: 32,
      };
      pendingPairs = this.sqlExec(
        `SELECT origin_message_id, discussion_message_id, received_at
         FROM pending_discussion_forwards
         WHERE received_at >= ? AND received_at <= ?
         ORDER BY received_at DESC, origin_message_id DESC LIMIT 32`,
        window.from, window.through,
      ).toArray().map(pair => ({
        originMessageId: pair.origin_message_id, discussionMessageId: pair.discussion_message_id,
        receivedAt: pair.received_at,
      }));
    }
    return {
      target: "main", operation: "delivery", generation, attempt, attemptStartedAt, unknownAt,
      earliestAttemptStartedAt: starts?.earliest_at || "",
      timeline: summarizeDeliveryTimeline(timeline, 50), window, pendingPairs,
      scope: "Pending pairs are filtered by receipt arrival time (receivedAt). They do not prove original post time or offer identity and are not associated automatically.",
    };
  }

  async getInventory(limit = 48) {
    const boundedLimit = Math.min(300, Math.max(1, Number(limit || 48)));
    return this.sqlExec(
      `SELECT id, link, preview_title, title, category, status, detail_quality,
              length(description) AS description_length, detail_error,
              detail_repair_attempts, detail_repair_error, detail_repaired_at,
              first_seen_at, decision_at, would_send_main, would_send_canal2,
              discard_reason, sold_out_at, main_sent_at, canal2_sent_at,
              delivery_unknown_at, delivery_unknown_target,
              main_message_id, canal2_message_id,
              main_delivery_error, canal2_delivery_error,
              comment_sent_at, comment_chunks_sent, comment_delivery_error,
              main_sold_out_synced_at, canal2_sold_out_synced_at,
              main_sold_out_attempts, main_sold_out_error,
              canal2_sold_out_attempts, canal2_sold_out_error,
              COALESCE(tp.next_at, '') AS ticket_probe_next_at,
              COALESCE(tp.last_at, '') AS ticket_probe_last_at,
              COALESCE(tp.last_result, '') AS ticket_probe_last_result,
              COALESCE(tp.gone_count, 0) AS ticket_probe_gone_count,
              COALESCE(tp.attempts, 0) AS ticket_probe_attempts
       FROM offers AS o
       LEFT JOIN ticket_probe_state AS tp ON tp.offer_id = o.id
       ORDER BY first_seen_at DESC, id ASC
       LIMIT ?`,
      boundedLimit,
    ).toArray().map((row) => ({
      ...rowToPublicDecision(row),
      deliveryTimeline: this.deliveryTimelineForOffer(row.id),
    }));
  }

  getIdentityDiagnostics() {
    const rows = this.sqlExec(
      `SELECT id, link, status, main_sent_at, canal2_sent_at
       FROM offers
       WHERE status <> 'discarded'
       ORDER BY first_seen_at ASC`,
    ).toArray();
    const groups = new Map();
    for (const row of rows) {
      const sourceKey = offerSourceKey(row.link);
      if (!sourceKey) continue;
      const group = groups.get(sourceKey) || [];
      group.push({
        id: row.id,
        status: row.status,
        mainSent: Boolean(row.main_sent_at),
        canal2Sent: Boolean(row.canal2_sent_at),
      });
      groups.set(sourceKey, group);
    }
    const aliases = [...groups.entries()]
      .filter(([, group]) => group.length > 1)
      .map(([sourceKey, group]) => ({ sourceKey, offers: group }));
    return {
      tracked: rows.length,
      aliasGroups: aliases.length,
      aliases,
    };
  }

  repairIdentityAliases() {
    const reconciled = this.reconcileIdentityAliases();
    return {
      ok: true,
      reconciled,
      diagnostics: this.getIdentityDiagnostics(),
    };
  }
}

export class UolTelegramMaintenance extends DurableObject {
  maintenanceIntervalMs() {
    return envNumber(
      this.env,
      "MAINTENANCE_INTERVAL_SECONDS",
      60,
      10,
      3_600,
    ) * 1_000;
  }

  async ensureAlarm() {
    const interval = this.maintenanceIntervalMs();
    const now = Date.now();
    let alarm = await this.ctx.storage.getAlarm();
    if (alarm == null || alarm < now - interval * 2) {
      alarm = now + interval;
      await this.ctx.storage.setAlarm(alarm);
    }
    return new Date(alarm).toISOString();
  }

  async requestImmediate() {
    const target = Date.now() + 250;
    const alarm = await this.ctx.storage.getAlarm();
    if (alarm == null || alarm > target) await this.ctx.storage.setAlarm(target);
    return new Date(alarm == null || alarm > target ? target : alarm).toISOString();
  }

  async getStatus() {
    const alarm = await this.ctx.storage.getAlarm();
    return {
      ok: true,
      alarmScheduledAt: alarm == null ? "" : new Date(alarm).toISOString(),
      intervalSeconds: this.maintenanceIntervalMs() / 1_000,
    };
  }

  async alarm() {
    await this.ctx.storage.deleteAlarm();
    logEvent("info", "uol_telegram_maintenance_coordinator_retired", {});
  }
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    try {
      if (request.method === "GET" && url.pathname === "/livez") {
        return Response.json({
          ok: true,
          worker: "uol-telegram-shadow-pilot",
          versionId: String(env.WORKER_VERSION?.id || ""),
        }, {
          headers: {
            "Cache-Control": "public, max-age=30",
            "X-Robots-Tag": "noindex, nofollow",
          },
        });
      }
      if (url.pathname === "/catalog") {
        return serveCatalog(request, { versionId: env.WORKER_VERSION?.id,
          getCatalog: () => env.UOL_TELEGRAM_SHADOW.getByName(INSTANCE_NAME).getPublicCatalog(),
          cache: caches.default, waitUntil: task => ctx.waitUntil(task) });
      }
      if (url.pathname === "/catalog/availability-events") {
        return serveAvailabilityEvents(request, { getEvents: cursor =>
          env.UOL_TELEGRAM_SHADOW.getByName(INSTANCE_NAME).getAvailabilityEvents(cursor) });
      }
      const stub = env.UOL_TELEGRAM_SHADOW.getByName(INSTANCE_NAME);
      if (url.pathname.startsWith("/hunter-access/")) {
        const action = url.pathname.slice("/hunter-access/".length);
        const admin = action === "admin-devices" || action === "admin-decision";
        const operation = admin ? action.slice(6) : action;
        if (!["request", "status", "config", "account-config", "devices", "decision"].includes(operation) ||
            (admin && !["devices", "decision"].includes(operation))) return jsonResponse({ ok: false, error: "not_found" }, 404);
        const expected = ["request", "decision"].includes(operation) ? "POST" : "GET";
        if (request.method !== expected) return jsonResponse({ ok: false, error: "method_not_allowed" }, 405);
        if (admin && !(await isAuthorized(request, env))) return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        const proof = admin ? null : await hunterAccessProof(request);
        if (!admin && !proof) return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        try {
          if (expected === "POST" && !/^application\/json(?:\s*;|$)/i.test(request.headers.get("Content-Type") || "")) return jsonResponse({ ok: false, error: "content_type_invalid" }, 415);
          const body = expected === "POST" ? await readRequestJson(request, 2048)
            : operation === "account-config" ? url.searchParams.get("account") : null;
          return jsonResponse(await stub.hunterAccessAction(operation, proof, body, admin), operation === "request" ? 202 : 200);
        } catch (error) {
          const failure = hunterAccessFailure(error);
          return jsonResponse({ ok: false, error: failure.error }, failure.status);
        }
      }
      if (url.pathname === "/instagram-accounts" || url.pathname === "/instagram-accounts/session") {
        const submit = url.pathname.endsWith("/session");
        if (request.method !== (submit ? "POST" : "GET")) return jsonResponse({ ok: false, error: "method_not_allowed" }, 405);
        const proof = await hunterAccessProof(request);
        if (!proof) return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        try {
          if (submit && !/^application\/json(?:\s*;|$)/i.test(request.headers.get("Content-Type") || "")) return jsonResponse({ ok: false, error: "content_type_invalid" }, 415);
          return jsonResponse(await stub.instagramAccountsAction(proof,
            submit ? await readRequestJson(request, RELOGIN_BODY_LIMIT) : null), submit ? 202 : 200);
        } catch (error) {
          const code = String(error?.message || "");
          if (/^instagram_relogin_[a-z_]+$/.test(code)) return jsonResponse({ ok: false, error: code },
            code === "instagram_relogin_account_unknown" ? 409 : 400);
          const failure = hunterAccessFailure(error);
          return jsonResponse({ ok: false, error: failure.error }, failure.status);
        }
      }
      if (url.pathname === "/instagram-relogin") {
        if (!["GET", "POST"].includes(request.method)) return jsonResponse({ ok: false, error: "method_not_allowed" }, 405);
        const expected = String(env.INSTAGRAM_STORY_INGEST_TOKEN || "").trim();
        const authorization = request.headers.get("Authorization") || "";
        const supplied = authorization.startsWith("Bearer ") ? authorization.slice(7) : "";
        if (!expected || !supplied || supplied.length > 4_096 || !(await constantTimeEqual(expected, supplied))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        try {
          return jsonResponse(await stub.instagramReloginMonitor(
            request.method === "POST" ? await readRequestJson(request, 1024) : null));
        } catch (error) {
          const code = String(error?.message || "");
          return jsonResponse({ ok: false, error: /^instagram_relogin_[a-z_]+$/.test(code) ? code : "instagram_relogin_unavailable" },
            code === "instagram_relogin_result_invalid" ? 400 : 503);
        }
      }
      if (url.pathname === "/hunter-intake" || url.pathname === "/hunter-intake-status") {
        let clientId = "";
        const proof = await hunterAccessProof(request);
        if (proof) {
          try { clientId = await stub.hunterAccessAction("authenticate", proof); }
          catch (error) {
            const failure = hunterAccessFailure(error);
            return jsonResponse({ ok: false, error: failure.error }, failure.status);
          }
        }
        if (!clientId) return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        const allowedMethod = url.pathname === "/hunter-intake" ? "POST" : "GET";
        if (request.method !== allowedMethod) return jsonResponse({ ok: false, error: "method_not_allowed" }, 405);
        try {
          return jsonResponse(allowedMethod === "POST"
            ? await stub.recordHunterIntake(await readHunterIntakeJson(request), clientId, proof)
            : await stub.getHunterIntakeStatus(clientId, url.searchParams.get("eventId") || ""),
          allowedMethod === "POST" ? 202 : 200);
        } catch (error) {
          const failure = publicHunterError(error);
          return jsonResponse({ ok: false, error: failure.error }, failure.httpStatus);
        }
      }
      if (request.method === "POST" && url.pathname === "/ingest-storage-usage") {
        const expected = String(env.STORAGE_USAGE_INGEST_TOKEN || "").trim();
        const authorization = request.headers.get("Authorization") || "";
        const supplied = authorization.startsWith("Bearer ") ? authorization.slice(7) : "";
        if (!expected || !supplied || supplied.length > 4_096 || !(await constantTimeEqual(expected, supplied))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        try {
          if (Number(request.headers.get("content-length") || 0) > 4_096) throw new Error("storage_usage_invalid");
          const reader = request.body?.getReader();
          if (!reader) throw new Error("storage_usage_invalid");
          const chunks = [];
          let bytes = 0;
          try {
            while (true) {
              const { done, value } = await reader.read();
              if (done) break;
              bytes += value.byteLength;
              if (bytes > 4_096) { await reader.cancel(); throw new Error("storage_usage_invalid"); }
              chunks.push(value);
            }
          } finally { reader.releaseLock(); }
          const body = new Uint8Array(bytes);
          let offset = 0;
          for (const chunk of chunks) { body.set(chunk, offset); offset += chunk.byteLength; }
          let payload;
          try { payload = JSON.parse(new TextDecoder().decode(body)); }
          catch { throw new Error("storage_usage_invalid"); }
          return jsonResponse(await stub.ingestStorageUsage(payload));
        } catch (error) {
          const code = String(error?.message || "");
          return jsonResponse({ ok: false, error: code.startsWith("storage_usage_") ? code : "storage_usage_unconfirmed" },
            code === "storage_usage_out_of_order" ? 409 : code === "storage_usage_invalid" ? 400 : 503);
        }
      }
      if (request.method === "POST" && url.pathname === "/instagram-wake") {
        const clientId = await authenticateWake(request, env);
        if (!clientId) return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        try {
          const payload = await readRequestJson(request, WAKE_BODY_LIMIT);
          return jsonResponse(await stub.recordInstagramWake(payload, clientId), 202);
        } catch (error) {
          const code = String(error?.message || "");
          const status = Number(error?.httpStatus || error?.inputStatus ||
            (code === "instagram_wake_identity_conflict" ? 409 :
              ["instagram_wake_rate_limit", "instagram_wake_capacity"].includes(code) ? 429 :
                code === "instagram_wake_state_invalid" ? 503 : 400));
          return jsonResponse({ ok: false, error: /^instagram_wake_[a-z_]+$/.test(error?.message || "")
            ? error.message : status === 413 ? "body_too_large" : "instagram_wake_invalid" }, status);
        }
      }
      if (request.method === "GET" && url.pathname === "/instagram-wake-status") {
        const expected = String(env.INSTAGRAM_STORY_INGEST_TOKEN || "");
        const authorization = request.headers.get("Authorization") || "";
        const supplied = authorization.startsWith("Bearer ") ? authorization.slice(7) : "";
        if (!expected || !supplied || supplied.length > 4096 || !(await constantTimeEqual(expected, supplied))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        return jsonResponse(await stub.getInstagramWakeStatus());
      }
      if ((request.method === "POST" && url.pathname === "/ingest-instagram-story") ||
          (request.method === "POST" && url.pathname === "/instagram-monitor-heartbeat") ||
          (request.method === "GET" && url.pathname === "/instagram-story-status")) {
        const expected = String(env.INSTAGRAM_STORY_INGEST_TOKEN || "").trim();
        const authorization = request.headers.get("Authorization") || "";
        const supplied = authorization.startsWith("Bearer ") ? authorization.slice(7) : "";
        if (!expected || !supplied || supplied.length > 4_096 ||
            !(await constantTimeEqual(expected, supplied))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        try {
          return jsonResponse(request.method === "POST"
            ? url.pathname === "/instagram-monitor-heartbeat"
              ? await stub.recordInstagramMonitorHeartbeat(await readInstagramStoryJson(request))
              : await stub.ingestInstagramStory(await readInstagramStoryJson(request))
            : await stub.getInstagramStoryStatus(url.searchParams.get("storyId") || "", url.searchParams.get("limit") || 20));
        } catch (error) {
          if (error?.instagramInput || /^instagram_[a-z_]+$/.test(String(error?.message || ""))) {
            const code = String(error.message);
            // RPC preserves Error.message; custom properties need not cross the boundary.
            const status = ["instagram_story_daily_limit", "instagram_story_capacity_reached"].includes(code)
              ? 429 : code === "instagram_story_expired" ? 410
                : code === "instagram_story_identity_conflict" ? 409 : Number(error?.httpStatus || 400);
            return jsonResponse({ ok: false, error: code }, status);
          }
          // Do not log upstream response descriptions or private signed image URLs.
          return jsonResponse({ ok: false, error: "instagram_ingest_unconfirmed" }, 503);
        }
      }
      if (request.method === "GET" && url.pathname === "/offers") {
        const requestedLimit = Number(url.searchParams.get("limit") || 4);
        const limit = Number.isFinite(requestedLimit)
          ? Math.min(12, Math.max(1, Math.floor(requestedLimit)))
          : 4;
        const normalizedUrl = new URL("/offers", url.origin);
        normalizedUrl.searchParams.set("limit", String(limit));
        const cacheKey = new Request(normalizedUrl.href, { method: "GET" });
        const cached = await caches.default.match(cacheKey);
        if (cached) {
          if (request.headers.get("If-None-Match") === cached.headers.get("ETag")) {
            return new Response(null, {
              status: 304,
              headers: { ETag: cached.headers.get("ETag") || "" },
            });
          }
          return cached;
        }
        const payload = await stub.getPublicOffers(limit);
        const etagBytes = await crypto.subtle.digest(
          "SHA-256",
          new TextEncoder().encode(JSON.stringify(payload)),
        );
        const etag = `"${[...new Uint8Array(etagBytes)]
          .slice(0, 12)
          .map((byte) => byte.toString(16).padStart(2, "0"))
          .join("")}"`;
        if (request.headers.get("If-None-Match") === etag) {
          return new Response(null, { status: 304, headers: { ETag: etag } });
        }
        const response = Response.json(payload, {
          headers: {
            "Cache-Control": "public, max-age=30, stale-while-revalidate=120",
            ETag: etag,
            "X-Robots-Tag": "noindex, nofollow",
          },
        });
        ctx.waitUntil(caches.default.put(cacheKey, response.clone()));
        return response;
      }
      if (request.method === "GET" && url.pathname === "/stories") {
        const payload = await stub.getPublicStories(url.searchParams.get("limit") || 10);
        return Response.json(payload, {
          headers: {
            "Cache-Control": "public, max-age=15, stale-while-revalidate=60",
            "Access-Control-Allow-Origin": "*",
            "X-Robots-Tag": "noindex, nofollow",
          },
        });
      }
      if (request.method === "POST" && url.pathname === "/telegram-webhook") {
        const expected = String(env.TELEGRAM_WEBHOOK_SECRET || "").trim();
        const supplied = request.headers.get("X-Telegram-Bot-Api-Secret-Token") || "";
        if (!expected || !(await constantTimeEqual(expected, supplied))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        return jsonResponse(await stub.handleTelegramUpdate(await readRequestJson(request, 1024 * 1024)));
      }
      if (
        request.method === "GET" &&
        (url.pathname === "/health" || url.pathname === "/readyz")
      ) {
        await stub.ensureAlarm();
        const versionId = String(env.WORKER_VERSION?.id || "");
        const now = Date.now();
        let readiness = publicReadinessCache.versionId === versionId &&
          publicReadinessCache.expiresAt > now
          ? publicReadinessCache.payload
          : null;
        if (!readiness) {
          readiness = await stub.getReadiness();
          publicReadinessCache = {
            versionId,
            expiresAt: now + PUBLIC_READINESS_CACHE_TTL_MS,
            payload: readiness,
          };
        }
        return jsonResponse(readiness, readiness.ok ? 200 : 503);
      }
      if (request.method === "GET" && url.pathname === "/dashboard") {
        if (!(await isDashboardAuthorized(request, env))) return dashboardUnauthorized();
        return new Response(renderDashboard(await stub.getHealth()), {
          headers: {
            "Content-Type": "text/html; charset=UTF-8",
            "Cache-Control": "no-store",
            "X-Robots-Tag": "noindex, nofollow",
            "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'",
          },
        });
      }
      if (request.method === "GET" && url.pathname === "/dashboard.json") {
        if (!(await isDashboardAuthorized(request, env))) return dashboardUnauthorized();
        return jsonResponse(await stub.getHealth());
      }
      if (request.method === "POST" && url.pathname === "/run") {
        if (!(await isAuthorized(request, env))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        await readRequestJson(request, 16 * 1024, true);
        return jsonResponse(await stub.runNow());
      }
      if (request.method === "POST" && url.pathname === "/ops-notify-test") {
        if (!(await isAuthorized(request, env))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        await readRequestJson(request, 16 * 1024, true);
        return jsonResponse(await stub.sendOperationalTest());
      }
      if (request.method === "POST" && url.pathname === "/maintenance") {
        if (!(await isAuthorized(request, env))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        await readRequestJson(request, 16 * 1024, true);
        return jsonResponse(await stub.runMaintenanceTick("manual"));
      }
      if (request.method === "GET" && url.pathname === "/maintenance-status") {
        if (!(await isAuthorized(request, env))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        return jsonResponse({
          ok: true,
          alarmScheduledAt: await stub.ensureMaintenanceAlarm(false),
          intervalSeconds: envNumber(env, "MAINTENANCE_INTERVAL_SECONDS", 60, 10, 3_600),
          scheduler: "primary_alarm",
        });
      }
      if (request.method === "POST" && url.pathname === "/mode") {
        if (!(await isAuthorized(request, env))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        return operatorActionResponse(async () => {
          const body = await readOperatorJson(request);
          return stub.setDeliveryMode(body?.mode);
        });
      }
      if (request.method === "POST" && url.pathname === "/requeue-delivery") {
        if (!(await isAuthorized(request, env))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        return operatorActionResponse(async () => {
          const body = await readOperatorJson(request);
          return stub.requeueDelivery(body?.id, body?.target);
        });
      }
      if (request.method === "POST" && url.pathname === "/resolve-delivery") {
        if (!(await isAuthorized(request, env))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        return operatorActionResponse(async () => {
          const body = await readOperatorJson(request);
          return stub.resolveDeliveryUnknown(
            body?.id,
            body?.target,
            body?.outcome,
            {
              messageId: body?.messageId,
              messageKind: body?.messageKind,
              messageIds: body?.messageIds,
              evidenceReference: body?.evidenceReference,
              expectedGeneration: body?.expectedGeneration,
              expectedAttempt: body?.expectedAttempt,
              expectedUnknownAt: body?.expectedUnknownAt,
              expectedIncidentLastDetectedAt: body?.expectedIncidentLastDetectedAt,
            },
          );
        });
      }
      if (request.method === "GET" && url.pathname === "/decisions") {
        if (!(await isAuthorized(request, env))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        return jsonResponse({
          ok: true,
          decisions: await stub.getDecisions(url.searchParams.get("limit")),
        });
      }
      if (request.method === "GET" && url.pathname === "/inventory") {
        if (!(await isAuthorized(request, env))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        if (url.searchParams.has("id")) {
          const id = String(url.searchParams.get("id") || "").trim();
          if (!id || id.length > 200) return jsonResponse({ ok: false, error: "invalid_id" }, 400);
          const offer = await stub.getInventoryById(id, { receipts: url.searchParams.get("receipts") === "true" });
          return offer ? jsonResponse({ ok: true, offer }) :
            jsonResponse({ ok: false, error: "delivery_offer_not_found" }, 404);
        }
        return jsonResponse({
          ok: true,
          inventory: await stub.getInventory(url.searchParams.get("limit")),
        });
      }
      if (request.method === "GET" && url.pathname === "/release-debt") {
        if (!(await isAuthorized(request, env))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        return jsonResponse(await stub.getReleaseDebt());
      }
      if (request.method === "GET" && url.pathname === "/identity-diagnostics") {
        if (!(await isAuthorized(request, env))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        return jsonResponse({
          ok: true,
          diagnostics: await stub.getIdentityDiagnostics(),
        });
      }
      if (request.method === "POST" && url.pathname === "/repair-identities") {
        if (!(await isAuthorized(request, env))) {
          return jsonResponse({ ok: false, error: "unauthorized" }, 401);
        }
        await readRequestJson(request, 16 * 1024, true);
        return jsonResponse(await stub.repairIdentityAliases());
      }
      return jsonResponse({ ok: false, error: "not_found" }, 404);
    } catch (error) {
      if (error?.inputStatus) return jsonResponse({ ok: false, error: sanitizeError(error) }, error.inputStatus);
      logEvent("error", "uol_telegram_shadow_request_failed", {
        path: url.pathname,
        method: request.method,
        error: sanitizeError(error),
      });
      return jsonResponse({ ok: false, error: "internal_error" }, 500);
    }
  },
};
