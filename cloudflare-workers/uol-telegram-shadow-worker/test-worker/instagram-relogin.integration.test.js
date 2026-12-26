import { env, exports } from "cloudflare:workers";
import { runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";

const base = "https://worker.test";
const token = id => `h1.${id}.${"a".repeat(64)}`;
const call = (path, credential, body) => exports.default.fetch(base + path, {
  method: body === undefined ? "GET" : "POST",
  headers: { Authorization: `Bearer ${credential}`, "Content-Type": "application/json" },
  ...(body === undefined ? {} : { body: JSON.stringify(body) }),
});
const cookies = [{ name: "sessionid", value: "synthetic-phone-session" }, { name: "ds_user_id", value: "101" }];
const stub = () => env.UOL_TELEGRAM_SHADOW.getByName("clube-uol-global-monitor");

async function approve(id, role) {
  const requested = await (await call("/hunter-access/request", token(id), { label: id })).json();
  await call("/hunter-access/admin-decision", "vitest-admin-token-not-a-secret",
    { deviceId: id, decision: "approve", code: requested.code, role });
}

describe("Instagram relogin from the owner's phone", () => {
  it("keeps cookies only until the monitor answers and never shows them to the phone", async () => {
    await runInDurableObject(stub(), instance => {
      instance.storageUsageSnapshot = () => ({ maintenanceAllowed: true });
    });
    const owner = `owner-${crypto.randomUUID().slice(0, 8)}`, member = `member-${crypto.randomUUID().slice(0, 8)}`;
    await approve(owner, "owner");
    await approve(member, "member");
    expect((await call("/instagram-accounts", token(member))).status).toBe(403);
    expect((await call("/instagram-accounts/session", token(member), { account: "a", cookies })).status).toBe(403);
    expect((await call("/instagram-relogin", token(owner))).status).toBe(401);

    const early = await call("/instagram-accounts/session", token(owner), { account: "a", cookies });
    expect(early.status).toBe(409);
    await runInDurableObject(stub(), instance => instance.instagramRelogin.recordAccounts(
      { a: { loggedOut: true, lastSuccessAt: "2026-12-24T10:00:00+00:00" } }));

    const sent = await call("/instagram-accounts/session", token(owner), { account: "a", cookies });
    expect(sent.status).toBe(202);
    const sentText = await sent.text();
    expect(sentText).not.toContain("synthetic-phone-session");
    expect(JSON.parse(sentText).accounts[0]).toMatchObject({ account: "a", loggedOut: true, request: { status: "pending" } });

    const monitor = env.INSTAGRAM_STORY_INGEST_TOKEN = "vitest-ingest-token-not-a-secret";
    const next = await (await call("/instagram-relogin", monitor)).json();
    expect(next.request.cookies.map(c => c.name)).toEqual(["sessionid", "ds_user_id"]);
    expect((await call("/instagram-relogin", monitor, { id: next.request.id, ok: true, error: "" })).status).toBe(200);
    expect((await (await call("/instagram-relogin", monitor)).json()).request).toBeNull();
    await runInDurableObject(stub(), instance => {
      expect(instance.metadataValue("instagram_relogin_v1")).not.toContain("synthetic-phone-session");
    });
    const after = await (await call("/instagram-accounts", token(owner))).json();
    expect(after.accounts[0]).toMatchObject({ loggedOut: false, request: { status: "done" } });
  });
});
