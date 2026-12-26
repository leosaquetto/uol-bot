// The owner renews a fallen Instagram account from the phone (24/12/2026). The phone's
// login cookies wait here only until the Oracle monitor reads them, tests them and answers.
export const RELOGIN_KEY = "instagram_relogin_v1";
export const RELOGIN_BODY_LIMIT = 8192;
export const RELOGIN_TTL_MS = 30 * 60000;
const ACCOUNT = /^[a-z]$/;
const ID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const COOKIE_NAMES = new Set(["sessionid", "csrftoken", "ds_user_id", "mid", "ig_did", "rur", "datr", "ig_nrcb", "ps_l", "ps_n", "wd", "dpr"]);
const ERRORS = new Set(["", "expired", "different_account", "same_account", "not_logged_in", "login_refused",
  "read_inconclusive", "rate_limited", "install_failed"]);
export const reloginError = (code, status = 400) => Object.assign(new Error("instagram_relogin_" + code), { httpStatus: status });

function cleanCookies(value) {
  if (!Array.isArray(value) || !value.length || value.length > 16) throw reloginError("cookies_invalid");
  const kept = new Map();
  for (const cookie of value) {
    if (!cookie || !COOKIE_NAMES.has(cookie.name)) continue;
    if (typeof cookie.value !== "string" || !cookie.value || cookie.value.length > 1024 ||
        /[\u0000-\u0020\u007f;]/.test(cookie.value)) throw reloginError("cookies_invalid");
    const expires = Number.isFinite(cookie.expires) && cookie.expires > 0 ? Math.floor(cookie.expires) : null;
    kept.set(cookie.name, { name: cookie.name, value: cookie.value, domain: ".instagram.com", path: "/",
      secure: true, httpOnly: cookie.httpOnly === true, expires });
  }
  if (!kept.has("sessionid") || !/^[0-9]{1,24}$/.test(kept.get("ds_user_id")?.value || "")) throw reloginError("not_logged_in");
  return [...kept.values()];
}

export class InstagramRelogin {
  constructor({ read, write, now = Date.now }) { Object.assign(this, { read, write, now }); }
  load() {
    try {
      const state = JSON.parse(this.read(RELOGIN_KEY) || "");
      if (state?.version === 1) return state;
    } catch { /* first use */ }
    return { version: 1, accounts: {}, requests: {} };
  }
  save(state) { this.write(RELOGIN_KEY, JSON.stringify(state)); }

  // Writes only when something the screen shows has changed.
  recordAccounts(accounts) {
    if (!accounts || typeof accounts !== "object") return;
    const clean = {};
    for (const [account, value] of Object.entries(accounts).slice(0, 2)) {
      if (!ACCOUNT.test(account)) continue;
      const success = Date.parse(value?.lastSuccessAt || "");
      clean[account] = { loggedOut: value?.loggedOut === true,
        lastSuccessAt: Number.isFinite(success) ? new Date(success).toISOString() : "" };
    }
    const state = this.load();
    if (!Object.keys(clean).length || JSON.stringify(state.accounts) === JSON.stringify(clean)) return;
    state.accounts = clean;
    this.save(state);
  }

  // Never returns cookie values.
  overview() {
    const state = this.load();
    return { ok: true, accounts: Object.keys(state.accounts).sort().map(account => {
      const request = state.requests[account];
      const expired = request?.status === "pending" && this.now() - request.at > RELOGIN_TTL_MS;
      return { account, ...state.accounts[account], request: request
        ? { status: expired ? "failed" : request.status, error: expired ? "expired" : request.error,
            at: new Date(request.at).toISOString() } : null };
    }) };
  }

  submit(body) {
    if (!ACCOUNT.test(body?.account || "")) throw reloginError("account_invalid");
    const state = this.load();
    if (!state.accounts[body.account]) throw reloginError("account_unknown", 409);
    state.requests[body.account] = { id: crypto.randomUUID(), status: "pending", error: "", at: this.now(),
      cookies: cleanCookies(body.cookies) };
    this.save(state);
    return this.overview();
  }

  // For the Oracle monitor: one waiting login at a time. Old cookies are erased here.
  next() {
    const state = this.load();
    let found = null, changed = false;
    for (const [account, request] of Object.entries(state.requests)) {
      if (request.status !== "pending") continue;
      if (this.now() - request.at > RELOGIN_TTL_MS) {
        state.requests[account] = { id: request.id, status: "failed", error: "expired", at: request.at };
        changed = true;
      } else found ||= { id: request.id, account, cookies: request.cookies };
    }
    if (changed) this.save(state);
    return { ok: true, request: found };
  }

  complete(body) {
    if (!ID.test(body?.id || "") || typeof body.ok !== "boolean" || !ERRORS.has(body.error || "")) throw reloginError("result_invalid");
    const state = this.load();
    const entry = Object.entries(state.requests).find(([, request]) => request.id === body.id);
    if (!entry || entry[1].status !== "pending") return { ok: true, recorded: false };
    const [account, request] = entry;
    state.requests[account] = { id: request.id, status: body.ok ? "done" : "failed",
      error: body.ok ? "" : body.error || "install_failed", at: request.at };
    if (body.ok && state.accounts[account]) state.accounts[account] = { loggedOut: false, lastSuccessAt: new Date(this.now()).toISOString() };
    this.save(state);
    return { ok: true, recorded: true };
  }
}
