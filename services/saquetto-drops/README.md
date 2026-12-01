# Saquetto Drops

Push-only X ingestion through a lightweight WebSocket receiver and a private
Baileys sender. On Oracle, `../beeper-preview-gateway` is the production facade
with `GATEWAY_DELIVERY_TRANSPORT=baileys`; new messages use this service's single
WhatsApp session. Existing gateway routes and consumer contracts remain in place.

## Current Oracle runtime — 2026-10-14

The replacement WhatsApp account is connected, dispatch is unpaused and
`DROPS_PILOT=0`. Gateway readiness returned HTTP 200. Live membership/publication
checks passed for five current groups; the original personal contact was verified
writable.
Destination aliases, JIDs, idempotency keys and tokens were preserved; the new
session and all 347 existing job identities survived restart.

One real gateway group delivery reached `confirmed` with a `participant_receipt`
before the ntfy correction. Seven gateway tests, six ntfy tests and syntax checks
passed on Oracle Node 22. Current iPhone UI behavior and a real ntfy notification
remain unverified; that group receipt does not prove either.

### Lover Tour notification audit — 2026-10-14

Read-only Oracle inspection found 60 historical automatic Lover Tour jobs in
the `confirmed` state, but no push for its current two sources in the last seven
days. The dedicated X account was no longer following `updateswiftbr`, despite
a public post on 14 October. With explicit user approval, following and post
notifications were restored and verified in the profile UI. `taylorswift13` was
already followed with notifications enabled. The route still accepts only posts
and quotes from those two sources. No old post was replayed; the next eligible
real push and its Oracle-to-group receipt remain the recovery proof to collect.

## September pilot history

The following rollout notes describe the earlier pilot. For the current transport
and sender state, use the Oracle snapshot above. Gates without newer evidence
remain pending; an active transport does not prove them.

The first implementation stage includes configuration/rules, direct Web Push
receipt/decryption (and an optional CDP adapter), strict post-link resolution,
post extraction, simulation, SQLite queue,
crash-safe ambiguous-send handling, SQLite Baileys credentials, sender and private
operations API. All gates are false; `dryRun` and `paused` are true by default.

**At the initial pilot boundary, runtime evidence was pending for:** routing a
real notification from the three configured sources, reply/quote classification
across real samples, sustained combined capacity,
channel publication and downstream cutover. Own-DM visual acceptance and a
Lover Tour participant delivery receipt have passed their bounded pilot.
`observerConnected` means the receiver handshake completed, not that every X post
will produce a notification. Synthetic pushes do not prove X push delivery.

The browser-based Oracle trial failed capacity and remains stopped. The subsequent
direct Web Push trial registered successfully with X, received/decrypted real
notifications, reconnected after restart, and fetched a notified post on Oracle.
The initial automatic flow was activated on 2026-09-24 at 21:16:13 UTC (18:16:13
São Paulo), at the user's request to start operating. It accepts only new own
posts/quotes from the three configured sources to Lover Tour; replies/reposts,
old posts, other sources and unused saved destinations remain excluded. All
tests stay restricted to self. The first eligible automatic push/send is pending.
A thread heartbeat checks existing state hourly for the first 72 hours; it never
polls X or generates test messages. Observation ends on 2026-09-27 at 21:16:13 UTC.

An additional route was enabled on 2026-09-24 at the user's request:
`miley` and `tudomiley` own posts/quotes → `bass-persuades`. Both accounts have
post notifications enabled on the dedicated X account; the destination's live
membership/permission was verified. No test messages or historical replay were
used. The original three-account Lover Tour route remains in place. Both routes
exclude replies and reposts and use the same approved preview and dispatch delay.

Also enabled on 2026-09-24: `evawebsite`, `evanescence`, `amyleeev` and `gamesofev`
own posts/quotes → `ev-sanctuary`, with the same exclusions and appearance.
All four accounts have post notifications enabled. The private configuration now
contains three routes; no test messages were sent when adding either new route.

The integrated receiver runs with WhatsApp paired; its credentials
survived service restarts without another QR. Eleven requested destinations are
privately mapped and verified; the three approved groups are referenced by rules.
An explicit self-DM pilot reached the user's phone. Its first preview was rejected
for low resolution, small branding and avatar spacing; a corrected revision was
sent only to self and accepted by the user. A subsequent single Lover Tour test
received a participant delivery receipt. The user removed that out-of-scope sample
and clarified the permanent rule: **all tests go only to self**. Group test support
has been removed; the explicit self pilot is currently off.
The first sending sample peaked near 148 MiB (systemd memory.peak), left 397 MiB
available and kept the existing gateway at HTTP 200. This short sample does not
establish long-term stability or sustained combined capacity. Activation accepted
bounded readiness: zero OOM, more than 300 MiB available, no sustained intense
swap in normal samples, real pushes recovered across restarts, and a connected
receiver past its heartbeat interval. Long-term stability remains under observation.
See [PILOT_STATUS.md](PILOT_STATUS.md) for evidence and limits.

There is no scheduled timeline polling or automatic fallback. Timers renew local
WebSocket keepalive/reconnect, optional CDP recording, and persisted work only. An
unresolvable notification remains `pending_review`; it never selects the latest
post by guessing. The observed X push contains `data.type=tweet` and a relative
`data.uri`; only that URI identifies the post. Links in notification text cannot
redirect processing. Unsupported notification types and malformed encrypted data
remain pending for review. Full content is fetched only after the push.

Public x-web bootstrap records are parsed as syntax/literals with Acorn, never
executed. Author, reply/quote flags, full text, media frame and avatar come from
records linked to the exact post ID. Unsupported long-form notes/articles remain
pending rather than sending truncated text.

## Configuration

Copy `config.example.json` to `/etc/saquetto-drops/config.json` (0600, owned by the
service account). Source handles are lowercase. Destinations are private aliases
bound to verified WhatsApp identities. Never commit actual JIDs or credentials.

Every outbound path shares the WhatsApp receipt handler. Its first server
acknowledgement for the configured personal chat sends one best-effort ntfy
notification to `leo-saquetto-wpp-3054`; the body and “Abrir Conversa” action
open the current sender's conversation on the original recipient's phone.
Receipt matching keeps the original personal recipient. Enqueue alone does not
notify, and an ntfy failure does not change or retry the WhatsApp job.

Rules use literal, case/accent-insensitive `any`, `all`, and `none` terms against
the author's own text. Matching rules union their destination aliases. Quotes are
allowed; replies and reposts are excluded by the initial rules. Automatic sends
deduplicate by post ID plus actual JID. The manual stable endpoint still resends
on each invocation.

`operation.paused` stops dispatch; `dryRun` still records events and evaluates
rules without creating send jobs. An invalid reload retains the last valid
configuration. The CLI pause is persisted and wins over file reloads. Activating
requires every acceptance gate, verified destinations referenced by rules, an available observer,
connected WhatsApp and `dryRun:false`. The activation timestamp prevents sending
historical posts; resuming does not reset it.

Additional saved destinations do not create routes. The private registry can keep
labels, verification timestamps and alternate contact IDs alongside each primary
JID. Every actual send rechecks membership/permission. Name lookup is not repeated
at dispatch time, and registering a destination never sends a test to it.

```sh
npm ci
npm test
npm run drops -- validate config.example.json
DROPS_CONFIG=config.example.json npm run drops -- simulate post-fixture.json
```

Simulation input: `{ "author":"taylorswift13", "type":"post", "text":"new album" }`.
Types are `post`, `quote`, `reply`, `repost`. Simulation never sends.

## Oracle deployment

Use `/opt/saquetto-drops` alongside `/opt/beeper-preview-gateway`; the sender reuses
the stable thumbnail compositor. Do not move, duplicate or change its artwork.
Node >=22.13 is required. Chrome is needed only for the abandoned CDP trial, not
the direct receiver. Docker, PostgreSQL, Redis and paid APIs are not used. Install
npm dependencies on Linux, never copy macOS `node_modules`.

Private state lives in `/var/lib/saquetto-drops` (0700), including `drops.sqlite`,
its WAL, `browser/`, and `acceptance.private.json`. Run one writer per state
directory. The service lock refuses a second process. Baileys stores credential
and Signal-key batches in SQLite transactions; it does not import Beeper sessions.
Keep SQLite backups consistent (SQLite backup API or stopped writer), and stop
Chrome before copying its profile. Backups must remain outside the repository,
private and encrypted before leaving the host. Never restore an old Signal state
over a running session.

Environment in `/etc/saquetto-drops/service.env` (0600). The example defaults keep
WhatsApp disabled; the active Oracle deployment uses `DROPS_WHATSAPP=1`.

```text
DROPS_TOKEN=<random 32-byte hex secret>
DROPS_CONFIG=/etc/saquetto-drops/config.json
DROPS_DATA=/var/lib/saquetto-drops
DROPS_PORT=8788
DROPS_PUSH_TRANSPORT=webpush
DROPS_PUSH_REGISTRATION=/var/lib/saquetto-drops/webpush.private.json
DROPS_WHATSAPP=0
DROPS_PILOT=0
```

The administration API binds to localhost only; never expose its routes or CDP.
The active Oracle gateway adapter uses a separate `DROPS_GATEWAY_TOKEN` for
loopback `/v1/gateway/*` routes. `DROPS_GATEWAY_UOL`, `DROPS_GATEWAY_BUYTICKET`
and `DROPS_GATEWAY_SELF` name verified destinations in the configuration.
It uses the same queue and receipts; no second WhatsApp session is opened.
The preview gateway keeps its old ledger, including ambiguous records.
See `../beeper-preview-gateway/README.md` for the cutover and receipt contract.
Only the separately authenticated `/v1/whatsapp/*` namespace may be routed by
Caddy for the manual Shortcut (see `MANUAL_API.md`). CDP has full browser
access and must stay on loopback/SSH. Chrome keeps its sandbox enabled.
`DROPS_WHATSAPP=1` starts pairing; QR material is written only to the private
`pairing-qr.private.txt`, never logs. Enable only for an authorized WhatsApp session.
Each connection uses the current WhatsApp Web revision, read from `web.whatsapp.com/sw.js`
(10 s deadline, cached 6 h, read again after a `405`). The revision pinned by Baileys expires:
on 2026-12-01 it made WhatsApp reject every connection with `405` before any QR. A failed
read falls back to the last revision read, then to the pinned one; retries never stop.
A stable connection makes no extra requests; while every attempt is refused, the reconnect
pace caps it at about 300 reads a day.
Logout, replaced-connection and multidevice-mismatch events stop reconnect attempts
without deleting state. Generic errors, including Baileys' ambiguous `500`, retry
with the same saved credentials: at most eight reconnects, exponential delay with
jitter capped at 60 seconds, and a budget reset only after five minutes ready.
Exhaustion reports `reconnect_required`; it does not delete auth or request a QR.
The sender waits for WhatsApp's pending-notification signal and Baileys' persisted
sync checkpoint before treating a new socket as ready. A socket stuck synchronizing
for two minutes is closed before a retry, using the same reconnect budget. Only the
current socket can change connection state, and shutdown waits for socket cleanup.
Disconnect/retry logs contain only codes, flags, attempt counts and timing; the
credentials and Signal keys remain in the private SQLite database. This cannot
prevent WhatsApp from revoking a linked
device, which still requires a new pairing.

### Replacing the WhatsApp sender

Pause dispatch through `/v1/pause`, persist `operation.paused:true` in the private
configuration, and keep `DROPS_PILOT=0` before a restart. The persisted pause is
loaded after observer startup; the file pause also protects that startup window.
Stop the writer and take a consistent private backup before replacing only the
SQLite `auth` table, including all Signal keys. Preserve jobs, receipts, settings,
the activation timestamp, Web Push registration and the gateway ledger. Never
restore an older Signal state over a running session.

For QR pairing, `registered:false` is not proof of failure in Baileys 7.0.0-rc14.
Use the saved account identity and the application's `connected` state, which
requires pending-notification and sync checkpoints. A later `401` means that the
current saved login was rejected; a device still listed on the phone does not
prove a live server connection. Preserve the rejected session before a new link;
do not keep restarting it or guess the reason for rejection.

Before resuming, verify every routed group and the configured personal contact
with `/v1/destinations/verify` without sending a test. Saved `verified` flags and
old acceptance gates do not establish access for the new sender. Keep group JIDs,
aliases and idempotency keys unchanged. The legacy gateway route named `self`
pins a verified **contact recipient** through `DROPS_GATEWAY_SELF`; that recipient
can differ from the connected sender. Changing the sender must not redirect
personal messages to the new account. Keep retired BuyTicket consumers disabled.
The personal ntfy action opens the current sender's number so the original
recipient reaches the incoming conversation; receipt matching still uses the
unchanged recipient. No group receipt becomes a personal notification.

On 14/10/2026, the replacement account's membership and publication permission
were verified for the four existing groups requested by the user and the active
EV Sanctuary route. The original personal recipient was also verified. These
metadata checks sent no messages; they do not prove a new-account delivery.
The later gateway group receipt is recorded in the current runtime snapshot above.

Web Push registration contains a dedicated Mozilla UAID/channel, endpoint and
encryption keys (0600). It is independent of the in-app browser's subscription.
Only one receiver may use it at once. The Oracle receiver needs no X password or
session cookie. Subscription creation uses X's authenticated web notification
settings endpoint and the public VAPID key observed in X's client; it is not an
official X developer API and may change.

The WebSocket connects only to `push.services.mozilla.com`. It stores the complete
encrypted notification in SQLite with synchronous FULL durability before ACK.
Decryption supports authenticated `aesgcm` and `aes128gcm`; key logging is refused.
Reconnect presents the existing UAID/channel, never silently replaces them.
Changed identities or storage failure halt reception and require review. A
four-minute protocol heartbeat keeps the push connection alive without querying X.
`pushContinuity` replaces the CDP-only `recordingRenewal` acceptance gate. There is
no Chrome recording expiry in this transport; backend subscription validity and
event delivery still need ongoing observation.

The credential import tool stores the two-line download in the macOS Keychain
(`saquetto-drops-x`, account `automation`) and restricts the source file to 0600.
It does not put the password in argv, stdout or the Oracle configuration.

## Private API

All routes require `Authorization: Bearer <DROPS_TOKEN>`. Do not pass secrets as
command-line arguments; use the private environment file.

| Method/path | Result |
| --- | --- |
| `GET /v1/status` | Sanitized component states, gates and aggregate counts |
| `GET /v1/pending` | Up to 100 pending/ambiguous jobs and unresolved events, without content/JIDs |
| `GET /v1/messages/:id` | Local receipt state; not an assertion of delivery |
| `POST /v1/simulate` | Rule matches for a normalized post, no enqueue/send |
| `POST /v1/config/reload` | Validate and reload private configuration |
| `POST /v1/pause` | Persist pause immediately |
| `POST /v1/activate` | Refuse until the acceptance gates and configuration pass |
| `POST /v1/destinations/verify` | Verify a configured alias against live WhatsApp metadata without sending or returning JIDs |
| `POST /v1/pilot/verify` | Check an allowed pilot destination when the explicit pilot gate is enabled |
| `POST /v1/pilot/send` | Enqueue one persisted notified post for the explicitly enabled pilot, never an arbitrary URL/JID |

CLI wrappers: `status`, `pending`, `pause`, `reload`, `activate`. No unrestricted
message-send endpoint is exposed in this pilot.

`DROPS_PILOT=1` allows only an explicit `self` pilot while the normal automation
stays paused. It also requires real push/restart evidence and a connected account.
All group and other-contact test targets are rejected, even if their source would
match an active rule. Legacy queued group pilot jobs fail before preparation or
dispatch. There is no environment switch to bypass this restriction. After self
validation, destinations enter only the normal, rule-filtered delivery flow.
The send body is `{ "alias":"self", "eventId":"<persisted event hash>" }`.
An optional short `revision` identifies an explicitly requested visual correction;
repeating the same post/destination/revision returns the existing job. This does
not permit automatic retry of unknown sends or change normal deduplication.

The Baileys preview embeds a 1024px JPEG (quality 92, 4:4:4) as well as the uploaded
full-size image. The optional compositor settings enlarge the existing vector
badge and circular avatar, inset both by 5.5%, and increase the avatar shadow.
The shared compositor defaults remain unchanged for existing gateway consumers.

Delivery states: `queued`, `dispatching`, `accepted` (server acknowledgement only),
`confirmed` (recipient/participant receipt), `unknown`, `failed`. A local echo or
return from `sendMessage` never becomes confirmed. Restart during dispatch yields
`unknown`. Ambiguous sends are never re-enqueued automatically. Only a known
pre-dispatch failure can retry, at 30/60 seconds and at most three attempts.
Minimum dispatch interval is five seconds, persisted across restarts. Alerts
have a lower priority number than Drops jobs.

## Remaining gates

The gateway already uses Baileys on Oracle. The following runtime evidence and
retirement gates remain separate from that active transport selection.

1. Keep the Oracle browser stopped. Observe real notifications from the three
   configured sources and validate their routing and post type/full text.
2. Verify receiver continuity and notifications after integrated-service restart.
   Resolve unsupported notification contexts from actual payload evidence.
3. Measure receiver + gateway + Baileys together: no OOM, no sustained swap pressure,
   >=150 MiB available under normal load. Resource caps are safeguards, not proof.
4. Perform any further visual tests only in self DM. Validate Lover Tour delivery
   through the normal flow using eligible posts after activation. Resolve
   channels using `newsletterMetadata`, verify admin rights and publication with
   real readback. Channels currently fail closed with `channel_pilot_required`.
5. Preserve the active gateway contract: `/v1/send-x-post`, token, payload,
   original personal recipient and receipt-aware consumer behavior.
   Never label Baileys success `confirmed_by_whatsapp_bridge`.
6. Record evidence for the remaining runtime gates and sustained observation.
   Migrate other consumers separately; preserve their idempotency ledgers, alert
   destinations, and dormant monitor/payment state. Do not test purchases or PIX.
7. Retire the Beeper dependency only after every consumer is migrated and seven
   stable days have elapsed. Cancellation remains pending until then. Rollback
   affects future sends, never resends accepted/unknown jobs.

Active Baileys transport does not establish every remaining runtime gate or
Beeper retirement. Do not set acceptance booleans based solely on unit tests.
