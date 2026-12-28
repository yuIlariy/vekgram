Performance and Resource Budgets
================================

*A vekgram extension*

vekgram is tuned for two shapes of deployment that pull in opposite directions: one client
moving files as fast as the link allows, and fifteen clients sharing a 500 MiB host. The
things that make both work are worth knowing, because a few of them are tunable and the rest
explain why the defaults are what they are.


-----

Start-up and resident memory
----------------------------

``pyrogram.raw`` is the TL schema turned into Python: roughly three thousand modules, one
class each. vekgram imports them **on first use**, not all at once, because a client touches
a handful of them and a bot that only uses the high-level API touches almost none.

.. list-table::
    :header-rows: 1
    :widths: 40 20 20 20

    * - ``import vekgram``
      - RSS
      - modules
      - time
    * - importing the whole schema
      - 66.7 MiB
      - 4389
      - 3.1 s
    * - importing it on first use
      - 33.7 MiB
      - 1351
      - 1.0 s

Using two hundred raw constructors afterwards adds 2.3 MiB and 200 modules, so the cost
tracks what a program actually reaches for.

Nothing about this is visible in code: ``raw.types.Message``, ``from pyrogram.raw.types
import *``, ``dir(raw.functions)`` and ``isinstance(x, raw.types.Message)`` all behave as
before. The map from constructor id to class, ``raw.objects``, resolves an entry the first
time that id arrives on the wire rather than building the whole table at import.

There is no polling loop to switch off, and no webhook to configure. MTProto keeps one TCP
connection and the server pushes updates down it; the only periodic work an idle client does
is a keepalive ping, which costs about 13 µs. Long polling and webhooks are Bot API
transports and do not exist here.

Rust crypto
-----------

AES-IGE and AES-CTR run in a Rust extension picked by install extra: `WarpCrypto
<https://github.com/rjriajul/WarpCrypto>`_ with ``vekgram[fast]``, or SwiftCrypto with
``vekgram[swift]``. One of the two is required — there is no pure-Python fallback to fall
back to.

Small payloads are encrypted **on the event loop**, not in the crypto thread pool. A 64-byte
control packet costs 1.3 µs to pack and a thread hand-off costs about 110 µs — 85 times the
work being handed off. Above ``VEKGRAM_INLINE_CRYPTO_MAX`` (32 KiB) the pool earns its keep
again: a 1 MiB transfer part costs 2.4 ms, which is a stall the loop cannot afford.

Measured end to end: ``Session.send(Ping)`` went from 148.8 µs to 13.0 µs, and
``Session.handle_packet`` from 127.2 µs to 6.7 µs.

Peer cache
----------

``resolve_peer`` runs on every send. Against the session database it cost 126 µs — aiosqlite
runs each statement on its own thread, so every query paid a hand-off. A cache hit costs
0.7 µs.

``VEKGRAM_PEER_CACHE`` (4096) is how many peers are held. The cache stores the database *row*,
not the ``InputPeer`` built from it: callers hand those to the API and are free to mutate
them, and rebuilding one costs a microsecond.

Budgets are process-wide
------------------------

Transfer-slot, read-ahead, and disk-write budgets are shared by clients on the same event
loop (they are process-wide concurrency/memory ceilings). Transfer **pacers and flood-wait
gates are built fresh per file** — never shared across files or DCs, so one file's or one
DC's floods cannot drag another file's rate down. Transient server-error retries are
coordinated across sessions for the same account and datacenter only, so a temporary 5xx on
one DC does not trigger an independent retry storm on every pooled media connection, and never
touches other DCs. A 5xx is retried as a request failure; it does not mark the datacenter
unavailable. Configure concurrency environment variables before creating the
first client on the loop; that first client establishes the shared slot limits.

``VEKGRAM_MAX_READ_AHEAD`` (64) is the single ceiling on how much memory streaming may hold,
whatever the client count. Disk downloads draw on their own separate budget of the same size,
``VEKGRAM_MAX_DISK_WRITE_CHUNKS`` (64): a chunk written to disk
stays resident until its offloaded ``pwrite`` completes, and disk writes run on the shared IO
executor instead of the event-loop thread, so the loop never blocks on a slow disk. The handler
thread pool is shared the same way, through ``VEKGRAM_HANDLER_WORKERS``.

Measured with fifteen clients each streaming 60 MiB: 419.5 MiB above baseline before,
62.9 MiB after. Thirty parallel downloads to disk peak within the 64-chunk disk-write
budget plus in-flight slack.

On a small host, tune ``VEKGRAM_MAX_READ_AHEAD`` down rather than the per-connection caps.

Per-connection caps
-------------------

``VEKGRAM_MAX_INFLIGHT_MEDIA`` (6) caps concurrent requests on one media connection. This is
the fix for transfers timing out past three or four in parallel: a bot-tier transfer opens
5 sessions × 3 workers = 15 workers, but the media session pool hands out the same five
sessions to everybody, so in-flight requests scale with transfer count while the deadline does
not. Past a threshold every request breaches it *at once*, and each retry puts another 1 MiB
part back on the same saturated link.

Measured on a 3 MB/s link with 60 MiB files: four parallel transfers gave 93 timeouts and
118 s before, 0 timeouts and 75 s after. It costs no throughput — a saturated link carries the
same bytes per second either way.

``VEKGRAM_MAX_INFLIGHT_PACKETS`` (16) caps packets being decrypted at once. The receive loop
acquires *before* the next read, so a full backlog stops draining the socket and the TCP
window throttles the server.

Both are per connection on purpose: they cap latency on one socket, not total memory. A
deployment with many clients on one slow uplink should lower ``VEKGRAM_MAX_INFLIGHT_MEDIA``
rather than assume the default protects the link globally.

``VEKGRAM_MAX_PENDING_UPDATES`` (256) caps update batches that have been received but not yet
handled, per client. Decrypting never stops, so when handlers fall behind, the batches above
the cap are dropped with one warning per overload instead of piling up as tasks in memory.

Transfer concurrency, priority and flood gates
----------------------------------------------

Downloads and uploads each get their own process-wide concurrency budget,
``VEKGRAM_MAX_CONCURRENT_DOWNLOADS`` / ``VEKGRAM_MAX_CONCURRENT_UPLOADS`` (both default to
``VEKGRAM_MAX_CONCURRENT_TRANSMISSIONS``, 16), so a burst of uploads can no longer starve
downloads of slots and vice versa. Creating more clients on the same loop does not multiply
these slot limits.

Both budgets are *priority* semaphores. ``download_media`` gives files up to 8 MiB priority 1
and everything bigger priority 0 (pass ``priority=`` to override), so a quick rename of a
small file jumps ahead of a big background transfer instead of queueing behind it.
``save_file`` and ``send_document`` accept ``priority=`` for uploads. Priority applies to
queued transfers; it does not interrupt work already in progress.

Upload parts are always 512 KiB — the server answers anything bigger with ``FILE_PART_TOO_BIG``
for ``SaveFilePart`` *and* ``SaveBigFilePart`` alike (the 1 MiB figure in the Telegram docs is the
*download* limit per ``upload.GetFile``, not an upload part size). Files over 10 MiB still switch
to ``SaveBigFilePart`` as the server requires, just with 512 KiB parts.

A ``FLOOD_WAIT`` on a transfer makes each flooded worker sleep **exactly the server-asked
amount** (capped at 300 s for uploads, refused above 30 s per attempt for downloads) — no
extra delay on top. The pacer's ``on_flood`` cut plus the per-worker pacer re-acquire already pace
the re-fire, so a shared deadline with jitter would only add delay on top of the full wait; the
account-wide gate is kept only to log **one** warning per flood episode instead of one per
worker. Transfer retries honor the server's full wait value and stop after a bounded number of
attempts. The session has its own gate for ordinary RPC calls and connection resets, and
transient 5xx (500/502/503/504…) retries are coordinated across an account's sessions; only
non-5xx RPC errors surface immediately. **Download pacers are built fresh per file** — never
shared across files or DCs, so one DC's floods cannot drag the rate under another DC's
in-flight workers (a shared pacer is exactly what made files on some DCs crawl while others
ran full speed). The upload pacer stays shared per account. Both are adaptive with gentle
convergence: on a ``FLOOD_WAIT`` the rate is
cut ×``VEKGRAM_FLOOD_BACKOFF`` (default 0.85) **at most once per second**, so a herd of floods
inside one second applies a single gentle cut and the rate settles just under the server's
limit instead of collapsing — a hard cut would park every flooded worker for the whole wait and
cost repeated full-length flood waits. On clean seconds the download rate ramps back up slowly
(+0.5/s after 2 s without floods) toward its high ceiling; the CDN path stays flat at the tier's
base rate (a plain token bucket per file, no climb-into-flood). The **upload pacer is also
fresh per file**, ramping +1/s toward max(rate, 300).

Download tiers (``VEKGRAM_DL_POOL_*``, ``VEKGRAM_DL_WORKERS_*``, ``VEKGRAM_DL_RATE_*``,
``VEKGRAM_DL_BURST_*``) are the tuned defaults: 5 sessions / 3 workers per session /
**16 rps** / burst 8 for bots, 6 / 4 / 150 / 35 for premium users and 5 / 3 / **8 rps** / 8 for
plain users. Worker counts are capped at ``VEKGRAM_MAX_INFLIGHT_MEDIA`` (6) no matter the
override. Upload tiers (``VEKGRAM_UPLOAD_RATE_*``, ``VEKGRAM_UPLOAD_POOL_*``) default
to **32 rps** / 8 sessions for bots, 300 / 14 for premium and 32 / 12 for users, with the
upload pacer burst at 16 and 2 workers per pooled session (``VEKGRAM_UPLOAD_WORKERS_PER_SESSION``,
default). Since a download chunk is 1 MiB and an upload part is 512 KiB, the
bot defaults *start* a single transfer at ~16 MiB/s down and ~16 MiB/s up. Only bots and
plain users are paced — premium users run unpaced.

The pacing shape is **start small, climb to max, maintain** — sim-measured
against a flood-answering server: **bursts stay ≤ 8 at start** — a big burst fires a herd at
transfer start, the server floods it, and the episode costs a full FLOOD_WAIT (burst 32 at
64 rps collapses a 40 rps server to ~14–19 MiB/s; burst 8 does not) — while **the direct
download and upload pacer ceilings are high** (``max(rate, 150)`` / ``max(rate, 300)``), so
the rate climbs on clean seconds and *holds* at the server's limit instead of bursting and
then dropping: 16 rps base / burst 8 / ceiling 150 sustained **21.9–35.9 MiB/s with 0–6
floods** against 24/40/64 rps servers (sustained 19.4+ MB/s on bots in simulation).
The CDN pacer stays flat at the base rate — a plain bucket, no climb-into-flood on the
CDN. The gated ×0.85 backoff then keeps the rate just under the flood limit, and raising the
rates stays safe because the climb and the backoff self-regulate.

The worker count is the number of asyncio tasks, not OS threads. The 5×3 bot default keeps 15
concurrent GetFile requests in flight, which is what sustains 19.4+ MB/s on bots without
herd-flooding the server: more workers do not raise Telegram's rate ceiling, they only fire a
bigger synchronized herd at transfer start, which the server answers with FLOOD_WAIT. Raise the
worker env vars only if your own benchmark (below) shows a win for your RTT and tier.

Run the reproducible synthetic sweep with
``uv run python -m tests.benchmarks.bench_transfer_workers``. It reports MiB/s, peak in-flight
requests, acknowledged parts, and timeouts for both directions; it does not contact Telegram.

Each client also exposes cumulative counters through ``app.transfer_metrics.snapshot()``:
download/upload bytes, time spent waiting for transfer slots, flood-wait count and seconds,
retries, and failed transfers. Aggregate snapshots across clients when measuring a multi-client
process. Progress callbacks remain the way to measure an individual file's live progress.

Media and CDN pool sessions ping every ``VEKGRAM_MEDIA_PING_INTERVAL`` (30) seconds instead
of the main session's ``VEKGRAM_PING_INTERVAL`` (60): a dozen pooled file connections do not
need a per-minute keepalive each, and the main session pings at the official clients' idle
cadence. The ping is sent on **every** cadence, busy link or not: the server only resets its
disconnect timer on a new ``ping_delay_disconnect``, not on ordinary traffic
(core.telegram.org/mtproto/service_messages), so the cadence always stays below the
``disconnect_delay`` the client announces — ``max(25 s, 1.25 × interval)``, i.e. 75 s for the
default 60 s ping (the official doc's own example), and keepalives never wait in a message
container batch. CDN sessions are pooled per datacenter and reused across downloads
(each one costs a full auth-key handshake), and idle ones are reaped after
``VEKGRAM_MEDIA_SESSION_IDLE_TIMEOUT``. Dropped updates are counted on
``dispatcher.dropped_updates``; the handler queue size is ``VEKGRAM_UPDATE_QUEUE`` (1024).

Downloads to disk are resumable: a failed or stopped transfer keeps its ``.temp`` file and a
``.temp.parts`` sidecar of completed chunks, and the next attempt for the same file skips
those chunks instead of restarting from zero. Progress callbacks fire per chunk for files up
to ~100 chunks and at about 100 steps beyond that. An upload whose queue stays full with no
part completing for ``VEKGRAM_UPLOAD_STALL_TIMEOUT`` (900) seconds is declared stalled.

Under a flood or an overloaded handler queue the *gates* stagger the retries and the logs stay
readable: each flood gate (session, direct transfer, upload, CDN) and each update-queue overload
episode logs **one** warning, with the per-waiter detail at debug level. The counter still
counts every drop/wait, so nothing is hidden — it just is not repeated per waiter.

Bots get the built-in ``RateLimiter`` defaults automatically at ``start()`` (users opt in with
``rate_limits=``), so a bot that forgets to configure throttling is still not firing
unlimited requests.

Environment knobs
-----------------

.. list-table::
    :header-rows: 1
    :widths: 40 15 45

    * - Variable
      - Default
      - What it bounds
    * - ``VEKGRAM_WORKERS``
      - cpu + 4
      - dispatcher worker tasks
    * - ``VEKGRAM_CRYPTO_WORKERS``
      - 2-4
      - crypto threads, process-wide
    * - ``VEKGRAM_HANDLER_WORKERS``
      - cpu-based
      - handler thread pool, process-wide
    * - ``VEKGRAM_MAX_READ_AHEAD``
      - 64
      - chunks buffered ahead, process-wide
    * - ``VEKGRAM_MAX_INFLIGHT_MEDIA``
      - 6
      - requests per media connection
    * - ``VEKGRAM_MAX_INFLIGHT_PACKETS``
      - 16
      - packets decrypting at once
    * - ``VEKGRAM_MAX_PENDING_UPDATES``
      - 256
      - update batches waiting for handlers
    * - ``VEKGRAM_MAX_CONCURRENT_TRANSMISSIONS``
      - 16
      - default cap for downloads and uploads each
    * - ``VEKGRAM_MAX_CONCURRENT_DOWNLOADS``
      - 16
      - concurrent downloads (priority queue)
    * - ``VEKGRAM_MAX_CONCURRENT_UPLOADS``
      - 16
      - concurrent uploads (priority queue)
    * - ``VEKGRAM_DL_WORKERS_BOT`` / ``..._PREMIUM`` / ``..._USER``
      - 3 / 4 / 3
      - download workers per media session, tuned default (capped by the in-flight limit)
    * - ``VEKGRAM_UPLOAD_WORKERS_PER_SESSION``
      - 2
      - upload workers per media session, tuned default (capped by the in-flight limit)
    * - ``VEKGRAM_UPDATE_QUEUE``
      - 1024
      - updates queued for handlers; drops counted in ``dropped_updates``
    * - ``VEKGRAM_MEDIA_PING_INTERVAL``
      - 30
      - keepalive interval on media/CDN sessions (main session: ``VEKGRAM_PING_INTERVAL``, 60 s)
    * - ``VEKGRAM_KEY_REJECTIONS``
      - 3
      - consecutive transport -404 refusals after which an auth key is declared dead and replaced
    * - ``VEKGRAM_INLINE_CRYPTO_MAX``
      - 32768
      - bytes encrypted on the event loop
    * - ``VEKGRAM_PEER_CACHE``
      - 4096
      - peers held in front of the database
    * - ``VEKGRAM_MEDIA_TIMEOUT``
      - 60
      - seconds a transfer part may take
    * - ``VEKGRAM_MEDIA_SESSION_IDLE_TIMEOUT``
      - 300
      - seconds before a pooled media/CDN session is reaped
    * - ``VEKGRAM_UPLOAD_STALL_TIMEOUT``
      - 900
      - seconds a full upload queue may sit idle before the upload is declared stalled
    * - ``VEKGRAM_TCP_TIMEOUT``
      - 10
      - seconds on a socket read
    * - ``VEKGRAM_TCP_CONNECT_TIMEOUT``
      - 600
      - seconds to establish a connection
    * - ``VEKGRAM_SOCKET_BUFFER``
      - 0
      - socket buffer size; 0 leaves autotuning on
    * - ``VEKGRAM_MAX_LISTENERS``
      - 1000
      - outstanding listeners, process-wide
    * - ``VEKGRAM_TRANSPORT``
      - padded_o
      - default TCP framing: abridged / intermediate / padded / full, each with an ``_o`` obfuscated2 variant (a proxy secret overrides this)
    * - ``VEKGRAM_MSG_PADDING``
      - 1
      - random padding on outgoing messages, so packet length carries no plaintext signal
    * - ``VEKGRAM_PING_INTERVAL``
      - 60
      - main-session keepalive seconds, sent on every cadence; the announced disconnect_delay scales to 1.25x this
    * - ``VEKGRAM_MAX_TRAFFIC_EXTENSIONS``
      - 4
      - how many times a result wait may extend while packets keep arriving
    * - ``VEKGRAM_MSG_BATCH``
      - 1
      - batch small control messages into one msg_container (media/CDN sessions and big payloads bypass)
    * - ``VEKGRAM_BATCH_MAX_BYTES`` / ``VEKGRAM_BATCH_MAX_MSGS``
      - 4096 / 16
      - batch size limits
    * - ``VEKGRAM_BATCH_FLUSH_MIN_MS`` / ``VEKGRAM_BATCH_FLUSH_MAX_MS``
      - 5 / 30
      - random delay window before a batch is flushed
    * - ``VEKGRAM_DC_SMALL_FILES`` / ``VEKGRAM_DC_LARGE_FILES``
      - 4 / 2
      - per-DC parallel file cap by size class (split at ``VEKGRAM_SMALL_FILE_BYTES``, 20 MiB)
    * - ``VEKGRAM_THINK_TIME``
      - 1
      - random 0.2–1.0 s "think time" before every transfer starts
    * - ``VEKGRAM_WORKLOAD_JITTER``
      - 1
      - rare heavy-tailed pause (3 % chance, exponential mean 3 s, capped 30 s) before transfers
    * - ``VEKGRAM_POOL_JITTER``
      - 1
      - per-file transfer pool size varies by ±1
    * - ``VEKGRAM_WIRE_PROFILE``
      - 0
      - record the wire-shape profile for ``wire_profile_summary()``
    * - ``VEKGRAM_PART_SPECULATE`` / ``VEKGRAM_PART_SLOW_S``
      - 1 / 10
      - a file part that stays unanswered this long is re-issued on another pooled session (first answer wins) - a stalled tail chunk cannot block the finish
    * - ``VEKGRAM_TAIL_FIRST``
      - 1
      - for files about one window big, request the last chunks first (no head-of-line blocking at the tail)
    * - ``VEKGRAM_DL_FAIR_SHARE``
      - 1
      - cap each parallel file on a DC at window÷active-files workers (min 2), so one big file cannot starve the others
    * - ``VEKGRAM_DL_ADAPTIVE_WINDOW`` / ``VEKGRAM_DL_WINDOW_MAX``
      - 1 / 24
      - per-DC in-flight window that grows +1/s on success and halves on flood/timeout (tdesktop download_manager_mtproto style)
    * - ``VEKGRAM_TAIL_TIMEOUT``
      - 10
      - per-part deadline for the last two chunks of a known-size file (and the last upload parts, re-sent on another session; parts are idempotent server-side)
    * - ``VEKGRAM_STALL_S``
      - 15
      - whole-transfer watchdog: fail only when no chunk completed for this long (0 disables)
    * - ``VEKGRAM_MEDIA_WARM_GRACE``
      - 60
      - sessions that just finished a transfer are never reaped before this many seconds, even if the idle timeout is lower

Setting ``VEKGRAM_SOCKET_BUFFER`` at all disables kernel autotuning, which costs fixed memory
per session and caps throughput on high-latency links. That is why the default is 0.

Gotchas
-------

- Raising ``VEKGRAM_MAX_INFLIGHT_MEDIA`` does not make transfers faster. A saturated link is
  saturated; more in flight only means more requests sharing one deadline.
- ``VEKGRAM_INLINE_CRYPTO_MAX=0`` restores the old always-use-a-thread behaviour, which is
  useful for comparison and slower in every measurement taken.
- Read-ahead is a shared budget, so an abandoned ``stream_media`` that never returns its
  chunks bleeds it away for everybody. Let the generator close — do not abandon it mid-file.

Staying under the radar
-----------------------

Rate limiting is one half of the job; the other half is not *looking* rate-limited.
Every paced wait in vekgram carries a small random tail instead of firing at exact
intervals — a bot that ticks like a metronome is easy to fingerprint, a human client
isn't:

- pacer and rate-limiter waits (`TokenBucket.acquire`) get **+0–15 %** jitter — only
  ever *added*, so the configured rate ceiling is never exceeded and floods are never
  made worse;
- ``FLOOD_WAIT`` sleeps on transfers and uploads are the **server-asked amount plus a
  random tail** (never shorter — a retry never fires early), which also spreads a herd
  of flooded workers over a short window instead of re-firing in lockstep;
- session keepalive pings drift **±20 %** around their interval, and the updates
  watchdog interval drifts **±10 %** — neither ticks at exact marks.

Connection stability rides on the same gates: staggered, jittered session-start retries,
per-DC coordination of transient 5xx backoffs, clock resync on ``msg_id`` notifications,
and resend-only-on-resendable-codes handling, so a brief server hiccup backs off that DC
without stampeding it — and without touching any other DC.

Human-shaped wire behaviour
---------------------------

Timing jitter hides *when* a bot talks; the defaults below also hide *what* it looks like on
the wire, matching the shape of a human-driven official client:

- **Padded intermediate transport by default** (``VEKGRAM_TRANSPORT=padded_o``): every packet
  is obfuscated2-wrapped and padded to a random multiple of 16 bytes, so neither content nor
  length leaks — this is the framing official clients use. Plain ``abridged``/``intermediate``
  remain available for debugging.
- **Random message padding** (``VEKGRAM_MSG_PADDING=1``): every outgoing message gets a random
  pad of up to 1 KiB (aligned), so the encrypted length no longer fingerprints the query.
- **Human keepalive cadence** (``VEKGRAM_PING_INTERVAL=60``): one jittered ping per minute on
  every session, busy link or not, with ``disconnect_delay`` scaled to stay above the cadence
  so the server never closes an active connection — and a result wait extends while packets
  keep arriving (``VEKGRAM_MAX_TRAFFIC_EXTENSIONS=4``), so a busy call is not mistaken for a dead one.
- **One flood deadline per query** across all of the account's sessions on a DC: a FLOOD_WAIT
  on one connection is honored by every session for that query, instead of each session
  re-firing and stacking waits.
- **Coalesced identical queries**: the same small in-flight RPC on one session is answered once
  and shared (upload parts and large bodies are never coalesced).
- **Per-DC file fan-out caps** (``VEKGRAM_DC_SMALL_FILES=4``, ``VEKGRAM_DC_LARGE_FILES=2``,
  split at ``VEKGRAM_SMALL_FILE_BYTES=20`` MiB): one DC streams at most 4 small or 2 large
  files at once, like a human's client — not an unbounded herd.
- **Think-time before every transfer** (``VEKGRAM_THINK_TIME=1``: 0.2–1.0 s), a rare
  heavy-tailed pause (``VEKGRAM_WORKLOAD_JITTER=1``: 3 % chance, mean 3 s, capped 30 s), and
  per-file pool sizes that vary by ±1 (``VEKGRAM_POOL_JITTER=1``).
- **Batched control messages** (``VEKGRAM_MSG_BATCH=1``): small non-media RPCs within a random
  5–30 ms window ride in one ``msg_container``, as real clients do; media/CDN sessions and
  large payloads always bypass the batch so ordering is preserved.
- **Aux accounts shard big files**: ``Client(..., aux_sources=[aux, ...])`` lets a heavy
  download/upload also draw on extra accounts' media-session pools, while each account keeps
  its own paced, human-like rate.

Set ``VEKGRAM_WIRE_PROFILE=1`` to record the resulting shape and audit it against a human
client's — ``app.wire_profile_summary()`` returns packet-size buckets, inter-packet gap
buckets, keepalive intervals and per-DC file fan-out (current/peak):

.. code-block:: python

    from vekgram import Client

    aux = Client("aux_account", api_id=API_ID, api_hash=API_HASH)
    app = Client("renamer_bot", api_id=API_ID, api_hash=API_HASH, aux_sources=[aux])

    await app.start()
    await aux.start()
    # ... run the renamer workload ...
    print(app.wire_profile_summary())   # None unless VEKGRAM_WIRE_PROFILE=1

All of the above are on by default (except the wire profile, which is opt-in) and each can be
disabled with its ``VEKGRAM_*`` variable set to 0.

Connection stability
--------------------

When the server closes a connection ("Connection closed by the server", a reset, or a
transport error), the receive loop fails every in-flight request immediately (they retry
through the normal invoke path), then **waits a short jittered moment (0.5–2 s) before
reconnecting** — an instant new connection after a server-side close invites another
close and, from pooled sessions, a synchronized reconnect storm. From there the session
restarts with exponential, jittered backoff (up to ``Session.MAX_RETRIES`` attempts), the
clock is resynced from any ``msg_id`` notification, only resendable bad-message codes are
resent, and a per-DC gate coordinates 5xx backoffs so one DC's hiccup never touches another.
Keepalive pings run every ``VEKGRAM_PING_INTERVAL`` (60 s) on the main session (30 s on
media/CDN pool sessions) with ±20 % drift, on every cadence even while the link is busy, and
announce ``disconnect_delay = max(25 s, ceil(1.25 × interval))`` — the server closes a
connection ``disconnect_delay`` seconds after the last ping unless a new one arrives, so the
cadence must stay below the delay (60 s ping → 75 s delay, the official example). If a DC
refuses an auth key (-404, ``VEKGRAM_KEY_REJECTIONS``=3 in a row), every cached session for
that DC sharing the key is dropped — and the main session is rebuilt with a fresh, persisted
auth key, so the client recovers on its own instead of looping until restart.

Parallel transfers and busy datacentres
---------------------------------------

For bots and non-premium accounts, all downloads on the **same DC share one pacer**
(per client, per DC) and one shared in-flight semaphore, so N parallel transfers ask
for the DC's quota once instead of N times and herd into FLOOD_WAITs. Different DCs
keep separate pacers — a flood on one DC never drags another DC's rate down. Premium
users stay unpaced, and the CDN path stays a fresh flat bucket per file.

Each paced transfer also owns two read-ahead slots outside the shared 64-chunk budget
and holds at most a quarter of it, so one paused stream cannot starve the others. A new
download leaves the pool sessions already demanded by running transfers on that DC,
and the reaper never reaps a pool a transfer is using.

A chunk that answers **500/503** is retried by its worker with exponential backoff
(1, 2, 4, … 30 s, jittered, capped at 5 min per part) while cutting that DC's pacer —
the download slows down and keeps going instead of one bad chunk ending the file.
Flood and connection-drop retries rotate to another session of the pool.

Finishing smoothly
------------------

The tail of a big file is where transfers usually get stuck: one stalled last chunk
used to park the whole file for a full media timeout (the classic "stuck at 99 %").
vekgram treats the tail as special, the way the official clients do:

- a part that stays unanswered past ``VEKGRAM_PART_SLOW_S`` (10 s) is **re-issued on
  another pooled session** and the first answer wins (teleproto's per-part
  ``requestDeadlineMs`` re-queue, gotd #2051, TDLib's part restart);
- the last chunks of a known-size file get a **short deadline**
  (``VEKGRAM_TAIL_TIMEOUT``, 10 s instead of 60 s), and the last *upload* parts are
  re-sent on another session on timeout — parts are idempotent per
  (file_id, file_part), the server dedupes them;
- for files about one window big, the **last chunks are requested first**, so the
  finish never queues behind mid-file stragglers;
- parallel files on one DC **share the worker budget** (``VEKGRAM_DL_FAIR_SHARE``:
  window ÷ active files, min 2) and the per-DC in-flight window itself **adapts**
  (``VEKGRAM_DL_ADAPTIVE_WINDOW``: +1/s on success, halved on flood/timeout —
  tdesktop's download window), so a 2 GB download and a 5 MB rename both finish;
- a **short read before the known end of the file is a retry, not EOF** — a
  truncated stream now raises ``IncompleteDownload`` instead of ending silently;
- ``FILE_MIGRATE_X``/``NETWORK_MIGRATE_X`` on a chunk continues the download on a
  media session of the new DC with all progress kept;
- a CDN chunk that fails its hash is **re-fetched once from the master DC**
  (``cdn_supported=False``) instead of failing the file;
- a whole-transfer **watchdog** fails only on zero progress for
  ``VEKGRAM_STALL_S`` (15 s) — a slow-but-alive tail is not killed at a fixed cliff;
- media sessions that just finished a transfer stay **warm** for
  ``VEKGRAM_MEDIA_WARM_GRACE`` (60 s), so a burst of files pays the auth handshake
  once per burst.
