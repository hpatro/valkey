# Design Document: Large Reply Guard

## Status

Work in progress: implemented (`src/throttle_large_reply.c`) and tested,
including a full internal code review whose findings are fixed. Not yet reviewed
upstream. The work is delivered in two parts:

- **Part 1 (Sections 3–4):** the guard delays clients and never returns an
  error.
- **Part 2 (Section 5):** clients can opt in to an explicit `-THROTTLED`
  error, and an optional limit caps how long other clients wait.

Part 1 can ship on its own. Part 2 adds a new error and a new `CLIENT CAPA`
value, which need their own major-decision review.

Open questions:

1. **Default burst cap.** `large-reply-guard-burst` defaults to the smaller of
   1 second of budget and 256 MB (Section 3.3). Is 256 MB the right cap?
2. **Retry-hint format (Part 2).** Is the free-text `retry in <ms> ms` in the
   error message enough, or should the hint be machine-readable?
3. **Per-user budgets.** One shared bucket limits total large-reply bandwidth.
   It does not stop one ACL user from using all of it. Is a per-user bucket
   needed in the first version?
4. **Exemptions.** Is the priority connection plus `mustObeyClient()` enough,
   or do we need an explicit exemption, for example an ACL flag or
   `CLIENT NO-THROTTLE`?

## 1. Overview

Reads that return large values hurt a server in proportion to the **bytes**
they produce, not the number of commands. Examples are `GET` on a multi-MB
string, `HGETALL`/`SMEMBERS`/`LRANGE 0 -1` on big collections, and `MGET` of
many large values. Three resources run out:

- **Network egress.** One 1 MB `GET` at 10k/s is about 10 GB/s, which fills
  the NIC. Every client sees the extra latency, including clients sending
  100-byte `GET`s.
- **Main-thread CPU.** Collections are serialized one element at a time.
  Large strings cost less, because copy avoidance adds a reference to the
  value instead of copying it (`tryAvoidBulkStrCopyToReply()`).
- **Output-buffer memory.** Clients that read slowly let replies pile up.

Today Valkey can only **observe** this pattern with COMMANDLOG large-reply, or
**disconnect** the client with `client-output-buffer-limit` and
`maxmemory-clients`. Nothing limits the rate.

The large reply guard limits the total bandwidth spent on large replies:

- Each large reply is charged, after it is built, against a shared byte
  budget.
- A client that just produced a large reply must wait before its next command
  until the budget is positive again.
- Clients that produce only small replies never wait. On the common path they
  pay a few predictable branches and bit tests per command (Section 7.1).

**Non-goals:**

- Limiting the size of a single reply. The first large reply from a client
  always runs. Measurements show this sets a floor on small-read p99
  (Section 7.2).
- Estimating reply sizes before execution. The guard only acts on the size of
  replies already sent.
- Protecting against hot keys with small values.
- Fairness between ACL users (see open question 3).

## 2. User-visible interfaces

### 2.1 Configuration

All settings are `MODIFIABLE_CONFIG`.

| Config | Type | Default | Meaning |
|---|---|---|---|
| `large-reply-guard` | enum `no` \| `dry-run` \| `yes` | `no` | `no`: the guard is off. `dry-run`: charge and count, never delay. `yes`: enforce. |
| `large-reply-guard-threshold` | memory, ≥ 4 KiB | `1mb` | A command whose reply is at least this size counts as a large reply. |
| `large-reply-guard-bytes-per-sec` | memory, 4 KiB to about 41 GB/s (10⁷ x 4 KiB) | `100m` | Budget for large-reply bytes, across all clients, per second. |
| `large-reply-guard-burst` | memory | `0` (auto) | Most bytes of large replies that can go out at once after an idle period. It also limits how far a single reply can push the budget negative. `0` means the smaller of 1 second of budget and `256m`. |

Memory suffixes in Valkey are decimal for `k`/`m`/`g` and binary for
`kb`/`mb`/`gb`. NIC rates are decimal, so bandwidth settings should use `m`
and `g`. For example, `5gb` is 5.37 GB/s, not 5 GB/s.

Changing `large-reply-guard` from `yes` to anything else releases every queued
client immediately. The throttle framework already drains a deregistered
throttler at an unlimited rate.

### 2.2 INFO

These fields are added to the existing `# Throttling` section, next to the
`repl_throttle_*` fields:

```
large_reply_guard_mode:yes
large_reply_guard_rate_bytes_per_sec:100000000
large_reply_guard_burst_bytes:<effective burst, after resolving auto>
large_reply_guard_charged_bytes:<total bytes charged>
large_reply_guard_charged_commands:<total large replies charged>
large_reply_guard_throttled_commands:<total commands delayed>
large_reply_guard_throttled_clients:<clients queued now>
large_reply_guard_oldest_delay_us:<wait of the longest-queued client>
large_reply_guard_rejected_commands:<total commands rejected with -THROTTLED (Part 2)>
large_reply_guard_dry_run_would_throttle:<total commands dry-run would have delayed>
large_reply_guard_dry_run_would_reject:<total commands dry-run would have rejected (Part 2)>
```

`total_throttled_commands` (framework level) also includes delays caused by
this guard.

### 2.3 Client-visible behavior (Part 1)

- No protocol change and no new error. A delayed client sees higher latency,
  as if the server were slow.
- While the client waits, the server removes its read handler, so TCP
  backpressure slows the sender.
- Other commands pipelined on the same connection wait behind the delayed
  command. This affects clients that multiplex many callers on one connection
  (see Section 9).

Part 2 adds an opt-in error reply and an optional limit on waiting
(Section 5).

## 3. Design

### 3.1 Flow

```
           processCommand()                       call() -> afterCommand()        resetClient()
                 |                                        |                             |
  client --> throttle check  ------- run ------>  mark command as ran  ---- ... --->  charge reply
                 |                                (top level only)                (once per command)
     criteria: c->flag.large_reader, and not a transaction command, and the server
               is not busy (script, module yield, async loading) ?
       no  -> run immediately
       yes -> bucket >= 1 token ? run : (CLIENT CAPA throttle ? -THROTTLED : queue)
                                                         at reset: reply >= threshold ?
                                                           yes -> charge, set large_reader
                                                           no  -> clear large_reader
```

### 3.2 Charging when the command completes

The guard charges in `resetClient()`, where `c->net_output_bytes_curr_cmd` is
cleared. Every command passes through it exactly once when it completes, so each
reply is charged exactly once, including replies sent long after the command
first ran:

- a blocked command served later (`BLPOP`, `XREAD BLOCK`, ...), which is re-executed
  inside `unblockClientOnKey()`;
- a module command that replies after `RM_BlockClient`, from its reply callback, a
  thread-safe context or its timeout callback;
- a blocked command that times out.

Only commands that ran are charged. `afterCommand()` marks a top-level command
(`server.execution_nesting == 0`, not a re-execution) with
`c->flag.large_reply_ran`. A command rejected before it ran, by the guard or
for any other reason, is not charged and does not change the client's mark, so a
rejected large reader stays a large reader.

`processCommand()` records the counter in `c->large_reply_bytes_start` when the
command starts, and the charge is the difference. The counter also collects pushes
delivered between the client's own commands (pub/sub messages, keyspace
notifications, tracking invalidations, the `MONITOR` feed); without the starting
value, a subscriber's next `PING` would be charged for all of them.

What the difference holds:

- For `EXEC`, the sum of every queued command's reply.
- For `EVAL`/`FCALL` and module `RM_Call`, what the script or module **returns** to
  the caller. Inner commands reply to the script's internal client, not to the
  caller. A script that reads 1 MB and returns `1` is not a large reply. That is
  correct for bandwidth, but its CPU cost is not charged.
- For a module reply built in a temporary client and moved over by
  `AddReplyFromClient()`, the whole reply. That function used to count only the
  static buffer, so COMMANDLOG large-reply undercounted large module replies too.

The harness (`tests/perf/large-reply-guard.tcl`) checks these sizes against
COMMANDLOG large-reply, which records the same counter.

The byte count is the size of the reply as **generated**, not as written to
the socket. It is measured when the reply is appended, so it is the same with
or without IO threads and copy avoidance.

One requirement: the copy-avoidance paths currently count bytes only when
COMMANDLOG large-reply is on (`commandlog-reply-larger-than != -1`). The
four places that check it in `src/networking.c` now share one helper,
`replyBytesTrackingEnabled()`, which is also true while the guard is on. They
must change together: the same flag tells the IO thread whether cluster slot
stats were already counted for a reply.

### 3.3 Admission and the bucket

The guard registers one throttler, `large_reply_guard`, with
`throttle_register()`. One token is **4 KiB** of reply, and the rate is
`large-reply-guard-bytes-per-sec / 4096` tokens per second. One token per byte
does not work: the framework caps every rate at `THROTTLE_UNLIMITED_RATE`
(10⁷ tokens/s), which would cap the budget at 10 MB/s. With 4 KiB tokens the
cap is 10⁷ x 4 KiB, about 41 GB/s, which is the config's upper bound. Raising the framework
ceiling instead would also change what "unlimited" means to the replication
throttler.

- **Criteria proc:** the client has the large-reader flag, is not on a priority
  connection (Section 3.5), and the command is not a transaction command or
  inside a transaction, and the server is not processing events from inside a
  busy script, a yielding module command or async loading. Clients without a
  large-reader flag never match, so they are never queued and never draw from
  the bucket.
- **Transactions:** `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` and every command
  queued in a transaction are never delayed or rejected. Rejecting `MULTI` or
  `WATCH` would let the rest of a pipelined transaction run outside it (the
  "bottom half" hazard `processCommand()` avoids for `-BUSY`). The transaction is
  charged as a whole at `EXEC`, so the client's next command waits instead.
- **Busy server:** while a busy script, a yielding module command or async loading
  runs, `processEventsWhileBlocked()` handles file events only, so a queued client
  would not be released until it ends. Those commands are not queued at all.
- **Admission:** if the queue is empty and the bucket holds at least 1 token,
  the command runs. Otherwise the client is queued in FIFO order and released by
  the throttler's timer. Admitting a flagged client takes 1 token (4 KiB), which
  is small next to the threshold (at least 4 KiB, 1 MB by default).
- **Pauses:** a released command that is then postponed (`CLIENT PAUSE`, failover,
  slot migration, a yielding module) is checked again when it is processed after
  the pause. Otherwise every client released during the pause would run back to
  back when it ends.
- **Serial release:** the timer releases one queued client per firing. While
  tokens remain, it fires again in the next event loop iteration, after the
  released command has run and been charged. Without this, all clients
  released in one firing run back to back in the next `beforeSleep()`, before
  any of them is charged. At high budgets one 1 ms tick holds megabytes of
  credit, so every queued large reader ran at once, and small-read p99 was no
  better than with no guard at all (measured in Section 7.2).
- **Debt:** `throttle_charge()` may push the bucket negative. The token bucket
  already limits debt to `-bucket_size` (`trimTokenBucket()`), where
  `bucket_size = 2 + rate x burst_secs`. The guard sets
  `burst_secs = large-reply-guard-burst / rate`, and recomputes it whenever
  either setting changes, together with the rate (`throttle_setRateAndBurstTime()`),
  so a change does not forgive debt through an intermediate bucket size. So the
  bucket ranges over ±burst bytes.
  - The framework default of 0.1 s is too small. A 50 MB reply against a
    100 MB/s budget would be charged only 10 MB.
  - The burst is set in bytes, not seconds, so that it also bounds memory.
    After an idle period, up to `burst` bytes of large replies can be
    generated at once. If those clients read slowly, all of it can sit in
    output buffers. At 4.5 GB/s, one second of budget would be 4.5 GB, so
    the auto default caps it at 256 MB.
  - A single reply can stop large readers for at most `burst / rate`. With
    the auto default that is at most 1 s, and less at high rates.
- **Lifetime:** the throttler stays registered while `large-reply-guard` keeps
  the same mode. Deregistering it frees the bucket, which would forgive
  outstanding debt. Leaving `yes`, for `dry-run` or `no`, deregisters it, which
  releases every queued client at once. Turning the guard off also clears every
  client's large-reader mark, since marks are not maintained while it is off.

Worked example: budget 100 MB/s with the auto burst (100 MB), so the bucket
ranges over ±100 MB. Ten
clients pipeline `HGETALL` on a hash with a 20 MB reply.

```
t=0     bucket +100MB  five HGETALLs run, each charged 20MB    -> bucket 0
        the next five clients are flagged and queued
t≈0     bucket ≥ 1 byte -> client 6 released, runs, charged     -> -20MB
t=200ms bucket back to ≥ 1 byte -> client 7 released ...
steady  one 20MB reply every 200ms = 100MB/s of large replies
```

`GET`s on small values from other clients run at full speed throughout.

### 3.4 Dry-run

In `dry-run` mode, charging and flagging work exactly as in `yes` mode. The
criteria proc always returns false, so no client is ever delayed. When the
flag is set and `throttle_wouldThrottle()` is true, the proc increments
`large_reply_guard_dry_run_would_throttle`; otherwise it takes the admission
token that `yes` mode would take, so both modes see the same bucket. Each command
is counted once, even when the framework checks the criteria again because
another throttler matched too. Operators use this mode, together with COMMANDLOG
large-reply, to pick a budget before enforcing it.

### 3.5 Exemptions

- **Never charged:** `mustObeyClient()` clients (the primary link and AOF
  loading), clients without a connection (`c->conn == NULL`: Lua, modules, the
  AOF client), and slot-migration clients (`c->slot_migration_job`), whose
  migration stream is not a client read. Replicas never generate replies.
- **Charged but never delayed:** clients on the priority connection
  (`connIsPriority()`). An operator can still connect and run `CONFIG SET`
  while the budget is exhausted. Their large replies still draw from the
  budget.

## 4. Throttle framework changes (Part 1)

These are small additions to `src/throttle.{c,h}`. Replication throttling is
unaffected.

| API | Purpose |
|---|---|
| `void throttle_charge(throttler *t, double tokens)` | Charge tokens after the fact. Wraps `tokenBucket_tryConsume(bucket, tokens, true)`. |
| `void throttle_setBurstTime(throttler *t, double secs)` | Override `TOKENS_BURST_RATE_SEC` for one throttler. Needs `tokenBucket_setBurstTime()`. The guard converts its byte burst to seconds (Section 3.3). |
| `bool throttle_wouldThrottle(throttler *t)` | True if the queue is non-empty or the bucket holds less than 1 token. Used by dry-run. |
| `void throttle_setSerialRelease(throttler *t, bool serial)` | Release at most one queued client per timer firing (Section 3.3). |
| `void throttle_setRateAndBurstTime(throttler *t, double ops_per_sec, double secs)` | Set both at once, so debt and saved tokens are clamped only to the final bucket size. Needs `tokenBucket_setRateAndBurstTime()`. |

Two framework behaviors change for every throttler:

- **Choosing the strictest throttler.** When several throttlers match a
  command, the framework used to pick the one with the lowest rate. Rates in
  different units (4 KiB tokens against write operations) are not comparable,
  so it now picks the one that would admit the client last: one with a queue
  first, then the one whose next token is furthest away, then the lowest rate.
- **Postponed commands.** `blockPostponeClient()` clears `throttle_checked`, so a
  command postponed by a pause is checked again when it is processed.

## 5. Part 2: explicit rejection (`-THROTTLED`)

Part 1 delays clients without limit. A client that times out while queued
does not stop the server: the command still runs later and builds a large
reply nobody reads. Part 2 lets a client fail fast instead, and gives
operators a limit on the wait. In both cases the command is rejected
**before** it runs, so it costs no bandwidth or CPU and is not charged.

### 5.1 Interfaces

| Interface | Default | Meaning |
|---|---|---|
| `CLIENT CAPA throttle` | off | This connection receives `-THROTTLED` instead of being queued. Shown as `t` in the `capa=` field of `CLIENT LIST`/`CLIENT INFO`. |
| `large-reply-guard-max-wait-ms` (config) | `0` (no limit) | A client that has not opted in and stays queued longer than this gets `-THROTTLED`. |

The opt-in follows the precedent of `CLIENT CAPA redirect`, which also changes
replies only for clients that ask for it.

Error format:

```
-THROTTLED large reply budget exhausted, retry in 150 ms
```

The delay comes from `tokenBucket_msUntilAvailable()` at the moment of
rejection. The new prefix gets its own `errorstat_THROTTLED` line in INFO
automatically. Two new INFO counters are added:
`large_reply_guard_rejected_commands` and
`large_reply_guard_dry_run_would_reject`.

### 5.2 Behavior

```
flagged client at admission (not a transaction command)
   |
   +-- CLIENT CAPA throttle --+-- token available ---------------> runs, ahead of the queue
   |                          +-- no token -----------------------> -THROTTLED now
   |
   +-- no capa -- queue empty and token available ---------------> runs
                  otherwise queued --+-- released by the timer ---> runs (as in Part 1)
                                     |
                                     +-- waited > max-wait-ms ----> -THROTTLED
                                         and still no token
                                         (only if max-wait-ms > 0)
```

- A rejected client **keeps** its large-reader flag. A retry that arrives
  before the budget recovers is rejected again cheaply.
- Rejection uses `rejectCommandFormat()`, so `rejected_calls` is incremented
  and the module `CommandResultRejected` event fires, as for `-OOM`.
- A `CLIENT CAPA throttle` client is never queued, so it does not wait behind
  queued clients either: while the bucket holds a token it runs at once. It is
  rejected only when no token is available, and the retry hint is the time until
  one is.
- Transaction commands are never rejected (Section 3.3).
- A client rejected from the release timer (max-wait expired while still no token
  is available) gets the error. It is then finished with `commandProcessed()`, as
  `processCommand()`'s caller finishes any rejected command, and queued for
  reprocessing like a released client, so it resumes reading and runs its
  pipelined commands. A client past its maximum wait when a token is available is
  released instead.
- With `max-wait-ms 0` and no client opting in, behavior is the same as
  Part 1.
- In dry-run mode, a command that would have been rejected increments the
  would-reject counter instead.
- `-THROTTLED` is deliberately a new error. Cluster clients retry
  `-TRYAGAIN` immediately, which would cause retry storms. `-BUSY` means a
  script is running.

### 5.3 Throttle framework changes

`throttle_setRejection(t, should_reject, reject, max_wait_ms)` gives a
throttler a rejection path:

- When a client would be queued and `should_reject(c)` returns true (here:
  the client has the `throttle` capability), `reject(c, ms_until_available)`
  adds the error instead, and the throttle check returns true so
  `processCommand()` returns as for any rejected command.
- When `should_reject(c)` returns true and a token is available, the command runs
  even if other clients are queued.
- When `max_wait_ms` > 0, the release timer rejects queued clients that have
  waited longer while no token is available, oldest first, and fires no later
  than the oldest one's deadline.
- A rejected command consumes no tokens. `throttleMetrics` gains
  `num_commands_rejected`.
- The reject proc fires the module `CommandResultRejected` event, whose handler
  can run any command. The framework counts the rejection before calling it and
  does not use the throttler afterwards. In the timer path it protects the client
  (`protectClient()`), so a handler that kills it only schedules an async free,
  and defers freeing a throttler deregistered meanwhile until the timer returns.
- `max_wait_ms` is limited to `THROTTLE_MAX_WAIT_MS_LIMIT` (`LLONG_MAX / 1000`), so
  its conversion to microseconds cannot overflow.

Throttlers without a reject callback, such as replication throttling, are
unaffected.

## 6. Interaction with other components

- **IO threads and copy avoidance.** The reply is charged when it is
  generated on the main thread (Section 3.2). Writes on IO threads are
  unchanged. A queued client has no pending read, so it is never offloaded to
  an IO thread for reading.
- **MULTI/EXEC.** Transaction commands are never delayed (Section 3.3). The reply
  of the whole transaction is charged once, at `EXEC`.
- **Scripts, functions and `RM_Call`.** The caller is charged what the script
  returns, not what its inner commands read (Section 3.2). Commands inside a
  script are never delayed.
- **Blocking commands and module blocked clients.** Charged when they reply,
  in `resetClient()` (Section 3.2).
- **Pub/sub, notifications, tracking, MONITOR.** Pushed bytes are not charged to
  the subscriber's next command (Section 3.2).
- **CLIENT PAUSE and failover.** Postponed commands are checked again after the
  pause (Section 3.3).
- **Idle timeout (`timeout`).** A client waiting in a throttler's queue is not
  disconnected as idle; its read handler is off, so it cannot show activity.
  Leaving the queue also refreshes `last_interaction`, so the client is not closed
  as idle right after it is released, before it gets its reply.
- **Busy scripts and async loading.** Commands are not queued meanwhile
  (Section 3.3), so `SCRIPT KILL` from a large reader is answered.
- **Cluster.** Each node, primary or replica, enforces its own budget. This
  composes with `CLUSTER SLOT-STATS` `network-bytes-out`, which reads the same
  counter. Redirection replies (`-MOVED`/`-ASK`) are small and never reach the
  threshold.
- **Replication throttle.** Both throttlers can match the same client, for
  example a large reader that then writes. The framework applies the one that
  would admit the client last (Section 4) and charges the others.
- **`client-output-buffer-limit` and `maxmemory-clients`.** These still
  bound buffer memory. The guard limits how fast large replies are created,
  so the memory backstops should fire less often. `maxmemory-clients` should
  be at least the effective burst plus normal client-buffer use (Section 8).

## 7. Performance

### 7.1 Cost per command

| Path | Guard `no` | Guard `yes`/`dry-run` |
|---|---|---|
| Command with a small reply, client not flagged | a predictable branch in `processCommand()` and in `afterCommand()`, a bit test and a bit clear in `resetClient()` | + one store (the starting counter), setting the "ran" bit and one compare; the throttle check walks the throttler list (1–2 entries) and makes one indirect call with a few bit tests |
| Command with a large reply | – | + `tokenBucket_tryConsume()` (one monotonic clock read) and setting the flag |
| Next command from a flagged client | – | admission through the framework: a clock read, then run or queue |

Reply bytes are counted on every command today regardless of the guard
(`_addReplyToBufferOrList()`). The only new counting is the copy-avoidance
path when COMMANDLOG large-reply is off (Section 3.2).

### 7.2 Measurements

The harness `tests/perf/large-reply-guard.tcl` runs three modes:

- **accounting:** checks reply sizes.
- **contention:** small-read latency next to large reads that are unlimited,
  limited on the client side (`valkey-benchmark --rps`, what a perfect guard
  would achieve), or limited by the guard.
- **overhead:** small reads only. It alternates guard off, guard on, and
  optionally an `unstable` binary (`--other-server-path`).

Results before the guard existed, with the client-side limit, from one
macOS host over loopback. Small reads are 100 B `GET`s. Each number is the
median of 3 runs.

| Large reads | IO threads | Small p99, unlimited | Limited to 50% | Limited to 10% |
|---|---|---|---|---|
| 1 MB `GET` | 1 | 2.93x baseline | 1.73x | 1.35x |
| 1.2 MB `HGETALL` | 1 | 9.06x | 2.20x | 1.95x |
| 120 KB `HGETALL` | 1 | 2.23x | – | 1.28x |
| 1.2 MB `HGETALL` | 4 | 7.71x | 1.91x | 1.72x |

- A byte budget brings back 82–98% of small-read throughput and most of the
  p99 increase.
- Below some budget, p99 stops improving. The floor depends on the size of a
  single reply, not the byte rate: at similar byte rates, 120 KB replies give
  1.28x and 1.2 MB replies give 1.95x. Each large reply occupies the main
  thread without a break, and a budget only makes that rarer. Bounding it
  would take a cap on single-reply size, which is a non-goal (Section 1).
- On this host the overhead mode's run-to-run spread is about 0.8%. Smaller
  differences are not measurable this way.

With the guard (Part 1, serial release), same host, small-read p99 relative
to baseline. The host's 1-minute load average was 4–7 during this run,
because other workloads were running, so differences of about 0.3x are noise.

| Large reads | IO threads | Budget | Client-side limit | Guard | Guard, 64 large-reader connections |
|---|---|---|---|---|---|
| 1 MB `GET` | 1 | 25% | 1.60x | 1.65x | 1.81x |
| 1 MB `GET` | 1 | 10% | 1.41x | 1.57x | – |
| 1.2 MB `HGETALL` | 1 | 25% | 2.06x | 2.11x | 2.03x |
| 256 KB–4 MB `GET` | 1 | 25% | 2.20x | 2.48x | 2.45x |
| 1 MB `GET` | 4 | 50% | 1.74x | 2.79x | – |
| 1.2 MB `HGETALL` | 4 | 25% | 2.11x | 2.15x | 2.18x |

- Charged bandwidth matches the budget within 1% in every run, whatever the
  number of connections.
- With mixed sizes, total large-reply bandwidth is 11–13% above the budget:
  replies under the threshold are not charged.
- Without serial release, the guard was no better than no limit at high
  budgets (1.2 MB `HGETALL` at 25%: 8.70x, against 8.65x unlimited; 64
  connections of 1 MB `GET`: 15x). See Section 3.3.
- At the highest budget with 4 IO threads, the guard is still behind the
  client-side limit (2.79x against 1.74x).
- Overhead with no large readers: guard on vs. off, and this build vs.
  `unstable`, differ by -0.5% to -4% at 1 IO thread and -1% to +6% at 4,
  inside the noise of that run (spread 1–14%).

After the review fixes (charging moved to `resetClient()`, transaction and
busy-server exemptions, strictest-throttler change), a single short run at 1 IO
thread and a 25% budget (load average about 4.5):

| Large reads | Client-side limit | Guard | Guard, 64 large-reader connections |
|---|---|---|---|
| 1 MB `GET` | 1.60x | 1.87x | 1.54x |
| 1.2 MB `HGETALL` | 2.06x | 2.03x | 2.06x |

Charged bandwidth was within 0.3% of the budget. The full contention and
overhead runs have not been repeated since these changes.

## 8. Sizing

The settings are per node. Every node, primary or replica, sizes its own
budget from its own NIC and traffic.

### 8.1 `large-reply-guard-bytes-per-sec`

The budget covers only large replies. Everything else that leaves the node
uses the same NIC, so subtract it first:

```
budget = NIC x target_utilization − small-reply egress (peak)
                                  − replication egress − headroom
```

| Term | Where to measure |
|---|---|
| Target utilization | 70–80%. Above that, transmit queues build and latency rises for every client. |
| Small-reply egress at peak | `instantaneous_output_kbps` minus the large-reply share. In dry-run, the rate of `large_reply_guard_charged_bytes` gives the large-reply share. |
| Replication egress | `instantaneous_output_repl_kbps` at the write peak. Roughly write input x number of replicas. About 0 on a replica without sub-replicas. |
| Headroom | Cluster bus, slot migration, and full sync, which sends a whole RDB on top of normal traffic. |

The main thread can run out before the NIC does. Serializing collections
(`HGETALL`, `SMEMBERS`, `ZRANGE`) on one thread can top out well below the
NIC rate. Large strings are cheaper because of copy avoidance. Find this
ceiling with the harness's contention mode (Section 7.2): raise the
large-reply load until p99 of small reads starts to climb. The budget is the
lower of that ceiling and the formula above.

Lowering the budget past a certain point does not improve small-read p99 any
further, because the largest single reply sets the floor (Section 7.2). Pick
the budget for throughput and NIC headroom, not for a p99 target below that
floor.

On cloud instances advertised as "up to N Gbps", the sustained baseline is
lower than N. Size the budget from the baseline.

### 8.2 `large-reply-guard-threshold`

- Pick a size that separates the outliers from normal traffic. In dry-run,
  set `commandlog-reply-larger-than` to the candidate size and look at what
  gets logged.
- Replies below the threshold are never charged but still use the NIC. A
  lower threshold means less traffic escapes the guard. The cost is that
  more clients get flagged, which means more admission checks and more
  one-off delays.
- `1mb` (the default, the same as COMMANDLOG's) suits most workloads. Use
  `256kb` if many replies are in the hundreds of KB. Below about 64 KB the
  guard starts to behave like a general rate limiter, which is not its goal.

### 8.3 `large-reply-guard-burst`

- Leave it at auto unless output-buffer memory is tight. Setting it lower
  limits how much a burst after an idle period can pin in client buffers.
- Setting it higher absorbs bursts better, but one reply can then stall
  large readers for up to `burst / rate`.

### 8.4 `large-reply-guard-max-wait-ms` (Part 2)

- Set it a little under the shortest client timeout.
- Check that normal waits fit well inside it. One reply of size S uses
  `S / rate` of the budget. At 4.5 GB/s, a 50 MB reply uses about 11 ms.

### 8.5 Memory limits

- `client-output-buffer-limit normal <hard> <soft> <secs>`: the hard limit
  must be **above the largest legitimate reply**. Otherwise every
  legitimate large read disconnects its client.
- `maxmemory-clients`: at least the effective burst plus normal client-buffer
  use.

### 8.6 Example: 10 GB/s NIC, primary with 2 replicas

10 GB/s is an 80–100 GbE link. A "10 Gig" NIC is 10 Gb/s, which is
1.25 GB/s, so divide every number below by 8 for one of those.

| Term | Value |
|---|---|
| NIC x 70% | 7 GB/s |
| Small-reply egress at peak (measured) | −1.5 GB/s |
| Replication egress (200 MB/s of writes x 2 replicas) | −0.4 GB/s |
| Headroom | −0.6 GB/s |
| **Budget** | **≈ 4.5 GB/s** |

```
large-reply-guard dry-run              # run a week, compare would_throttle against the latency SLO
large-reply-guard-threshold 1mb
large-reply-guard-bytes-per-sec 4500m
large-reply-guard-burst 0              # auto: min(4.5 GB, 256 MB) = 256 MB
large-reply-guard-max-wait-ms 800      # Part 2; clients time out at 1 s
client-output-buffer-limit normal 512mb 128mb 10   # largest legitimate reply ~100 MB
maxmemory-clients 2g                   # ≥ 256 MB burst + normal client buffers
```

Then switch to `yes`. Tune the rate using `large_reply_guard_oldest_delay_us`
and small-read p99.

## 9. Compatibility

- Off by default. With `large-reply-guard no` there is no behavior change.
- **Part 1:** no RESP or command changes. Delayed clients see only latency,
  so client timeouts shorter than the queue wait can fire. The
  `large_reply_guard_oldest_delay_us` field makes this visible.
- **Part 2:** the error is opt-in. Clients that don't send
  `CLIENT CAPA throttle` see `-THROTTLED` only if the operator sets
  `large-reply-guard-max-wait-ms`. Set it just under the clients' timeout, so
  a client gets an error it can act on instead of a timeout that still leaves
  the server doing the work.
- Clients that multiplex many callers on one connection delay every caller
  on that connection after one large reply. This is the default for Lettuce
  and StackExchange.Redis, not an edge case. Such applications should send
  large reads over a dedicated connection, or opt in with
  `CLIENT CAPA throttle` on it.
- A client that alternates large and small reads has at most one small read
  delayed after each large one. The flag is cleared as soon as that read's
  small reply is charged.

Known limitations:

- **Reconnecting avoids the delay.** The large-reader mark belongs to the
  connection, so a client that connects, reads one large value and
  disconnects is never delayed. Its replies are still charged, so clients
  that keep their connections wait for it. Debt beyond the burst is forgiven.
  The mark is per connection on purpose: deployments commonly run every
  client as the same ACL user, so a per-user mark would delay small readers
  too.
- **Pushes during a command are charged to it.** Only pushes delivered before a
  command starts are excluded. A keyspace notification or invalidation the
  command triggers for its own client is counted with its reply.
- **CPU-heavy commands with small replies are not charged.** A script that
  reads 1 MB and returns `1`, `SORT ... STORE`, or set operations that store
  their result cost main-thread time the guard does not see.
- **Copy-avoidance tracking at high IO-thread counts.** With 7 or more IO
  threads (`min-io-threads-avoid-copy-reply`) every string reply is sent by
  reference, and the guard turns on byte tracking for it. This tracking is
  already on by default, through COMMANDLOG large-reply. But an operator who
  disabled COMMANDLOG large-reply because of its cost there (issue #2926
  measured about 25% fewer `GET`s at 9 IO threads) gets that cost back when
  enabling the guard.

## 10. Testing

- **Unit tests** (`src/unit/test_throttle.cpp`, `src/unit/test_token_bucket.cpp`):
  `throttle_charge` debt and recovery time, `throttle_setBurstTime`,
  `throttle_setRateAndBurstTime` keeping debt, `throttle_wouldThrottle`, serial
  release, rejection (instead of queueing, after the maximum wait, and not while a
  token is available), the strictest throttler across units, and a reject proc
  that deregisters the throttler.
- **Module tests** (`tests/unit/moduleapi/large-reply-guard.tcl`): a reply sent
  after `RM_BlockClient` is charged.
- **Integration tests** (`tests/unit/large-reply-guard.tcl`):
  - small replies are never charged or delayed
  - a large reader's next command waits once, for about `debt / rate`
  - other clients are not delayed while a large reader waits
  - dry-run counts without delaying
  - priority connections are charged but not delayed
  - setting the guard to `no` releases queued clients
  - the auto burst resolves to `min(1 s of budget, 256m)`
  - a transaction from a large reader runs whole, with and without
    `CLIENT CAPA throttle`, and past max-wait
  - a blocking command is charged when it is served
  - pub/sub messages are not charged to the subscriber's next command
  - a large reader's `SCRIPT KILL` is answered during a busy script
  - switching from `yes` to `dry-run` releases queued clients
  - postponed commands are checked again after `CLIENT PAUSE`
  - the idle timeout does not disconnect a waiting client
  - turning the guard off clears large-reader marks
  - `max-wait-ms` rejects values that would overflow
  - `EXEC` and `EVAL` are charged once, and `EVAL` is charged what it returns
  - the copy-avoidance path is charged with COMMANDLOG large-reply off
- **Part 2 integration tests:**
  - a `CLIENT CAPA throttle` client gets `-THROTTLED` with a retry hint, and
    the command does not run
  - a client without the capability is rejected once `max-wait-ms` passes
  - `errorstat_THROTTLED` and the reject counters are updated
  - dry-run counts would-be rejections

## 11. Relevant code

- [`src/throttle.c`](../src/throttle.c),
  [`src/throttle.h`](../src/throttle.h): the throttling framework.
- [`src/throttle_token_bucket.c`](../src/throttle_token_bucket.c): token
  bucket and debt bounding.
- [`src/throttle_large_reply.c`](../src/throttle_large_reply.c),
  [`src/throttle_large_reply.h`](../src/throttle_large_reply.h): the guard.
- [`tests/unit/large-reply-guard.tcl`](../tests/unit/large-reply-guard.tcl):
  functional tests. [`tests/perf/large-reply-guard.tcl`](../tests/perf/large-reply-guard.tcl):
  the measurement harness (Section 7.2).
- [`src/throttle_repl.c`](../src/throttle_repl.c): the existing throttler,
  a reference for INFO wiring.
- [`src/server.c`](../src/server.c): `afterCommand()`, `rejectCommandSds()`, and the throttle
  check in `processCommand()`.
- [`src/networking.c`](../src/networking.c): `_addReplyToBufferOrList()`,
  `addReplyBulk()`, `tryAvoidBulkStrCopyToReply()`, `resetClient()` (where the
  guard charges), `AddReplyFromClient()`.
- [`src/commandlog.c`](../src/commandlog.c): large-reply logging, which
  reads the same counter.
- [`src/blocked.c`](../src/blocked.c): `blockPostponeClient()` and the
  re-execution of blocked commands. [`src/timeout.c`](../src/timeout.c): the
  idle-timeout exemption.
