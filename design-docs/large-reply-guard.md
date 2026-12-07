# Design Document: Large Reply Guard

## Status

Work in progress. Delivered in two parts:

- **Part 1:** the guard delays clients. No new errors.
- **Part 2:** clients can opt in to an explicit `-THROTTLED` error, and
  operators can cap how long other clients wait. The new error and the new
  `CLIENT CAPA` value need a major decision.

Open questions:

1. Is 256 MB the right cap for the default burst (Section 3)?
2. Is the free-text retry hint in `-THROTTLED` enough, or should it be
   machine-readable?
3. Is a separate budget per ACL user needed in the first version?
4. Are priority connections enough as an exemption, or is an explicit one
   needed (an ACL flag, `CLIENT NO-THROTTLE`)?

## 1. Problem

Reads that return large values (`GET` on multi-MB strings, `HGETALL`,
`SMEMBERS` or `LRANGE` on big collections, `MGET` of many large values) cost
the server in proportion to the bytes they send:

- they fill the network link, and
- they hold the main thread while the reply is built.

Every other client pays for it. In local measurements, small reads running
next to unlimited large reads had 3 to 9 times their normal p99 latency and
2 to 4 times less throughput.

Today Valkey can only observe this (COMMANDLOG large-reply) or disconnect the
client (`client-output-buffer-limit`, `maxmemory-clients`). Nothing limits the
rate.

**Goal:** cap the bandwidth spent on large replies, so that clients sending
small requests keep their latency and throughput, without costing anything on
the normal path.

**Non-goals:**

- Limiting the size of a single reply.
- Estimating reply sizes before a command runs.
- Hot keys with small values.
- Fairness between ACL users (open question 3).

## 2. How it works

Each connection is in one of three states:

```mermaid
---
title: A connection under the large reply guard
---
stateDiagram-v2
    direction TB
    state Ran <<choice>>
    [*] --> Normal
    Normal --> LargeReader: large reply, charged
    LargeReader --> Normal: budget positive, small reply
    LargeReader --> LargeReader: budget positive, large reply
    LargeReader --> Waiting: budget in debt
    Waiting --> Ran: budget recovers, command runs
    Waiting --> LargeReader: refused with -THROTTLED (Part 2)
    Ran --> LargeReader: large reply
    Ran --> Normal: small reply
```

A large reply is one of at least `large-reply-guard-threshold` bytes.

- **Normal:** the connection's last reply was small. Its commands run
  immediately and never draw from the budget.
- **LargeReader:** its last reply was large and was charged, so its next
  command checks the budget first. Each arrow leaving this state is that next
  command: it runs at once if the budget is positive, and waits otherwise.
  Either way the check is then done, so a small reply returns the connection
  to Normal. The check falls on the command after a large reply because a
  reply's size is only known once it has been built.
- **Waiting:** the budget is in debt. The server stops reading from the
  connection until the budget recovers.

Over time, with one large reader and one small reader:

```mermaid
---
title: A large reader and a small reader sharing one budget
---
sequenceDiagram
    participant L as Large reader
    participant S as Small reader
    participant V as Valkey
    participant B as Shared budget

    L->>V: GET big
    V-->>L: 1 MB reply
    V->>B: charge 1 MB (budget now in debt)
    S->>V: GET small
    V-->>S: reply (never waits)
    L->>V: GET big
    V->>B: budget positive?
    B-->>V: no
    Note over L,V: the large reader waits, Valkey stops reading from it
    S->>V: GET small
    V-->>S: reply (never waits)
    Note over V,B: the budget refills at bytes-per-sec, the large reader is released
    V-->>L: 1 MB reply
    V->>B: charge 1 MB
```

- **One shared budget.** Every large reply, from any client, is charged
  against the same bytes-per-second budget, after the reply has been built,
  using its actual size.
- **Only large readers wait.** A connection whose last command returned a
  large reply waits before its next command until the budget is positive
  again. Connections that only get small replies are never delayed and never
  draw from the budget.
- **Debt is bounded.** The budget can go negative by at most one burst, so a
  single huge reply holds up other large readers for at most `burst / rate`.
- **Waiting clients are released one at a time.** Each released client runs
  and is charged before the next one is released, so large replies are spread
  out instead of arriving in bursts that stall the main thread.
- **Waiting is TCP backpressure.** The server stops reading from a waiting
  client; its pipelined commands wait behind it.

### Never delayed

- **Transactions.** `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` and the
  commands queued in a transaction. Rejecting part of a pipelined transaction
  would let the rest run outside it. The transaction's reply is charged as a
  whole, so the client's next command waits instead.
- **Priority connections** (`priority-subnets`). They are charged, so their
  large replies still count, but they never wait: an operator can always get
  in.
- **Replication, AOF loading, internal clients and slot migration.** Not
  charged at all; their traffic is not client reads.
- **While the server is busy** (a long script, a yielding module command,
  asynchronous loading). Nothing is queued then, so `SCRIPT KILL` still gets
  through.

Waiting clients are also not disconnected by the idle `timeout`, and a command
held back by `CLIENT PAUSE` is checked again when the pause ends.

### What counts as the reply

- **Blocking commands** (`BLPOP`, `XREAD BLOCK`, ...) are charged when they
  are served.
- **Module commands** that reply later from a background thread are charged
  when they reply.
- **`EXEC`** is charged for all of its queued commands' replies together.
- **Scripts** are charged for what they return, not for what they read.
- **Pub/sub messages, keyspace notifications, client-side caching
  invalidations and `MONITOR` output** delivered to a client are not charged.

## 3. User-visible interfaces

### Configuration

| Config | Default | Meaning |
|---|---|---|
| `large-reply-guard` | `no` | `yes` to enable the guard. |
| `large-reply-guard-threshold` | `1mb` | Replies at least this size are charged. |
| `large-reply-guard-bytes-per-sec` | `100m` | The shared budget. |
| `large-reply-guard-burst` | `0` (auto) | Bytes that can go out at once after an idle period; also the most debt one reply can create. Auto is one second of budget, at most 256 MB. |
| `large-reply-guard-max-wait-ms` | `0` (no limit) | Part 2: a client that has waited longer gets `-THROTTLED`. |

All are modifiable at runtime. Turning the guard off releases all waiting
clients at once.

### Opting in to an error (Part 2)

A client that prefers an error to waiting sends `CLIENT CAPA throttle`. When
it would have to wait, its command is refused before running:

```
-THROTTLED large reply budget exhausted, retry in 150 ms
```

The command does not run and is not charged. A retry that comes too early is
refused again. A new error is used deliberately: cluster clients retry
`-TRYAGAIN` immediately, and `-BUSY` means a script is running.

Transactions are never refused, for the reason given in Section 2.

### Observability

`INFO throttling` reports whether the guard is on, the rate and effective burst, the bytes and
commands charged, the commands delayed and refused, the clients waiting now
and the longest current wait. Refusals also appear as `errorstat_THROTTLED`.

## 4. Rollout and sizing

1. Enable the guard with a budget well above current traffic. Large replies
   are counted, so `INFO throttling` shows the real large-reply bandwidth, but
   nobody waits.
2. Lower the budget step by step towards the target below, watching the
   commands delayed, the longest wait and small-read p99.
3. To back out, raise the budget again, or turn the guard off, which releases
   waiting clients at once.

**Budget.** The budget only covers large replies. Everything else that leaves
the node shares the same link, so subtract it:

```
budget = link capacity x 70-80%
         - small-reply traffic at peak
         - replication traffic
         - headroom (cluster bus, slot migration, full sync)
```

For example, a 10 GB/s link on a primary with two replicas leaves about
4.5 GB/s. The main thread can run out before the link does (serializing large
collections is expensive), so the budget may need to be lower. Valkey's
`m`/`g` suffixes are decimal and `mb`/`gb` binary, so `4500m` means 4.5 GB/s.

**Other settings:**

- **Threshold:** `1mb` suits most workloads; COMMANDLOG large-reply shows
  where the outliers are.
- **Burst:** leave it on auto unless client memory is tight.
- **Max wait:** set it a little under the shortest client-side timeout, so a
  client gets an error it can act on instead of a timeout.
- **`client-output-buffer-limit`:** the hard limit must stay above the
  largest legitimate reply.
- **`maxmemory-clients`:** at least the burst plus normal client buffers.

## 5. Compatibility

- Off by default; no behavior change unless enabled.
- **Part 1** changes no protocol or command: a delayed client only sees
  higher latency. A client whose own timeout is shorter than the wait times
  out.
- **Part 2** is opt-in: clients that don't send `CLIENT CAPA throttle` see
  `-THROTTLED` only if the operator sets a maximum wait.
- **Multiplexed connections:** clients that share one connection among many
  callers (the default in Lettuce and StackExchange.Redis) delay every caller
  on it after one large reply. Large reads should use their own connection,
  or that connection should opt in to `-THROTTLED`.

## 6. Known limitations

- **Reconnecting avoids the delay.** The large-reader mark belongs to the
  connection, so connect, read one large value, disconnect is never delayed;
  its reply is still charged, so others wait for it. The mark is per
  connection on purpose: deployments commonly run every client as one ACL
  user, and a per-user mark would delay small readers too.
- **CPU-heavy commands with small replies are not charged**, such as a script
  that reads a lot and returns little.
- **There is a floor on small-read latency.** A budget makes main-thread
  stalls rarer, not shorter: each large reply still occupies the main thread
  while it is built. Below some budget, small-read p99 stops improving. Only a
  cap on single-reply size would lower that floor, which is a non-goal.
- **Cost at high IO-thread counts.** The guard needs reply sizes counted on
  the main thread. That counting is already on by default (COMMANDLOG
  large-reply). An operator who turned COMMANDLOG large-reply off to avoid its
  cost at high IO-thread counts gets that cost back (issue #2926).

## 7. Validation

A measurement harness compares small-read latency next to large reads with
no limit and with the guard. The budget was set to 25% of the bandwidth the
large reads reached with no limit: for 1 MB `GET`s, which pushed about
11.4 GB/s unlimited, a budget of about 2.85 GB/s. On one macOS host over
loopback, small-read p99 relative to an idle server:

| Large reads | No limit | Guard |
|---|---|---|
| 1 MB `GET` | 2.9x | 1.6x to 1.9x |
| 1.2 MB `HGETALL` | 8.6x | 2.0x to 2.1x |

- The guard holds the budget within 1%, including with 64 large-reader
  connections.
- Releasing waiting clients one at a time is essential. Releasing them
  together left p99 no better than with no limit at all.
- Not yet shown: that the guard adds no measurable overhead when idle (the
  host was too noisy), results at 9 IO threads, and results on a real network
  link.

Unit, integration and module tests cover the behavior in Section 2, except
the slot-migration exemption and the push types other than pub/sub, which are
not tested individually.
