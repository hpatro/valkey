/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "server.h"
#include "throttle_large_reply.h"
#include "throttle.h"

#include <math.h>

/* Configuration instance. */
struct throttleLargeReplyConfig throttleLargeReply_config;

/* With 4 KiB tokens the budget can go up to about 40 GB/s. Admitting a flagged client takes
 * one token, which is small next to the threshold. */
static const double TOKEN_BYTES = (double)LARGE_REPLY_GUARD_TOKEN_BYTES;

/* The auto burst is one second of budget, but at most this much: the burst also bounds
 * how much a burst after idle time can pin in client output buffers. */
static const long long AUTO_BURST_MAX_BYTES = 256LL * 1024 * 1024;

static const char *const METRICS_NAME = "large_reply_guard";

static throttler *guard_throttler = NULL;
static int registered_mode = LARGE_REPLY_GUARD_NO; /* mode guard_throttler was set up for */

extern int ProcessingEventsWhileBlocked;

static struct {
    long long charged_bytes;
    long long charged_commands;
    long long dry_run_would_throttle;
    long long dry_run_would_reject;
} metrics = {0};

static long long effectiveBurstBytes(void) {
    long long burst = throttleLargeReply_config.burst;
    if (burst == 0) burst = min(throttleLargeReply_config.bytes_per_sec, AUTO_BURST_MAX_BYTES);
    return burst;
}

/* Transaction commands, and commands queued inside a transaction, are never delayed or
 * rejected: rejecting MULTI or WATCH would let the rest of a pipelined transaction run
 * outside it, as processCommand() avoids for -BUSY. */
static bool isTransactionCommand(client *c) {
    serverCommandProc *proc = c->cmd->proc;
    return c->flag.multi || proc == multiCommand || proc == execCommand || proc == discardCommand ||
           proc == watchCommand || proc == unwatchCommand;
}

/* Criteria: clients whose last command produced a large reply. Clients on a priority
 * connection are charged but never delayed, so an operator can always get in. */
static bool criteriaProc(client *c, void *priv_data) {
    UNUSED(priv_data);
    if (!c->flag.large_reader || connIsPriority(c->conn)) return false;
    if (isTransactionCommand(c)) return false;
    /* While a busy script, a yielding module command or async loading runs, only file events
     * are processed, so a queued client would not be released until it ends. */
    if (ProcessingEventsWhileBlocked) return false;
    if (throttleLargeReply_config.mode == LARGE_REPLY_GUARD_DRY_RUN) {
        /* The framework may check the criteria more than once for a command (when other
         * throttlers match too), so count each command once. */
        if (!c->flag.large_reply_dry_counted) {
            c->flag.large_reply_dry_counted = 1;
            if (throttle_wouldThrottle(guard_throttler)) {
                if (c->capa & CLIENT_CAPA_THROTTLE)
                    metrics.dry_run_would_reject++;
                else
                    metrics.dry_run_would_throttle++;
            } else {
                /* Take the admission token yes-mode would take, so both see the same bucket. */
                throttle_charge(guard_throttler, 1.0);
            }
        }
        return false;
    }
    return true;
}

/* Clients that sent CLIENT CAPA THROTTLE get an error instead of waiting. */
static bool shouldRejectProc(client *c, void *priv_data) {
    UNUSED(priv_data);
    return c->capa & CLIENT_CAPA_THROTTLE;
}

static void rejectProc(client *c, double ms_until_available, void *priv_data) {
    UNUSED(priv_data);
    long long retry_ms = ms_until_available > 1 ? (long long)ceil(ms_until_available) : 1;
    rejectCommandFormat(c, 1, "-THROTTLED large reply budget exhausted, retry in %lld ms", retry_ms);
}

static void applyRate(void) {
    double rate = (double)throttleLargeReply_config.bytes_per_sec;
    /* Rate and burst together, so outstanding debt and saved tokens are clamped once, to the
     * final bucket size. A fresh throttler starts at the framework's initial fill, so it ends
     * up with exactly one burst. */
    throttle_setRateAndBurstTime(guard_throttler, rate / TOKEN_BYTES, (double)effectiveBurstBytes() / rate);
}

/* Clear every client's large-reader mark. Marks are only maintained while the guard is on,
 * so they are stale once it is turned off. */
static void clearLargeReaderMarks(void) {
    listIter li;
    listNode *ln;
    listRewind(server.clients, &li);
    while ((ln = listNext(&li)) != NULL) {
        client *c = listNodeValue(ln);
        c->flag.large_reader = 0;
        c->flag.large_reply_ran = 0;
    }
}

static void updateThrottler(void) {
    int mode = throttleLargeReply_config.mode;
    /* Leaving yes, or turning the guard off, releases queued clients: a deregistered
     * throttler is drained at an unlimited rate. Dry-run then starts from a fresh bucket. */
    if (guard_throttler && (mode == LARGE_REPLY_GUARD_NO || (registered_mode == LARGE_REPLY_GUARD_YES && mode != LARGE_REPLY_GUARD_YES))) {
        throttle_deregister(guard_throttler);
        guard_throttler = NULL;
    }
    registered_mode = mode;
    if (mode == LARGE_REPLY_GUARD_NO) {
        clearLargeReaderMarks();
        return;
    }
    /* Kept registered while the mode stays the same: deregistering frees the bucket, which
     * would forgive outstanding debt. */
    if (!guard_throttler) {
        guard_throttler = throttle_register(criteriaProc, NULL, METRICS_NAME);
        /* Replies are charged after they are built, so queued large readers are released
         * one at a time. Otherwise one timer tick's credit lets all of them run back to
         * back, which stalls the main thread for everyone else. */
        throttle_setSerialRelease(guard_throttler, true);
    }
    if (mode == LARGE_REPLY_GUARD_YES)
        throttle_setRejection(guard_throttler, shouldRejectProc, rejectProc, throttleLargeReply_config.max_wait_ms);
    else
        throttle_setRejection(guard_throttler, NULL, NULL, 0);
    applyRate();
}

void throttleLargeReply_init(void) {
    updateThrottler();
}

int throttleLargeReply_applyConfig(const char **err) {
    UNUSED(err);
    updateThrottler();
    return 1;
}

/* Internal clients (Lua, modules, AOF loading), the primary link and slot-migration clients
 * are never charged: their traffic is not client reads. */
static bool isChargeable(client *c) {
    return c->conn && !mustObeyClient(c) && !c->slot_migration_job;
}

void throttleLargeReply_afterCommand(client *c) {
    if (isChargeable(c)) c->flag.large_reply_ran = 1;
}

void throttleLargeReply_commandDone(client *c) {
    c->flag.large_reply_ran = 0;
    if (!guard_throttler) return; /* the guard was turned off while the command ran */

    /* Only bytes added since the command started. The counter can also have been cleared
     * meanwhile (sharded pub/sub delivery to this client), then all of it is counted. */
    unsigned long long curr = c->net_output_bytes_curr_cmd;
    unsigned long long start = c->large_reply_bytes_start;
    unsigned long long bytes = curr >= start ? curr - start : curr;
    c->large_reply_bytes_start = 0;
    if (bytes < (unsigned long long)throttleLargeReply_config.threshold) {
        c->flag.large_reader = 0;
        return;
    }
    metrics.charged_bytes += bytes;
    metrics.charged_commands++;
    throttle_charge(guard_throttler, (double)bytes / TOKEN_BYTES);
    c->flag.large_reader = 1;
}

static const char *modeName(int mode) {
    switch (mode) {
    case LARGE_REPLY_GUARD_DRY_RUN: return "dry-run";
    case LARGE_REPLY_GUARD_YES: return "yes";
    default: return "no";
    }
}

sds throttleLargeReply_sdscatInfoMetrics(sds info) {
    throttleMetrics m;
    throttle_getMetrics(METRICS_NAME, &m);
    info = sdscatprintf(info,
                        "large_reply_guard_mode:%s\r\n"
                        "large_reply_guard_rate_bytes_per_sec:%lld\r\n"
                        "large_reply_guard_burst_bytes:%lld\r\n"
                        "large_reply_guard_charged_bytes:%lld\r\n"
                        "large_reply_guard_charged_commands:%lld\r\n"
                        "large_reply_guard_throttled_commands:%lld\r\n"
                        "large_reply_guard_throttled_clients:%d\r\n"
                        "large_reply_guard_oldest_delay_us:%lld\r\n"
                        "large_reply_guard_rejected_commands:%lld\r\n"
                        "large_reply_guard_dry_run_would_throttle:%lld\r\n"
                        "large_reply_guard_dry_run_would_reject:%lld\r\n",
                        modeName(throttleLargeReply_config.mode),
                        throttleLargeReply_config.bytes_per_sec,
                        effectiveBurstBytes(),
                        metrics.charged_bytes,
                        metrics.charged_commands,
                        m.num_commands_throttled,
                        m.num_clients_throttled,
                        m.oldest_client_delay_us,
                        m.num_commands_rejected,
                        metrics.dry_run_would_throttle,
                        metrics.dry_run_would_reject);
    return info;
}
