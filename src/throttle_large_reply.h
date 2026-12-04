/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 *
 * The large reply guard, a plug-in for the generic throttler (throttle.h).
 *
 * Limits the bandwidth spent on large replies. When a top-level command's reply is at
 * least large-reply-guard-threshold bytes, its size is charged against a shared byte
 * budget (large-reply-guard-bytes-per-sec) and the client is flagged as a large reader.
 * The budget may go negative. A flagged client's next command waits until the budget is
 * positive again. Clients that only get small replies are never flagged, so they never
 * wait. A client that sent CLIENT CAPA THROTTLE gets a -THROTTLED error instead of
 * waiting, and with large-reply-guard-max-wait-ms set, any client that waits longer than
 * that gets the error. See design-docs/large-reply-guard.md.
 */

#ifndef THROTTLE_LARGE_REPLY_H
#define THROTTLE_LARGE_REPLY_H

#include "sds.h"
#include <stdbool.h>

typedef struct client client;

#define LARGE_REPLY_GUARD_NO 0
#define LARGE_REPLY_GUARD_DRY_RUN 1
#define LARGE_REPLY_GUARD_YES 2

/* One token of the guard's throttler is this many reply bytes. The throttle framework caps
 * rates at THROTTLE_UNLIMITED_RATE (1e7) tokens/sec, so one token per byte would cap the
 * budget at 10 MB/s. Config bounds follow from it. */
#define LARGE_REPLY_GUARD_TOKEN_BYTES 4096LL
#define LARGE_REPLY_GUARD_MIN_BYTES_PER_SEC LARGE_REPLY_GUARD_TOKEN_BYTES
#define LARGE_REPLY_GUARD_MAX_BYTES_PER_SEC (10000000LL * LARGE_REPLY_GUARD_TOKEN_BYTES)
#define LARGE_REPLY_GUARD_MIN_THRESHOLD LARGE_REPLY_GUARD_TOKEN_BYTES

struct throttleLargeReplyConfig {
    int mode;                /* LARGE_REPLY_GUARD_NO / _DRY_RUN / _YES */
    long long threshold;     /* Replies of at least this many bytes are charged. */
    long long bytes_per_sec; /* Budget for large-reply bytes across all clients. */
    long long burst;         /* Bytes that can go out at once after idle time; 0 is auto. */
    long long max_wait_ms;   /* Queued clients waiting longer get -THROTTLED; 0 is no limit. */
};
extern struct throttleLargeReplyConfig throttleLargeReply_config;

static inline bool throttleLargeReply_enabled(void) {
    return throttleLargeReply_config.mode != LARGE_REPLY_GUARD_NO;
}

/* Register the throttler at startup if the guard is configured on. */
void throttleLargeReply_init(void);

/* Config apply callback for all large-reply-guard* configs. */
int throttleLargeReply_applyConfig(const char **err);

/* Record the reply counter when processCommand() starts a command, so that bytes pushed to
 * the client before it (pub/sub messages, invalidations, MONITOR) are not charged to it. */
static inline void throttleLargeReply_commandStart(client *c) {
    if (throttleLargeReply_enabled()) c->large_reply_bytes_start = c->net_output_bytes_curr_cmd;
}

/* Mark that a top-level command ran. Call from afterCommand() at execution nesting 0, except
 * for the re-execution of a blocked command, whose first run was already marked. */
void throttleLargeReply_afterCommand(client *c);

/* Charge the reply of a command that ran and update the client's large-reader flag. Called
 * from resetClient(), where the reply counter is cleared, so a command is charged exactly
 * once, including blocked commands served later and module replies after RM_BlockClient. */
void throttleLargeReply_commandDone(client *c);

/* Append large reply guard metrics to the INFO output string. */
sds throttleLargeReply_sdscatInfoMetrics(sds info);

#endif
