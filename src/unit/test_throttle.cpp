/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 *
 * Unit tests for throttle.h.
 */

#include "generated_wrappers.hpp"

#include "fake_connection.hpp"

extern "C" {
#include "script.h"
#include "throttle.h"
static monotime fakeGetMonotonicUs(void);
static monotime (*origGetMonotonicUs)(void);

static bool fakeWriteCriteria(client *c, void *priv_data) {
    UNUSED(priv_data);
    return c->cmd && (c->cmd->flags & CMD_WRITE);
}

static int fakeRejectCount;
static double fakeRejectLastMs;
static bool fakeShouldRejectResult;

static bool fakeShouldReject(client *c, void *priv_data) {
    UNUSED(c);
    UNUSED(priv_data);
    return fakeShouldRejectResult;
}

static throttler *fakeRejectDeregisters; /* if set, the reject proc deregisters this throttler */

static void fakeReject(client *c, double ms_until_available, void *priv_data) {
    UNUSED(c);
    UNUSED(priv_data);
    fakeRejectCount++;
    fakeRejectLastMs = ms_until_available;
    if (fakeRejectDeregisters) {
        throttler *t = fakeRejectDeregisters;
        fakeRejectDeregisters = NULL;
        throttle_deregister(t);
    }
}
}

static monotime fakeMonotimeUs;

/* Stands in for processPendingCommandAndInputBuffer() executing every queued command. */
static int drainCommandQueue(client *c) {
    c->flag.pending_command = 0;
    c->cmd_queue.off = c->cmd_queue.len;
    return C_OK;
}

/* Stands in for processPendingCommandAndInputBuffer() throttling the next queued command. */
static int rethrottleClient(client *c) {
    c->cmd_queue.off = c->cmd_queue.len;
    c->conn->read_handler = NULL;
    return C_OK;
}

static monotime fakeGetMonotonicUs(void) {
    return fakeMonotimeUs;
}

class ThrottleTest : public ::testing::Test {
  protected:
    MockValkey mock;
    RealValkey real;
    serverCommand get_cmd;
    serverCommand set_cmd;
    static inline ConnectionType dummyConnType = {0};

    static void SetUpTestSuite() {
        memset(&server, 0, sizeof(valkeyServer));
        server.hz = CONFIG_DEFAULT_HZ;
        server.logfile = (char *)"";
        dummyConnType.set_read_handler = dummySetReadHandler;
        throttle_init();

        origGetMonotonicUs = getMonotonicUs;
        getMonotonicUs = fakeGetMonotonicUs;
    }

    static void TearDownTestSuite() {
        getMonotonicUs = origGetMonotonicUs;
    }

    void SetUp() override {
        fakeMonotimeUs = 100;
        fakeRejectCount = 0;
        fakeRejectLastMs = 0;
        fakeShouldRejectResult = true;
        fakeRejectDeregisters = NULL;
        get_cmd = {0};
        get_cmd.fullname = (sds) "get";
        get_cmd.proc = getCommand;
        get_cmd.flags = CMD_READONLY;

        set_cmd = {0};
        set_cmd.fullname = (sds) "set";
        set_cmd.proc = setCommand;
        set_cmd.flags = CMD_WRITE;
    }

    void TearDown() override {
    }

    static int dummySetReadHandler(connection *conn, ConnectionCallbackFunc func) {
        conn->read_handler = func;
        return C_OK;
    }

    /* A set_read_handler that always fails, to simulate a connection error. */
    static int failSetReadHandler(connection *conn, ConnectionCallbackFunc func) {
        UNUSED(conn);
        UNUSED(func);
        return C_ERR;
    }

    client *createFakeClient(int client_id, bool write_command) {
        client *c = (client *)zcalloc(sizeof(client));
        c->id = client_id;
        c->conn = (connection *)zcalloc(sizeof(connection));
        c->conn->type = &dummyConnType;
        c->conn->read_handler = (ConnectionCallbackFunc)1;
        c->flag.pending_command = 1;
        c->argc = 1;
        c->cmd = write_command ? &set_cmd : &get_cmd;
        return c;
    }

    void freeFakeClient(client *c) {
        EXPECT_EQ(c->throttler, nullptr);
        EXPECT_EQ(c->throttle_node, nullptr);
        EXPECT_EQ(c->flag.throttled, 0ULL);
        if (c->conn) zfree(c->conn);
        zfree(c);
    }

    bool clientIsThrottled(client *c) {
        bool throttled = c->flag.throttled == 1;
        if (throttled) {
            EXPECT_EQ(c->conn->read_handler, nullptr);
            EXPECT_NE(c->throttler, nullptr);
            EXPECT_NE(c->throttle_node, nullptr);
            EXPECT_EQ(c->flag.throttle_checked, 1ULL);
            EXPECT_NE(c->throttle_start, 0ULL);
        } else {
            EXPECT_EQ(c->throttler, nullptr);
            EXPECT_EQ(c->throttle_node, nullptr);
            EXPECT_EQ(c->throttle_start, 0ULL);
            EXPECT_EQ(c->flag.throttle_multi, 0ULL);
        }
        return throttled;
    }

    void verifyThrottler(const char *metric_name, int clients_throttled, int cmds_throttled) {
        throttleMetrics m;
        throttle_getMetrics(metric_name, &m);
        EXPECT_EQ(m.num_clients_throttled, clients_throttled);
        EXPECT_EQ(m.num_commands_throttled, cmds_throttled);
    }
};

using ThrottleDeathTest = ThrottleTest;

/* ---- throttle_throttleClientIfNeeded tests ---- */

TEST_F(ThrottleTest, noThrottlerPassesThrough) {
    client *c = createFakeClient(1, true);
    /* No throttler registered yet, nothing to throttle. */
    EXPECT_FALSE(throttle_throttleClientIfNeeded(c));
    EXPECT_FALSE(clientIsThrottled(c));
    freeFakeClient(c);
}

TEST_F(ThrottleTest, throttleHappyCase) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    client *c = createFakeClient(1, true);
    throttle_setRate(t, 0.0); // This will empty the bucket

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));
    EXPECT_TRUE(clientIsThrottled(c));

    EXPECT_FALSE(throttle_throttleClientIfNeeded(c)); // We don't throttle client if it's already throttled
    verifyThrottler("fake_throttler", 1, 1);

    /* Drain via timeProc */
    throttle_setRate(t, THROTTLE_UNLIMITED_RATE);
    fakeMonotimeUs += 1000000;
    EXPECT_CALL(mock, queueClientForReprocessing(c)).Times(1);
    long long ret = timeProc(server.el, 1, clientData);
    EXPECT_EQ(ret, AE_NOMORE);

    EXPECT_FALSE(clientIsThrottled(c));
    verifyThrottler("fake_throttler", 0, 1);

    throttle_deregister(t);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, criteriaMismatchPassesThrough) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRate(t, 0.0);
    client *c = createFakeClient(1, false); // client with read command

    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _)).Times(0);
    EXPECT_FALSE(throttle_throttleClientIfNeeded(c));
    EXPECT_FALSE(clientIsThrottled(c));
    verifyThrottler("fake_throttler", 0, 0);

    throttle_deregister(t);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, tokenAvailablePassesThrough) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler"); /* starts at UNLIMITED rate, full bucket */
    client *c = createFakeClient(1, true);

    /* Criteria matches, tokens are available, consume token and proceed. */
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _)).Times(0);
    EXPECT_FALSE(throttle_throttleClientIfNeeded(c));
    EXPECT_FALSE(clientIsThrottled(c));
    verifyThrottler("fake_throttler", 0, 0);

    throttle_deregister(t);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, deregisteredThrottlerDrainsButDoesNotThrottleNewClients) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRate(t, 0.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));

    /* Queue a client so the throttler cannot be freed on deregister. */
    client *queued = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(queued));
    EXPECT_TRUE(clientIsThrottled(queued));

    /* Deregister with a non-empty queue: the throttler stays alive in CLEANUP
     * state (still draining the queued client) but must not throttle new clients. */
    throttle_deregister(t);

    /* A new matching write command passes through untouched. */
    client *fresh = createFakeClient(2, true);
    EXPECT_FALSE(throttle_throttleClientIfNeeded(fresh));
    EXPECT_FALSE(clientIsThrottled(fresh));
    verifyThrottler("fake_throttler", 1, 1);

    /* Drain via timeProc — deregister already set rate to UNLIMITED. */
    fakeMonotimeUs += 1000000;
    EXPECT_CALL(mock, queueClientForReprocessing(queued)).Times(1);
    long long ret = timeProc(server.el, 1, clientData);
    EXPECT_EQ(ret, AE_NOMORE);
    verifyThrottler("fake_throttler", 0, 1);

    freeFakeClient(queued);
    freeFakeClient(fresh);
}

TEST_F(ThrottleTest, strictestThrottlerThrottle) {
    /* Two throttlers both match a write command. The strictest (lowest rate)
     * wins: the client is queued under it and the multi-match flag is set so
     * the other bucket is charged on release. */
    throttler *loose = throttle_register(fakeWriteCriteria, NULL, "loose"); /* UNLIMITED */
    throttler *strict = throttle_register(fakeWriteCriteria, NULL, "strict");
    throttle_setRate(strict, 0.0); /* no tokens -> strictest */

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));

    client *c = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));
    EXPECT_TRUE(clientIsThrottled(c));
    EXPECT_EQ(c->flag.throttle_multi, 1ULL); /* matched >1 throttler */

    /* Queued under the strict throttler; the loose one is untouched. */
    verifyThrottler("strict", 1, 1);
    verifyThrottler("loose", 0, 0);

    /* Drain via timeProc. */
    throttle_setRate(strict, THROTTLE_UNLIMITED_RATE);
    fakeMonotimeUs += 1000000;
    EXPECT_CALL(mock, tokenBucket_tryConsume(_, _, false)).WillOnce(Return(true));
    EXPECT_CALL(mock, tokenBucket_tryConsume(_, _, true)).WillOnce(Return(true));
    EXPECT_CALL(mock, queueClientForReprocessing(c)).Times(1);
    long long ret = timeProc(server.el, 1, clientData);
    EXPECT_EQ(ret, AE_NOMORE);
    EXPECT_EQ(c->flag.throttle_multi, 0ULL);

    throttle_deregister(loose);
    throttle_deregister(strict);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, strictestThrottlerNonThrottle) {
    /* Two throttlers both match, but the strictest still has a token, so the
     * client passes through (not throttled). Because it matched >1 throttler,
     * consumeOtherThrottlers also charges the other bucket on the pass path. */
    throttler *loose = throttle_register(fakeWriteCriteria, NULL, "loose"); /* UNLIMITED */
    throttler *strict = throttle_register(fakeWriteCriteria, NULL, "strict");
    throttle_setRate(strict, 1.0);

    client *c = createFakeClient(1, true);

    EXPECT_CALL(mock, tokenBucket_tryConsume(_, _, true)).WillOnce(Return(true)); // Force consume the loose bucket
    EXPECT_FALSE(throttle_throttleClientIfNeeded(c));                             // token available -> passes through
    EXPECT_FALSE(clientIsThrottled(c));
    EXPECT_EQ(c->flag.throttle_multi, 0ULL); // multi flag is only set on the defer path */

    /* Neither throttler queued the client. */
    verifyThrottler("loose", 0, 0);
    verifyThrottler("strict", 0, 0);

    throttle_deregister(loose);
    throttle_deregister(strict);
    freeFakeClient(c);
}

/* ---- throttler rate tests ---- */

TEST_F(ThrottleTest, adjustRatePolicyIncrease) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler"); /* starts UNLIMITED */

    /* Increase while already UNLIMITED is a no-op. */
    EXPECT_DOUBLE_EQ(throttle_adjustRate(t, 2.0), THROTTLE_UNLIMITED_RATE);

    /* Recover from halted state jumps to the fixed restart rate (100 ops/sec). */
    throttle_setRate(t, 0.0);
    EXPECT_DOUBLE_EQ(throttle_adjustRate(t, 2.0), 100.0);

    /* Normal increase: 100 * (2.0 - 1.0) = 200. */
    EXPECT_DOUBLE_EQ(throttle_adjustRate(t, 2.0), 200.0);

    /* Tiny multiplier still increases by the minimum step of 1 ops/sec. */
    EXPECT_DOUBLE_EQ(throttle_adjustRate(t, 1.00001), 201.0);

    throttle_deregister(t);
}

TEST_F(ThrottleTest, adjustRatePolicyDecrease) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler"); /* starts UNLIMITED */

    EXPECT_CALL(mock, tpsCalculator_averageTps(_)).WillRepeatedly(Return(500.0)); /* incoming TPS */

    /* Decreasing a rate that is still above incoming snaps straight down to incoming. */
    EXPECT_DOUBLE_EQ(throttle_adjustRate(t, 0.95), 500.0);

    /* Once at/below incoming, a further decrease goes below it (real throttling):
     * 500 * 0.8 = 400 < 500. */
    EXPECT_DOUBLE_EQ(throttle_adjustRate(t, 0.8), 400.0);

    /* With no measured incoming TPS the snap is disabled: 400 * 0.5 = 200. */
    EXPECT_CALL(mock, tpsCalculator_averageTps(_)).WillRepeatedly(Return(0.0));
    EXPECT_DOUBLE_EQ(throttle_adjustRate(t, 0.5), 200.0);

    throttle_deregister(t);
}

TEST_F(ThrottleTest, setRate) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttleMetrics m;

    /* A normal rate is stored as-is. */
    throttle_setRate(t, 1234.0);
    throttle_getMetrics("fake_throttler", &m);
    EXPECT_DOUBLE_EQ(m.ops_per_sec, 1234.0);

    /* Above the unlimited ceiling is clamped down to THROTTLE_UNLIMITED_RATE. */
    throttle_setRate(t, THROTTLE_UNLIMITED_RATE * 2);
    throttle_getMetrics("fake_throttler", &m);
    EXPECT_DOUBLE_EQ(m.ops_per_sec, THROTTLE_UNLIMITED_RATE);

    /* Below epsilon collapses to zero. */
    throttle_setRate(t, 0.00001);
    throttle_getMetrics("fake_throttler", &m);
    EXPECT_DOUBLE_EQ(m.ops_per_sec, 0.0);

    throttle_deregister(t);
}

TEST_F(ThrottleTest, guardrailSecsTracking) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");

    /* 0.05 ops/sec, at or below the 0.1 ops/sec guardrail. */
    throttle_setRate(t, 0.05);
    fakeMonotimeUs += 3 * 1000000; /* advance 3 seconds */
    EXPECT_EQ(throttle_getGuardrailSecs(t), 3L);

    /* Back above the guardrail resets the timer. */
    throttle_setRate(t, 1.0); /* above the 0.1 ops/sec guardrail */
    EXPECT_EQ(throttle_getGuardrailSecs(t), 0L);

    throttle_deregister(t);
}

/* ---- metrics aggregation ---- */

TEST_F(ThrottleTest, metricsAggregateAcrossSharedName) {
    /* Two throttlers sharing one metrics group ("shared") aggregate their metrics */
    throttler *a = throttle_register(fakeWriteCriteria, NULL, "shared");
    throttler *b = throttle_register(fakeWriteCriteria, NULL, "shared");

    /* ops_per_sec is the SUM of both throttlers' rates. */
    throttle_setRate(a, 100.0);
    throttle_setRate(b, 250.0);
    throttleMetrics m;
    throttle_getMetrics("shared", &m);
    EXPECT_DOUBLE_EQ(m.ops_per_sec, 350.0);

    /* Empty both buckets. Both clients are writes matching both throttlers, so the
     * strictest (a, rate 0) wins and both queue under a; b stays empty. */
    throttle_setRate(a, 0.0);
    throttle_setRate(b, 0.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));

    client *c1 = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c1)); /* throttle_start = 100 (fake clock) */
    fakeMonotimeUs += 5 * 1000000;                    /* +5s */
    client *c2 = createFakeClient(2, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c2)); /* throttle_start = 5,000,100 */

    throttle_getMetrics("shared", &m);
    /* Both clients increment the shared metrics group. */
    EXPECT_EQ(m.num_clients_throttled, 2);
    EXPECT_EQ(m.num_commands_throttled, 2);
    /* oldest_client_delay_us tracks the oldest queued client (c1, queued 5s ago). */
    EXPECT_EQ(m.oldest_client_delay_us, 5 * 1000000);

    /* Drain via timeProc. */
    throttle_setRate(a, THROTTLE_UNLIMITED_RATE);
    throttle_setRate(b, THROTTLE_UNLIMITED_RATE);
    fakeMonotimeUs += 1000000;
    /* Both clients have throttle_multi set (matched both throttlers), so each
     * release will also consume the other throttler's bucket. */
    EXPECT_CALL(mock, tokenBucket_tryConsume(_, _, false)).Times(2).WillRepeatedly(Return(true));
    EXPECT_CALL(mock, tokenBucket_tryConsume(_, _, true)).Times(2).WillRepeatedly(Return(true));
    EXPECT_CALL(mock, queueClientForReprocessing(_)).Times(2);
    long long ret = timeProc(server.el, 1, clientData);
    EXPECT_EQ(ret, AE_NOMORE);

    throttle_getMetrics("shared", &m);
    verifyThrottler("shared", 0, 2);
    EXPECT_EQ(m.oldest_client_delay_us, 0);

    throttle_deregister(a);
    throttle_deregister(b);
    freeFakeClient(c1);
    freeFakeClient(c2);
}

TEST_F(ThrottleTest, guardrailInfoReportsLongestPerType) {
    /* Two throttlers share a metrics name, both below guardrail. INFO reports a single line
     * per type, showing the longest-below-guardrail (earliest start) one. */
    throttler *a = throttle_register(fakeWriteCriteria, NULL, "shared");
    throttler *b = throttle_register(fakeWriteCriteria, NULL, "shared");

    throttle_setRate(a, 0.05);
    fakeMonotimeUs += 2000000;
    throttle_setRate(b, 0.05);
    fakeMonotimeUs += 3000000;

    sds info = throttle_sdscatInfoMetrics(sdsempty());

    /* Only throttler a guardrail secs is reported. */
    EXPECT_NE(strstr(info, "throttle_shared_guardrail_secs:5\r\n"), nullptr);
    EXPECT_EQ(strstr(info, "throttle_shared_guardrail_secs:3\r\n"), nullptr);

    sdsfree(info);
    throttle_deregister(a);
    throttle_deregister(b);
}

/* ---- throttlerTimeProc tests ---- */

TEST_F(ThrottleTest, timeProcHappyCaseOneCall) {
    /* When enough tokens are available, timeProc releases all queued clients in one call. */
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRate(t, 0.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));

    client *c1 = createFakeClient(1, true);
    client *c2 = createFakeClient(2, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c1));
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c2));

    /* Set unlimited rate so both clients are released in one timeProc call. */
    throttle_setRate(t, THROTTLE_UNLIMITED_RATE);
    fakeMonotimeUs += 1000000;

    EXPECT_CALL(mock, queueClientForReprocessing(_)).Times(2);

    long long ret = timeProc(server.el, 1, clientData);
    EXPECT_EQ(ret, AE_NOMORE);

    EXPECT_FALSE(clientIsThrottled(c1));
    EXPECT_FALSE(clientIsThrottled(c2));
    verifyThrottler("fake_throttler", 0, 2);

    throttle_deregister(t);
    freeFakeClient(c1);
    freeFakeClient(c2);
}

TEST_F(ThrottleTest, timeProcHappyCaseMultipleCall) {
    /* When the timer fires but tokens run out before the queue is empty, it reschedules. */
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRate(t, 0.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));

    client *c1 = createFakeClient(1, true);
    client *c2 = createFakeClient(2, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c1));
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c2));

    /* Set 1 ops/sec rate, so only 1 token available after refill. */
    throttle_setRate(t, 1.0);
    fakeMonotimeUs += 1000000;

    /* Only the first client will be released. No aeDeleteTimeEvent since queue stays non-empty. */
    EXPECT_CALL(mock, queueClientForReprocessing(c1)).Times(1);

    long long ret = timeProc(server.el, 1, clientData);
    /* Should return a positive wait time (reschedule). */
    EXPECT_EQ(ret, 100);

    /* c1 released, c2 still throttled. */
    EXPECT_FALSE(clientIsThrottled(c1));
    EXPECT_TRUE(clientIsThrottled(c2));
    verifyThrottler("fake_throttler", 1, 2);

    /* Drain c2 for cleanup. */
    fakeMonotimeUs += 1000000; /* advance 1s, 1 token available */
    EXPECT_CALL(mock, queueClientForReprocessing(c2)).Times(1);
    ret = timeProc(server.el, 1, clientData);
    EXPECT_EQ(ret, AE_NOMORE);
    EXPECT_FALSE(clientIsThrottled(c2));
    verifyThrottler("fake_throttler", 0, 2);

    throttle_deregister(t);
    freeFakeClient(c1);
    freeFakeClient(c2);
}

TEST_F(ThrottleTest, timeProcMultiThrottlerConsumesOtherBuckets) {
    /* When a client matched multiple throttlers (throttle_multi flag), releasing it
     * via the timer should also consume tokens from the other throttlers. */
    throttler *loose = throttle_register(fakeWriteCriteria, NULL, "share");
    throttler *strict = throttle_register(fakeWriteCriteria, NULL, "share");
    throttle_setRate(strict, 0.0); /* strict has no tokens and client queues here */

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));

    client *c = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));
    EXPECT_EQ(c->flag.throttle_multi, 1ULL);

    /* Now release: set strict to high rate. */
    throttle_setRate(strict, THROTTLE_UNLIMITED_RATE);
    fakeMonotimeUs += 1000000;

    /* The strict throttler's own bucket is consumed (force_consume=false) in the while loop,
     * then consumeOtherThrottlers charges the loose throttler (force_consume=true). */
    EXPECT_CALL(mock, tokenBucket_tryConsume(_, _, false)).WillOnce(Return(true));
    EXPECT_CALL(mock, tokenBucket_tryConsume(_, _, true)).WillOnce(Return(true));
    EXPECT_CALL(mock, queueClientForReprocessing(c)).Times(1);

    long long ret = timeProc(server.el, 1, clientData);
    EXPECT_EQ(ret, AE_NOMORE);
    EXPECT_FALSE(clientIsThrottled(c));
    verifyThrottler("share", 0, 1);

    throttle_deregister(loose);
    throttle_deregister(strict);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, timeProcCleanupThrottlerFreesOnDrain) {
    /* A deregistered throttler (CLEANUP state) is freed when the timer drains it. */
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRate(t, 0.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));

    client *c = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));

    /* Deregister while client is still queued, enters CLEANUP state.
     * deregister sets rate to THROTTLE_UNLIMITED_RATE internally. */
    throttle_deregister(t);

    fakeMonotimeUs += 1000000;
    EXPECT_CALL(mock, queueClientForReprocessing(c)).Times(1);

    long long ret = timeProc(server.el, 1, clientData);
    EXPECT_EQ(ret, AE_NOMORE);
    EXPECT_FALSE(clientIsThrottled(c));
    verifyThrottler("fake_throttler", 0, 1);

    freeFakeClient(c);
}

/* ---- throttle_removeClient test ---- */
TEST_F(ThrottleTest, removeClient) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRate(t, 0.0);

    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _)).WillOnce(Return(1));

    client *c1 = createFakeClient(1, true);
    client *c2 = createFakeClient(2, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c1));
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c2));
    EXPECT_TRUE(clientIsThrottled(c1));
    EXPECT_TRUE(clientIsThrottled(c2));
    verifyThrottler("fake_throttler", 2, 2);

    /* Remove the client from the throttler queue. */
    throttle_removeClient(c1);
    EXPECT_FALSE(clientIsThrottled(c1));
    EXPECT_EQ(c1->conn->read_handler, nullptr);
    verifyThrottler("fake_throttler", 1, 2);

    EXPECT_CALL(mock, aeDeleteTimeEvent(_, _)).WillOnce(Return(AE_OK));
    throttle_removeClient(c2);
    EXPECT_FALSE(clientIsThrottled(c2));
    EXPECT_EQ(c2->conn->read_handler, nullptr);
    verifyThrottler("fake_throttler", 0, 2);

    throttle_deregister(t);
    freeFakeClient(c1);
    freeFakeClient(c2);
}

/* The IO-thread read path can call processPendingCommandAndInputBuffer() again on a client
 * whose command was just throttled. throttle_checked is still set, so processCommand() would
 * skip the throttle check and execute the command, and the throttler would execute it again on
 * release. */
TEST_F(ThrottleTest, throttledClientIsNotReprocessed) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRate(t, 0.0);

    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _)).WillOnce(Return(1));
    client *c = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));
    EXPECT_TRUE(clientIsThrottled(c));

    EXPECT_CALL(mock, processCommand(_)).Times(0);
    EXPECT_EQ(processPendingCommandAndInputBuffer(c), C_OK);
    EXPECT_TRUE(clientIsThrottled(c));
    EXPECT_EQ(c->flag.pending_command, 1ULL);

    EXPECT_CALL(mock, aeDeleteTimeEvent(_, _)).WillOnce(Return(AE_OK));
    throttle_removeClient(c);
    throttle_deregister(t);
    freeFakeClient(c);
}

/* Prepares a script run for caller, marks it as timed out (SCRIPT_TIMEDOUT plus
 * server.blocking_op_nesting = 1 to match blockingOperationStarts()), and ends it with
 * scriptResetRun(), which calls exitScriptTimedOutMode(). */
static void endTimedOutScript(client *caller) {
    scriptRunCtx run_ctx;
    ASSERT_EQ(scriptPrepareForRun(&run_ctx, NULL, caller, "f", SCRIPT_FLAG_EVAL_COMPAT_MODE, 1), C_OK);
    run_ctx.flags |= SCRIPT_TIMEDOUT;
    server.blocking_op_nesting = 1;
    scriptResetRun(&run_ctx);
}

/* A timed-out script ending on a replica must not queue a throttled primary client, since
 * processUnblockedClients() asserts that queued clients are not throttled. The throttler
 * queues the client when it releases it. */
TEST_F(ThrottleTest, scriptTimeoutDoesNotQueueThrottledPrimary) {
    client *caller = createFakeClient(1, false);
    client *primary = createFakeClient(2, true);
    server.primary_host = (char *)"localhost";
    server.repl_state = REPL_STATE_CONNECTED;
    server.primary = primary;

    primary->flag.throttled = 1;
    EXPECT_CALL(mock, queueClientForReprocessing(primary)).Times(0);
    endTimedOutScript(caller);

    primary->flag.throttled = 0;
    EXPECT_CALL(mock, queueClientForReprocessing(primary)).WillOnce(Return());
    endTimedOutScript(caller);

    server.primary = NULL;
    server.primary_host = NULL;
    server.repl_state = REPL_STATE_NONE;
    freeFakeClient(caller);
    freeFakeClient(primary);
}

/* handleReadJobs() leaves READ postponed on an RDMA connection while a skipped throttled client
 * still has commands in cmd_queue. Once the throttler releases the client and the queue is
 * drained, READ must be released, or the RDMA read handler never runs again. If the client was
 * throttled again, READ must stay postponed, since RDMA update_state would spin on unread data
 * with no read handler. */
static void releaseThrottledRdmaClient(MockValkey &mock, client *c, int (*process)(client *c), int expected_postpone, int expected_updates) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRate(t, 0.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));

    ConnectionType rdma_like = *fakeConnType();
    rdma_like.sync_handlers_in_update_state = 1;
    fakeConnection *fc = connCreateFake();
    fc->conn.type = &rdma_like;
    fc->conn.read_handler = (ConnectionCallbackFunc)1;

    zfree(c->conn);
    c->conn = &fc->conn;
    c->cmd_queue.len = 2;
    c->cmd_queue.off = 1;

    server.unblocked_clients = listCreate();
    server.clients_index = raxNew();
    uint64_t id = htonu64(c->id);
    raxInsert(server.clients_index, (unsigned char *)&id, sizeof(id), c, NULL);

    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));
    connSetPostponeUpdateState(c->conn, clientConnPostponeMask(c));
    EXPECT_EQ(fc->postpone_state, CONN_POSTPONE_READ);

    throttle_setRate(t, THROTTLE_UNLIMITED_RATE);
    fakeMonotimeUs += 1000000;
    EXPECT_EQ(timeProc(server.el, 1, clientData), AE_NOMORE);

    EXPECT_CALL(mock, processPendingCommandAndInputBuffer(c)).WillOnce(Invoke(process));
    EXPECT_CALL(mock, beforeNextClient(c)).Times(1);
    processUnblockedClients();
    EXPECT_EQ(fc->postpone_state, expected_postpone);
    EXPECT_EQ(fc->update_calls, expected_updates);

    raxFree(server.clients_index);
    server.clients_index = NULL;
    listRelease(server.unblocked_clients);
    server.unblocked_clients = NULL;
    throttle_deregister(t);
    connFreeFake(fc);
    c->conn = NULL;
}

TEST_F(ThrottleTest, releasedClientResumesTransportReads) {
    client *c = createFakeClient(1, true);
    releaseThrottledRdmaClient(mock, c, drainCommandQueue, 0, 1);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, rethrottledClientKeepsTransportReadsPostponed) {
    client *c = createFakeClient(1, true);
    releaseThrottledRdmaClient(mock, c, rethrottleClient, CONN_POSTPONE_READ, 0);
    freeFakeClient(c);
}

/* ---- throttle_charge / throttle_setBurstTime / throttle_wouldThrottle tests ---- */

TEST_F(ThrottleTest, chargeCreatesDebtThatQueuesUntilRepaid) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRate(t, 100.0);    /* bucket size 2 + 100*0.1 = 12, full */
    throttle_setBurstTime(t, 1.0); /* bucket size 102, still holds 12 */
    EXPECT_FALSE(throttle_wouldThrottle(t));

    throttle_charge(t, 112.0); /* 12 - 112 = -100 */
    EXPECT_TRUE(throttle_wouldThrottle(t));

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));
    client *c = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));
    EXPECT_TRUE(clientIsThrottled(c));

    /* After 0.5s the bucket is still at -50: the timer keeps the client queued. */
    fakeMonotimeUs += 500000;
    EXPECT_CALL(mock, queueClientForReprocessing(_)).Times(0);
    EXPECT_NE(timeProc(server.el, 1, clientData), AE_NOMORE);
    EXPECT_TRUE(clientIsThrottled(c));

    /* At 1.02s the debt is repaid (+2 tokens) and the client is released. */
    fakeMonotimeUs += 520000;
    EXPECT_CALL(mock, queueClientForReprocessing(c)).Times(1);
    EXPECT_EQ(timeProc(server.el, 1, clientData), AE_NOMORE);
    EXPECT_FALSE(clientIsThrottled(c));
    EXPECT_FALSE(throttle_wouldThrottle(t)); /* 1 token left */
    verifyThrottler("fake_throttler", 0, 1);

    throttle_deregister(t);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, chargeDebtIsBoundedByBurst) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRate(t, 100.0);
    throttle_setBurstTime(t, 0.5); /* bucket size 52 */

    throttle_charge(t, 1000000.0); /* bounded at -52 */
    fakeMonotimeUs += 500000;      /* -2 */
    EXPECT_TRUE(throttle_wouldThrottle(t));
    fakeMonotimeUs += 100000; /* +8 */
    EXPECT_FALSE(throttle_wouldThrottle(t));

    throttle_deregister(t);
}

TEST_F(ThrottleTest, wouldThrottleWhileClientsAreQueued) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRate(t, 0.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));
    client *c = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));

    /* Tokens are available again, but a queued client goes first. */
    throttle_setRate(t, 100.0);
    fakeMonotimeUs += 1000000;
    EXPECT_TRUE(throttle_wouldThrottle(t));

    EXPECT_CALL(mock, queueClientForReprocessing(c)).Times(1);
    EXPECT_EQ(timeProc(server.el, 1, clientData), AE_NOMORE);
    EXPECT_FALSE(throttle_wouldThrottle(t));

    throttle_deregister(t);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, serialReleaseReleasesOneClientPerTimerCall) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setSerialRelease(t, true);
    throttle_setRate(t, 0.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));
    client *c1 = createFakeClient(1, true);
    client *c2 = createFakeClient(2, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c1));
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c2));

    /* Plenty of tokens, but only one client per call. The timer asks to fire again
     * right away (0 ms), in the next event loop iteration. */
    throttle_setRate(t, THROTTLE_UNLIMITED_RATE);
    fakeMonotimeUs += 1000000;
    EXPECT_CALL(mock, queueClientForReprocessing(c1)).Times(1);
    EXPECT_EQ(timeProc(server.el, 1, clientData), 0);
    EXPECT_FALSE(clientIsThrottled(c1));
    EXPECT_TRUE(clientIsThrottled(c2));

    EXPECT_CALL(mock, queueClientForReprocessing(c2)).Times(1);
    EXPECT_EQ(timeProc(server.el, 1, clientData), AE_NOMORE);
    EXPECT_FALSE(clientIsThrottled(c2));

    throttle_deregister(t);
    freeFakeClient(c1);
    freeFakeClient(c2);
}

TEST_F(ThrottleTest, serialReleaseDrainsAtOnceAfterDeregister) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setSerialRelease(t, true);
    throttle_setRate(t, 0.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));
    client *c1 = createFakeClient(1, true);
    client *c2 = createFakeClient(2, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c1));
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c2));

    /* Deregistering drains the queue at an unlimited rate, all in one call. */
    throttle_deregister(t);
    fakeMonotimeUs += 1000000;
    EXPECT_CALL(mock, queueClientForReprocessing(_)).Times(2);
    EXPECT_EQ(timeProc(server.el, 1, clientData), AE_NOMORE);
    EXPECT_FALSE(clientIsThrottled(c1));
    EXPECT_FALSE(clientIsThrottled(c2));

    freeFakeClient(c1);
    freeFakeClient(c2);
}

TEST_F(ThrottleTest, rejectInsteadOfQueueing) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRejection(t, fakeShouldReject, fakeReject, 0);
    throttle_setRate(t, 100.0);
    throttle_charge(t, 62.0); /* 12 - 62, bounded at -12: one token is 130 ms away */

    /* The command is rejected right away: not queued, no timer. */
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _)).Times(0);
    client *c = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));
    EXPECT_FALSE(clientIsThrottled(c));
    EXPECT_EQ(fakeRejectCount, 1);
    EXPECT_DOUBLE_EQ(fakeRejectLastMs, 130.0);

    throttleMetrics m;
    throttle_getMetrics("fake_throttler", &m);
    EXPECT_EQ(m.num_commands_rejected, 1);
    EXPECT_EQ(m.num_commands_throttled, 0);

    throttle_deregister(t);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, rejectionDeclinedQueuesAsUsual) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    fakeShouldRejectResult = false;
    throttle_setRejection(t, fakeShouldReject, fakeReject, 0);
    throttle_setRate(t, 0.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));
    client *c = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));
    EXPECT_TRUE(clientIsThrottled(c));
    EXPECT_EQ(fakeRejectCount, 0);

    throttle_setRate(t, THROTTLE_UNLIMITED_RATE);
    fakeMonotimeUs += 1000000;
    EXPECT_CALL(mock, queueClientForReprocessing(c)).Times(1);
    EXPECT_EQ(timeProc(server.el, 1, clientData), AE_NOMORE);

    throttle_deregister(t);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, maxWaitRejectsQueuedClient) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRejection(t, NULL, fakeReject, 30);
    throttle_setRate(t, 0.0);

    /* The timer is set for the client's maximum wait, not the 100 ms default. */
    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, 30, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));
    client *c = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));
    EXPECT_TRUE(clientIsThrottled(c));

    /* Not yet expired: still queued, timer rearmed for the remaining 10 ms. */
    fakeMonotimeUs += 20000;
    EXPECT_EQ(timeProc(server.el, 1, clientData), 10);
    EXPECT_TRUE(clientIsThrottled(c));
    EXPECT_EQ(fakeRejectCount, 0);

    /* Expired: rejected, finished like a rejected command, and resumed. */
    fakeMonotimeUs += 15000;
    EXPECT_CALL(mock, protectClient(c)).Times(1);
    EXPECT_CALL(mock, commandProcessed(c)).Times(1);
    EXPECT_CALL(mock, queueClientForReprocessing(c)).Times(1);
    EXPECT_CALL(mock, unprotectClient(c)).Times(1);
    EXPECT_EQ(timeProc(server.el, 1, clientData), AE_NOMORE);
    EXPECT_FALSE(clientIsThrottled(c));
    EXPECT_EQ(fakeRejectCount, 1);

    throttleMetrics m;
    throttle_getMetrics("fake_throttler", &m);
    EXPECT_EQ(m.num_commands_rejected, 1);
    EXPECT_EQ(m.num_clients_throttled, 0);

    throttle_deregister(t);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, rejectionPreferringClientRunsAheadOfQueueWhenTokensRemain) {
    /* A client that prefers an error is never queued, so it must not be rejected just because
     * others are queued while tokens are available. */
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRejection(t, fakeShouldReject, fakeReject, 0);
    throttle_setRate(t, 0.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));
    fakeShouldRejectResult = false;
    client *queued = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(queued));
    EXPECT_TRUE(clientIsThrottled(queued));

    throttle_setRate(t, 100.0);
    fakeMonotimeUs += 1000000; /* tokens available, queue not yet drained */
    fakeShouldRejectResult = true;
    client *c = createFakeClient(2, true);
    EXPECT_FALSE(throttle_throttleClientIfNeeded(c));
    EXPECT_FALSE(clientIsThrottled(c));
    EXPECT_EQ(fakeRejectCount, 0);

    EXPECT_CALL(mock, queueClientForReprocessing(queued)).Times(1);
    EXPECT_EQ(timeProc(server.el, 1, clientData), AE_NOMORE);
    throttle_deregister(t);
    freeFakeClient(queued);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, maxWaitReleasesInsteadOfRejectingWhenTokensAreAvailable) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRejection(t, NULL, fakeReject, 30);
    throttle_setRate(t, 0.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));
    client *c = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));

    /* Past its maximum wait, but a token is available: released, not rejected. */
    throttle_setRate(t, 100.0);
    fakeMonotimeUs += 40000;
    EXPECT_CALL(mock, commandProcessed(_)).Times(0);
    EXPECT_CALL(mock, queueClientForReprocessing(c)).Times(1);
    EXPECT_EQ(timeProc(server.el, 1, clientData), AE_NOMORE);
    EXPECT_FALSE(clientIsThrottled(c));
    EXPECT_EQ(fakeRejectCount, 0);

    throttle_deregister(t);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, strictestThrottlerIsTheOneThatAdmitsLast) {
    /* Rates in different units are not comparable: the throttler whose next token is
     * furthest away is the strictest, even with a much higher rate. */
    throttler *ops = throttle_register(fakeWriteCriteria, NULL, "ops");
    throttler *bytes = throttle_register(fakeWriteCriteria, NULL, "bytes");
    throttle_setRate(ops, 5.0);         /* low rate, but holds a token */
    throttle_setRate(bytes, 1000000.0); /* high rate, but in debt */
    throttle_charge(bytes, 200000.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));
    client *c = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));
    verifyThrottler("bytes", 1, 1);
    verifyThrottler("ops", 0, 0);

    throttle_deregister(ops);
    throttle_deregister(bytes); /* drains c through the timer */
    fakeMonotimeUs += 1000000;
    EXPECT_CALL(mock, queueClientForReprocessing(c)).Times(1);
    EXPECT_EQ(timeProc(server.el, 1, clientData), AE_NOMORE);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, deregisterFromRejectProcAtAdmission) {
    /* A module event handler run by the reject proc may deregister the throttler. */
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRejection(t, fakeShouldReject, fakeReject, 0);
    throttle_setRate(t, 0.0);
    fakeRejectDeregisters = t;

    client *c = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));
    EXPECT_EQ(fakeRejectCount, 1);
    EXPECT_EQ(fakeRejectDeregisters, nullptr);
    freeFakeClient(c);
}

TEST_F(ThrottleTest, deregisterFromRejectProcInTimerIsDeferred) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "fake_throttler");
    throttle_setRejection(t, NULL, fakeReject, 30);
    throttle_setRate(t, 0.0);

    aeTimeProc *timeProc = NULL;
    void *clientData = NULL;
    EXPECT_CALL(mock, aeCreateTimeEvent(_, _, _, _, _))
        .WillOnce(DoAll(SaveArg<2>(&timeProc), SaveArg<3>(&clientData), Return(1)));
    client *c = createFakeClient(1, true);
    EXPECT_TRUE(throttle_throttleClientIfNeeded(c));

    /* The only queued client is rejected and the handler deregisters the throttler. It is
     * freed when the timer returns, not under it. */
    fakeRejectDeregisters = t;
    fakeMonotimeUs += 40000;
    EXPECT_CALL(mock, protectClient(c)).Times(1);
    EXPECT_CALL(mock, commandProcessed(c)).Times(1);
    EXPECT_CALL(mock, queueClientForReprocessing(c)).Times(1);
    EXPECT_CALL(mock, unprotectClient(c)).Times(1);
    EXPECT_EQ(timeProc(server.el, 1, clientData), AE_NOMORE);
    EXPECT_EQ(fakeRejectCount, 1);
    freeFakeClient(c);
}

/* ---- Death tests ---- */

TEST_F(ThrottleDeathTest, deregisterThrottlerFail) {
    /* deregister a NULL throttler */
    EXPECT_DEATH(throttle_deregister(NULL), "");
}

TEST_F(ThrottleDeathTest, setRateNegativeAsserts) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "neg_rate");
    EXPECT_DEATH(throttle_setRate(t, -1.0), "");
    throttle_deregister(t);
}

TEST_F(ThrottleDeathTest, adjustRateOutOfRangeAsserts) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "bad_mult");
    EXPECT_DEATH(throttle_adjustRate(t, 3.5), ""); /* multiplier must be <= 3.0 */
    throttle_deregister(t);
}

TEST_F(ThrottleDeathTest, chargeNegativeAsserts) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "neg_charge");
    EXPECT_DEATH(throttle_charge(t, -1.0), "");
    throttle_deregister(t);
}

TEST_F(ThrottleDeathTest, setRejectionMaxWaitTooLargeAsserts) {
    throttler *t = throttle_register(fakeWriteCriteria, NULL, "big_wait");
    EXPECT_DEATH(throttle_setRejection(t, NULL, fakeReject, THROTTLE_MAX_WAIT_MS_LIMIT + 1), "");
    throttle_deregister(t);
}
