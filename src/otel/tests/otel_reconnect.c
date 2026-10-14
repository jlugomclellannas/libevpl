// SPDX-FileCopyrightText: 2026 Ben Jarvis
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * The collector comes and goes.  The exporter must survive every transition and
 * resume shipping:
 *
 *   1. created while the collector is down: batches are dropped and counted;
 *   2. collector up: once the backoff passes, a batch arrives;
 *   3. collector stops with a batch in flight: no crash (under ASan, no use
 *      after free of the closed connection or its deferred flush);
 *   4. collector back: shipping resumes;
 *   5. the race behind the crash, made deterministic: within one loop
 *      iteration timers fire, then pending-close binds are destroyed (freeing
 *      the HTTP connection), then deferrals run.  So a timer that dispatches
 *      on a connection whose close is pending -- as the exporter's flush timer
 *      does when the collector has just gone -- arms a flush that would run on
 *      the freed connection.
 *
 * The collector is a libevpl HTTP/2 server on its own thread, as in
 * otel_export.c; it answers every POST with 200 and counts the bodies.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <pthread.h>

#include "evpl/evpl.h"
#include "evpl/evpl_http.h"
#include "evpl/evpl_otel.h"

#include "oteltracing.h"

#define TEST_PORT 8132

static int failures;

#define CHECK(cond, what) do {                                          \
            if (!(cond)) {                                                  \
                fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, what); \
                failures++;                                                 \
            } else {                                                        \
                fprintf(stderr, "ok   %s\n", what);                         \
            }                                                               \
} while (0)

/* ------------------------------------------------------------------ collector */

struct collector {
    pthread_t            thread;
    volatile int         run;
    volatile int         up;
    struct evpl_doorbell doorbell;
};

static struct collector g_collector;
static volatile int     g_received;    /* request bodies received, all runs */

static void
collector_wake(
    struct evpl          *evpl,
    struct evpl_doorbell *doorbell)
{
} /* collector_wake */

static void
collector_notify(
    struct evpl                *evpl,
    struct evpl_http_agent     *agent,
    struct evpl_http_request   *request,
    enum evpl_http_notify_type  notify_type,
    enum evpl_http_request_type request_type,
    const char                 *uri,
    void                       *notify_data,
    void                       *private_data)
{
    struct evpl_iovec iov[8];
    uint64_t          avail;
    int               niov, i;

    switch (notify_type) {
        case EVPL_HTTP_NOTIFY_RECEIVE_DATA:
        case EVPL_HTTP_NOTIFY_RECEIVE_COMPLETE:
            avail = evpl_http_request_get_data_avail(request);
            while (avail > 0) {
                niov = evpl_http_request_get_datav(evpl, request, iov, (int) avail);
                for (i = 0; i < niov; i++) {
                    evpl_iovec_release(evpl, &iov[i]);
                }
                avail = evpl_http_request_get_data_avail(request);
            }
            if (notify_type == EVPL_HTTP_NOTIFY_RECEIVE_COMPLETE) {
                __sync_fetch_and_add(&g_received, 1);
                evpl_http_server_set_response_length(request, 0);
                evpl_http_server_dispatch_default(request, 200);
            }
            break;
        case EVPL_HTTP_NOTIFY_RESPONSE_HEADERS:
        case EVPL_HTTP_NOTIFY_WANT_DATA:
        case EVPL_HTTP_NOTIFY_RESPONSE_COMPLETE:
            break;
    } /* switch */
} /* collector_notify */

static void
collector_dispatch(
    struct evpl                 *evpl,
    struct evpl_http_agent      *agent,
    struct evpl_http_request    *request,
    evpl_http_notify_callback_t *notify_callback,
    void                       **notify_data,
    void                        *private_data)
{
    *notify_callback = collector_notify;
    *notify_data     = NULL;
} /* collector_dispatch */

static void *
collector_function(void *ptr)
{
    struct collector        *c = ptr;
    struct evpl_http_server *server;
    struct evpl             *evpl;
    struct evpl_endpoint    *endpoint;
    struct evpl_listener    *listener;
    struct evpl_http_agent  *agent;

    evpl = evpl_create(NULL);
    evpl_add_doorbell(evpl, &c->doorbell, collector_wake);
    agent    = evpl_http_init(evpl);
    endpoint = evpl_endpoint_create("0.0.0.0", TEST_PORT);
    listener = evpl_listener_create();
    server   = evpl_http_attach(agent, listener, collector_dispatch, NULL);
    evpl_listen(listener, EVPL_STREAM_SOCKET_TCP, endpoint);

    __sync_synchronize();
    c->up = 1;

    while (c->run) {
        evpl_continue(evpl);
    }

    /* Tear down with connections open: the client sees the collector vanish. */
    evpl_http_server_destroy(agent, server);
    evpl_http_destroy(agent);
    evpl_listener_destroy(listener);
    evpl_destroy(evpl);
    return NULL;
} /* collector_function */

static void
collector_start(void)
{
    g_collector.run = 1;
    g_collector.up  = 0;
    pthread_create(&g_collector.thread, NULL, collector_function, &g_collector);
    while (!g_collector.up) {
        __sync_synchronize();
    }
} /* collector_start */

static void
collector_stop(void)
{
    g_collector.run = 0;
    __sync_synchronize();
    evpl_ring_doorbell(&g_collector.doorbell);
    pthread_join(g_collector.thread, NULL);
} /* collector_stop */

/* ------------------------------------------------------------------ client */

static uint64_t
now_ms(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t) ts.tv_sec * 1000 + (uint64_t) ts.tv_nsec / 1000000;
} /* now_ms */

/* evpl_continue() blocks while there is nothing to do; a 1 ms tick keeps the
 * client loop turning so pump() can watch the clock.  It also does the work
 * that must happen from a timer: exporting on every tick (step 3), and one
 * dispatch on a connection whose close is pending (step 5). */
static struct evpl_timer          g_tick;
static struct evpl_otel_exporter *g_auto_export;
static struct evpl_http_conn     *g_late_conn;

static void export_one(
    struct evpl_otel_exporter *exporter);

static void
noop_notify(
    struct evpl                *evpl,
    struct evpl_http_agent     *agent,
    struct evpl_http_request   *request,
    enum evpl_http_notify_type  notify_type,
    enum evpl_http_request_type request_type,
    const char                 *uri,
    void                       *notify_data,
    void                       *private_data)
{
} /* noop_notify */

static void
tick(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    struct evpl_http_request *request;

    if (g_auto_export) {
        export_one(g_auto_export);
    }
    if (g_late_conn) {
        request = evpl_http_request_create(g_late_conn, EVPL_HTTP_REQUEST_TYPE_POST, "/x");
        evpl_http_request_add_header(request, "Host", "127.0.0.1");
        evpl_http_client_set_request_length(request, 0);
        evpl_http_request_dispatch(request, noop_notify, NULL);   /* arms a flush */
        g_late_conn = NULL;
    }
} /* tick */

/* Run the client loop for `ms`, or until g_received reaches `until` (if > 0). */
static void
pump(
    struct evpl *evpl,
    uint64_t     ms,
    int          until)
{
    uint64_t end = now_ms() + ms;

    while (now_ms() < end && !(until > 0 && g_received >= until)) {
        evpl_continue(evpl);
    }
} /* pump */

/* One finished span, then drain it to the transport. */
static void
export_one(struct evpl_otel_exporter *exporter)
{
    struct otel_span span;

    otel_span_start(&span, "op", OTEL_SPAN_SERVER);
    otel_span_end(&span);
    evpl_otel_exporter_flush(exporter);
} /* export_one */

int
main(
    int   argc,
    char *argv[])
{
    struct evpl               *evpl;
    struct evpl_otel_exporter *exporter;
    struct evpl_http_agent    *agent;
    struct evpl_endpoint      *endpoint;
    struct evpl_http_conn     *conn;
    unsigned long long         dropped;
    int                        got;

    evpl_init(evpl_global_config_init());
    evpl = evpl_create(NULL);
    evpl_add_timer(evpl, &g_tick, tick, 1000);

    otel_init("evpl-otel-reconnect-test");

    /* 1. the collector is not there yet */
    exporter = evpl_otel_exporter_create(evpl, "127.0.0.1", TEST_PORT);
    otel_thread_register();
    export_one(exporter);
    pump(evpl, 300, 0);              /* the connect fails: connection closed */
    export_one(exporter);            /* within the backoff: dropped */
    pump(evpl, 100, 0);
    dropped = evpl_otel_exporter_dropped(exporter);
    CHECK(dropped >= 1, "collector down at start: batches dropped and counted");

    /* 2. the collector comes up; after the backoff a batch gets through */
    collector_start();
    pump(evpl, 1200, 0);
    export_one(exporter);
    pump(evpl, 5000, 1);
    CHECK(g_received >= 1, "collector up: shipping starts after the backoff");

    /* 3. the collector stops while the exporter ships on every tick */
    got           = g_received;
    g_auto_export = exporter;
    collector_stop();
    pump(evpl, 500, 0);
    g_auto_export = NULL;
    CHECK(1, "collector gone mid-stream: no crash");

    /* 4. it comes back */
    collector_start();
    pump(evpl, 2500, 0);             /* past the doubled backoff */
    export_one(exporter);
    pump(evpl, 5000, got + 1);
    CHECK(g_received > got, "collector back: shipping resumes");
    CHECK(evpl_otel_exporter_dropped(exporter) > dropped, "drops counted while it was gone");

    otel_thread_unregister();
    otel_shutdown();
    evpl_otel_exporter_destroy(exporter);

    /* 5. close pending, then a request dispatched, in the same iteration */
    agent    = evpl_http_init(evpl);
    endpoint = evpl_endpoint_create("127.0.0.1", TEST_PORT);
    conn     = evpl_http_client_connect(agent, EVPL_STREAM_SOCKET_TCP, endpoint,
                                        EVPL_HTTP_VERSION_HTTP2, NULL);
    pump(evpl, 200, 0);
    evpl_http_client_close(agent, conn);
    evpl_continue(evpl);             /* the close deferral parks the bind */
    g_late_conn = conn;              /* the next iteration's tick dispatches, */
    usleep(3000);                    /* then the pending close frees the conn, */
    evpl_continue(evpl);             /* then the deferred flush runs */
    pump(evpl, 200, 0);
    CHECK(g_late_conn == NULL, "dispatch from a timer onto a closing connection: no use after free");
    evpl_http_destroy(agent);
    evpl_endpoint_close(endpoint);

    evpl_remove_timer(evpl, &g_tick);
    evpl_destroy(evpl);
    collector_stop();

    if (failures) {
        fprintf(stderr, "otel_reconnect: %d FAILED\n", failures);
        return 1;
    }
    fprintf(stderr, "otel_reconnect: OK\n");
    return 0;
} /* main */
