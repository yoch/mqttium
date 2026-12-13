/* Fast non-blocking epoll MQTT 5 benchmark driver (plain TCP or TLS 1.3 mTLS via OpenSSL).
 *
 * Schema v2 open-loop protocol:
 *  - Per-publisher FIFO queues with falsifiable explicit slot dispositions:
 *    scheduled == submitted + dropped_by_window + dropped_by_wbuf +
 *                 dropped_failed + unreached_at_end  (unclassified_slots == 0).
 *  - Coordinated-omission-free latency over ALL scheduled measurement slots
 *    (undelivered slots count as +inf, serialized as JSON null, so loss can never
 *    improve tail percentiles), alongside legacy from-submission timings.
 *  - QoS 0 loss and duplicate deliveries invalidate matched-rate runs.
 *  - Reports requested window, broker CONNACK Receive Maximum, and effective
 *    min/max publisher window after clamping.
 *  - Nanosecond epoll_pwait2 pacing (no busy-spin), 1-core generator CPU util,
 *    excluded warm-up (--warmup-ms), pre-drain MEAS_START/MEAS_END + DRAIN_END
 *    markers (--sync-fd), idle keep-alive connections (--idle-conns, --keepalive),
 *    and real-loop socketpair fake-broker self-tests (--selftest).
 *  - --threads N: N generator threads, each owning a disjoint set of pairs with its
 *    own epoll set and its share of the one global schedule (slot i -> pair i % P at
 *    start + i/rate, exactly as with one thread). Latency percentiles are merged from
 *    the threads' samples; CPU utilisation and schedule lag are judged per thread.
 *  - --version prints the schema version and the digest of the source it was built from.
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define SCHEMA_VERSION 2
#define MAX_PAIRS 16384
#define MAX_IDLE_CONNS 65536
#define MAX_EVENTS 8000000
#define IO_BUF_SIZE 65536
#define MAX_THREADS 16
#ifndef GEN_SOURCE_SHA256
#define GEN_SOURCE_SHA256 "unknown"
#endif

static const uint64_t NS_PER_SEC = 1000000000ULL;
static const uint64_t NS_PER_MS = 1000000ULL;

static uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * NS_PER_SEC + (uint64_t)ts.tv_nsec;
}

static uint64_t proc_cpu_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts);
    return (uint64_t)ts.tv_sec * NS_PER_SEC + (uint64_t)ts.tv_nsec;
}

static uint64_t thread_cpu_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
    return (uint64_t)ts.tv_sec * NS_PER_SEC + (uint64_t)ts.tv_nsec;
}

/* A partition owns pairs [p0, p0 + m) of P. Slot i of the global schedule belongs to
 * pair i % P, so the partition's slots are, in time order, j -> (j / m) * P + p0 + j % m. */
static uint64_t part_global(uint64_t j, unsigned P, unsigned p0, unsigned m) {
    return (j / m) * (uint64_t)P + p0 + (j % m);
}

/* Number of the first n global slots that belong to the partition. */
static uint64_t part_count(uint64_t n, unsigned P, unsigned p0, unsigned m) {
    uint64_t rem = n % P;
    uint64_t extra = (rem > p0) ? ((rem - p0 < m) ? rem - p0 : m) : 0;
    return (n / P) * m + extra;
}

static bool g_mlocked = false;

/* The generator's own wake-up lateness is counted as latency from the scheduled time, so
 * timers fire with the least slack (default 50 us) and memory is locked when allowed. */
static void prepare_process_timing(void) {
    prctl(PR_SET_TIMERSLACK, 1UL, 0, 0, 0); /* inherited by the threads created later */
}

/* After every buffer is allocated and written once (no page fault in the loop). */
static void lock_memory(void) {
    g_mlocked = (mlockall(MCL_CURRENT) == 0);
}

static void die(const char *msg) {
    fprintf(stderr, "FATAL: %s (errno=%d: %s)\n", msg, errno, strerror(errno));
    exit(2);
}

static double abs_d(double x) {
    return x < 0.0 ? -x : x;
}

static void sync_emit(int fd, const char *msg) {
    if (fd < 0) return;
    size_t len = strlen(msg);
    size_t off = 0;
    while (off < len) {
        ssize_t n = write(fd, msg + off, len - off);
        if (n > 0) off += (size_t)n;
        else if (n < 0 && errno == EINTR) continue;
        else break;
    }
}

static size_t encode_varint(uint8_t *out, size_t val) {
    size_t n = 0;
    do {
        uint8_t b = (uint8_t)(val % 128);
        val /= 128;
        if (val > 0) b |= 0x80;
        out[n++] = b;
    } while (val > 0);
    return n;
}

enum conn_role {
    ROLE_SUB = 0,
    ROLE_PUB = 1,
    ROLE_IDLE = 2,
};

/* Explicit falsifiable disposition for every measurement slot. */
enum slot_disp {
    DISP_UNCLASSIFIED = 0,
    DISP_SUBMITTED = 1,
    DISP_DROPPED_WINDOW = 2,     /* QoS 1 inflight >= max_inflight */
    DISP_DROPPED_WBUF = 3,       /* local TCP/TLS write buffer backpressure */
    DISP_DROPPED_DISCONNECT = 4, /* publisher disconnected */
    DISP_UNREACHED_END = 5,      /* boundary slot at measurement end */
};

struct pending_q {
    uint64_t *items;
    size_t head;
    size_t len;
    size_t cap;
};

static void pq_push(struct pending_q *q, uint64_t val) {
    if (q->len == q->cap) {
        size_t ncap = q->cap ? q->cap * 2 : 256;
        uint64_t *nitems = malloc(ncap * sizeof(*nitems));
        if (!nitems) die("malloc pending_q");
        for (size_t i = 0; i < q->len; i++) {
            nitems[i] = q->items[(q->head + i) % q->cap];
        }
        free(q->items);
        q->items = nitems;
        q->head = 0;
        q->cap = ncap;
    }
    q->items[(q->head + q->len) % q->cap] = val;
    q->len++;
}

static uint64_t pq_peek(const struct pending_q *q) {
    return q->items[q->head];
}

static uint64_t pq_pop(struct pending_q *q) {
    uint64_t val = q->items[q->head];
    q->head = (q->head + 1) % q->cap;
    q->len--;
    return val;
}

static void pq_free(struct pending_q *q) {
    free(q->items);
    q->items = NULL;
    q->head = 0;
    q->len = 0;
    q->cap = 0;
}

struct msg_rec {
    uint64_t scheduled_ns;
    uint64_t submitted_ns;
    uint64_t ack_ns;
    uint64_t recv_ns;
    int ack_reason;
    uint32_t copies;
    uint8_t delayed_by_window;
    uint8_t disp; /* enum slot_disp */
};

struct conn {
    int fd;
    SSL *ssl;
    bool use_tls;
    enum conn_role role;
    unsigned pair;
    char client_id[64];
    char topic[64];
    size_t topic_len;

    bool connected;
    bool subscribed;
    bool failed;

    uint16_t next_pid;
    unsigned inflight;
    unsigned max_inflight;
    uint16_t broker_rm; /* 0 if CONNACK omitted Receive Maximum */
    uint32_t *pid_to_idx;
    struct pending_q pq;

    uint64_t next_ping_ns;
    bool ping_outstanding;

    uint8_t *rbuf;
    size_t rlen;
    size_t rcap;

    uint8_t *wbuf;
    size_t woff;
    size_t wlen;
    size_t wcap;
    bool want_write_ep;
};

struct bench {
    int epfd;
    SSL_CTX *pub_ctx;
    SSL_CTX *sub_ctx;
    bool use_tls;
    unsigned pairs;
    unsigned idle_conns;
    unsigned keepalive_s;
    unsigned qos;
    unsigned rate;
    unsigned warmup_ms;
    unsigned duration_ms;
    unsigned drain_ms;
    unsigned payload_size;
    unsigned send_window;
    size_t max_wbuf_bytes;
    int sync_fd;

    /* Validation thresholds */
    uint64_t late_threshold_ns;
    double max_gen_util;
    double max_lag_ms;
    double min_submit_ratio;
    double max_qos0_loss_pct;

    uint64_t warmup_count;
    uint64_t meas_count;
    uint64_t total_count;
    struct msg_rec *recs;

    unsigned total_conns;
    struct conn *conns;
    uint8_t *payload_template;

    uint64_t ping_interval_ns;
    unsigned idle_ping_cursor;
    uint64_t idle_pings_sent;
    uint64_t idle_pings_recv;
    uint64_t idle_ping_timeouts;
    uint64_t idle_disconnects;

    uint64_t invalid;
    uint64_t disconnects;
    uint64_t stray_ack;

    /* Partition of the global schedule (single thread: gpairs == pairs, p0 == 0). */
    unsigned gpairs;
    unsigned p0;
    unsigned thread_idx;
    bool emit_drain_end;
    /* Diagnostic: poll without sleeping when the next deadline is closer than this (v1's
     * busy wait); 0 = always sleep. Burns CPU: a run with it is generator-saturated. */
    uint64_t spin_below_ns;
    /* One send() per PUBLISH (a client per publisher, the old generator's load) or one per
     * publisher per round (coalesced). */
    bool coalesce_writes;
    uint64_t last_wake_ns;

    /* Stall diagnostics over the window, this thread: longest busy stretch of the loop,
     * latest wake-up past its deadline, preemptions, page faults. */
    uint64_t loop_work_max_ns;
    uint64_t wake_late_max_ns;
    uint64_t lag_over_1ms;
    long nivcsw, nvcsw, minflt, majflt;

    /* This engine's measurement window and its thread's CPU over it. */
    uint64_t meas_wall_start;
    uint64_t meas_wall_end;
    uint64_t cpu_win_ns;
    uint64_t cpu_drain_ns;
};

/* Sentinel representing +inf (undelivered at this percentile; printed as JSON null). */
static const double LAT_INF_SENTINEL = -1.0;

struct bench_stats {
    uint64_t scheduled;
    uint64_t submitted;
    uint64_t submitted_late;
    uint64_t dropped_by_window;
    uint64_t dropped_by_wbuf;
    uint64_t dropped_failed;
    uint64_t unreached_at_end;
    uint64_t unclassified_slots;

    uint64_t warmup_scheduled;
    uint64_t warmup_submitted;
    uint64_t warmup_delivered;
    uint64_t warmup_dropped_by_window;

    uint64_t acked_ok;
    uint64_t acked_refused;
    uint64_t ack_missing;
    uint64_t received;
    uint64_t in_window;
    uint64_t window_deliveries;
    uint64_t undelivered;
    uint64_t duplicates;
    uint64_t ack_no_deliv;

    double shortfall_pct;
    double submit_loss_pct;
    double undelivered_pct;

    unsigned effective_window_min;
    unsigned effective_window_max;
    unsigned broker_receive_maximum; /* 0 if omitted by broker */

    /* CO-free over ALL scheduled slots (undelivered = LAT_INF_SENTINEL -> JSON null) */
    double deliv_ms[4];
    /* Delivered-only legacy from-submission timings */
    double deliv_submit_ms[4];
    double ack_ms[4];
    double ack_submit_ms[4];
    double schedule_lag_ms[4];
    double schedule_lag_max_ms;

    double generator_cpu_window_s;
    double generator_cpu_steady_s;
    double generator_cpu_util; /* the highest thread's, each normalised to one core */
    double generator_cpu_util_sum;
    unsigned generator_threads;
    double thread_util[MAX_THREADS];
    double thread_lag_p99_ms[MAX_THREADS];
    double loop_work_max_ms;
    double wake_late_max_ms;
    uint64_t lag_over_1ms;
    long nivcsw, nvcsw, minflt, majflt;

    uint64_t invalid;
    uint64_t stray_ack;
    uint64_t disconnects;
    uint64_t idle_pings_sent;
    uint64_t idle_pings_recv;
    uint64_t idle_ping_timeouts;
    uint64_t idle_disconnects;

    bool valid;
    bool flag_generator_saturated;
    bool flag_schedule_lag_exceeded;
    bool flag_under_submitted;
    bool flag_dropped_by_window;
    bool flag_dropped_by_wbuf;
    bool flag_delivery_incomplete;
    bool flag_duplicates;
    bool flag_refusals;
    bool flag_disconnects;
    bool flag_invalid_packets;
    bool flag_idle_ping_missed;
    bool flag_accounting_error;
};

static int cmp_u64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

static double quantile_u64_ms(const uint64_t *sorted_ns, size_t n, unsigned permille) {
    if (n == 0) return 0.0;
    uint64_t rank = ((uint64_t)n * (uint64_t)permille + 999ULL) / 1000ULL;
    size_t idx = (rank > 0) ? (size_t)(rank - 1ULL) : 0;
    if (idx >= n) idx = n - 1;
    return (double)sorted_ns[idx] / 1e6;
}

/* Quantile over total_denom slots where the first delivered_n are sorted finite samples
 * and the remaining (total_denom - delivered_n) undelivered slots are +inf (LAT_INF_SENTINEL). */
static double quantile_with_inf_ms(const uint64_t *sorted_ns, size_t delivered_n,
                                   size_t total_denom, unsigned permille) {
    if (total_denom == 0) return 0.0;
    uint64_t rank = ((uint64_t)total_denom * (uint64_t)permille + 999ULL) / 1000ULL;
    size_t idx = (rank > 0) ? (size_t)(rank - 1ULL) : 0;
    if (idx >= delivered_n) return LAT_INF_SENTINEL;
    return (double)sorted_ns[idx] / 1e6;
}

static void fill_quantiles(const uint64_t *sorted_ns, size_t n, double out[4]) {
    out[0] = quantile_u64_ms(sorted_ns, n, 500);
    out[1] = quantile_u64_ms(sorted_ns, n, 950);
    out[2] = quantile_u64_ms(sorted_ns, n, 990);
    out[3] = quantile_u64_ms(sorted_ns, n, 999);
}

static void fill_quantiles_with_inf(const uint64_t *sorted_ns, size_t delivered_n,
                                    size_t total_denom, double out[4]) {
    out[0] = quantile_with_inf_ms(sorted_ns, delivered_n, total_denom, 500);
    out[1] = quantile_with_inf_ms(sorted_ns, delivered_n, total_denom, 950);
    out[2] = quantile_with_inf_ms(sorted_ns, delivered_n, total_denom, 990);
    out[3] = quantile_with_inf_ms(sorted_ns, delivered_n, total_denom, 999);
}

static void print_lat4_json(const double vals[4]) {
    putchar('[');
    for (int i = 0; i < 4; i++) {
        if (i > 0) putchar(',');
        if (vals[i] < 0.0) fputs("null", stdout);
        else printf("%.3f", vals[i]);
    }
    putchar(']');
}

static void conn_append(struct conn *c, const uint8_t *data, size_t len) {
    if (c->wlen - c->woff + len > c->wcap) {
        if (c->woff > 0) {
            memmove(c->wbuf, c->wbuf + c->woff, c->wlen - c->woff);
            c->wlen -= c->woff;
            c->woff = 0;
        }
        if (c->wlen + len > c->wcap) {
            size_t ncap = c->wcap ? c->wcap * 2 : IO_BUF_SIZE;
            while (ncap < c->wlen + len) ncap *= 2;
            c->wbuf = realloc(c->wbuf, ncap);
            if (!c->wbuf) die("realloc wbuf");
            c->wcap = ncap;
        }
    } else if (c->wlen + len > c->wcap && c->woff > 0) {
        memmove(c->wbuf, c->wbuf + c->woff, c->wlen - c->woff);
        c->wlen -= c->woff;
        c->woff = 0;
    }
    memcpy(c->wbuf + c->wlen, data, len);
    c->wlen += len;
}

static void conn_update_ep(struct bench *b, struct conn *c) {
    if (c->fd < 0 || c->failed) return;
    bool need_w = (c->wlen > c->woff);
    if (need_w == c->want_write_ep) return;
    struct epoll_event ev = {0};
    ev.events = EPOLLIN | (need_w ? EPOLLOUT : 0);
    ev.data.ptr = c;
    epoll_ctl(b->epfd, EPOLL_CTL_MOD, c->fd, &ev);
    c->want_write_ep = need_w;
}

static void conn_close(struct bench *b, struct conn *c) {
    if (c->failed) return;
    c->failed = true;
    b->disconnects++;
    if (c->role == ROLE_IDLE) b->idle_disconnects++;
    if (c->role == ROLE_PUB) {
        while (c->pq.len > 0) {
            uint64_t idx = pq_pop(&c->pq);
            if (b->recs && idx < b->total_count && b->recs[idx].disp == DISP_UNCLASSIFIED) {
                b->recs[idx].disp = DISP_DROPPED_DISCONNECT;
            }
        }
    }
    if (c->fd >= 0) {
        epoll_ctl(b->epfd, EPOLL_CTL_DEL, c->fd, NULL);
        if (c->ssl) {
            SSL_free(c->ssl);
            c->ssl = NULL;
        }
        close(c->fd);
        c->fd = -1;
    }
}

static void conn_flush(struct bench *b, struct conn *c) {
    while (!c->failed && c->wlen > c->woff) {
        size_t rem = c->wlen - c->woff;
        ssize_t n;
        if (c->use_tls) {
            n = SSL_write(c->ssl, c->wbuf + c->woff, (int)(rem > 65536 ? 65536 : rem));
            if (n <= 0) {
                int err = SSL_get_error(c->ssl, (int)n);
                if (err == SSL_ERROR_WANT_WRITE || err == SSL_ERROR_WANT_READ) break;
                conn_close(b, c);
                return;
            }
        } else {
            n = send(c->fd, c->wbuf + c->woff, rem, MSG_NOSIGNAL);
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) break;
                conn_close(b, c);
                return;
            }
            if (n == 0) {
                conn_close(b, c);
                return;
            }
        }
        c->woff += (size_t)n;
        if (c->woff == c->wlen) {
            c->woff = 0;
            c->wlen = 0;
        }
    }
    conn_update_ep(b, c);
}

static void send_connect(struct bench *b, struct conn *c) {
    uint8_t body[256];
    size_t p = 0;
    body[p++] = 0; body[p++] = 4;
    memcpy(body + p, "MQTT", 4); p += 4;
    body[p++] = 5;    /* MQTT 5.0 */
    body[p++] = 0x02; /* Clean Start = 1 */
    uint16_t ka = (c->role == ROLE_IDLE)
                      ? (uint16_t)b->keepalive_s
                      : (uint16_t)(b->keepalive_s > 60 ? b->keepalive_s : 60);
    body[p++] = (uint8_t)(ka >> 8);
    body[p++] = (uint8_t)(ka & 0xff);
    uint16_t rm = (b->send_window > 65535) ? 65535 : (uint16_t)(b->send_window ? b->send_window : 64);
    body[p++] = 3;
    body[p++] = 0x21;
    body[p++] = (uint8_t)(rm >> 8);
    body[p++] = (uint8_t)(rm & 0xff);
    size_t cid_len = strlen(c->client_id);
    body[p++] = (uint8_t)(cid_len >> 8);
    body[p++] = (uint8_t)(cid_len & 0xff);
    memcpy(body + p, c->client_id, cid_len); p += cid_len;

    uint8_t pkt[270];
    size_t hp = 0;
    pkt[hp++] = 0x10;
    hp += encode_varint(pkt + hp, p);
    memcpy(pkt + hp, body, p);
    conn_append(c, pkt, hp + p);
    conn_flush(b, c);
}

static void send_subscribe(struct bench *b, struct conn *c) {
    uint8_t body[128];
    size_t p = 0;
    body[p++] = 0; body[p++] = 1;
    body[p++] = 0;
    body[p++] = (uint8_t)(c->topic_len >> 8);
    body[p++] = (uint8_t)(c->topic_len & 0xff);
    memcpy(body + p, c->topic, c->topic_len); p += c->topic_len;
    body[p++] = (uint8_t)b->qos;

    uint8_t pkt[140];
    size_t hp = 0;
    pkt[hp++] = 0x82;
    hp += encode_varint(pkt + hp, p);
    memcpy(pkt + hp, body, p);
    conn_append(c, pkt, hp + p);
    conn_flush(b, c);
}

static void send_pingreq(struct bench *b, struct conn *c) {
    uint8_t pkt[2] = {0xc0, 0x00};
    conn_append(c, pkt, 2);
    conn_flush(b, c);
}

static bool can_send_publish(const struct bench *b, const struct conn *c) {
    if (c->failed) return false;
    if (b->qos >= 1 && c->inflight >= c->max_inflight) return false;
    if (c->wlen - c->woff >= b->max_wbuf_bytes) return false;
    return true;
}

static bool send_publish(struct bench *b, struct conn *c, uint64_t idx, uint64_t submit_ts_ns) {
    if (!can_send_publish(b, c)) return false;

    uint16_t pid = 0;
    if (b->qos >= 1) {
        for (unsigned tries = 0; tries < 65535; tries++) {
            uint16_t cand = c->next_pid;
            c->next_pid = (cand == 65535) ? 1 : (uint16_t)(cand + 1);
            if (c->pid_to_idx[cand] == 0) {
                pid = cand;
                break;
            }
        }
        if (pid == 0) return false;
    }

    size_t body_len = 2 + c->topic_len + (b->qos ? 2 : 0) + 1 + b->payload_size;
    uint8_t hdr[128];
    size_t hp = 0;
    hdr[hp++] = (uint8_t)(0x30 | (b->qos << 1));
    hp += encode_varint(hdr + hp, body_len);
    hdr[hp++] = (uint8_t)(c->topic_len >> 8);
    hdr[hp++] = (uint8_t)(c->topic_len & 0xff);
    memcpy(hdr + hp, c->topic, c->topic_len); hp += c->topic_len;
    if (b->qos >= 1) {
        hdr[hp++] = (uint8_t)(pid >> 8);
        hdr[hp++] = (uint8_t)(pid & 0xff);
    }
    hdr[hp++] = 0;

    memcpy(b->payload_template, &idx, sizeof(idx));
    b->recs[idx].submitted_ns = submit_ts_ns;
    b->recs[idx].disp = DISP_SUBMITTED;
    conn_append(c, hdr, hp);
    conn_append(c, b->payload_template, b->payload_size);
    if (b->qos >= 1) {
        c->pid_to_idx[pid] = (uint32_t)(idx + 1);
        c->inflight++;
    }
    return true;
}

/* rx_ns: the time recv() returned the bytes of this packet (one clock read per recv). */
static void handle_packet(struct bench *b, struct conn *c, uint8_t first, const uint8_t *body, size_t len,
                          uint64_t rx_ns) {
    uint8_t ptype = first >> 4;
    if (ptype == 2) { /* CONNACK */
        if (len >= 2 && body[1] == 0) {
            if (len >= 3) {
                size_t pos = 2;
                size_t plen = 0, shift = 0;
                while (pos < len) {
                    uint8_t byte = body[pos++];
                    plen |= (size_t)(byte & 0x7f) << shift;
                    if ((byte & 0x80) == 0) break;
                    shift += 7;
                }
                size_t pend = pos + plen;
                while (pos < pend && pos < len) {
                    uint8_t pid_prop = body[pos++];
                    if (pid_prop == 0x21 && pos + 2 <= pend) {
                        uint16_t rm = ((uint16_t)body[pos] << 8) | body[pos + 1];
                        c->broker_rm = rm;
                        if (rm > 0 && rm < c->max_inflight) c->max_inflight = rm;
                        pos += 2;
                    } else if (pid_prop == 0x22 || pid_prop == 0x13) {
                        pos += 2;
                    } else if (pid_prop == 0x11 || pid_prop == 0x27) {
                        pos += 4;
                    } else if (pid_prop == 0x24 || pid_prop == 0x25 || pid_prop == 0x28 ||
                               pid_prop == 0x29 || pid_prop == 0x2a) {
                        pos += 1;
                    } else if (pid_prop == 0x12 || pid_prop == 0x1a || pid_prop == 0x1c ||
                               pid_prop == 0x1f) {
                        if (pos + 2 > pend) break;
                        uint16_t sl = ((uint16_t)body[pos] << 8) | body[pos + 1];
                        pos += 2 + sl;
                    } else {
                        break;
                    }
                }
            }
            c->connected = true;
            if (c->role == ROLE_SUB) send_subscribe(b, c);
        } else {
            conn_close(b, c);
        }
    } else if (ptype == 9) { /* SUBACK */
        if (len >= 4) c->subscribed = true;
    } else if (ptype == 4 || ptype == 5 || ptype == 7) { /* PUBACK, PUBREC, PUBCOMP */
        /* QoS 1 ends at PUBACK. QoS 2 ends at PUBCOMP, or at a PUBREC that refuses
         * (reason >= 0x80); a PUBREC that accepts is answered with PUBREL and keeps the
         * identifier and the window slot until PUBCOMP. The acknowledgement time of a
         * QoS 2 publication is the end of its exchange. */
        if (len < 2 || c->role != ROLE_PUB || !c->pid_to_idx) {
            b->stray_ack++;
            return;
        }
        uint16_t pid = ((uint16_t)body[0] << 8) | body[1];
        int reason = (len >= 3) ? body[2] : 0;
        uint32_t idx1 = c->pid_to_idx[pid];
        bool expected = (ptype == 4) ? (b->qos == 1) : (b->qos == 2);
        if (!idx1 || !expected) {
            b->stray_ack++;
            return;
        }
        if (ptype == 5 && reason < 0x80) {
            uint8_t rel[4] = {0x62, 2, (uint8_t)(pid >> 8), (uint8_t)(pid & 0xff)};
            conn_append(c, rel, 4);
            return;
        }
        c->pid_to_idx[pid] = 0;
        if (c->inflight > 0) c->inflight--;
        struct msg_rec *r = &b->recs[idx1 - 1];
        r->ack_ns = rx_ns;
        r->ack_reason = reason;
    } else if (ptype == 6) { /* PUBREL to a QoS 2 subscriber */
        if (len < 2 || c->role != ROLE_SUB) {
            b->invalid++;
            return;
        }
        uint8_t comp[4] = {0x70, 2, body[0], body[1]};
        conn_append(c, comp, 4);
    } else if (ptype == 3) { /* PUBLISH */
        uint8_t qos = (first >> 1) & 3;
        if (len < 2) { b->invalid++; return; }
        size_t tlen = ((size_t)body[0] << 8) | body[1];
        size_t pos = 2 + tlen;
        if (pos + (qos ? 2 : 0) + 1 > len) { b->invalid++; return; }
        uint16_t pid = 0;
        if (qos > 0) {
            pid = ((uint16_t)body[pos] << 8) | body[pos + 1];
            pos += 2;
        }
        size_t plen = 0, shift = 0;
        while (pos < len) {
            uint8_t byte = body[pos++];
            plen |= (size_t)(byte & 0x7f) << shift;
            if ((byte & 0x80) == 0) break;
            shift += 7;
        }
        pos += plen;
        if (pos + b->payload_size != len) { b->invalid++; return; }
        uint64_t idx = 0;
        memcpy(&idx, body + pos, sizeof(idx));
        if (idx >= b->total_count || c->role != ROLE_SUB || idx % b->pairs != c->pair) {
            b->invalid++;
            return;
        }
        struct msg_rec *r = &b->recs[idx];
        if (r->copies++ == 0) {
            r->recv_ns = rx_ns;
        }
        if (qos == 1 || qos == 2) {
            /* PUBACK, or PUBREC (the delivery counts at the PUBLISH; PUBREL gets PUBCOMP) */
            uint8_t ack[4] = {(uint8_t)(qos == 1 ? 0x40 : 0x50), 2, (uint8_t)(pid >> 8),
                              (uint8_t)(pid & 0xff)};
            conn_append(c, ack, 4);
        }
    } else if (ptype == 13) { /* PINGRESP */
        if (c->role == ROLE_IDLE) {
            c->ping_outstanding = false;
            b->idle_pings_recv++;
        }
    } else if (ptype == 14) { /* DISCONNECT */
        conn_close(b, c);
    }
}

static void conn_read(struct bench *b, struct conn *c) {
    while (!c->failed) {
        if (c->rcap - c->rlen < 16384) {
            size_t ncap = c->rcap ? c->rcap * 2 : IO_BUF_SIZE;
            c->rbuf = realloc(c->rbuf, ncap);
            if (!c->rbuf) die("realloc rbuf");
            c->rcap = ncap;
        }
        ssize_t n;
        size_t space = c->rcap - c->rlen;
        bool drained = false;
        if (c->use_tls) {
            n = SSL_read(c->ssl, c->rbuf + c->rlen, (int)space);
            if (n <= 0) {
                int err = SSL_get_error(c->ssl, (int)n);
                if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE) break;
                conn_close(b, c);
                return;
            }
        } else {
            n = recv(c->fd, c->rbuf + c->rlen, space, 0);
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) break;
                conn_close(b, c);
                return;
            }
            if (n == 0) {
                conn_close(b, c);
                return;
            }
            /* A short read emptied the socket: level-triggered epoll reports the next
             * bytes, so the recv that would only return EAGAIN is not made. */
            drained = ((size_t)n < space);
        }
        uint64_t rx_ns = now_ns();
        c->rlen += (size_t)n;
        size_t off = 0;
        while (off + 2 <= c->rlen) {
            uint8_t first = c->rbuf[off];
            size_t pos = off + 1;
            size_t rem = 0, shift = 0;
            bool complete_hdr = false;
            for (int i = 0; i < 4 && pos < c->rlen; i++) {
                uint8_t byte = c->rbuf[pos++];
                rem |= (size_t)(byte & 0x7f) << shift;
                if ((byte & 0x80) == 0) {
                    complete_hdr = true;
                    break;
                }
                shift += 7;
            }
            if (!complete_hdr) break;
            if (pos + rem > c->rlen) break;
            handle_packet(b, c, first, c->rbuf + pos, rem, rx_ns);
            if (c->failed) return;
            off = pos + rem;
        }
        if (off > 0) {
            if (off < c->rlen) memmove(c->rbuf, c->rbuf + off, c->rlen - off);
            c->rlen -= off;
        }
        if (drained) break;
    }
    if (!c->failed && c->wlen > c->woff) conn_flush(b, c);
}

static SSL_CTX *make_tls_ctx(const char *pki, const char *role) {
    SSL_CTX *ctx = SSL_CTX_new(TLS_client_method());
    if (!ctx) die("SSL_CTX_new");
    SSL_CTX_set_min_proto_version(ctx, TLS1_3_VERSION);
    char ca[512], cert[512], key[512];
    snprintf(ca, sizeof(ca), "%s/ca.crt", pki);
    snprintf(cert, sizeof(cert), "%s/%s.crt", pki, role);
    snprintf(key, sizeof(key), "%s/%s.key", pki, role);
    if (SSL_CTX_load_verify_locations(ctx, ca, NULL) != 1) die("load ca");
    if (SSL_CTX_use_certificate_file(ctx, cert, SSL_FILETYPE_PEM) != 1) die("load cert");
    if (SSL_CTX_use_PrivateKey_file(ctx, key, SSL_FILETYPE_PEM) != 1) die("load key");
    return ctx;
}

static void attach_conn_fd(struct bench *b, struct conn *c, int fd) {
    c->fd = fd;
    c->use_tls = b->use_tls;
    c->next_pid = 1;
    c->max_inflight = b->send_window;
    if (c->role == ROLE_PUB && b->qos >= 1 && !c->pid_to_idx) {
        c->pid_to_idx = calloc(65536, sizeof(uint32_t));
        if (!c->pid_to_idx) die("calloc pid");
    }
    int flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    struct epoll_event ev = {0};
    ev.events = EPOLLIN;
    ev.data.ptr = c;
    if (epoll_ctl(b->epfd, EPOLL_CTL_ADD, fd, &ev) != 0) die("epoll_ctl add");
}

static void connect_blocking_then_nonblock(struct bench *b, struct conn *c, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) die("socket");
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) die("connect");
    if (b->use_tls) {
        c->ssl = SSL_new(c->role == ROLE_PUB ? b->pub_ctx : b->sub_ctx);
        SSL_set_fd(c->ssl, fd);
        if (SSL_connect(c->ssl) != 1) {
            ERR_print_errors_fp(stderr);
            die("SSL_connect");
        }
    }
    attach_conn_fd(b, c, fd);
}

static void poll_once_ns(struct bench *b, int64_t timeout_ns) {
    struct epoll_event evs[256];
    int n;
    if (timeout_ns <= 0) {
        n = epoll_wait(b->epfd, evs, 256, 0);
    } else {
        struct timespec ts;
        ts.tv_sec = (time_t)(timeout_ns / (int64_t)NS_PER_SEC);
        ts.tv_nsec = (long)(timeout_ns % (int64_t)NS_PER_SEC);
        n = epoll_pwait2(b->epfd, evs, 256, &ts, NULL);
        if (n < 0 && errno == ENOSYS) {
            int ms = (int)((timeout_ns + (int64_t)NS_PER_MS - 1) / (int64_t)NS_PER_MS);
            n = epoll_wait(b->epfd, evs, 256, ms);
        }
    }
    b->last_wake_ns = now_ns();
    if (n < 0) return;
    for (int i = 0; i < n; i++) {
        struct conn *c = evs[i].data.ptr;
        if (!c || c->failed) continue;
        if (evs[i].events & (EPOLLIN | EPOLLHUP | EPOLLERR)) conn_read(b, c);
        if (!c->failed && (evs[i].events & EPOLLOUT)) conn_flush(b, c);
    }
}

static void schedule_enqueue_due(struct bench *b, uint64_t *next_idx, uint64_t now,
                                 uint64_t meas_start, uint64_t end, bool *warmup_flushed) {
    if (!*warmup_flushed && now >= meas_start) {
        *warmup_flushed = true;
        for (unsigned p = 0; p < b->pairs; p++) {
            struct conn *pub = &b->conns[b->pairs + p];
            while (pub->pq.len > 0 && pq_peek(&pub->pq) < b->warmup_count) {
                uint64_t widx = pq_pop(&pub->pq);
                if (b->recs[widx].disp == DISP_UNCLASSIFIED) {
                    b->recs[widx].disp = DISP_DROPPED_WINDOW;
                }
            }
        }
        while (*next_idx < b->warmup_count) {
            if (b->recs[*next_idx].disp == DISP_UNCLASSIFIED) {
                b->recs[*next_idx].disp = DISP_UNREACHED_END;
            }
            (*next_idx)++;
        }
    }
    while (*next_idx < b->total_count && now < end && b->recs[*next_idx].scheduled_ns <= now) {
        uint64_t idx = *next_idx;
        (*next_idx)++;
        if (idx < b->warmup_count && now >= meas_start) {
            b->recs[idx].disp = DISP_UNREACHED_END;
            continue;
        }
        struct conn *pub = &b->conns[b->pairs + (idx % b->pairs)];
        if (pub->failed) {
            b->recs[idx].disp = DISP_DROPPED_DISCONNECT;
            continue;
        }
        if (pub->pq.len > 0 || !can_send_publish(b, pub)) {
            b->recs[idx].delayed_by_window = 1;
        }
        pq_push(&pub->pq, idx);
    }
}

/* Explicitly classify every unsubmitted measurement slot when the send window closes.
 * Nothing falls into a catch-all bucket: unclassified_slots > 0 indicates a bug. */
static void finalize_unsubmitted_slots(struct bench *b, uint64_t next_idx) {
    for (unsigned p = 0; p < b->pairs; p++) {
        struct conn *pub = &b->conns[b->pairs + p];
        while (pub->pq.len > 0) {
            uint64_t idx = pq_pop(&pub->pq);
            if (b->recs[idx].disp != DISP_UNCLASSIFIED) continue;
            if (pub->failed) {
                b->recs[idx].disp = DISP_DROPPED_DISCONNECT;
            } else if (b->qos >= 1 && (pub->inflight >= pub->max_inflight || b->recs[idx].delayed_by_window)) {
                b->recs[idx].disp = DISP_DROPPED_WINDOW;
            } else if (pub->wlen - pub->woff >= b->max_wbuf_bytes || (b->qos == 0 && b->recs[idx].delayed_by_window)) {
                b->recs[idx].disp = DISP_DROPPED_WBUF;
            } else {
                b->recs[idx].disp = DISP_UNREACHED_END;
            }
        }
    }
    uint64_t start_m = (next_idx > b->warmup_count) ? next_idx : b->warmup_count;
    for (uint64_t idx = start_m; idx < b->total_count; idx++) {
        if (b->recs[idx].disp != DISP_UNCLASSIFIED) continue;
        struct conn *pub = &b->conns[b->pairs + (idx % b->pairs)];
        if (pub->failed) {
            b->recs[idx].disp = DISP_DROPPED_DISCONNECT;
        } else if (b->qos >= 1 && pub->inflight >= pub->max_inflight) {
            b->recs[idx].disp = DISP_DROPPED_WINDOW;
        } else if (pub->wlen - pub->woff >= b->max_wbuf_bytes) {
            b->recs[idx].disp = DISP_DROPPED_WBUF;
        } else {
            b->recs[idx].disp = DISP_UNREACHED_END;
        }
    }
}

static void init_idle_ping_ring(struct bench *b, uint64_t base_ns) {
    if (b->idle_conns == 0) return;
    uint64_t half = ((uint64_t)b->keepalive_s * NS_PER_SEC) / 2ULL;
    b->ping_interval_ns = (half >= NS_PER_SEC) ? half : NS_PER_SEC;
    b->idle_ping_cursor = 0;
    for (unsigned k = 0; k < b->idle_conns; k++) {
        struct conn *c = &b->conns[2 * b->pairs + k];
        c->next_ping_ns = base_ns + ((uint64_t)k * b->ping_interval_ns) / b->idle_conns;
        c->ping_outstanding = false;
    }
}

static void step_idle_pings(struct bench *b, uint64_t now, bool send_wire) {
    if (b->idle_conns == 0) return;
    unsigned checked = 0;
    while (checked < b->idle_conns) {
        struct conn *c = &b->conns[2 * b->pairs + b->idle_ping_cursor];
        if (c->next_ping_ns > now) break;
        if (!c->failed) {
            if (c->ping_outstanding) b->idle_ping_timeouts++;
            c->ping_outstanding = true;
            b->idle_pings_sent++;
            if (send_wire) send_pingreq(b, c);
        }
        c->next_ping_ns += b->ping_interval_ns;
        b->idle_ping_cursor = (b->idle_ping_cursor + 1) % b->idle_conns;
        checked++;
    }
}

static uint64_t next_idle_ping_deadline(const struct bench *b) {
    if (b->idle_conns == 0) return UINT64_MAX;
    return b->conns[2 * b->pairs + b->idle_ping_cursor].next_ping_ns;
}

struct u64v {
    uint64_t *data;
    size_t len;
    size_t cap;
};

static void u64v_push(struct u64v *v, uint64_t x) {
    if (v->len == v->cap) {
        size_t ncap = v->cap ? v->cap * 2 : 4096;
        uint64_t *nd = realloc(v->data, ncap * sizeof(*nd));
        if (!nd) die("realloc u64v");
        v->data = nd;
        v->cap = ncap;
    }
    v->data[v->len++] = x;
}

static void u64v_sort(struct u64v *v) {
    if (v->len > 1) qsort(v->data, v->len, sizeof(uint64_t), cmp_u64);
}

static void u64v_free(struct u64v *v) {
    free(v->data);
    v->data = NULL;
    v->len = v->cap = 0;
}

/* Statistics of one or several engines (threads): counters add, latency samples are
 * concatenated, so merged percentiles are exact over the union of the samples. */
struct stats_acc {
    struct bench_stats st;
    struct u64v deliv_co, deliv_sub, ack_co, ack_sub, lag;
    uint64_t max_lag_ns;
    unsigned wmin, wmax, brm;
    double max_thread_lag_p99_ms;
};

static void stats_acc_init(struct stats_acc *a) {
    memset(a, 0, sizeof(*a));
    a->wmin = UINT32_MAX;
}

static void stats_acc_free(struct stats_acc *a) {
    u64v_free(&a->deliv_co);
    u64v_free(&a->deliv_sub);
    u64v_free(&a->ack_co);
    u64v_free(&a->ack_sub);
    u64v_free(&a->lag);
}

static void stats_add(struct stats_acc *a, const struct bench *b, uint64_t meas_start_ns, uint64_t end_ns,
                      double gen_cpu_win_s, double gen_cpu_steady_s, double gen_cpu_util) {
    struct bench_stats *st = &a->st;
    st->scheduled += b->meas_count;
    st->warmup_scheduled += b->warmup_count;
    st->generator_cpu_window_s += gen_cpu_win_s;
    st->generator_cpu_steady_s += gen_cpu_steady_s;
    st->generator_cpu_util_sum += gen_cpu_util;
    if (gen_cpu_util > st->generator_cpu_util) st->generator_cpu_util = gen_cpu_util;
    unsigned t = st->generator_threads++;
    if (t < MAX_THREADS) st->thread_util[t] = gen_cpu_util;

    if ((double)b->loop_work_max_ns / 1e6 > st->loop_work_max_ms) st->loop_work_max_ms = (double)b->loop_work_max_ns / 1e6;
    if ((double)b->wake_late_max_ns / 1e6 > st->wake_late_max_ms) st->wake_late_max_ms = (double)b->wake_late_max_ns / 1e6;
    st->nivcsw += b->nivcsw;
    st->nvcsw += b->nvcsw;
    st->minflt += b->minflt;
    st->majflt += b->majflt;
    st->invalid += b->invalid;
    st->stray_ack += b->stray_ack;
    st->disconnects += b->disconnects;
    st->idle_pings_sent += b->idle_pings_sent;
    st->idle_pings_recv += b->idle_pings_recv;
    st->idle_ping_timeouts += b->idle_ping_timeouts;
    st->idle_disconnects += b->idle_disconnects;

    if (b->pairs > 0 && b->conns) {
        for (unsigned p = 0; p < b->pairs; p++) {
            const struct conn *pub = &b->conns[b->pairs + p];
            if (pub->max_inflight < a->wmin) a->wmin = pub->max_inflight;
            if (pub->max_inflight > a->wmax) a->wmax = pub->max_inflight;
            if (pub->broker_rm > 0 && (a->brm == 0 || pub->broker_rm < a->brm)) a->brm = pub->broker_rm;
        }
    }

    for (uint64_t i = 0; i < b->warmup_count; i++) {
        const struct msg_rec *r = &b->recs[i];
        if (r->disp == DISP_SUBMITTED) st->warmup_submitted++;
        else st->warmup_dropped_by_window++;
        if (r->recv_ns) {
            st->warmup_delivered++;
            if (r->recv_ns >= meas_start_ns && r->recv_ns <= end_ns) {
                st->window_deliveries++;
            }
        }
    }

    struct u64v lag_t = {0};
    for (uint64_t i = b->warmup_count; i < b->total_count; i++) {
        const struct msg_rec *r = &b->recs[i];
        switch (r->disp) {
            case DISP_SUBMITTED: {
                st->submitted++;
                uint64_t lag = (r->submitted_ns >= r->scheduled_ns) ? (r->submitted_ns - r->scheduled_ns) : 0;
                u64v_push(&lag_t, lag);
                if (lag > a->max_lag_ns) a->max_lag_ns = lag;
                if (lag > NS_PER_MS) st->lag_over_1ms++;
                if (r->delayed_by_window || lag > b->late_threshold_ns) {
                    st->submitted_late++;
                }
                if (b->qos >= 1) {
                    if (r->ack_ns) {
                        if (r->ack_reason < 128) {
                            st->acked_ok++;
                            if (r->ack_ns >= r->scheduled_ns) u64v_push(&a->ack_co, r->ack_ns - r->scheduled_ns);
                            if (r->ack_ns >= r->submitted_ns) u64v_push(&a->ack_sub, r->ack_ns - r->submitted_ns);
                            if (!r->recv_ns) st->ack_no_deliv++;
                        } else {
                            st->acked_refused++;
                        }
                    } else {
                        st->ack_missing++;
                    }
                }
                break;
            }
            case DISP_DROPPED_WINDOW:
                st->dropped_by_window++;
                break;
            case DISP_DROPPED_WBUF:
                st->dropped_by_wbuf++;
                break;
            case DISP_DROPPED_DISCONNECT:
                st->dropped_failed++;
                break;
            case DISP_UNREACHED_END:
                st->unreached_at_end++;
                break;
            default:
                st->unclassified_slots++;
                break;
        }

        if (r->recv_ns) {
            st->received++;
            if (r->recv_ns <= end_ns) {
                st->in_window++;
                if (r->recv_ns >= meas_start_ns) st->window_deliveries++;
            }
            if (r->submitted_ns) {
                if (r->recv_ns >= r->scheduled_ns) u64v_push(&a->deliv_co, r->recv_ns - r->scheduled_ns);
                if (r->recv_ns >= r->submitted_ns) u64v_push(&a->deliv_sub, r->recv_ns - r->submitted_ns);
            }
            if (r->copies > 1) st->duplicates += r->copies - 1;
        }
    }
    /* Schedule lag is judged per thread: a lagging thread is not hidden by a quiet one. */
    u64v_sort(&lag_t);
    double lag_p99 = quantile_u64_ms(lag_t.data, lag_t.len, 990);
    if (t < MAX_THREADS) st->thread_lag_p99_ms[t] = lag_p99;
    if (lag_p99 > a->max_thread_lag_p99_ms) a->max_thread_lag_p99_ms = lag_p99;
    for (size_t k = 0; k < lag_t.len; k++) u64v_push(&a->lag, lag_t.data[k]);
    u64v_free(&lag_t);
}

/* cfg: the configuration and thresholds (any thread's engine). */
static void stats_finish(struct stats_acc *a, const struct bench *cfg, struct bench_stats *out) {
    struct bench_stats *st = &a->st;
    st->effective_window_min = (a->wmin == UINT32_MAX) ? cfg->send_window : a->wmin;
    st->effective_window_max = a->wmax;
    st->broker_receive_maximum = a->brm;

    st->undelivered = (st->scheduled > st->received) ? (st->scheduled - st->received) : 0;
    if (st->scheduled > 0) {
        st->shortfall_pct = 100.0 * (double)st->undelivered / (double)st->scheduled;
        st->undelivered_pct = st->shortfall_pct;
    }
    if (st->submitted > 0 && st->received < st->submitted) {
        st->submit_loss_pct = 100.0 * (double)(st->submitted - st->received) / (double)st->submitted;
    }

    u64v_sort(&a->deliv_co);
    u64v_sort(&a->deliv_sub);
    u64v_sort(&a->ack_co);
    u64v_sort(&a->ack_sub);
    u64v_sort(&a->lag);

    /* CO-free delivery percentiles over ALL scheduled slots (undelivered = +inf / null) */
    fill_quantiles_with_inf(a->deliv_co.data, a->deliv_co.len, (size_t)st->scheduled, st->deliv_ms);
    fill_quantiles(a->deliv_sub.data, a->deliv_sub.len, st->deliv_submit_ms);
    fill_quantiles(a->ack_co.data, a->ack_co.len, st->ack_ms);
    fill_quantiles(a->ack_sub.data, a->ack_sub.len, st->ack_submit_ms);
    fill_quantiles(a->lag.data, a->lag.len, st->schedule_lag_ms);
    st->schedule_lag_max_ms = (double)a->max_lag_ns / 1e6;

    st->flag_generator_saturated = (st->generator_cpu_util > cfg->max_gen_util);
    st->flag_schedule_lag_exceeded =
        (st->schedule_lag_ms[2] > cfg->max_lag_ms || a->max_thread_lag_p99_ms > cfg->max_lag_ms);
    st->flag_under_submitted =
        (st->scheduled > 0 && (double)st->submitted < cfg->min_submit_ratio * (double)st->scheduled);
    st->flag_dropped_by_window = (st->dropped_by_window > 0);
    st->flag_dropped_by_wbuf = (st->dropped_by_wbuf > 0);
    if (cfg->qos >= 1) {
        st->flag_delivery_incomplete =
            (st->received < st->submitted || st->ack_missing > 0 || st->ack_no_deliv > 0);
    } else {
        /* QoS 0 loss invalidates a run whenever undelivered_pct exceeds threshold (default 0%). */
        st->flag_delivery_incomplete = (st->undelivered_pct > cfg->max_qos0_loss_pct);
    }
    st->flag_duplicates = (st->duplicates > 0);
    st->flag_refusals = (st->acked_refused > 0);
    st->flag_disconnects = (st->disconnects > 0 || st->dropped_failed > 0);
    st->flag_invalid_packets = (st->invalid > 0 || st->stray_ack > 0);
    st->flag_idle_ping_missed = (st->idle_disconnects > 0 || st->idle_ping_timeouts > 0);
    st->flag_accounting_error =
        (st->unclassified_slots > 0 ||
         st->submitted + st->dropped_by_window + st->dropped_by_wbuf +
                 st->dropped_failed + st->unreached_at_end !=
             st->scheduled);

    st->valid = !(st->flag_generator_saturated || st->flag_schedule_lag_exceeded ||
                  st->flag_under_submitted || st->flag_dropped_by_window ||
                  st->flag_dropped_by_wbuf || st->flag_delivery_incomplete ||
                  st->flag_duplicates || st->flag_refusals ||
                  st->flag_disconnects || st->flag_invalid_packets ||
                  st->flag_idle_ping_missed || st->flag_accounting_error);
    *out = *st;
}

static void compute_stats(const struct bench *b, uint64_t meas_start_ns, uint64_t end_ns,
                          double gen_cpu_win_s, double gen_cpu_steady_s,
                          double gen_cpu_util, struct bench_stats *st) {
    struct stats_acc a;
    stats_acc_init(&a);
    stats_add(&a, b, meas_start_ns, end_ns, gen_cpu_win_s, gen_cpu_steady_s, gen_cpu_util);
    stats_finish(&a, b, st);
    stats_acc_free(&a);
}

static void print_invalid_reasons_json(const struct bench_stats *st) {
    struct { bool flag; const char *name; } items[] = {
        {st->flag_generator_saturated, "generator_saturated"},
        {st->flag_schedule_lag_exceeded, "schedule_lag_exceeded"},
        {st->flag_under_submitted, "under_submitted"},
        {st->flag_dropped_by_window, "dropped_by_window"},
        {st->flag_dropped_by_wbuf, "dropped_by_wbuf"},
        {st->flag_delivery_incomplete, "delivery_incomplete"},
        {st->flag_duplicates, "duplicates"},
        {st->flag_refusals, "refusals"},
        {st->flag_disconnects, "disconnects"},
        {st->flag_invalid_packets, "invalid_packets"},
        {st->flag_idle_ping_missed, "idle_ping_missed"},
        {st->flag_accounting_error, "accounting_error"},
    };
    putchar('[');
    bool first = true;
    for (size_t i = 0; i < sizeof(items) / sizeof(items[0]); i++) {
        if (!items[i].flag) continue;
        if (!first) putchar(',');
        printf("\"%s\"", items[i].name);
        first = false;
    }
    putchar(']');
}

static void print_stats_json(const struct bench *b, const struct bench_stats *st, double dur_s) {
    printf("{\"schema_version\":%u,\"pairs\":%u,\"idle_conns\":%u,\"keepalive_s\":%u,"
           "\"qos\":%u,\"rate\":%u,\"payload_bytes\":%u,"
           "\"requested_window\":%u,\"window\":%u,"
           "\"effective_window_min\":%u,\"effective_window_max\":%u,"
           "\"broker_receive_maximum\":",
           SCHEMA_VERSION, b->pairs, b->idle_conns, b->keepalive_s,
           b->qos, b->rate, b->payload_size,
           b->send_window, b->send_window,
           st->effective_window_min, st->effective_window_max);
    if (st->broker_receive_maximum > 0) printf("%u", st->broker_receive_maximum);
    else fputs("null", stdout);
    printf(",\"warmup_ms\":%u,\"duration_ms\":%u,\"max_wbuf_bytes\":%zu,"
           "\"max_qos0_loss_pct\":%.3f,\"tls\":%s,"
           "\"scheduled\":%" PRIu64 ",\"submitted\":%" PRIu64 ",\"submitted_late\":%" PRIu64 ","
           "\"dropped_by_window\":%" PRIu64 ",\"dropped_by_wbuf\":%" PRIu64 ","
           "\"dropped_failed\":%" PRIu64 ",\"unreached_at_end\":%" PRIu64 ","
           "\"unclassified_slots\":%" PRIu64 ","
           "\"warmup_scheduled\":%" PRIu64 ",\"warmup_submitted\":%" PRIu64 ","
           "\"warmup_delivered\":%" PRIu64 ",\"warmup_dropped_by_window\":%" PRIu64 ","
           "\"acked_ok\":%" PRIu64 ",\"acked_refused\":%" PRIu64 ",\"ack_missing\":%" PRIu64 ","
           "\"received\":%" PRIu64 ",\"delivered_after_drain\":%" PRIu64 ",\"in_window\":%" PRIu64 ","
           "\"window_deliveries\":%" PRIu64 ",\"undelivered\":%" PRIu64 ","
           "\"undelivered_pct\":%.3f,\"shortfall_pct\":%.3f,\"submit_loss_pct\":%.3f,"
           "\"delivered_mps\":%.1f,\"wire_mps\":%.1f,\"duplicates\":%" PRIu64 ","
           "\"ack_no_deliv\":%" PRIu64 ",\"invalid\":%" PRIu64 ",\"stray_ack\":%" PRIu64 ","
           "\"disconnects\":%" PRIu64 ","
           "\"idle_pings_sent\":%" PRIu64 ",\"idle_pings_recv\":%" PRIu64 ","
           "\"idle_ping_timeouts\":%" PRIu64 ",\"idle_disconnects\":%" PRIu64 ",",
           b->warmup_ms, b->duration_ms, b->max_wbuf_bytes,
           b->max_qos0_loss_pct, b->use_tls ? "true" : "false",
           st->scheduled, st->submitted, st->submitted_late,
           st->dropped_by_window, st->dropped_by_wbuf,
           st->dropped_failed, st->unreached_at_end,
           st->unclassified_slots,
           st->warmup_scheduled, st->warmup_submitted,
           st->warmup_delivered, st->warmup_dropped_by_window,
           st->acked_ok, st->acked_refused, st->ack_missing,
           st->received, st->received, st->in_window,
           st->window_deliveries, st->undelivered,
           st->undelivered_pct, st->shortfall_pct, st->submit_loss_pct,
           (double)st->received / dur_s, (double)st->in_window / dur_s, st->duplicates,
           st->ack_no_deliv, st->invalid, st->stray_ack,
           st->disconnects,
           st->idle_pings_sent, st->idle_pings_recv,
           st->idle_ping_timeouts, st->idle_disconnects);
    fputs("\"deliv_ms\":", stdout); print_lat4_json(st->deliv_ms);
    fputs(",\"deliv_submit_ms\":", stdout); print_lat4_json(st->deliv_submit_ms);
    fputs(",\"ack_ms\":", stdout); print_lat4_json(st->ack_ms);
    fputs(",\"ack_submit_ms\":", stdout); print_lat4_json(st->ack_submit_ms);
    fputs(",\"schedule_lag_ms\":", stdout); print_lat4_json(st->schedule_lag_ms);
    printf(",\"spin_below_us\":%" PRIu64 ",\"write_mode\":\"%s\",\"timer_slack_ns\":%d,\"mlockall\":%s",
           (uint64_t)(b->spin_below_ns / 1000ULL), b->coalesce_writes ? "coalesced" : "per-message",
           prctl(PR_GET_TIMERSLACK, 0, 0, 0, 0), g_mlocked ? "true" : "false");
    printf(",\"loop_work_max_ms\":%.3f,\"wake_late_max_ms\":%.3f,\"lag_over_1ms\":%" PRIu64
           ",\"involuntary_switches\":%ld,\"voluntary_switches\":%ld,\"minor_faults\":%ld,\"major_faults\":%ld",
           st->loop_work_max_ms, st->wake_late_max_ms, st->lag_over_1ms, st->nivcsw, st->nvcsw, st->minflt, st->majflt);
    printf(",\"generator_threads\":%u,\"generator_cpu_util_threads\":[", st->generator_threads);
    for (unsigned t = 0; t < st->generator_threads && t < MAX_THREADS; t++) {
        printf("%s%.4f", t ? "," : "", st->thread_util[t]);
    }
    fputs("],\"schedule_lag_p99_ms_threads\":[", stdout);
    for (unsigned t = 0; t < st->generator_threads && t < MAX_THREADS; t++) {
        printf("%s%.3f", t ? "," : "", st->thread_lag_p99_ms[t]);
    }
    printf("],\"generator_cpu_util_sum\":%.4f", st->generator_cpu_util_sum);
    printf(",\"schedule_lag_max_ms\":%.3f,"
           "\"generator_cpu_window_s\":%.4f,\"generator_cpu_steady_s\":%.4f,"
           "\"generator_cpu_util\":%.4f,"
           "\"valid\":%s,"
           "\"invalid_flags\":{\"generator_saturated\":%s,\"schedule_lag_exceeded\":%s,"
           "\"under_submitted\":%s,\"dropped_by_window\":%s,\"dropped_by_wbuf\":%s,"
           "\"delivery_incomplete\":%s,\"duplicates\":%s,\"refusals\":%s,"
           "\"disconnects\":%s,\"invalid_packets\":%s,\"idle_ping_missed\":%s,"
           "\"accounting_error\":%s},"
           "\"invalid_reasons\":",
           st->schedule_lag_max_ms,
           st->generator_cpu_window_s, st->generator_cpu_steady_s,
           st->generator_cpu_util,
           st->valid ? "true" : "false",
           st->flag_generator_saturated ? "true" : "false",
           st->flag_schedule_lag_exceeded ? "true" : "false",
           st->flag_under_submitted ? "true" : "false",
           st->flag_dropped_by_window ? "true" : "false",
           st->flag_dropped_by_wbuf ? "true" : "false",
           st->flag_delivery_incomplete ? "true" : "false",
           st->flag_duplicates ? "true" : "false",
           st->flag_refusals ? "true" : "false",
           st->flag_disconnects ? "true" : "false",
           st->flag_invalid_packets ? "true" : "false",
           st->flag_idle_ping_missed ? "true" : "false",
           st->flag_accounting_error ? "true" : "false");
    print_invalid_reasons_json(st);
    printf("}\n");
}

static void bench_free(struct bench *b) {
    if (!b) return;
    if (b->conns) {
        for (unsigned i = 0; i < b->total_conns; i++) {
            struct conn *c = &b->conns[i];
            if (c->ssl) SSL_free(c->ssl);
            if (c->fd >= 0) close(c->fd);
            free(c->pid_to_idx);
            free(c->rbuf);
            free(c->wbuf);
            pq_free(&c->pq);
        }
        free(b->conns);
    }
    if (b->epfd >= 0) close(b->epfd);
    if (b->pub_ctx) SSL_CTX_free(b->pub_ctx);
    if (b->sub_ctx) SSL_CTX_free(b->sub_ctx);
    free(b->recs);
    free(b->payload_template);
    free(b);
}

typedef void (*loop_hook_fn)(void *ctx, uint64_t now);

/* Waits for every connection's CONNACK (and SUBACK for subscribers). */
static void engine_handshake(struct bench *b, loop_hook_fn hook, void *hook_ctx) {
    uint64_t ready_deadline = now_ns() + 30ULL * NS_PER_SEC;
    while (now_ns() < ready_deadline) {
        if (hook) hook(hook_ctx, now_ns());
        unsigned ready_cnt = 0;
        for (unsigned i = 0; i < b->total_conns; i++) {
            struct conn *c = &b->conns[i];
            if (c->failed) die("client failed during handshake");
            if (c->connected && (c->role != ROLE_SUB || c->subscribed)) ready_cnt++;
        }
        if (ready_cnt == b->total_conns) break;
        poll_once_ns(b, hook ? (NS_PER_MS / 2) : (2 * NS_PER_MS));
    }
    for (unsigned i = 0; i < b->total_conns; i++) {
        struct conn *c = &b->conns[i];
        if (!c->connected || (c->role == ROLE_SUB && !c->subscribed)) die("handshake timeout");
    }
}

/* Open-loop send + drain of this engine's partition of the schedule that starts at
 * warmup_start. Records the window and this thread's CPU over it in b. */
static void engine_loop(struct bench *b, uint64_t warmup_start, loop_hook_fn hook, void *hook_ctx) {
    uint64_t meas_start = warmup_start + (uint64_t)b->warmup_ms * NS_PER_MS;
    uint64_t end = meas_start + (uint64_t)b->duration_ms * NS_PER_MS;
    uint64_t drain_ms = b->drain_ms ? b->drain_ms : ((b->qos >= 1) ? 15000ULL : 800ULL);
    uint64_t stop = end + drain_ms * NS_PER_MS;
    unsigned gpairs = b->gpairs ? b->gpairs : b->pairs;

    for (uint64_t i = 0; i < b->warmup_count; i++) {
        uint64_t g = part_global(i, gpairs, b->p0, b->pairs);
        b->recs[i].scheduled_ns = warmup_start + (g * NS_PER_SEC) / b->rate;
    }
    for (uint64_t i = 0; i < b->meas_count; i++) {
        uint64_t g = part_global(i, gpairs, b->p0, b->pairs);
        b->recs[b->warmup_count + i].scheduled_ns = meas_start + (g * NS_PER_SEC) / b->rate;
    }

    init_idle_ping_ring(b, warmup_start);

    uint64_t next_idx = 0;
    unsigned pub_rr = 0;
    bool warmup_flushed = (b->warmup_ms == 0);
    bool meas_started = false;
    bool meas_ended = false;
    bool finalized_tail = false;
    uint64_t meas_wall_start = 0, meas_wall_end = 0;
    uint64_t gen_cpu_start = 0, gen_cpu_win_end = 0;
    struct rusage ru0 = {0}, ru1 = {0};
    uint64_t wake_deadline = 0; /* deadline of the last sleep with a timeout, 0 = none */

    while (true) {
        uint64_t now = now_ns();
        if (hook) hook(hook_ctx, now);
        if (now >= stop) break;
        bool in_window = meas_started && !meas_ended;
        if (in_window && wake_deadline && b->last_wake_ns > wake_deadline &&
            b->last_wake_ns - wake_deadline > b->wake_late_max_ns) {
            b->wake_late_max_ns = b->last_wake_ns - wake_deadline;
        }

        if (!meas_started && now >= meas_start) {
            meas_started = true;
            meas_wall_start = now;
            gen_cpu_start = thread_cpu_ns();
            getrusage(RUSAGE_THREAD, &ru0);
            sync_emit(b->sync_fd, "MEAS_START\n");
        }
        if (meas_started && !meas_ended && now >= end) {
            meas_ended = true;
            meas_wall_end = now;
            gen_cpu_win_end = thread_cpu_ns();
            getrusage(RUSAGE_THREAD, &ru1);
            sync_emit(b->sync_fd, "MEAS_END\n");
            finalize_unsubmitted_slots(b, next_idx);
            finalized_tail = true;
        }

        step_idle_pings(b, now, true);

        if (now < end) {
            schedule_enqueue_due(b, &next_idx, now, meas_start, end, &warmup_flushed);
            unsigned sent_batch = 0;
            bool flushed_any = false;
            /* One clock read per round: every publish of the round leaves in the same send(). */
            uint64_t submit_ts = now_ns();
            while (sent_batch < 256) {
                bool progress = false;
                for (unsigned k = 0; k < b->pairs && sent_batch < 256; k++) {
                    unsigned p = (pub_rr + k) % b->pairs;
                    struct conn *pub = &b->conns[b->pairs + p];
                    if (pub->pq.len == 0 || !can_send_publish(b, pub)) continue;
                    uint64_t idx = pq_peek(&pub->pq);
                    if (send_publish(b, pub, idx, submit_ts)) {
                        (void)pq_pop(&pub->pq);
                        sent_batch++;
                        flushed_any = true;
                        progress = true;
                        if (!b->coalesce_writes) {
                            conn_flush(b, pub); /* this PUBLISH in its own send() */
                            submit_ts = now_ns();
                        }
                    }
                }
                pub_rr = (pub_rr + 1) % b->pairs;
                if (!progress) break;
            }
            if (flushed_any) {
                for (unsigned p = 0; p < b->pairs; p++) {
                    struct conn *pub = &b->conns[b->pairs + p];
                    if (!pub->failed && pub->wlen > pub->woff) conn_flush(b, pub);
                }
            }
        } else {
            bool any_pending = false;
            for (unsigned i = 0; i < b->total_conns; i++) {
                struct conn *c = &b->conns[i];
                if (!c->failed && c->wlen > c->woff) {
                    conn_flush(b, c);
                    any_pending = true;
                }
                if (b->qos >= 1 && c->role == ROLE_PUB && !c->failed && c->inflight > 0) {
                    any_pending = true;
                }
            }
            uint64_t settle_ns = hook ? (10ULL * NS_PER_MS) : (150ULL * NS_PER_MS);
            if (b->qos >= 1 && !any_pending && now >= end + settle_ns) {
                bool all_acked_delivered = true;
                for (uint64_t i = b->warmup_count; i < b->total_count; i++) {
                    if (b->recs[i].ack_ns && b->recs[i].ack_reason < 128 && !b->recs[i].recv_ns) {
                        all_acked_delivered = false;
                        break;
                    }
                }
                if (all_acked_delivered) break;
            }
        }

        now = now_ns();
        bool ready_to_send = false;
        if (now < end) {
            for (unsigned p = 0; p < b->pairs; p++) {
                struct conn *pub = &b->conns[b->pairs + p];
                if (pub->pq.len > 0 && can_send_publish(b, pub)) {
                    ready_to_send = true;
                    break;
                }
            }
        }
        int64_t timeout_ns = 0;
        if (!ready_to_send) {
            uint64_t deadline = stop;
            if (now < end) {
                if (next_idx < b->total_count && b->recs[next_idx].scheduled_ns < deadline) {
                    deadline = b->recs[next_idx].scheduled_ns;
                }
                if (!meas_started && meas_start < deadline) deadline = meas_start;
                if (end < deadline) deadline = end;
            } else {
                uint64_t drain_poll = now + 2ULL * NS_PER_MS;
                if (drain_poll < deadline) deadline = drain_poll;
            }
            uint64_t ping_dl = next_idle_ping_deadline(b);
            if (ping_dl < deadline) deadline = ping_dl;
            timeout_ns = (deadline > now) ? (int64_t)(deadline - now) : 0;
            if (hook && timeout_ns > (int64_t)(NS_PER_MS / 2)) timeout_ns = (int64_t)(NS_PER_MS / 2);
            if (b->spin_below_ns && now < end && timeout_ns < (int64_t)b->spin_below_ns) timeout_ns = 0;
        }
        if (in_window) {
            uint64_t work = now_ns() - now;
            if (work > b->loop_work_max_ns) b->loop_work_max_ns = work;
        }
        wake_deadline = (timeout_ns > 0) ? now + (uint64_t)timeout_ns : 0;
        poll_once_ns(b, timeout_ns);
    }

    if (!finalized_tail) finalize_unsubmitted_slots(b, next_idx);
    uint64_t gen_cpu_drain_end = thread_cpu_ns();
    if (!meas_started) {
        meas_wall_start = meas_start;
        gen_cpu_start = gen_cpu_drain_end;
    }
    if (!meas_ended) {
        meas_wall_end = now_ns();
        gen_cpu_win_end = gen_cpu_drain_end;
        getrusage(RUSAGE_THREAD, &ru1);
        sync_emit(b->sync_fd, "MEAS_END\n");
    }
    b->nivcsw = ru1.ru_nivcsw - ru0.ru_nivcsw;
    b->nvcsw = ru1.ru_nvcsw - ru0.ru_nvcsw;
    b->minflt = ru1.ru_minflt - ru0.ru_minflt;
    b->majflt = ru1.ru_majflt - ru0.ru_majflt;
    if (b->emit_drain_end) sync_emit(b->sync_fd, "DRAIN_END\n");
    b->meas_wall_start = meas_wall_start;
    b->meas_wall_end = meas_wall_end;
    b->cpu_win_ns = gen_cpu_win_end - gen_cpu_start;
    b->cpu_drain_ns = gen_cpu_drain_end - gen_cpu_start;
}

static void engine_add_stats(struct stats_acc *a, const struct bench *b) {
    double dur_s = (double)b->duration_ms / 1000.0;
    double wall_win_s = (b->meas_wall_end > b->meas_wall_start)
                            ? (double)(b->meas_wall_end - b->meas_wall_start) / 1e9
                            : dur_s;
    double cpu_win_s = (double)b->cpu_win_ns / 1e9;
    double util = (wall_win_s > 0.0) ? (cpu_win_s / wall_win_s) : 0.0;
    stats_add(a, b, b->meas_wall_start, b->meas_wall_end, cpu_win_s, (double)b->cpu_drain_ns / 1e9, util);
}

/* Real production handshake + open-loop send + drain + stats engine.
 * Driven identically by real TCP/TLS runs (hook=NULL) and socketpair selftests. */
static void run_bench_engine(struct bench *b, uint64_t lead_in_ns,
                             loop_hook_fn hook, void *hook_ctx,
                             struct bench_stats *out_stats) {
    engine_handshake(b, hook, hook_ctx);
    b->emit_drain_end = true;
    engine_loop(b, now_ns() + lead_in_ns, hook, hook_ctx);
    struct stats_acc a;
    stats_acc_init(&a);
    engine_add_stats(&a, b);
    stats_finish(&a, b, out_stats);
    stats_acc_free(&a);
}

/* ---------------- Several generator threads over one schedule ---------------- */

struct mt_shared {
    pthread_barrier_t barrier;
    uint64_t lead_in_ns;
    uint64_t warmup_start;
    int cpus[CPU_SETSIZE];
    int ncpus; /* > 0: thread t is pinned to cpus[t % ncpus] */
};

struct mt_thread {
    pthread_t tid;
    struct bench *b;
    struct mt_shared *mt;
    loop_hook_fn hook;
    void *hook_ctx;
};

static void *mt_thread_main(void *arg) {
    struct mt_thread *th = arg;
    struct bench *b = th->b;
    struct mt_shared *mt = th->mt;
    if (mt->ncpus > 0) {
        cpu_set_t set;
        CPU_ZERO(&set);
        CPU_SET(mt->cpus[b->thread_idx % (unsigned)mt->ncpus], &set);
        pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
    }
    engine_handshake(b, th->hook, th->hook_ctx);
    pthread_barrier_wait(&mt->barrier);
    if (b->thread_idx == 0) mt->warmup_start = now_ns() + mt->lead_in_ns;
    pthread_barrier_wait(&mt->barrier);
    engine_loop(b, mt->warmup_start, th->hook, th->hook_ctx);
    return NULL;
}

/* Runs n engines (one per thread, each already connected) over one shared start; only
 * benches[0] emits MEAS_START / MEAS_END, and DRAIN_END is emitted here once all are done.
 * hooks/ctxs may be NULL (real broker). */
static void run_threads(struct bench **benches, unsigned n, uint64_t lead_in_ns, bool pin,
                        loop_hook_fn hook, void **hook_ctxs, int drain_fd,
                        struct bench_stats *out_stats) {
    struct mt_shared mt;
    memset(&mt, 0, sizeof(mt));
    mt.lead_in_ns = lead_in_ns;
    if (pin) {
        cpu_set_t set;
        CPU_ZERO(&set);
        if (sched_getaffinity(0, sizeof(set), &set) == 0) {
            for (int c = 0; c < CPU_SETSIZE; c++) {
                if (CPU_ISSET(c, &set)) mt.cpus[mt.ncpus++] = c;
            }
        }
    }
    if (pthread_barrier_init(&mt.barrier, NULL, n) != 0) die("pthread_barrier_init");
    struct mt_thread th[MAX_THREADS];
    for (unsigned t = 0; t < n; t++) {
        th[t] = (struct mt_thread){.b = benches[t], .mt = &mt, .hook = hook,
                                   .hook_ctx = hook_ctxs ? hook_ctxs[t] : NULL};
        benches[t]->emit_drain_end = false;
        if (pthread_create(&th[t].tid, NULL, mt_thread_main, &th[t]) != 0) die("pthread_create");
    }
    for (unsigned t = 0; t < n; t++) pthread_join(th[t].tid, NULL);
    pthread_barrier_destroy(&mt.barrier);
    sync_emit(drain_fd, "DRAIN_END\n");
    struct stats_acc a;
    stats_acc_init(&a);
    for (unsigned t = 0; t < n; t++) engine_add_stats(&a, benches[t]);
    stats_finish(&a, benches[0], out_stats);
    stats_acc_free(&a);
}

/* ---------------- Broker-free real-loop socketpair self-tests ---------------- */

#define CHECK(cond, msg) do { \
    if (!(cond)) { \
        fprintf(stderr, "SELFTEST FAIL (%s:%d): %s\n", __FILE__, __LINE__, msg); \
        return 1; \
    } \
} while (0)

struct fake_peer {
    int fd;
    enum conn_role role;
    unsigned pair;
    uint8_t rbuf[65536];
    size_t rlen;
    uint16_t sub_pid;
};

struct fake_broker {
    struct fake_peer *peers;
    unsigned npeers;
    unsigned pairs;
    uint16_t advertise_rm; /* 0 = omit Receive Maximum */
    unsigned drop_every_n; /* drop 1 of every N publishes (0 = none) */
    unsigned dup_once_at;  /* send a duplicate on Nth publish (0 = none) */
    bool stall_reads;      /* stop reading publishers (wbuf backpressure test) */
    bool drop_idle0_ping;  /* do not reply PINGRESP to idle conn 0 */
    uint64_t pub_seen;
};

static void fb_send_all(int fd, const uint8_t *buf, size_t len) {
    size_t off = 0;
    while (off < len) {
        ssize_t n = send(fd, buf + off, len - off, MSG_NOSIGNAL);
        if (n > 0) off += (size_t)n;
        else break;
    }
}

static void fb_handle_pkt(struct fake_broker *fb, struct fake_peer *p,
                          uint8_t first, const uint8_t *body, size_t len) {
    uint8_t ptype = first >> 4;
    if (ptype == 1) { /* CONNECT -> CONNACK */
        uint8_t pkt[16];
        size_t pos = 0;
        pkt[pos++] = 0x20;
        if (fb->advertise_rm > 0) {
            pkt[pos++] = 6; /* rem len */
            pkt[pos++] = 0; /* flags */
            pkt[pos++] = 0; /* reason */
            pkt[pos++] = 3; /* prop len */
            pkt[pos++] = 0x21;
            pkt[pos++] = (uint8_t)(fb->advertise_rm >> 8);
            pkt[pos++] = (uint8_t)(fb->advertise_rm & 0xff);
        } else {
            pkt[pos++] = 3;
            pkt[pos++] = 0;
            pkt[pos++] = 0;
            pkt[pos++] = 0;
        }
        fb_send_all(p->fd, pkt, pos);
    } else if (ptype == 8) { /* SUBSCRIBE -> SUBACK */
        if (len < 2) return;
        uint8_t pkt[6] = {0x90, 4, body[0], body[1], 0, 1};
        fb_send_all(p->fd, pkt, sizeof(pkt));
    } else if (ptype == 12) { /* PINGREQ -> PINGRESP */
        if (fb->drop_idle0_ping && p->role == ROLE_IDLE && p->pair == 0) return;
        uint8_t pkt[2] = {0xd0, 0x00};
        fb_send_all(p->fd, pkt, sizeof(pkt));
    } else if (ptype == 6) { /* PUBREL from a QoS 2 publisher -> PUBCOMP */
        if (len < 2) return;
        uint8_t pkt[5] = {0x70, 3, body[0], body[1], 0};
        fb_send_all(p->fd, pkt, sizeof(pkt));
    } else if (ptype == 5) { /* PUBREC from a QoS 2 subscriber -> PUBREL */
        if (len < 2) return;
        uint8_t pkt[4] = {0x62, 2, body[0], body[1]};
        fb_send_all(p->fd, pkt, sizeof(pkt));
    } else if (ptype == 3) { /* PUBLISH */
        uint8_t qos = (first >> 1) & 3;
        if (len < 2) return;
        size_t tlen = ((size_t)body[0] << 8) | body[1];
        size_t pos = 2 + tlen;
        if (pos + (qos ? 2 : 0) + 1 > len) return;
        uint16_t pid = 0;
        if (qos == 1 || qos == 2) {
            pid = ((uint16_t)body[pos] << 8) | body[pos + 1];
            uint8_t ack[5] = {(uint8_t)(qos == 1 ? 0x40 : 0x50), 3, (uint8_t)(pid >> 8),
                              (uint8_t)(pid & 0xff), 0};
            fb_send_all(p->fd, ack, sizeof(ack));
        }
        fb->pub_seen++;
        if (fb->drop_every_n > 0 && (fb->pub_seen % fb->drop_every_n) == 0) return;

        /* Forward PUBLISH to matching subscriber */
        struct fake_peer *sub = &fb->peers[p->pair];
        uint8_t fwd[4096];
        size_t hp = 0;
        fwd[hp++] = first;
        hp += encode_varint(fwd + hp, len);
        if (hp + len <= sizeof(fwd)) {
            memcpy(fwd + hp, body, len);
            if (qos >= 1) {
                uint16_t spid = ++sub->sub_pid;
                if (spid == 0) spid = ++sub->sub_pid;
                fwd[hp + 2 + tlen] = (uint8_t)(spid >> 8);
                fwd[hp + 2 + tlen + 1] = (uint8_t)(spid & 0xff);
            }
            fb_send_all(sub->fd, fwd, hp + len);
            if (fb->dup_once_at > 0 && fb->pub_seen == fb->dup_once_at) {
                if (qos >= 1) {
                    uint16_t spid2 = ++sub->sub_pid;
                    if (spid2 == 0) spid2 = ++sub->sub_pid;
                    fwd[hp + 2 + tlen] = (uint8_t)(spid2 >> 8);
                    fwd[hp + 2 + tlen + 1] = (uint8_t)(spid2 & 0xff);
                }
                fb_send_all(sub->fd, fwd, hp + len);
            }
        }
    }
}

static void fb_step(void *ctx, uint64_t now) {
    (void)now;
    struct fake_broker *fb = ctx;
    for (unsigned i = 0; i < fb->npeers; i++) {
        struct fake_peer *p = &fb->peers[i];
        if (p->fd < 0) continue;
        if (fb->stall_reads && p->role == ROLE_PUB && p->rlen == 0 && fb->pub_seen >= 2) continue;
        for (;;) {
            if (sizeof(p->rbuf) - p->rlen < 1024) break;
            ssize_t n = recv(p->fd, p->rbuf + p->rlen, sizeof(p->rbuf) - p->rlen, 0);
            if (n <= 0) break;
            p->rlen += (size_t)n;
            size_t off = 0;
            while (off + 2 <= p->rlen) {
                uint8_t first = p->rbuf[off];
                size_t pos = off + 1;
                size_t rem = 0, shift = 0;
                bool ok = false;
                for (int k = 0; k < 4 && pos < p->rlen; k++) {
                    uint8_t vb = p->rbuf[pos++];
                    rem |= (size_t)(vb & 0x7f) << shift;
                    if ((vb & 0x80) == 0) { ok = true; break; }
                    shift += 7;
                }
                if (!ok || pos + rem > p->rlen) break;
                fb_handle_pkt(fb, p, first, p->rbuf + pos, rem);
                off = pos + rem;
                if (fb->stall_reads && p->role == ROLE_PUB && fb->pub_seen >= 2) break;
            }
            if (off > 0) {
                if (off < p->rlen) memmove(p->rbuf, p->rbuf + off, p->rlen - off);
                p->rlen -= off;
            }
            if (fb->stall_reads && p->role == ROLE_PUB && fb->pub_seen >= 2) break;
        }
    }
}

static int run_socketpair_case(unsigned pairs, unsigned idle_conns, unsigned keepalive_s,
                               unsigned qos, unsigned rate, unsigned warmup_ms,
                               unsigned duration_ms, unsigned drain_ms, unsigned send_window,
                               size_t max_wbuf_bytes, uint16_t advertise_rm,
                               unsigned drop_every_n, unsigned dup_once_at,
                               bool stall_reads, bool drop_idle0_ping,
                               struct bench_stats *out_stats, char *sync_out, size_t sync_cap) {
    struct bench *b = calloc(1, sizeof(*b));
    if (!b) die("calloc sp bench");
    b->epfd = epoll_create1(0);
    if (b->epfd < 0) die("epoll_create1");
    b->pairs = pairs;
    b->idle_conns = idle_conns;
    b->keepalive_s = keepalive_s;
    b->qos = qos;
    b->rate = rate;
    b->warmup_ms = warmup_ms;
    b->duration_ms = duration_ms;
    b->drain_ms = drain_ms;
    b->payload_size = 64;
    b->send_window = send_window;
    b->max_wbuf_bytes = max_wbuf_bytes;
    b->late_threshold_ns = NS_PER_MS;
    b->max_gen_util = 0.70;
    b->max_lag_ms = 15.0; /* in-process fake broker shares thread on loaded hosts */
    b->min_submit_ratio = 0.99;
    b->max_qos0_loss_pct = 0.0;
    b->warmup_count = (uint64_t)rate * warmup_ms / 1000ULL;
    b->meas_count = (uint64_t)rate * duration_ms / 1000ULL;
    b->total_count = b->warmup_count + b->meas_count;
    b->total_conns = 2 * pairs + idle_conns;
    b->recs = calloc(b->total_count, sizeof(*b->recs));
    b->conns = calloc(b->total_conns, sizeof(*b->conns));
    b->payload_template = calloc(1, b->payload_size);
    if (!b->recs || !b->conns || !b->payload_template) die("alloc sp");
    for (uint64_t i = 0; i < b->total_count; i++) b->recs[i].ack_reason = -1;

    int sync_pipe[2] = {-1, -1};
    if (sync_out && pipe(sync_pipe) == 0) {
        b->sync_fd = sync_pipe[1];
    } else {
        b->sync_fd = -1;
    }

    struct fake_broker fb = {
        .peers = calloc(b->total_conns, sizeof(struct fake_peer)),
        .npeers = b->total_conns,
        .pairs = pairs,
        .advertise_rm = advertise_rm,
        .drop_every_n = drop_every_n,
        .dup_once_at = dup_once_at,
        .stall_reads = stall_reads,
        .drop_idle0_ping = drop_idle0_ping,
    };
    if (!fb.peers) die("calloc fb peers");

    for (unsigned i = 0; i < b->total_conns; i++) {
        int sv[2];
        if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sv) != 0) die("socketpair");
        if (stall_reads) {
            int small = 4096;
            setsockopt(sv[0], SOL_SOCKET, SO_SNDBUF, &small, sizeof(small));
            setsockopt(sv[1], SOL_SOCKET, SO_RCVBUF, &small, sizeof(small));
        }
        struct conn *c = &b->conns[i];
        c->fd = -1;
        if (i < pairs) {
            c->role = ROLE_SUB;
            c->pair = i;
            snprintf(c->client_id, sizeof(c->client_id), "dashboard-%u", i);
            snprintf(c->topic, sizeof(c->topic), "atelier/load/%u", i);
            c->topic_len = strlen(c->topic);
        } else if (i < 2 * pairs) {
            c->role = ROLE_PUB;
            c->pair = i - pairs;
            snprintf(c->client_id, sizeof(c->client_id), "sensor-%u", i - pairs);
            snprintf(c->topic, sizeof(c->topic), "atelier/load/%u", i - pairs);
            c->topic_len = strlen(c->topic);
        } else {
            c->role = ROLE_IDLE;
            c->pair = i - 2 * pairs;
            snprintf(c->client_id, sizeof(c->client_id), "idle-%u", c->pair);
        }
        fb.peers[i].fd = sv[1];
        fb.peers[i].role = c->role;
        fb.peers[i].pair = c->pair;
        attach_conn_fd(b, c, sv[0]);
        send_connect(b, c);
    }

    run_bench_engine(b, 2ULL * NS_PER_MS, fb_step, &fb, out_stats);

    if (sync_pipe[1] >= 0) close(sync_pipe[1]);
    if (sync_pipe[0] >= 0) {
        ssize_t n = read(sync_pipe[0], sync_out, sync_cap - 1);
        sync_out[n > 0 ? (size_t)n : 0] = '\0';
        close(sync_pipe[0]);
    }
    for (unsigned i = 0; i < fb.npeers; i++) {
        if (fb.peers[i].fd >= 0) close(fb.peers[i].fd);
    }
    free(fb.peers);
    bench_free(b);
    return 0;
}

/* Several real engines on threads, each with its own in-process fake broker over its
 * own socketpairs, sharing one start: the multi-thread path of main() minus TCP. The
 * benches are returned (caller frees) so that merged statistics can be checked
 * against their samples. drop_thread/drop_every_n: that thread's broker drops. */
static int run_socketpair_mt(unsigned threads, unsigned pairs, unsigned rate, unsigned warmup_ms,
                             unsigned duration_ms, int drop_thread, unsigned drop_every_n,
                             struct bench **benches, struct fake_broker *fbs,
                             struct bench_stats *out_stats, char *sync_out, size_t sync_cap) {
    int sync_pipe[2] = {-1, -1};
    if (sync_out && pipe(sync_pipe) != 0) die("pipe");
    uint64_t g_warm = (uint64_t)rate * warmup_ms / 1000ULL;
    uint64_t g_meas = (uint64_t)rate * duration_ms / 1000ULL;
    unsigned base = pairs / threads, extra = pairs % threads, p0 = 0;
    void *ctxs[MAX_THREADS];
    for (unsigned t = 0; t < threads; t++) {
        unsigned m = base + (t < extra ? 1 : 0);
        struct bench *b = calloc(1, sizeof(*b));
        if (!b) die("calloc mt bench");
        benches[t] = b;
        b->epfd = epoll_create1(0);
        if (b->epfd < 0) die("epoll_create1");
        b->pairs = m;
        b->gpairs = pairs;
        b->p0 = p0;
        b->thread_idx = t;
        b->keepalive_s = 30;
        b->qos = 1;
        b->rate = rate;
        b->warmup_ms = warmup_ms;
        b->duration_ms = duration_ms;
        b->drain_ms = 150;
        b->payload_size = 64;
        b->send_window = 64;
        b->max_wbuf_bytes = 256 * 1024;
        b->late_threshold_ns = NS_PER_MS;
        b->max_gen_util = 0.70;
        b->max_lag_ms = 15.0; /* in-process fake brokers share the threads */
        b->min_submit_ratio = 0.99;
        b->sync_fd = (t == 0) ? sync_pipe[1] : -1;
        b->warmup_count = part_count(g_warm, pairs, p0, m);
        b->meas_count = part_count(g_meas, pairs, p0, m);
        b->total_count = b->warmup_count + b->meas_count;
        b->total_conns = 2 * m;
        b->recs = calloc(b->total_count ? b->total_count : 1, sizeof(*b->recs));
        b->conns = calloc(b->total_conns, sizeof(*b->conns));
        b->payload_template = calloc(1, b->payload_size);
        if (!b->recs || !b->conns || !b->payload_template) die("alloc mt");
        for (uint64_t i = 0; i < b->total_count; i++) b->recs[i].ack_reason = -1;
        struct fake_broker *fb = &fbs[t];
        *fb = (struct fake_broker){
            .peers = calloc(b->total_conns, sizeof(struct fake_peer)),
            .npeers = b->total_conns,
            .pairs = m,
            .advertise_rm = 0,
            .drop_every_n = ((int)t == drop_thread) ? drop_every_n : 0,
        };
        if (!fb->peers) die("calloc mt peers");
        for (unsigned i = 0; i < b->total_conns; i++) {
            int sv[2];
            if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sv) != 0) die("socketpair");
            struct conn *c = &b->conns[i];
            c->fd = -1;
            c->role = (i < m) ? ROLE_SUB : ROLE_PUB;
            c->pair = (i < m) ? i : i - m;
            snprintf(c->client_id, sizeof(c->client_id), "%s-%u", (i < m) ? "dashboard" : "sensor", p0 + c->pair);
            snprintf(c->topic, sizeof(c->topic), "atelier/load/%u", p0 + c->pair);
            c->topic_len = strlen(c->topic);
            fb->peers[i].fd = sv[1];
            fb->peers[i].role = c->role;
            fb->peers[i].pair = c->pair;
            attach_conn_fd(b, c, sv[0]);
            send_connect(b, c);
        }
        ctxs[t] = fb;
        p0 += m;
    }
    run_threads(benches, threads, 2ULL * NS_PER_MS, false, fb_step, ctxs, sync_pipe[1], out_stats);
    if (sync_pipe[1] >= 0) close(sync_pipe[1]);
    if (sync_pipe[0] >= 0) {
        ssize_t n = read(sync_pipe[0], sync_out, sync_cap - 1);
        sync_out[n > 0 ? (size_t)n : 0] = '\0';
        close(sync_pipe[0]);
    }
    return 0;
}

static void free_socketpair_mt(unsigned threads, struct bench **benches, struct fake_broker *fbs) {
    for (unsigned t = 0; t < threads; t++) {
        for (unsigned i = 0; i < fbs[t].npeers; i++) {
            if (fbs[t].peers[i].fd >= 0) close(fbs[t].peers[i].fd);
        }
        free(fbs[t].peers);
        bench_free(benches[t]);
    }
}

struct sim_inflight {
    uint64_t idx;
    unsigned pub_idx;
    uint64_t complete_ns;
};

static int run_sim_window_overload(struct bench_stats *out_stats) {
    struct bench *b = calloc(1, sizeof(*b));
    if (!b) die("calloc sim");
    b->epfd = -1;
    b->pairs = 1;
    b->qos = 1;
    b->rate = 500;
    b->duration_ms = 400;
    b->send_window = 4;
    b->max_wbuf_bytes = 256 * 1024;
    b->late_threshold_ns = NS_PER_MS;
    b->max_gen_util = 0.70;
    b->max_lag_ms = 15.0; /* in-process fake broker shares thread on loaded hosts */
    b->min_submit_ratio = 0.99;
    b->meas_count = 200;
    b->total_count = 200;
    b->total_conns = 2;
    b->recs = calloc(200, sizeof(*b->recs));
    b->conns = calloc(2, sizeof(*b->conns));
    if (!b->recs || !b->conns) die("alloc sim");
    b->conns[0].fd = -1; b->conns[0].role = ROLE_SUB;
    b->conns[1].fd = -1; b->conns[1].role = ROLE_PUB; b->conns[1].max_inflight = 4;

    uint64_t base = 1000ULL * NS_PER_MS;
    uint64_t end = base + 400ULL * NS_PER_MS;
    for (uint64_t i = 0; i < 200; i++) {
        b->recs[i].scheduled_ns = base + (i * NS_PER_SEC) / 500ULL;
        b->recs[i].ack_reason = -1;
    }

    struct sim_inflight in_flight[16];
    size_t in_flight_n = 0;
    uint64_t next_idx = 0, vnow = base;
    bool wf = true, finalized = false;

    for (;;) {
        size_t w = 0;
        for (size_t i = 0; i < in_flight_n; i++) {
            if (in_flight[i].complete_ns <= vnow) {
                uint64_t idx = in_flight[i].idx;
                b->conns[1].inflight--;
                b->recs[idx].ack_ns = in_flight[i].complete_ns;
                b->recs[idx].ack_reason = 0;
                b->recs[idx].recv_ns = in_flight[i].complete_ns;
                b->recs[idx].copies = 1;
            } else {
                in_flight[w++] = in_flight[i];
            }
        }
        in_flight_n = w;

        if (vnow < end) {
            schedule_enqueue_due(b, &next_idx, vnow, base, end, &wf);
            while (b->conns[1].pq.len > 0 && can_send_publish(b, &b->conns[1])) {
                uint64_t idx = pq_pop(&b->conns[1].pq);
                b->recs[idx].submitted_ns = vnow;
                b->recs[idx].disp = DISP_SUBMITTED;
                b->conns[1].inflight++;
                in_flight[in_flight_n++] = (struct sim_inflight){idx, 1, vnow + 20ULL * NS_PER_MS};
            }
        } else if (!finalized) {
            finalize_unsubmitted_slots(b, next_idx);
            finalized = true;
        }

        uint64_t next_ev = UINT64_MAX;
        if (vnow < end) {
            if (next_idx < 200 && b->recs[next_idx].scheduled_ns < next_ev) next_ev = b->recs[next_idx].scheduled_ns;
            if (end < next_ev) next_ev = end;
        }
        for (size_t i = 0; i < in_flight_n; i++) {
            if (in_flight[i].complete_ns < next_ev) next_ev = in_flight[i].complete_ns;
        }
        if (next_ev == UINT64_MAX) break;
        vnow = (next_ev > vnow) ? next_ev : vnow;
    }
    if (!finalized) finalize_unsubmitted_slots(b, next_idx);
    compute_stats(b, base, end, 0.04, 0.04, 0.10, out_stats);
    bench_free(b);
    return 0;
}

static int run_selftest(void) {
    /* 1. Nearest-rank quantile & +inf undelivered quantile math */
    {
        size_t n = 10000;
        uint64_t *arr = malloc(n * sizeof(uint64_t));
        CHECK(arr != NULL, "alloc quantile test");
        for (size_t i = 0; i < n; i++) arr[i] = (uint64_t)(i + 1) * NS_PER_MS;
        double q[4];
        fill_quantiles(arr, n, q);
        CHECK(abs_d(q[0] - 5000.0) < 1e-6 && abs_d(q[1] - 9500.0) < 1e-6 &&
              abs_d(q[2] - 9900.0) < 1e-6 && abs_d(q[3] - 9990.0) < 1e-6, "exact quantiles");
        /* Dropping 5% (9500/10000 delivered) forces p99 and p99.9 to +inf (sentinel < 0) */
        double qi[4];
        fill_quantiles_with_inf(arr, 9500, 10000, qi);
        CHECK(abs_d(qi[0] - 5000.0) < 1e-6 && abs_d(qi[1] - 9500.0) < 1e-6, "p50/p95 finite");
        CHECK(qi[2] < 0.0 && qi[3] < 0.0, "dropped 5% forces p99/p99.9 to +inf");
        free(arr);
    }

    /* 2. Real-loop socketpair QoS 1: RM clamp, MEAS_START/MEAS_END/DRAIN_END, warm-up, conservation */
    {
        struct bench_stats st;
        char markers[128] = {0};
        run_socketpair_case(2, 0, 30, 1, 1000, 30, 80, 150, 64, 256 * 1024,
                            12, 0, 0, false, false, &st, markers, sizeof(markers));
        CHECK(st.broker_receive_maximum == 12, "CONNACK RM captured");
        CHECK(st.effective_window_min == 12 && st.effective_window_max == 12,
              "effective window clamped to CONNACK RM=12");
        CHECK(strcmp(markers, "MEAS_START\nMEAS_END\nDRAIN_END\n") == 0,
              "exact 3-marker sync sequence emitted");
        CHECK(st.scheduled == 80 && st.submitted == 80 && st.received == 80,
              "real-loop QoS 1 delivered 100%");
        CHECK(st.unclassified_slots == 0 && !st.flag_accounting_error, "falsifiable accounting exact");
        CHECK(st.warmup_scheduled == 30 && st.warmup_delivered == 30, "warmup completed & excluded");
        CHECK(st.window_deliveries >= 75 && st.window_deliveries <= 85,
              "tight window_deliveries match");
        if (!st.valid) {
            fprintf(stderr, "Test 2 invalid: lag_p99=%.3f gen_u=%.3f unreach=%" PRIu64 " wdrop=%" PRIu64 " dup=%" PRIu64 " disc=%" PRIu64 "\n",
                    st.schedule_lag_ms[2], st.generator_cpu_util, st.unreached_at_end, st.dropped_by_window, st.duplicates, (uint64_t)st.flag_disconnects);
        }
        CHECK(st.valid, "real-loop healthy QoS 1 valid");
    }

    /* 2b. Real-loop socketpair QoS 2: PUBREC/PUBREL/PUBCOMP both ways, same accounting as QoS 1 */
    {
        struct bench_stats st;
        run_socketpair_case(2, 0, 30, 2, 1000, 30, 80, 150, 64, 256 * 1024,
                            12, 0, 0, false, false, &st, NULL, 0);
        CHECK(st.effective_window_min == 12 && st.effective_window_max == 12,
              "QoS 2 window clamped to CONNACK RM=12");
        CHECK(st.scheduled == 80 && st.submitted == 80 && st.received == 80,
              "real-loop QoS 2 delivered 100%");
        CHECK(st.acked_ok == 80 && st.ack_missing == 0 && st.stray_ack == 0,
              "every QoS 2 exchange ended with PUBCOMP");
        CHECK(st.ack_ms[0] > 0.0, "QoS 2 acknowledgement latency recorded");
        CHECK(st.unclassified_slots == 0 && !st.flag_accounting_error, "QoS 2 accounting exact");
        CHECK(st.valid, "real-loop healthy QoS 2 valid");
    }

    /* 3. Real-loop socketpair QoS 0 with 5% broker drop -> INVALID & p99/p99.9 == +inf */
    {
        struct bench_stats st;
        run_socketpair_case(2, 0, 30, 0, 2000, 0, 100, 60, 64, 256 * 1024,
                            0, 20, 0, false, false, &st, NULL, 0);
        CHECK(st.scheduled == 200 && st.submitted == 200, "QoS 0 all submitted");
        CHECK(st.received == 190 && st.undelivered == 10, "5% drop observed");
        CHECK(abs_d(st.undelivered_pct - 5.0) < 0.1, "undelivered_pct == 5%");
        CHECK(st.deliv_ms[2] < 0.0 && st.deliv_ms[3] < 0.0,
              "QoS 0 5% loss forces CO-free p99 and p99.9 to +inf (cannot improve tail)");
        CHECK(st.flag_delivery_incomplete && !st.valid, "QoS 0 loss invalidates run");
    }

    /* 4. Real-loop socketpair duplicate delivery -> flagged & does not double-count received */
    {
        struct bench_stats st;
        run_socketpair_case(1, 0, 30, 1, 1000, 0, 50, 100, 64, 256 * 1024,
                            64, 0, 10, false, false, &st, NULL, 0);
        CHECK(st.received == 50 && st.duplicates == 1, "duplicate counted without inflating received");
        CHECK(st.flag_duplicates && !st.valid, "duplicate invalidates run");
    }

    /* 5. Real-loop socketpair QoS 0 write-buffer backpressure -> explicit DISP_DROPPED_WBUF */
    {
        struct bench_stats st;
        run_socketpair_case(1, 0, 30, 0, 5000, 0, 80, 30, 64, 1024,
                            0, 0, 0, true, false, &st, NULL, 0);
        CHECK(st.dropped_by_wbuf > 0 && st.unclassified_slots == 0,
              "write-buffer backpressure explicitly classified");
        CHECK(st.flag_dropped_by_wbuf && !st.valid, "wbuf backpressure invalidates run");
    }

    /* 6. Real-loop socketpair idle keep-alive PINGREQ/PINGRESP & missed PINGRESP */
    {
        struct bench_stats st;
        /* Keepalive 1s -> ping_interval = 1s; test virtual ring directly for fast timeout check */
        run_socketpair_case(1, 4, 2, 1, 500, 0, 40, 40, 64, 256 * 1024,
                            64, 0, 0, false, true, &st, NULL, 0);
        CHECK(st.valid, "initial idle pings within 1st keepalive round succeed");
        /* Verify missed PINGRESP invalidation via stepped virtual ring */
        struct bench *b = calloc(1, sizeof(*b));
        CHECK(b != NULL, "alloc idle ring");
        b->epfd = -1; b->pairs = 1; b->idle_conns = 10; b->keepalive_s = 2;
        b->total_conns = 12;
        b->conns = calloc(12, sizeof(*b->conns));
        for (unsigned i = 0; i < 12; i++) {
            b->conns[i].fd = -1;
            b->conns[i].role = (i == 0) ? ROLE_SUB : (i == 1 ? ROLE_PUB : ROLE_IDLE);
        }
        uint64_t t0 = 10ULL * NS_PER_SEC;
        init_idle_ping_ring(b, t0);
        for (uint64_t t = t0; t <= t0 + 2500ULL * NS_PER_MS; t += 50ULL * NS_PER_MS) {
            step_idle_pings(b, t, false);
            for (unsigned k = 1; k < 10; k++) {
                if (b->conns[2 + k].ping_outstanding) {
                    b->conns[2 + k].ping_outstanding = false;
                    b->idle_pings_recv++;
                }
            }
        }
        compute_stats(b, t0, t0 + 2500ULL * NS_PER_MS, 0.01, 0.01, 0.01, &st);
        CHECK(st.flag_idle_ping_missed && !st.valid, "missed idle PINGRESP invalidates run");
        bench_free(b);
    }

    /* 7. Full window + slow echo: CO-free divergence, falsifiable accounting, invalidation */
    {
        struct bench_stats st;
        run_sim_window_overload(&st);
        CHECK(st.scheduled == 200 && st.unclassified_slots == 0 && !st.flag_accounting_error,
              "falsifiable window-full accounting");
        CHECK(st.dropped_by_window > 100 && st.submitted_late > 0, "explicit window drops & late");
        CHECK(abs_d(st.deliv_submit_ms[2] - 20.0) < 1e-3, "submit p99 hides queue wait");
        CHECK(st.deliv_ms[2] < 0.0 || st.deliv_ms[2] > 150.0, "CO-free p99 exposes backlog/drops");
        CHECK(!st.valid && st.flag_dropped_by_window && st.flag_under_submitted &&
              st.flag_schedule_lag_exceeded, "overload invalidation flags");
    }

    /* 8. Falsifiable accounting catches an unclassified slot bug */
    {
        struct bench *b = calloc(1, sizeof(*b));
        CHECK(b != NULL, "alloc falsifiable test");
        b->epfd = -1; b->pairs = 1; b->qos = 1; b->meas_count = 5; b->total_count = 5;
        b->total_conns = 2;
        b->recs = calloc(5, sizeof(*b->recs));
        b->conns = calloc(2, sizeof(*b->conns));
        for (int i = 0; i < 4; i++) {
            b->recs[i].disp = DISP_SUBMITTED;
            b->recs[i].submitted_ns = 1000;
            b->recs[i].recv_ns = 2000;
            b->recs[i].ack_ns = 2000;
        }
        /* Deliberately leave recs[4].disp == DISP_UNCLASSIFIED */
        struct bench_stats st;
        compute_stats(b, 0, 5000, 0.01, 0.01, 0.01, &st);
        CHECK(st.unclassified_slots == 1 && st.flag_accounting_error && !st.valid,
              "unclassified slot detected by falsifiable accounting");
        bench_free(b);
    }

    /* 9. Real epoll_pwait2 nanosecond pacing (no busy-spin, 1-core util < 0.25) */
    {
        struct bench *b = calloc(1, sizeof(*b));
        CHECK(b != NULL, "alloc pacing");
        b->epfd = epoll_create1(0);
        CHECK(b->epfd >= 0, "epoll_create1");
        uint64_t lags[25];
        uint64_t start = now_ns() + NS_PER_MS;
        uint64_t cpu0 = proc_cpu_ns();
        for (unsigned i = 0; i < 25; i++) {
            uint64_t due = start + (uint64_t)i * NS_PER_MS;
            uint64_t now = now_ns();
            while (now < due) {
                poll_once_ns(b, (int64_t)(due - now));
                now = now_ns();
            }
            lags[i] = now - due;
        }
        uint64_t cpu1 = proc_cpu_ns();
        uint64_t wall = now_ns() - start;
        qsort(lags, 25, sizeof(uint64_t), cmp_u64);
        CHECK(quantile_u64_ms(lags, 25, 990) < 2.0, "epoll_pwait2 lag p99 < 2ms");
        CHECK(prctl(PR_GET_TIMERSLACK, 0, 0, 0, 0) == 1, "timer slack at its minimum");
        /* The same sleeps with the kernel's default 50 us slack wake measurably later. */
        double p50_min = quantile_u64_ms(lags, 25, 500);
        prctl(PR_SET_TIMERSLACK, 50000UL, 0, 0, 0);
        uint64_t lags50[25];
        uint64_t start50 = now_ns() + NS_PER_MS;
        for (unsigned i = 0; i < 25; i++) {
            uint64_t due = start50 + (uint64_t)i * NS_PER_MS;
            uint64_t now = now_ns();
            while (now < due) {
                poll_once_ns(b, (int64_t)(due - now));
                now = now_ns();
            }
            lags50[i] = now - due;
        }
        prctl(PR_SET_TIMERSLACK, 1UL, 0, 0, 0);
        qsort(lags50, 25, sizeof(uint64_t), cmp_u64);
        double p50_def = quantile_u64_ms(lags50, 25, 500);
        if (!(p50_def - p50_min > 0.025)) fprintf(stderr, "slack 1 ns p50 %.3f ms, 50 us p50 %.3f ms\n", p50_min, p50_def);
        CHECK(p50_def - p50_min > 0.025, "minimum slack wakes at least 25 us earlier than the default");
        CHECK((double)(cpu1 - cpu0) / (double)(wall ? wall : 1) < 0.25, "no busy-spin");
        bench_free(b);
    }

    /* 10. The partition of the global schedule: every slot exactly once, in time order. */
    {
        for (unsigned P = 1; P <= 9; P++) {
            for (unsigned n = 1; n <= P; n++) {
                for (uint64_t N = 0; N <= 3 * P + 2; N++) {
                    uint8_t seen[64] = {0};
                    uint64_t total = 0;
                    unsigned base = P / n, extra = P % n, p0 = 0;
                    for (unsigned t = 0; t < n; t++) {
                        unsigned m = base + (t < extra ? 1 : 0);
                        uint64_t cnt = part_count(N, P, p0, m);
                        total += cnt;
                        uint64_t prev = 0;
                        for (uint64_t j = 0; j < cnt; j++) {
                            uint64_t g = part_global(j, P, p0, m);
                            CHECK(g < N && !seen[g], "partition slot inside the schedule, once");
                            CHECK(j == 0 || g > prev, "partition slots in time order");
                            CHECK(g % P >= p0 && g % P < p0 + m, "slot belongs to an owned pair");
                            seen[g] = 1;
                            prev = g;
                        }
                        p0 += m;
                    }
                    CHECK(total == N, "partitions cover the schedule");
                }
            }
        }
    }

    /* 11. Three real engines on threads: one schedule, merged exactly, markers once. */
    {
        struct bench *bs[MAX_THREADS];
        struct fake_broker fbs[MAX_THREADS];
        struct bench_stats st;
        char markers[128] = {0};
        run_socketpair_mt(3, 5, 3000, 30, 150, -1, 0, bs, fbs, &st, markers, sizeof(markers));
        CHECK(strcmp(markers, "MEAS_START\nMEAS_END\nDRAIN_END\n") == 0, "markers emitted once by the threads");
        CHECK(st.generator_threads == 3, "three threads reported");
        CHECK(st.scheduled == 450 && st.submitted == 450 && st.received == 450, "threads delivered the whole schedule");
        CHECK(st.warmup_scheduled == 90, "warm-up split exactly");
        CHECK(bs[0]->meas_count == 180 && bs[1]->meas_count == 180 && bs[2]->meas_count == 90,
              "each thread gets its pairs' share of the schedule");
        CHECK(!st.flag_accounting_error && st.unclassified_slots == 0, "merged accounting exact");
        /* The merged percentiles are those of the union of the threads' samples. */
        struct u64v all = {0};
        double umax = 0.0;
        for (unsigned t = 0; t < 3; t++) {
            for (uint64_t i = bs[t]->warmup_count; i < bs[t]->total_count; i++) {
                const struct msg_rec *r = &bs[t]->recs[i];
                if (r->recv_ns && r->recv_ns >= r->scheduled_ns) u64v_push(&all, r->recv_ns - r->scheduled_ns);
            }
            CHECK(abs_d(st.thread_util[t] - (double)bs[t]->cpu_win_ns /
                        ((double)(bs[t]->meas_wall_end - bs[t]->meas_wall_start))) < 1e-9,
                  "per-thread utilisation normalised to one core");
            if (st.thread_util[t] > umax) umax = st.thread_util[t];
        }
        u64v_sort(&all);
        double q[4];
        fill_quantiles_with_inf(all.data, all.len, (size_t)st.scheduled, q);
        for (int k = 0; k < 4; k++) CHECK(abs_d(q[k] - st.deliv_ms[k]) < 1e-9, "merged quantiles from samples");
        CHECK(st.generator_cpu_util == umax, "reported utilisation is the highest thread's");
        /* Interleaving: the threads' scheduled times are the one-thread schedule. */
        uint64_t t0 = UINT64_MAX;
        for (unsigned t = 0; t < 3; t++) {
            if (bs[t]->recs[bs[t]->warmup_count].scheduled_ns < t0) t0 = bs[t]->recs[bs[t]->warmup_count].scheduled_ns;
        }
        unsigned p0 = 0;
        for (unsigned t = 0; t < 3; t++) {
            for (uint64_t j = 0; j < bs[t]->meas_count; j++) {
                uint64_t g = part_global(j, 5, p0, bs[t]->pairs);
                CHECK(bs[t]->recs[bs[t]->warmup_count + j].scheduled_ns == t0 + (g * NS_PER_SEC) / 3000,
                      "thread slot at its global time");
            }
            p0 += bs[t]->pairs;
        }
        u64v_free(&all);
        if (!st.valid) {
            fprintf(stderr, "Test 11 invalid: lag_p99=%.3f gen_u=%.3f\n", st.schedule_lag_ms[2], st.generator_cpu_util);
        }
        CHECK(st.valid, "healthy multi-thread run valid");
        free_socketpair_mt(3, bs, fbs);
    }

    /* 12. Validity holds per thread: one thread's loss, saturation or lag invalidates the run. */
    {
        struct bench *bs[MAX_THREADS];
        struct fake_broker fbs[MAX_THREADS];
        struct bench_stats st;
        run_socketpair_mt(2, 4, 2000, 0, 100, 1, 10, bs, fbs, &st, NULL, 0);
        CHECK(st.flag_delivery_incomplete && !st.valid, "one thread's broker losing invalidates the run");
        free_socketpair_mt(2, bs, fbs);

        /* Saturation: utilisations 0.90 and 0.10 average 0.50 but one thread is saturated. */
        struct bench quiet = {0}, busy = {0};
        quiet.pairs = busy.pairs = 1;
        quiet.qos = busy.qos = 1;
        quiet.max_gen_util = busy.max_gen_util = 0.70;
        quiet.max_lag_ms = busy.max_lag_ms = 2.0;
        quiet.min_submit_ratio = busy.min_submit_ratio = 0.99;
        quiet.late_threshold_ns = busy.late_threshold_ns = NS_PER_MS;
        struct stats_acc a;
        stats_acc_init(&a);
        stats_add(&a, &quiet, 0, 1, 0.1, 0.1, 0.10);
        stats_add(&a, &busy, 0, 1, 0.9, 0.9, 0.90);
        stats_finish(&a, &quiet, &st);
        stats_acc_free(&a);
        CHECK(abs_d(st.generator_cpu_util_sum / 2.0 - 0.50) < 1e-9, "mean utilisation 0.50");
        CHECK(st.flag_generator_saturated && st.generator_cpu_util == 0.90, "busiest thread decides saturation");

        /* Lag: a thread whose every send is 5 ms late beside a thread 200x larger on time. */
        struct msg_rec late_recs[5], fine_recs[1000];
        memset(late_recs, 0, sizeof(late_recs));
        memset(fine_recs, 0, sizeof(fine_recs));
        for (int i = 0; i < 5; i++) {
            late_recs[i] = (struct msg_rec){.scheduled_ns = 1000, .submitted_ns = 1000 + 5 * NS_PER_MS,
                                            .ack_ns = 9 * NS_PER_MS, .recv_ns = 9 * NS_PER_MS,
                                            .copies = 1, .disp = DISP_SUBMITTED};
        }
        for (int i = 0; i < 1000; i++) {
            fine_recs[i] = (struct msg_rec){.scheduled_ns = 1000, .submitted_ns = 1000, .ack_ns = 2000,
                                            .recv_ns = 2000, .copies = 1, .disp = DISP_SUBMITTED};
        }
        struct bench late = quiet, fine = quiet;
        late.recs = late_recs; late.meas_count = late.total_count = 5;
        fine.recs = fine_recs; fine.meas_count = fine.total_count = 1000;
        stats_acc_init(&a);
        stats_add(&a, &late, 0, 10 * NS_PER_MS, 0.1, 0.1, 0.1);
        stats_add(&a, &fine, 0, 10 * NS_PER_MS, 0.1, 0.1, 0.1);
        stats_finish(&a, &quiet, &st);
        stats_acc_free(&a);
        CHECK(st.schedule_lag_ms[2] < 2.0, "merged lag p99 hides the late thread");
        CHECK(st.thread_lag_p99_ms[0] > 4.9 && st.flag_schedule_lag_exceeded && !st.valid,
              "the late thread's own lag p99 invalidates the run");
    }

    printf("{\"selftest\":\"pass\",\"suite\":\"arm64_bench\",\"tests\":13}\n");
    return 0;
}

static void usage(void) {
    fprintf(stderr,
            "usage: arm64_bench --selftest\n"
            "       arm64_bench PORT PKI_OR_NONE PAIRS QOS RATE DURATION_MS PAYLOAD_BYTES [WINDOW] [OPTIONS]\n"
            "options:\n"
            "  --window N              max QoS 1/2 inflight per publisher (default 64)\n"
            "  --warmup-ms MS          warm-up interval excluded from statistics (default 0)\n"
            "  --idle-conns N          extra idle keep-alive connections (default 0)\n"
            "  --keepalive S           keep-alive seconds for idle conns (default 30)\n"
            "  --sync-fd FD            control pipe fd for MEAS_START / MEAS_END / DRAIN_END\n"
            "  --late-ms MS            late-submission threshold in ms (default 1.0)\n"
            "  --max-gen-util F        1-core generator CPU util threshold (default 0.70)\n"
            "  --max-lag-ms MS         schedule lag p99 threshold (default 2.0)\n"
            "  --min-submit-ratio F    submitted/scheduled threshold (default 0.99)\n"
            "  --max-qos0-loss-pct F   QoS 0 undelivered%% invalidation threshold (default 0.0)\n"
            "  --threads N             generator threads, each owning a disjoint set of pairs (default 1)\n"
            "  --no-pin                do not pin thread t to the t-th CPU of the affinity mask\n"
            "  --spin-below-us N       diagnostic: busy-poll when the next deadline is < N us away\n"
            "  --write-mode M          per-message (default: one send() per PUBLISH) or coalesced\n");
}

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    prepare_process_timing();
    if (argc >= 2 && strcmp(argv[1], "--selftest") == 0) {
        return run_selftest();
    }
    if (argc >= 2 && strcmp(argv[1], "--version") == 0) {
        printf("{\"schema_version\":%u,\"suite\":\"arm64_bench\",\"source_sha256\":\"%s\","
               "\"max_threads\":%u}\n", SCHEMA_VERSION, GEN_SOURCE_SHA256, MAX_THREADS);
        return 0;
    }
    if (argc < 8) {
        usage();
        return 2;
    }

    int port = atoi(argv[1]);
    const char *pki = argv[2];
    bool use_tls = (strcmp(pki, "none") != 0);
    unsigned pairs = (unsigned)atoi(argv[3]);
    unsigned qos = (unsigned)atoi(argv[4]);
    unsigned rate = (unsigned)atoi(argv[5]);
    unsigned duration_ms = (unsigned)atoi(argv[6]);
    unsigned payload_size = (unsigned)atoi(argv[7]);
    if (qos > 2) {
        fprintf(stderr, "QOS must be 0, 1 or 2\n");
        return 2;
    }

    unsigned send_window = 64;
    unsigned warmup_ms = 0;
    unsigned idle_conns = 0;
    unsigned keepalive_s = 30;
    int sync_fd = -1;
    double late_ms = 1.0;
    double max_gen_util = 0.70;
    double max_lag_ms = 2.0;
    double min_submit_ratio = 0.99;
    double max_qos0_loss_pct = 0.0;
    unsigned threads = 1;
    bool pin_threads = true;
    unsigned spin_below_us = 0;
    bool coalesce = false;

    int arg_i = 8;
    if (arg_i < argc && argv[arg_i][0] != '-') {
        send_window = (unsigned)atoi(argv[arg_i]);
        arg_i++;
    }
    for (; arg_i < argc; arg_i++) {
        if (!strcmp(argv[arg_i], "--window") && arg_i + 1 < argc) {
            send_window = (unsigned)atoi(argv[++arg_i]);
        } else if (!strcmp(argv[arg_i], "--warmup-ms") && arg_i + 1 < argc) {
            warmup_ms = (unsigned)atoi(argv[++arg_i]);
        } else if (!strcmp(argv[arg_i], "--idle-conns") && arg_i + 1 < argc) {
            idle_conns = (unsigned)atoi(argv[++arg_i]);
        } else if (!strcmp(argv[arg_i], "--keepalive") && arg_i + 1 < argc) {
            keepalive_s = (unsigned)atoi(argv[++arg_i]);
        } else if (!strcmp(argv[arg_i], "--sync-fd") && arg_i + 1 < argc) {
            sync_fd = atoi(argv[++arg_i]);
        } else if (!strcmp(argv[arg_i], "--late-ms") && arg_i + 1 < argc) {
            late_ms = atof(argv[++arg_i]);
        } else if (!strcmp(argv[arg_i], "--max-gen-util") && arg_i + 1 < argc) {
            max_gen_util = atof(argv[++arg_i]);
        } else if (!strcmp(argv[arg_i], "--max-lag-ms") && arg_i + 1 < argc) {
            max_lag_ms = atof(argv[++arg_i]);
        } else if (!strcmp(argv[arg_i], "--min-submit-ratio") && arg_i + 1 < argc) {
            min_submit_ratio = atof(argv[++arg_i]);
        } else if (!strcmp(argv[arg_i], "--max-qos0-loss-pct") && arg_i + 1 < argc) {
            max_qos0_loss_pct = atof(argv[++arg_i]);
        } else if (!strcmp(argv[arg_i], "--threads") && arg_i + 1 < argc) {
            threads = (unsigned)atoi(argv[++arg_i]);
        } else if (!strcmp(argv[arg_i], "--no-pin")) {
            pin_threads = false;
        } else if (!strcmp(argv[arg_i], "--write-mode") && arg_i + 1 < argc) {
            const char *m = argv[++arg_i];
            if (!strcmp(m, "coalesced")) coalesce = true;
            else if (!strcmp(m, "per-message")) coalesce = false;
            else die("--write-mode per-message|coalesced");
        } else if (!strcmp(argv[arg_i], "--spin-below-us") && arg_i + 1 < argc) {
            spin_below_us = (unsigned)atoi(argv[++arg_i]);
        } else {
            fprintf(stderr, "unknown option: %s\n", argv[arg_i]);
            usage();
            return 2;
        }
    }

    if (pairs < 1 || pairs > MAX_PAIRS || idle_conns > MAX_IDLE_CONNS ||
        payload_size < 8 || rate == 0 || duration_ms == 0 || send_window == 0) {
        die("invalid args");
    }
    if (threads < 1 || threads > MAX_THREADS || threads > pairs) die("--threads must be 1..min(16, PAIRS)");
    if (keepalive_s < 1) keepalive_s = 1;
    if (keepalive_s > 65535) keepalive_s = 65535;

    uint64_t g_warmup_count = (uint64_t)rate * warmup_ms / 1000ULL;
    uint64_t g_meas_count = (uint64_t)rate * duration_ms / 1000ULL;
    if (g_meas_count == 0 || g_warmup_count + g_meas_count > MAX_EVENTS) die("invalid count");

    SSL_CTX *pub_ctx = NULL, *sub_ctx = NULL;
    if (use_tls) {
        pub_ctx = make_tls_ctx(pki, "sensor");
        sub_ctx = make_tls_ctx(pki, "dashboard");
    }

    struct bench *benches[MAX_THREADS] = {0};
    unsigned base = pairs / threads, extra = pairs % threads, p0 = 0;
    for (unsigned t = 0; t < threads; t++) {
        unsigned m = base + (t < extra ? 1 : 0);
        unsigned idle_here = (t == 0) ? idle_conns : 0; /* idle connections all live on thread 0 */
        struct bench *b = calloc(1, sizeof(*b));
        if (!b) die("calloc bench");
        benches[t] = b;
        b->epfd = epoll_create1(0);
        if (b->epfd < 0) die("epoll_create1");
        b->use_tls = use_tls;
        b->pairs = m;
        b->gpairs = pairs;
        b->p0 = p0;
        b->thread_idx = t;
        b->idle_conns = idle_here;
        b->keepalive_s = keepalive_s;
        b->qos = qos;
        b->rate = rate; /* the global rate: slots are placed by their global index */
        b->warmup_ms = warmup_ms;
        b->duration_ms = duration_ms;
        b->payload_size = payload_size;
        b->send_window = send_window;
        b->max_wbuf_bytes = (4ULL * (payload_size + 128ULL) > 256ULL * 1024ULL)
                                ? (size_t)(4ULL * (payload_size + 128ULL))
                                : (256ULL * 1024ULL);
        b->sync_fd = (t == 0) ? sync_fd : -1;
        b->spin_below_ns = (uint64_t)spin_below_us * 1000ULL;
        b->coalesce_writes = coalesce;
        b->late_threshold_ns = (uint64_t)(late_ms * 1e6);
        b->max_gen_util = max_gen_util;
        b->max_lag_ms = max_lag_ms;
        b->min_submit_ratio = min_submit_ratio;
        b->max_qos0_loss_pct = max_qos0_loss_pct;
        b->warmup_count = part_count(g_warmup_count, pairs, p0, m);
        b->meas_count = part_count(g_meas_count, pairs, p0, m);
        b->total_count = b->warmup_count + b->meas_count;
        b->total_conns = 2 * m + idle_here;
        b->pub_ctx = pub_ctx;
        b->sub_ctx = sub_ctx;

        b->recs = calloc(b->total_count ? b->total_count : 1, sizeof(*b->recs));
        b->conns = calloc(b->total_conns, sizeof(*b->conns));
        b->payload_template = malloc(payload_size);
        if (!b->recs || !b->conns || !b->payload_template) die("alloc bench buffers");
        memset(b->payload_template, 'A', payload_size);
        for (uint64_t i = 0; i < b->total_count; i++) b->recs[i].ack_reason = -1;

        for (unsigned i = 0; i < b->total_conns; i++) {
            struct conn *c = &b->conns[i];
            c->fd = -1;
            if (i < m) {
                c->role = ROLE_SUB;
                c->pair = i;
                snprintf(c->client_id, sizeof(c->client_id), "dashboard-%u", p0 + i);
                snprintf(c->topic, sizeof(c->topic), "atelier/load/%u", p0 + i);
                c->topic_len = strlen(c->topic);
            } else if (i < 2 * m) {
                c->role = ROLE_PUB;
                c->pair = i - m;
                snprintf(c->client_id, sizeof(c->client_id), "sensor-%u", p0 + c->pair);
                snprintf(c->topic, sizeof(c->topic), "atelier/load/%u", p0 + c->pair);
                c->topic_len = strlen(c->topic);
            } else {
                unsigned idle_idx = i - 2 * m;
                c->role = ROLE_IDLE;
                c->pair = idle_idx;
                snprintf(c->client_id, sizeof(c->client_id), "idle-%u", idle_idx);
            }
            connect_blocking_then_nonblock(b, c, port);
            send_connect(b, c);
            if ((i & 15) == 15) poll_once_ns(b, NS_PER_MS);
        }
        p0 += m;
    }

    lock_memory();
    struct bench_stats st;
    if (threads == 1) {
        run_bench_engine(benches[0], 20ULL * NS_PER_MS, NULL, NULL, &st);
    } else {
        run_threads(benches, threads, 20ULL * NS_PER_MS, pin_threads, NULL, NULL, sync_fd, &st);
    }
    struct bench cfg = *benches[0];
    cfg.pairs = pairs;
    cfg.idle_conns = idle_conns;
    print_stats_json(&cfg, &st, (double)duration_ms / 1000.0);

    for (unsigned t = 0; t < threads; t++) {
        struct bench *b = benches[t];
        for (unsigned i = 0; i < b->total_conns; i++) {
            if (b->conns[i].fd >= 0 && !b->conns[i].failed) {
                uint8_t disc[2] = {0xe0, 0};
                conn_append(&b->conns[i], disc, 2);
                conn_flush(b, &b->conns[i]);
            }
        }
        b->pub_ctx = b->sub_ctx = NULL; /* shared, freed below */
        bench_free(b);
    }
    if (pub_ctx) SSL_CTX_free(pub_ctx);
    if (sub_ctx) SSL_CTX_free(sub_ctx);
    return 0;
}
