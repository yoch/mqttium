/* Adversarial & balanced ARM64 MQTT 5 load driver (epoll, plain TCP).
 *
 * Schema v2 open-loop protocol:
 *  - Per-publisher open-loop FIFO queues (NO cross-group slot diversion), so offered
 *    load per group is strictly broker-independent and expected deliveries are exact.
 *  - Falsifiable explicit slot dispositions:
 *    scheduled == submitted + dropped_by_window + dropped_by_wbuf +
 *                 dropped_failed + unreached_at_end  (unclassified_slots == 0).
 *  - Per-packet receive timestamps (no stale epoll-batch clock).
 *  - Per-subscriber deduplication bitset so duplicate redeliveries are flagged and
 *    cannot hide lost deliveries.
 *  - Coordinated-omission-free latency over ALL expected scheduled fast deliveries
 *    (undelivered slots count as +inf -> JSON null), alongside from-submission latency.
 *  - QoS 0 loss and duplicates invalidate matched-rate runs.
 *  - Reports effective min/max publisher window after CONNACK Receive Maximum clamp
 *    and supports --no-connect-rm / --large-window for --compat-0050 parity.
 *  - Real-loop socketpair fake-broker self-tests (--selftest).
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define SCHEMA_VERSION 2
#define IO_BUF_SIZE 65536
#define MAX_IDLE_CONNS 65536

static const uint64_t NS_PER_SEC = 1000000000ULL;
static const uint64_t NS_PER_MS = 1000000ULL;
static const double LAT_INF_SENTINEL = -1.0;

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

struct u64_vec {
    uint64_t *data;
    size_t len;
    size_t cap;
};

static void u64_vec_push(struct u64_vec *v, uint64_t val) {
    if (v->len == v->cap) {
        size_t ncap = v->cap ? v->cap * 2 : 65536;
        uint64_t *nd = realloc(v->data, ncap * sizeof(*nd));
        if (!nd) die("realloc u64_vec");
        v->data = nd;
        v->cap = ncap;
    }
    v->data[v->len++] = val;
}

static void u64_vec_free(struct u64_vec *v) {
    free(v->data);
    v->data = NULL;
    v->len = 0;
    v->cap = 0;
}

struct slot_item {
    uint64_t scheduled_ns;
    uint64_t msg_seq; /* 0-based measurement sequence id */
    uint8_t is_warmup;
    uint8_t delayed_by_window;
};

struct slot_q {
    struct slot_item *items;
    size_t head;
    size_t len;
    size_t cap;
};

static void sq_push(struct slot_q *q, struct slot_item item) {
    if (q->len == q->cap) {
        size_t ncap = q->cap ? q->cap * 2 : 256;
        struct slot_item *ni = malloc(ncap * sizeof(*ni));
        if (!ni) die("malloc slot_q");
        for (size_t i = 0; i < q->len; i++) {
            ni[i] = q->items[(q->head + i) % q->cap];
        }
        free(q->items);
        q->items = ni;
        q->head = 0;
        q->cap = ncap;
    }
    q->items[(q->head + q->len) % q->cap] = item;
    q->len++;
}

static struct slot_item sq_peek(const struct slot_q *q) {
    return q->items[q->head];
}

static struct slot_item sq_pop(struct slot_q *q) {
    struct slot_item it = q->items[q->head];
    q->head = (q->head + 1) % q->cap;
    q->len--;
    return it;
}

static void sq_free(struct slot_q *q) {
    free(q->items);
    q->items = NULL;
    q->head = 0;
    q->len = 0;
    q->cap = 0;
}

enum conn_role {
    ROLE_PUB_FAST = 0,
    ROLE_PUB_LARGE = 1,
    ROLE_SUB_FAST = 2,
    ROLE_SUB_SLOW = 3,
    ROLE_CHURN = 4,
    ROLE_IDLE = 5,
    ROLE_SUB_LARGE = 6,
};

struct pid_meta {
    uint64_t scheduled_ns;
    uint64_t submitted_ns;
    uint8_t is_warmup;
    uint8_t active;
};

struct conn {
    int fd;
    enum conn_role role;
    unsigned idx;
    unsigned group;
    char client_id[64];
    char topic[64];
    size_t topic_len;

    bool connected;
    bool subscribed;
    bool failed;
    bool closed;
    bool read_paused;

    uint16_t next_pid;
    unsigned inflight;
    unsigned max_inflight;
    uint16_t broker_rm;
    struct pid_meta *pid_meta;
    struct slot_q pq; /* per-publisher open-loop queue (no cross-group diversion) */

    /* Per-subscriber deduplication bitset */
    uint8_t *seen_bits;
    uint64_t seen_cap_bits;

    /* Idle keep-alive state */
    uint64_t next_ping_ns;
    bool ping_outstanding;

    uint8_t *rbuf;
    size_t rlen;
    size_t rcap;
    uint8_t *wbuf;
    size_t woff;
    size_t wlen;
    size_t wcap;
    bool want_write;

    /* Churn worker state */
    unsigned churn_seq;
    uint64_t next_churn_ns;
    int churn_phase;
};

struct bench {
    int epfd;
    struct sockaddr_in addr;
    unsigned groups;
    unsigned pubs_per_group;
    unsigned subs_per_group;
    unsigned slow_subs;
    unsigned large_pairs;
    unsigned churners;
    unsigned idle_conns;
    unsigned keepalive_s;
    unsigned qos;
    unsigned payload_size;
    unsigned large_payload_size;
    unsigned send_window;
    unsigned large_window;
    bool send_connect_rm; /* false under --no-connect-rm (compat-0050) */
    size_t max_wbuf_fast;
    size_t max_wbuf_large;
    uint64_t rate_fast;
    uint64_t rate_large;
    uint64_t warmup_ms;
    uint64_t duration_ms;
    uint64_t drain_ms;
    int sync_fd;

    /* Validation thresholds */
    uint64_t late_threshold_ns;
    double max_gen_util;
    double max_lag_ms;
    double min_submit_ratio;
    double max_qos0_loss_pct;

    struct conn *conns;
    unsigned nconns;
    unsigned conns_cap;

    unsigned *fast_pub_indices;
    unsigned n_fast_pubs;
    unsigned *large_pub_indices;
    unsigned n_large_pubs;
    unsigned *churn_indices;
    unsigned n_churn;
    unsigned idle_start_idx;

    uint8_t *payload_fast;
    uint8_t *payload_large;

    /* Schedule & explicit falsifiable accounting */
    uint64_t fast_warmup_count;
    uint64_t fast_meas_count;
    uint64_t large_warmup_count;
    uint64_t large_meas_count;

    uint64_t scheduled_fast;
    uint64_t submitted_fast;
    uint64_t submitted_late_fast;
    uint64_t dropped_by_window_fast;
    uint64_t dropped_by_wbuf_fast;
    uint64_t dropped_failed_fast;
    uint64_t unreached_at_end_fast;

    uint64_t scheduled_large;
    uint64_t submitted_large;
    uint64_t submitted_late_large;
    uint64_t dropped_by_window_large;
    uint64_t dropped_by_wbuf_large;
    uint64_t dropped_failed_large;
    uint64_t unreached_at_end_large;

    uint64_t warmup_submitted_fast;
    uint64_t warmup_delivered_fast;
    uint64_t warmup_dropped_by_window_fast;

    uint64_t acked_ok_fast;
    uint64_t acked_refused_fast;
    uint64_t acked_ok_large;
    uint64_t acked_refused_large;
    uint64_t refused_0x80;
    uint64_t refused_0x97;
    uint64_t refused_other;
    uint64_t delivered_fast;
    uint64_t delivered_large;
    uint64_t delivered_slow;
    uint64_t duplicates_fast;
    uint64_t duplicates_large;
    uint64_t window_deliveries_fast;
    uint64_t window_deliveries_large;
    uint64_t meas_window_start_ns;
    uint64_t meas_window_end_ns;
    bool meas_window_active;

    uint64_t expected_fast_deliveries;           /* scheduled per publisher as assigned */
    uint64_t expected_submitted_fast_deliveries; /* submitted reconciliation denominator */
    uint64_t expected_large_deliveries;
    uint64_t expected_submitted_large_deliveries;
    uint64_t disconnects_fast;
    uint64_t disconnects_slow;
    uint64_t invalid;
    uint64_t stray_ack;
    uint64_t churn_completed;

    uint64_t ping_interval_ns;
    unsigned idle_ping_cursor;
    uint64_t idle_pings_sent;
    uint64_t idle_pings_recv;
    uint64_t idle_ping_timeouts;
    uint64_t idle_disconnects;

    struct u64_vec lat_deliv_fast_co;
    struct u64_vec lat_deliv_fast_sub;
    struct u64_vec lat_ack_fast_co;
    struct u64_vec lat_ack_fast_sub;
    struct u64_vec lat_sched_lag;
    uint64_t max_sched_lag_ns;
};

struct matrix_summary {
    unsigned effective_window_min;
    unsigned effective_window_max;
    unsigned effective_large_window_min;
    unsigned effective_large_window_max;
    unsigned broker_receive_maximum;

    uint64_t undelivered_fast;
    uint64_t unclassified_fast;
    uint64_t unclassified_large;

    double deliv_fast_ms[4];        /* CO-free over expected scheduled (undelivered = +inf / null) */
    double deliv_fast_submit_ms[4]; /* delivered-only from-submission */
    double ack_fast_ms[4];
    double ack_fast_submit_ms[4];
    double schedule_lag_ms[4];
    double schedule_lag_max_ms;

    double pub_mps;
    double deliv_fast_mps;
    double shortfall_fast_pct;
    double submit_loss_fast_pct;
    double generator_cpu_window_s;
    double generator_cpu_steady_s;
    double generator_cpu_util;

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

static bool bitset_mark_if_new(struct conn *c, uint64_t seq) {
    if (!c->seen_bits || seq >= c->seen_cap_bits) return true;
    size_t byte_i = (size_t)(seq >> 3);
    uint8_t mask = (uint8_t)(1u << (seq & 7u));
    if (c->seen_bits[byte_i] & mask) return false;
    c->seen_bits[byte_i] |= mask;
    return true;
}

static unsigned fast_subs_for_group(const struct bench *b, unsigned group) {
    unsigned slow = (group == 0) ? b->slow_subs : 0;
    return (b->subs_per_group > slow) ? (b->subs_per_group - slow) : 0;
}

static void conn_append(struct conn *c, const uint8_t *data, size_t len) {
    if (len > c->wcap - c->wlen) {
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
    }
    memcpy(c->wbuf + c->wlen, data, len);
    c->wlen += len;
}

static void update_epoll(struct bench *b, struct conn *c) {
    if (c->fd < 0) return;
    struct epoll_event ev = {0};
    ev.data.ptr = c;
    ev.events = (c->read_paused ? 0 : EPOLLIN) | EPOLLERR | EPOLLHUP;
    bool want_w = (c->wlen > c->woff);
    if (want_w) ev.events |= EPOLLOUT;
    c->want_write = want_w;
    epoll_ctl(b->epfd, EPOLL_CTL_MOD, c->fd, &ev);
}

static void send_connect(const struct bench *b, struct conn *c) {
    uint8_t body[256];
    size_t p = 0;
    body[p++] = 0; body[p++] = 4;
    memcpy(body + p, "MQTT", 4); p += 4;
    body[p++] = 5;
    body[p++] = 0x02;
    uint16_t ka = (c->role == ROLE_IDLE)
                      ? (uint16_t)b->keepalive_s
                      : (uint16_t)(b->keepalive_s > 60 ? b->keepalive_s : 60);
    body[p++] = (uint8_t)(ka >> 8);
    body[p++] = (uint8_t)(ka & 0xff);
    if (b->send_connect_rm) {
        uint16_t rm = (b->send_window > 65535) ? 65535 : (uint16_t)(b->send_window ? b->send_window : 64);
        body[p++] = 3;
        body[p++] = 0x21;
        body[p++] = (uint8_t)(rm >> 8);
        body[p++] = (uint8_t)(rm & 0xff);
    } else {
        body[p++] = 0; /* empty properties (compat-0050: broker defaults to 65535) */
    }
    size_t clen = strlen(c->client_id);
    body[p++] = (uint8_t)(clen >> 8);
    body[p++] = (uint8_t)(clen & 0xff);
    memcpy(body + p, c->client_id, clen); p += clen;

    uint8_t hdr[8];
    hdr[0] = 0x10;
    size_t hlen = 1 + encode_varint(hdr + 1, p);
    conn_append(c, hdr, hlen);
    conn_append(c, body, p);
}

static void send_subscribe(struct conn *c, uint8_t qos) {
    uint8_t body[256];
    size_t p = 0;
    uint16_t pid = ++c->next_pid;
    if (pid == 0) pid = ++c->next_pid;
    body[p++] = (uint8_t)(pid >> 8);
    body[p++] = (uint8_t)(pid & 0xff);
    body[p++] = 0;
    body[p++] = (uint8_t)(c->topic_len >> 8);
    body[p++] = (uint8_t)(c->topic_len & 0xff);
    memcpy(body + p, c->topic, c->topic_len); p += c->topic_len;
    body[p++] = qos;

    uint8_t hdr[8];
    hdr[0] = 0x82;
    size_t hlen = 1 + encode_varint(hdr + 1, p);
    conn_append(c, hdr, hlen);
    conn_append(c, body, p);
}

static void send_puback(struct conn *c, uint16_t pid) {
    uint8_t pkt[4] = {0x40, 0x02, (uint8_t)(pid >> 8), (uint8_t)(pid & 0xff)};
    conn_append(c, pkt, sizeof(pkt));
}

static void send_pingreq(struct bench *b, struct conn *c) {
    uint8_t pkt[2] = {0xc0, 0x00};
    conn_append(c, pkt, sizeof(pkt));
    update_epoll(b, c);
}

static void send_disconnect(struct conn *c) {
    uint8_t pkt[2] = {0xe0, 0x00};
    conn_append(c, pkt, sizeof(pkt));
}

static bool can_send_publish(const struct bench *b, const struct conn *c, bool is_large) {
    if (c->fd < 0 || !c->connected || c->failed) return false;
    if (b->qos == 1 && c->inflight >= c->max_inflight) return false;
    size_t cap = is_large ? b->max_wbuf_large : b->max_wbuf_fast;
    if (c->wlen - c->woff >= cap) return false;
    return true;
}

/* Payload header (25 bytes): 0..7=scheduled_ns, 8..15=submitted_ns, 16..23=msg_seq, 24=flags */
static bool send_publish(struct bench *b, struct conn *c, uint64_t scheduled_ns,
                         uint64_t submitted_ns, uint64_t msg_seq, bool is_large, bool is_warmup) {
    if (!can_send_publish(b, c, is_large)) return false;
    unsigned plen = is_large ? b->large_payload_size : b->payload_size;
    uint8_t *tmpl = is_large ? b->payload_large : b->payload_fast;
    uint16_t pid = 0;
    if (b->qos == 1) {
        for (unsigned tries = 0; tries < 65535; tries++) {
            uint16_t cand = ++c->next_pid;
            if (cand == 0) cand = ++c->next_pid;
            if (!c->pid_meta[cand].active) {
                pid = cand;
                break;
            }
        }
        if (pid == 0) return false;
        c->pid_meta[pid] = (struct pid_meta){
            .scheduled_ns = scheduled_ns,
            .submitted_ns = submitted_ns,
            .is_warmup = is_warmup ? 1 : 0,
            .active = 1,
        };
        c->inflight++;
    }
    memcpy(tmpl, &scheduled_ns, 8);
    memcpy(tmpl + 8, &submitted_ns, 8);
    memcpy(tmpl + 16, &msg_seq, 8);
    tmpl[24] = (uint8_t)((is_large ? 1 : 0) | (is_warmup ? 2 : 0));

    size_t rem = 2 + c->topic_len + (b->qos ? 2 : 0) + 1 + plen;
    uint8_t hdr[128];
    size_t p = 0;
    hdr[p++] = (uint8_t)(0x30 | (b->qos << 1));
    p += encode_varint(hdr + p, rem);
    hdr[p++] = (uint8_t)(c->topic_len >> 8);
    hdr[p++] = (uint8_t)(c->topic_len & 0xff);
    memcpy(hdr + p, c->topic, c->topic_len); p += c->topic_len;
    if (b->qos) {
        hdr[p++] = (uint8_t)(pid >> 8);
        hdr[p++] = (uint8_t)(pid & 0xff);
    }
    hdr[p++] = 0;
    conn_append(c, hdr, p);
    conn_append(c, tmpl, plen);
    update_epoll(b, c);
    return true;
}

static void close_conn(struct bench *b, struct conn *c, bool count_disc) {
    if (c->role == ROLE_PUB_FAST || c->role == ROLE_PUB_LARGE) {
        while (c->pq.len > 0) {
            struct slot_item it = sq_pop(&c->pq);
            if (!it.is_warmup) {
                if (c->role == ROLE_PUB_LARGE) b->dropped_failed_large++;
                else b->dropped_failed_fast++;
            }
        }
    }
    if (c->fd >= 0) {
        epoll_ctl(b->epfd, EPOLL_CTL_DEL, c->fd, NULL);
        close(c->fd);
        c->fd = -1;
    }
    c->connected = false;
    c->subscribed = false;
    c->failed = true;
    c->rlen = 0;
    c->woff = 0;
    c->wlen = 0;
    if (count_disc) {
        if (c->role == ROLE_SUB_SLOW) b->disconnects_slow++;
        else if (c->role == ROLE_IDLE) {
            b->idle_disconnects++;
            b->disconnects_fast++;
        } else if (c->role != ROLE_CHURN) {
            b->disconnects_fast++;
        }
    }
}

static void attach_conn_fd(struct bench *b, struct conn *c, int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    c->fd = fd;
    c->connected = false;
    c->subscribed = false;
    c->failed = false;
    c->closed = false;
    c->rlen = 0;
    c->woff = 0;
    c->wlen = 0;
    struct epoll_event ev = {0};
    ev.data.ptr = c;
    ev.events = (c->read_paused ? 0 : EPOLLIN) | EPOLLOUT | EPOLLERR | EPOLLHUP;
    c->want_write = true;
    if (epoll_ctl(b->epfd, EPOLL_CTL_ADD, fd, &ev) < 0) die("epoll_ctl add");
}

static int open_nonblocking_socket(struct bench *b, struct conn *c) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    if (fd < 0) die("socket");
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    int rc = connect(fd, (struct sockaddr *)&b->addr, sizeof(b->addr));
    if (rc < 0 && errno != EINPROGRESS) {
        close(fd);
        return -1;
    }
    attach_conn_fd(b, c, fd);
    return 0;
}

/* Per-packet now_ns() stamping (never reusing a stale epoll batch timestamp). */
static void handle_packet(struct bench *b, struct conn *c, uint8_t hdr, const uint8_t *body, size_t len) {
    uint8_t ptype = hdr & 0xf0;
    if (ptype == 0x20) { /* CONNACK */
        if (len < 2 || body[1] != 0) {
            b->invalid++;
            close_conn(b, c, true);
            return;
        }
        if (len >= 3) {
            size_t pos = 2;
            size_t plen = 0, shift = 0;
            while (pos < len) {
                uint8_t vb = body[pos++];
                plen |= (size_t)(vb & 0x7f) << shift;
                if ((vb & 0x80) == 0) break;
                shift += 7;
            }
            size_t pend = pos + plen;
            while (pos < pend && pos < len) {
                uint8_t pid_prop = body[pos++];
                if (pid_prop == 0x21 && pos + 2 <= pend) {
                    uint16_t rm = ((uint16_t)body[pos] << 8) | body[pos + 1];
                    c->broker_rm = rm;
                    if (rm > 0 && c->max_inflight > 0 && rm < c->max_inflight) c->max_inflight = rm;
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
        if (c->role == ROLE_SUB_FAST || c->role == ROLE_SUB_SLOW || c->role == ROLE_SUB_LARGE) {
            send_subscribe(c, (uint8_t)b->qos);
            update_epoll(b, c);
        } else if (c->role == ROLE_CHURN) {
            c->churn_phase = 2;
            send_subscribe(c, 1);
            update_epoll(b, c);
        }
    } else if (ptype == 0x90) { /* SUBACK */
        if (len < 3) {
            b->invalid++;
            return;
        }
        c->subscribed = true;
        if (c->role == ROLE_CHURN) {
            if (c->churn_seq % 2 == 0) {
                send_disconnect(c);
                while (c->woff < c->wlen) {
                    ssize_t n = send(c->fd, c->wbuf + c->woff, c->wlen - c->woff, MSG_NOSIGNAL);
                    if (n > 0) c->woff += (size_t)n;
                    else break;
                }
            }
            close_conn(b, c, false);
            c->churn_phase = 0;
            b->churn_completed++;
            c->next_churn_ns = now_ns() + 2000000ULL;
        }
    } else if (ptype == 0x40) { /* PUBACK */
        if (len < 2) {
            b->invalid++;
            return;
        }
        uint64_t now = now_ns();
        uint16_t pid = ((uint16_t)body[0] << 8) | body[1];
        uint8_t reason = (len >= 3) ? body[2] : 0;
        if (!c->pid_meta || !c->pid_meta[pid].active) {
            b->stray_ack++;
            return;
        }
        struct pid_meta meta = c->pid_meta[pid];
        c->pid_meta[pid].active = 0;
        if (c->inflight > 0) c->inflight--;
        if (meta.is_warmup) return;
        if (reason < 0x80) {
            if (c->role == ROLE_PUB_LARGE) {
                b->acked_ok_large++;
            } else {
                b->acked_ok_fast++;
                if (now >= meta.scheduled_ns) u64_vec_push(&b->lat_ack_fast_co, now - meta.scheduled_ns);
                if (now >= meta.submitted_ns) u64_vec_push(&b->lat_ack_fast_sub, now - meta.submitted_ns);
            }
        } else {
            if (c->role == ROLE_PUB_LARGE) b->acked_refused_large++;
            else b->acked_refused_fast++;
            if (reason == 0x80) b->refused_0x80++;
            else if (reason == 0x97) b->refused_0x97++;
            else b->refused_other++;
        }
    } else if (ptype == 0x30) { /* PUBLISH */
        uint64_t now = now_ns();
        uint8_t qos = (hdr >> 1) & 0x03;
        if (len < 2) { b->invalid++; return; }
        size_t tlen = ((size_t)body[0] << 8) | body[1];
        size_t pos = 2 + tlen;
        if (pos + (qos ? 2 : 0) + 1 > len) { b->invalid++; return; }
        uint16_t pid = 0;
        if (qos) {
            pid = ((uint16_t)body[pos] << 8) | body[pos + 1];
            pos += 2;
        }
        size_t prop_len = 0, mult = 1;
        while (pos < len) {
            uint8_t vb = body[pos++];
            prop_len += (size_t)(vb & 0x7f) * mult;
            if ((vb & 0x80) == 0) break;
            mult *= 128;
        }
        pos += prop_len;
        if (qos == 1) {
            send_puback(c, pid);
            update_epoll(b, c);
        }
        if (pos + 25 <= len) {
            uint64_t sched_ns = 0, sub_ns = 0, msg_seq = 0;
            memcpy(&sched_ns, body + pos, 8);
            memcpy(&sub_ns, body + pos + 8, 8);
            memcpy(&msg_seq, body + pos + 16, 8);
            uint8_t flags = body[pos + 24];
            bool is_large = (flags & 1) != 0;
            bool is_warmup = (flags & 2) != 0;
            bool in_meas_win = b->meas_window_active &&
                               now >= b->meas_window_start_ns &&
                               (b->meas_window_end_ns == 0 || now <= b->meas_window_end_ns);
            if (is_warmup) {
                if (in_meas_win && c->role != ROLE_SUB_SLOW) {
                    if (is_large) b->window_deliveries_large++;
                    else b->window_deliveries_fast++;
                }
                if (!is_large && c->role != ROLE_SUB_SLOW) b->warmup_delivered_fast++;
                return;
            }
            if (c->role == ROLE_SUB_SLOW) {
                b->delivered_slow++;
                return;
            }
            /* Per-subscriber dedup: duplicate redelivery must NEVER inflate delivered count */
            if (!bitset_mark_if_new(c, msg_seq)) {
                if (is_large) b->duplicates_large++;
                else b->duplicates_fast++;
                return;
            }
            if (in_meas_win) {
                if (is_large) b->window_deliveries_large++;
                else b->window_deliveries_fast++;
            }
            if (is_large) {
                b->delivered_large++;
            } else {
                b->delivered_fast++;
                if (now >= sched_ns) u64_vec_push(&b->lat_deliv_fast_co, now - sched_ns);
                if (now >= sub_ns) u64_vec_push(&b->lat_deliv_fast_sub, now - sub_ns);
            }
        }
    } else if (ptype == 0xd0) { /* PINGRESP */
        if (c->role == ROLE_IDLE) {
            c->ping_outstanding = false;
            b->idle_pings_recv++;
        }
    } else if (ptype == 0xe0) { /* DISCONNECT */
        close_conn(b, c, true);
    }
}

static void flush_conn(struct bench *b, struct conn *c) {
    if (c->fd < 0 || c->wlen <= c->woff) return;
    while (c->woff < c->wlen) {
        ssize_t n = send(c->fd, c->wbuf + c->woff, c->wlen - c->woff, MSG_NOSIGNAL);
        if (n > 0) {
            c->woff += (size_t)n;
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
            break;
        } else {
            close_conn(b, c, true);
            return;
        }
    }
    if (c->woff == c->wlen) {
        c->woff = 0;
        c->wlen = 0;
    }
    update_epoll(b, c);
}

static void pump_io(struct bench *b, struct conn *c, uint32_t events) {
    if (c->fd < 0) return;
    if (events & (EPOLLERR | EPOLLHUP)) {
        close_conn(b, c, true);
        return;
    }
    if ((events & EPOLLOUT) && c->wlen > c->woff) {
        flush_conn(b, c);
        if (c->fd < 0) return;
    }
    if ((events & EPOLLIN) && !c->read_paused) {
        for (;;) {
            if (c->rlen + 16384 > c->rcap) {
                size_t ncap = c->rcap ? c->rcap * 2 : IO_BUF_SIZE;
                while (ncap < c->rlen + 16384) ncap *= 2;
                c->rbuf = realloc(c->rbuf, ncap);
                if (!c->rbuf) die("realloc rbuf");
                c->rcap = ncap;
            }
            ssize_t n = recv(c->fd, c->rbuf + c->rlen, c->rcap - c->rlen, 0);
            if (n > 0) {
                c->rlen += (size_t)n;
            } else if (n == 0) {
                close_conn(b, c, true);
                return;
            } else if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) {
                break;
            } else {
                close_conn(b, c, true);
                return;
            }
        }
        size_t off = 0;
        while (off + 2 <= c->rlen) {
            uint8_t hdr = c->rbuf[off];
            size_t pos = off + 1;
            size_t rlen = 0, mult = 1;
            bool ok = false;
            for (int i = 0; i < 4 && pos < c->rlen; i++) {
                uint8_t vb = c->rbuf[pos++];
                rlen += (size_t)(vb & 0x7f) * mult;
                if ((vb & 0x80) == 0) { ok = true; break; }
                mult *= 128;
            }
            if (!ok || pos + rlen > c->rlen) break;
            handle_packet(b, c, hdr, c->rbuf + pos, rlen);
            if (c->fd < 0) return;
            off = pos + rlen;
        }
        if (off > 0) {
            if (off < c->rlen) memmove(c->rbuf, c->rbuf + off, c->rlen - off);
            c->rlen -= off;
        }
    }
    if (c->fd >= 0 && c->wlen > c->woff) flush_conn(b, c);
}

static void poll_once_ns(struct bench *b, int64_t timeout_ns) {
    struct epoll_event evs[256];
    int nf;
    if (timeout_ns <= 0) {
        nf = epoll_wait(b->epfd, evs, 256, 0);
    } else {
        struct timespec ts;
        ts.tv_sec = (time_t)(timeout_ns / (int64_t)NS_PER_SEC);
        ts.tv_nsec = (long)(timeout_ns % (int64_t)NS_PER_SEC);
        nf = epoll_pwait2(b->epfd, evs, 256, &ts, NULL);
        if (nf < 0 && errno == ENOSYS) {
            int ms = (int)((timeout_ns + (int64_t)NS_PER_MS - 1) / (int64_t)NS_PER_MS);
            nf = epoll_wait(b->epfd, evs, 256, ms);
        }
    }
    if (nf <= 0) return;
    for (int k = 0; k < nf; k++) {
        if (evs[k].data.ptr) pump_io(b, evs[k].data.ptr, evs[k].events);
    }
}

static void init_idle_ping_ring(struct bench *b, uint64_t base_ns) {
    if (b->idle_conns == 0) return;
    uint64_t half = ((uint64_t)b->keepalive_s * NS_PER_SEC) / 2ULL;
    b->ping_interval_ns = (half >= NS_PER_SEC) ? half : NS_PER_SEC;
    b->idle_ping_cursor = 0;
    for (unsigned k = 0; k < b->idle_conns; k++) {
        struct conn *c = &b->conns[b->idle_start_idx + k];
        c->next_ping_ns = base_ns + ((uint64_t)k * b->ping_interval_ns) / b->idle_conns;
        c->ping_outstanding = false;
    }
}

static void step_idle_pings(struct bench *b, uint64_t now, bool send_wire) {
    if (b->idle_conns == 0) return;
    unsigned checked = 0;
    while (checked < b->idle_conns) {
        struct conn *c = &b->conns[b->idle_start_idx + b->idle_ping_cursor];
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
    return b->conns[b->idle_start_idx + b->idle_ping_cursor].next_ping_ns;
}

static uint64_t stream_slot_ns(uint64_t idx, uint64_t warmup_count, uint64_t rate,
                               uint64_t warmup_start, uint64_t meas_start) {
    if (idx < warmup_count) return warmup_start + (idx * NS_PER_SEC) / rate;
    return meas_start + ((idx - warmup_count) * NS_PER_SEC) / rate;
}

/* Per-publisher open-loop enqueue: slot idx ALWAYS belongs to pub_indices[idx % n_pubs].
 * Zero cross-group diversion: offered load per group is strictly broker-independent. */
static void enqueue_stream_per_pub(struct bench *b, const unsigned *pub_indices, unsigned n_pubs,
                                   uint64_t *next_idx, uint64_t warmup_count, uint64_t meas_count,
                                   uint64_t rate, uint64_t warmup_start, uint64_t meas_start,
                                   uint64_t end_ns, uint64_t now, bool *warmup_flushed, bool is_large) {
    uint64_t total = warmup_count + meas_count;
    if (n_pubs == 0 || rate == 0 || total == 0) return;

    if (!*warmup_flushed && now >= meas_start) {
        *warmup_flushed = true;
        for (unsigned i = 0; i < n_pubs; i++) {
            struct conn *pub = &b->conns[pub_indices[i]];
            while (pub->pq.len > 0 && sq_peek(&pub->pq).is_warmup) {
                (void)sq_pop(&pub->pq);
                if (!is_large) b->warmup_dropped_by_window_fast++;
            }
        }
        if (*next_idx < warmup_count) {
            if (!is_large) b->warmup_dropped_by_window_fast += (warmup_count - *next_idx);
            *next_idx = warmup_count;
        }
    }

    while (*next_idx < total && now < end_ns) {
        uint64_t sched = stream_slot_ns(*next_idx, warmup_count, rate, warmup_start, meas_start);
        if (sched > now) break;
        uint64_t idx = (*next_idx)++;
        bool is_wu = (idx < warmup_count);
        if (is_wu && now >= meas_start) {
            if (!is_large) b->warmup_dropped_by_window_fast++;
            continue;
        }
        struct conn *pub = &b->conns[pub_indices[idx % n_pubs]];
        uint64_t msg_seq = is_wu ? 0 : (idx - warmup_count);
        if (!is_wu) {
            if (is_large) b->expected_large_deliveries += 1;
            else b->expected_fast_deliveries += fast_subs_for_group(b, pub->group);
        }
        if (pub->failed || pub->fd < 0 || !pub->connected) {
            if (!is_wu) {
                if (is_large) b->dropped_failed_large++;
                else b->dropped_failed_fast++;
            }
            continue;
        }
        struct slot_item it = {
            .scheduled_ns = sched,
            .msg_seq = msg_seq,
            .is_warmup = is_wu ? 1 : 0,
            .delayed_by_window = (pub->pq.len > 0 || !can_send_publish(b, pub, is_large)) ? 1 : 0,
        };
        sq_push(&pub->pq, it);
    }
}

/* Explicitly classify every unsubmitted measurement slot at end_ns (falsifiable accounting). */
static void finalize_stream_tail(struct bench *b, const unsigned *pub_indices, unsigned n_pubs,
                                 uint64_t next_idx, uint64_t warmup_count, uint64_t meas_count,
                                 bool is_large) {
    if (n_pubs == 0) return;
    size_t wcap = is_large ? b->max_wbuf_large : b->max_wbuf_fast;
    for (unsigned i = 0; i < n_pubs; i++) {
        struct conn *pub = &b->conns[pub_indices[i]];
        while (pub->pq.len > 0) {
            struct slot_item it = sq_pop(&pub->pq);
            if (it.is_warmup) continue;
            if (pub->failed || pub->fd < 0) {
                if (is_large) b->dropped_failed_large++;
                else b->dropped_failed_fast++;
            } else if (b->qos == 1 && (pub->inflight >= pub->max_inflight || it.delayed_by_window)) {
                if (is_large) b->dropped_by_window_large++;
                else b->dropped_by_window_fast++;
            } else if ((pub->wlen - pub->woff >= wcap) || (b->qos == 0 && it.delayed_by_window)) {
                if (is_large) b->dropped_by_wbuf_large++;
                else b->dropped_by_wbuf_fast++;
            } else {
                if (is_large) b->unreached_at_end_large++;
                else b->unreached_at_end_fast++;
            }
        }
    }
    uint64_t total = warmup_count + meas_count;
    uint64_t start_m = (next_idx > warmup_count) ? next_idx : warmup_count;
    for (uint64_t idx = start_m; idx < total; idx++) {
        struct conn *pub = &b->conns[pub_indices[idx % n_pubs]];
        if (is_large) b->expected_large_deliveries += 1;
        else b->expected_fast_deliveries += fast_subs_for_group(b, pub->group);

        if (pub->failed || pub->fd < 0) {
            if (is_large) b->dropped_failed_large++;
            else b->dropped_failed_fast++;
        } else if (b->qos == 1 && pub->inflight >= pub->max_inflight) {
            if (is_large) b->dropped_by_window_large++;
            else b->dropped_by_window_fast++;
        } else if (pub->wlen - pub->woff >= wcap) {
            if (is_large) b->dropped_by_wbuf_large++;
            else b->dropped_by_wbuf_fast++;
        } else {
            if (is_large) b->unreached_at_end_large++;
            else b->unreached_at_end_fast++;
        }
    }
}

static void compute_summary(struct bench *b, double gen_cpu_win_s, double gen_cpu_steady_s,
                            double gen_cpu_util, struct matrix_summary *s) {
    memset(s, 0, sizeof(*s));
    s->generator_cpu_window_s = gen_cpu_win_s;
    s->generator_cpu_steady_s = gen_cpu_steady_s;
    s->generator_cpu_util = gen_cpu_util;

    if (b->n_fast_pubs > 0) {
        unsigned wmin = UINT32_MAX, wmax = 0, brm = 0;
        for (unsigned i = 0; i < b->n_fast_pubs; i++) {
            const struct conn *pub = &b->conns[b->fast_pub_indices[i]];
            if (pub->max_inflight < wmin) wmin = pub->max_inflight;
            if (pub->max_inflight > wmax) wmax = pub->max_inflight;
            if (pub->broker_rm > 0 && (brm == 0 || pub->broker_rm < brm)) brm = pub->broker_rm;
        }
        s->effective_window_min = (wmin == UINT32_MAX) ? b->send_window : wmin;
        s->effective_window_max = wmax;
        s->broker_receive_maximum = brm;
    }
    if (b->n_large_pubs > 0) {
        unsigned lmin = UINT32_MAX, lmax = 0;
        for (unsigned i = 0; i < b->n_large_pubs; i++) {
            const struct conn *pub = &b->conns[b->large_pub_indices[i]];
            if (pub->max_inflight < lmin) lmin = pub->max_inflight;
            if (pub->max_inflight > lmax) lmax = pub->max_inflight;
        }
        s->effective_large_window_min = (lmin == UINT32_MAX) ? b->large_window : lmin;
        s->effective_large_window_max = lmax;
    }

    if (b->lat_deliv_fast_co.len > 1) qsort(b->lat_deliv_fast_co.data, b->lat_deliv_fast_co.len, sizeof(uint64_t), cmp_u64);
    if (b->lat_deliv_fast_sub.len > 1) qsort(b->lat_deliv_fast_sub.data, b->lat_deliv_fast_sub.len, sizeof(uint64_t), cmp_u64);
    if (b->lat_ack_fast_co.len > 1) qsort(b->lat_ack_fast_co.data, b->lat_ack_fast_co.len, sizeof(uint64_t), cmp_u64);
    if (b->lat_ack_fast_sub.len > 1) qsort(b->lat_ack_fast_sub.data, b->lat_ack_fast_sub.len, sizeof(uint64_t), cmp_u64);
    if (b->lat_sched_lag.len > 1) qsort(b->lat_sched_lag.data, b->lat_sched_lag.len, sizeof(uint64_t), cmp_u64);

    /* CO-free delivery percentiles over ALL expected scheduled fast deliveries (undelivered = +inf / null) */
    fill_quantiles_with_inf(b->lat_deliv_fast_co.data, b->lat_deliv_fast_co.len,
                            (size_t)b->expected_fast_deliveries, s->deliv_fast_ms);
    fill_quantiles(b->lat_deliv_fast_sub.data, b->lat_deliv_fast_sub.len, s->deliv_fast_submit_ms);
    fill_quantiles(b->lat_ack_fast_co.data, b->lat_ack_fast_co.len, s->ack_fast_ms);
    fill_quantiles(b->lat_ack_fast_sub.data, b->lat_ack_fast_sub.len, s->ack_fast_submit_ms);
    fill_quantiles(b->lat_sched_lag.data, b->lat_sched_lag.len, s->schedule_lag_ms);
    s->schedule_lag_max_ms = (double)b->max_sched_lag_ns / 1e6;

    double dur_s = (double)b->duration_ms / 1000.0;
    s->pub_mps = (dur_s > 0.0) ? (double)b->submitted_fast / dur_s : 0.0;
    s->deliv_fast_mps = (dur_s > 0.0) ? (double)b->delivered_fast / dur_s : 0.0;
    s->undelivered_fast = (b->expected_fast_deliveries > b->delivered_fast)
                              ? (b->expected_fast_deliveries - b->delivered_fast)
                              : 0;
    if (b->expected_fast_deliveries > 0) {
        s->shortfall_fast_pct = 100.0 * (double)s->undelivered_fast / (double)b->expected_fast_deliveries;
    }
    if (b->expected_submitted_fast_deliveries > 0 && b->delivered_fast < b->expected_submitted_fast_deliveries) {
        s->submit_loss_fast_pct =
            100.0 * (double)(b->expected_submitted_fast_deliveries - b->delivered_fast) /
            (double)b->expected_submitted_fast_deliveries;
    }

    uint64_t accounted_fast = b->submitted_fast + b->dropped_by_window_fast +
                              b->dropped_by_wbuf_fast + b->dropped_failed_fast +
                              b->unreached_at_end_fast;
    s->unclassified_fast = (b->scheduled_fast > accounted_fast)
                               ? (b->scheduled_fast - accounted_fast)
                               : (accounted_fast - b->scheduled_fast);
    uint64_t accounted_large = b->submitted_large + b->dropped_by_window_large +
                               b->dropped_by_wbuf_large + b->dropped_failed_large +
                               b->unreached_at_end_large;
    s->unclassified_large = (b->scheduled_large > accounted_large)
                                ? (b->scheduled_large - accounted_large)
                                : (accounted_large - b->scheduled_large);

    bool under_fast = (b->scheduled_fast > 0 &&
                       (double)b->submitted_fast < b->min_submit_ratio * (double)b->scheduled_fast);
    bool under_large = (b->scheduled_large > 0 &&
                        (double)b->submitted_large < b->min_submit_ratio * (double)b->scheduled_large);

    bool incomp_fast, incomp_large;
    if (b->qos == 1) {
        incomp_fast = (b->delivered_fast < b->expected_submitted_fast_deliveries ||
                       b->acked_ok_fast + b->acked_refused_fast < b->submitted_fast);
        incomp_large = (b->submitted_large > 0) &&
                       (b->delivered_large < b->expected_submitted_large_deliveries ||
                        b->acked_ok_large + b->acked_refused_large < b->submitted_large);
    } else {
        incomp_fast = (s->shortfall_fast_pct > b->max_qos0_loss_pct);
        double large_loss = (b->expected_large_deliveries > 0 && b->delivered_large < b->expected_large_deliveries)
                                ? 100.0 * (double)(b->expected_large_deliveries - b->delivered_large) /
                                      (double)b->expected_large_deliveries
                                : 0.0;
        incomp_large = (large_loss > b->max_qos0_loss_pct);
    }

    s->flag_generator_saturated = (s->generator_cpu_util > b->max_gen_util);
    s->flag_schedule_lag_exceeded = (s->schedule_lag_ms[2] > b->max_lag_ms);
    s->flag_under_submitted = under_fast || under_large;
    s->flag_dropped_by_window = (b->dropped_by_window_fast > 0 || b->dropped_by_window_large > 0);
    s->flag_dropped_by_wbuf = (b->dropped_by_wbuf_fast > 0 || b->dropped_by_wbuf_large > 0);
    s->flag_delivery_incomplete = incomp_fast || incomp_large;
    s->flag_duplicates = (b->duplicates_fast > 0 || b->duplicates_large > 0);
    s->flag_refusals = (b->acked_refused_fast > 0 || b->acked_refused_large > 0);
    s->flag_disconnects = (b->disconnects_fast > 0 || b->dropped_failed_fast > 0 || b->dropped_failed_large > 0);
    s->flag_invalid_packets = (b->invalid > 0 || b->stray_ack > 0);
    s->flag_idle_ping_missed = (b->idle_disconnects > 0 || b->idle_ping_timeouts > 0);
    s->flag_accounting_error = (s->unclassified_fast > 0 || s->unclassified_large > 0);

    s->valid = !(s->flag_generator_saturated || s->flag_schedule_lag_exceeded ||
                 s->flag_under_submitted || s->flag_dropped_by_window ||
                 s->flag_dropped_by_wbuf || s->flag_delivery_incomplete ||
                 s->flag_duplicates || s->flag_refusals ||
                 s->flag_disconnects || s->flag_invalid_packets ||
                 s->flag_idle_ping_missed || s->flag_accounting_error);
}

static void print_invalid_reasons_json(const struct matrix_summary *s) {
    struct { bool flag; const char *name; } items[] = {
        {s->flag_generator_saturated, "generator_saturated"},
        {s->flag_schedule_lag_exceeded, "schedule_lag_exceeded"},
        {s->flag_under_submitted, "under_submitted"},
        {s->flag_dropped_by_window, "dropped_by_window"},
        {s->flag_dropped_by_wbuf, "dropped_by_wbuf"},
        {s->flag_delivery_incomplete, "delivery_incomplete"},
        {s->flag_duplicates, "duplicates"},
        {s->flag_refusals, "refusals"},
        {s->flag_disconnects, "disconnects"},
        {s->flag_invalid_packets, "invalid_packets"},
        {s->flag_idle_ping_missed, "idle_ping_missed"},
        {s->flag_accounting_error, "accounting_error"},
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

static void bench_free(struct bench *b) {
    if (!b) return;
    if (b->conns) {
        for (unsigned i = 0; i < b->nconns; i++) {
            if (b->conns[i].fd >= 0) close(b->conns[i].fd);
            free(b->conns[i].pid_meta);
            free(b->conns[i].seen_bits);
            free(b->conns[i].rbuf);
            free(b->conns[i].wbuf);
            sq_free(&b->conns[i].pq);
        }
        free(b->conns);
    }
    if (b->epfd >= 0) close(b->epfd);
    free(b->fast_pub_indices);
    free(b->large_pub_indices);
    free(b->churn_indices);
    free(b->payload_fast);
    free(b->payload_large);
    u64_vec_free(&b->lat_deliv_fast_co);
    u64_vec_free(&b->lat_deliv_fast_sub);
    u64_vec_free(&b->lat_ack_fast_co);
    u64_vec_free(&b->lat_ack_fast_sub);
    u64_vec_free(&b->lat_sched_lag);
    free(b);
}

typedef void (*matrix_hook_fn)(void *ctx, uint64_t now);

/* Real production matrix engine: handshake + per-publisher open-loop + drain + stats.
 * Shared verbatim between real TCP runs (hook=NULL) and socketpair selftests. */
static void run_matrix_engine(struct bench *b, uint64_t lead_in_ns,
                              matrix_hook_fn hook, void *hook_ctx,
                              struct matrix_summary *out_s) {
    /* Allocate per-subscriber dedup bitsets once schedule counts are known */
    b->fast_warmup_count = (b->n_fast_pubs > 0) ? (b->rate_fast * b->warmup_ms / 1000ULL) : 0;
    b->fast_meas_count = (b->n_fast_pubs > 0) ? (b->rate_fast * b->duration_ms / 1000ULL) : 0;
    b->scheduled_fast = b->fast_meas_count;
    b->large_warmup_count = (b->n_large_pubs > 0) ? (b->rate_large * b->warmup_ms / 1000ULL) : 0;
    b->large_meas_count = (b->n_large_pubs > 0) ? (b->rate_large * b->duration_ms / 1000ULL) : 0;
    b->scheduled_large = b->large_meas_count;

    for (unsigned i = 0; i < b->nconns; i++) {
        struct conn *c = &b->conns[i];
        if (c->role == ROLE_SUB_FAST && b->fast_meas_count > 0 && !c->seen_bits) {
            c->seen_cap_bits = b->fast_meas_count;
            c->seen_bits = calloc((size_t)((c->seen_cap_bits + 7ULL) / 8ULL), 1);
            if (!c->seen_bits) die("calloc fast seen_bits");
        } else if (c->role == ROLE_SUB_LARGE && b->large_meas_count > 0 && !c->seen_bits) {
            c->seen_cap_bits = b->large_meas_count;
            c->seen_bits = calloc((size_t)((c->seen_cap_bits + 7ULL) / 8ULL), 1);
            if (!c->seen_bits) die("calloc large seen_bits");
        }
    }

    uint64_t ready_deadline = now_ns() + 30ULL * NS_PER_SEC;
    for (;;) {
        if (hook) hook(hook_ctx, now_ns());
        bool all_ready = true;
        for (unsigned i = 0; i < b->nconns; i++) {
            struct conn *c = &b->conns[i];
            if (c->role == ROLE_CHURN) continue;
            if (!c->connected) { all_ready = false; break; }
            if ((c->role == ROLE_SUB_FAST || c->role == ROLE_SUB_SLOW || c->role == ROLE_SUB_LARGE) &&
                !c->subscribed) {
                all_ready = false;
                break;
            }
        }
        if (all_ready) break;
        if (now_ns() > ready_deadline) die("setup timeout waiting for CONNACK/SUBACK");
        poll_once_ns(b, hook ? (NS_PER_MS / 2) : (5 * NS_PER_MS));
    }

    for (unsigned i = 0; i < b->nconns; i++) {
        struct conn *c = &b->conns[i];
        if (c->role == ROLE_SUB_SLOW) {
            c->read_paused = true;
            update_epoll(b, c);
        }
    }

    uint64_t warmup_start = now_ns() + lead_in_ns;
    uint64_t meas_start = warmup_start + b->warmup_ms * NS_PER_MS;
    uint64_t end_ns = meas_start + b->duration_ms * NS_PER_MS;

    init_idle_ping_ring(b, warmup_start);
    for (unsigned i = 0; i < b->n_churn; i++) {
        b->conns[b->churn_indices[i]].next_churn_ns = warmup_start + (uint64_t)i * NS_PER_MS;
    }

    uint64_t fast_next = 0, large_next = 0;
    bool fast_wu_flushed = (b->warmup_ms == 0);
    bool large_wu_flushed = (b->warmup_ms == 0);
    unsigned fast_rr = 0, large_rr = 0;
    bool meas_started = false;
    uint64_t meas_wall_start = 0, meas_wall_end = 0;
    uint64_t gen_cpu_start = 0, gen_cpu_win_end = 0;

    for (;;) {
        uint64_t now = now_ns();
        if (hook) hook(hook_ctx, now);
        if (!meas_started && now >= meas_start) {
            meas_started = true;
            meas_wall_start = now;
            b->meas_window_start_ns = now;
            b->meas_window_active = true;
            gen_cpu_start = proc_cpu_ns();
            sync_emit(b->sync_fd, "MEAS_START\n");
        }
        if (now >= end_ns) {
            meas_wall_end = now;
            b->meas_window_end_ns = now;
            b->meas_window_active = false;
            gen_cpu_win_end = proc_cpu_ns();
            sync_emit(b->sync_fd, "MEAS_END\n");
            break;
        }

        step_idle_pings(b, now, true);

        for (unsigned i = 0; i < b->n_churn; i++) {
            struct conn *c = &b->conns[b->churn_indices[i]];
            if (c->churn_phase == 0 && now >= c->next_churn_ns) {
                c->churn_seq++;
                snprintf(c->client_id, sizeof(c->client_id), "churn-%u-%u", c->group, c->churn_seq);
                snprintf(c->topic, sizeof(c->topic), "churn/t/%u/%u", c->group, c->churn_seq);
                c->topic_len = strlen(c->topic);
                if (open_nonblocking_socket(b, c) == 0) {
                    c->churn_phase = 1;
                    send_connect(b, c);
                    update_epoll(b, c);
                }
            }
        }

        /* Per-publisher open-loop fast submission (no cross-group diversion) */
        if (b->n_fast_pubs > 0) {
            enqueue_stream_per_pub(b, b->fast_pub_indices, b->n_fast_pubs, &fast_next,
                                   b->fast_warmup_count, b->fast_meas_count, b->rate_fast,
                                   warmup_start, meas_start, end_ns, now, &fast_wu_flushed, false);
            unsigned sent_batch = 0;
            while (sent_batch < 256) {
                bool progress = false;
                for (unsigned k = 0; k < b->n_fast_pubs && sent_batch < 256; k++) {
                    struct conn *pub = &b->conns[b->fast_pub_indices[(fast_rr + k) % b->n_fast_pubs]];
                    if (pub->pq.len == 0 || !can_send_publish(b, pub, false)) continue;
                    struct slot_item it = sq_peek(&pub->pq);
                    uint64_t sub_ts = now_ns();
                    if (send_publish(b, pub, it.scheduled_ns, sub_ts, it.msg_seq, false, it.is_warmup != 0)) {
                        (void)sq_pop(&pub->pq);
                        sent_batch++;
                        progress = true;
                        if (it.is_warmup) {
                            b->warmup_submitted_fast++;
                        } else {
                            b->submitted_fast++;
                            b->expected_submitted_fast_deliveries += fast_subs_for_group(b, pub->group);
                            uint64_t lag = (sub_ts >= it.scheduled_ns) ? (sub_ts - it.scheduled_ns) : 0;
                            u64_vec_push(&b->lat_sched_lag, lag);
                            if (lag > b->max_sched_lag_ns) b->max_sched_lag_ns = lag;
                            if (it.delayed_by_window || lag > b->late_threshold_ns) b->submitted_late_fast++;
                        }
                    }
                }
                fast_rr = (fast_rr + 1) % b->n_fast_pubs;
                if (!progress) break;
            }
            for (unsigned i = 0; i < b->n_fast_pubs; i++) {
                flush_conn(b, &b->conns[b->fast_pub_indices[i]]);
            }
        }

        /* Per-publisher open-loop large submission */
        if (b->n_large_pubs > 0) {
            enqueue_stream_per_pub(b, b->large_pub_indices, b->n_large_pubs, &large_next,
                                   b->large_warmup_count, b->large_meas_count, b->rate_large,
                                   warmup_start, meas_start, end_ns, now, &large_wu_flushed, true);
            unsigned lsent = 0;
            while (lsent < 16) {
                bool progress = false;
                for (unsigned k = 0; k < b->n_large_pubs && lsent < 16; k++) {
                    struct conn *pub = &b->conns[b->large_pub_indices[(large_rr + k) % b->n_large_pubs]];
                    if (pub->pq.len == 0 || !can_send_publish(b, pub, true)) continue;
                    struct slot_item it = sq_peek(&pub->pq);
                    uint64_t sub_ts = now_ns();
                    if (send_publish(b, pub, it.scheduled_ns, sub_ts, it.msg_seq, true, it.is_warmup != 0)) {
                        (void)sq_pop(&pub->pq);
                        lsent++;
                        progress = true;
                        if (!it.is_warmup) {
                            b->submitted_large++;
                            b->expected_submitted_large_deliveries += 1;
                            uint64_t lag = (sub_ts >= it.scheduled_ns) ? (sub_ts - it.scheduled_ns) : 0;
                            if (it.delayed_by_window || lag > b->late_threshold_ns) b->submitted_late_large++;
                        }
                    }
                }
                large_rr = (large_rr + 1) % b->n_large_pubs;
                if (!progress) break;
            }
            for (unsigned i = 0; i < b->n_large_pubs; i++) {
                flush_conn(b, &b->conns[b->large_pub_indices[i]]);
            }
        }

        now = now_ns();
        bool ready_now = false;
        for (unsigned i = 0; i < b->n_fast_pubs && !ready_now; i++) {
            struct conn *pub = &b->conns[b->fast_pub_indices[i]];
            if (pub->pq.len > 0 && can_send_publish(b, pub, false)) ready_now = true;
        }
        for (unsigned i = 0; i < b->n_large_pubs && !ready_now; i++) {
            struct conn *pub = &b->conns[b->large_pub_indices[i]];
            if (pub->pq.len > 0 && can_send_publish(b, pub, true)) ready_now = true;
        }
        int64_t timeout_ns = 0;
        if (!ready_now) {
            uint64_t deadline = end_ns;
            if (!meas_started && meas_start < deadline) deadline = meas_start;
            if (b->n_fast_pubs > 0 && fast_next < b->fast_warmup_count + b->fast_meas_count) {
                uint64_t s = stream_slot_ns(fast_next, b->fast_warmup_count, b->rate_fast, warmup_start, meas_start);
                if (s < deadline) deadline = s;
            }
            if (b->n_large_pubs > 0 && large_next < b->large_warmup_count + b->large_meas_count) {
                uint64_t s = stream_slot_ns(large_next, b->large_warmup_count, b->rate_large, warmup_start, meas_start);
                if (s < deadline) deadline = s;
            }
            for (unsigned i = 0; i < b->n_churn; i++) {
                struct conn *c = &b->conns[b->churn_indices[i]];
                if (c->churn_phase == 0 && c->next_churn_ns < deadline) deadline = c->next_churn_ns;
            }
            uint64_t ping_dl = next_idle_ping_deadline(b);
            if (ping_dl < deadline) deadline = ping_dl;
            timeout_ns = (deadline > now) ? (int64_t)(deadline - now) : 0;
            if (hook && timeout_ns > (int64_t)(NS_PER_MS / 2)) timeout_ns = (int64_t)(NS_PER_MS / 2);
        }
        poll_once_ns(b, timeout_ns);
    }

    finalize_stream_tail(b, b->fast_pub_indices, b->n_fast_pubs, fast_next,
                         b->fast_warmup_count, b->fast_meas_count, false);
    finalize_stream_tail(b, b->large_pub_indices, b->n_large_pubs, large_next,
                         b->large_warmup_count, b->large_meas_count, true);

    for (unsigned i = 0; i < b->n_churn; i++) {
        close_conn(b, &b->conns[b->churn_indices[i]], false);
    }

    uint64_t drain_ms = b->drain_ms ? b->drain_ms : 2500ULL;
    uint64_t drain_end = now_ns() + drain_ms * NS_PER_MS;
    uint64_t last_progress = now_ns();
    uint64_t prev_tot = 0;
    for (;;) {
        uint64_t now = now_ns();
        if (hook) hook(hook_ctx, now);
        step_idle_pings(b, now, true);
        uint64_t cur_tot = b->acked_ok_fast + b->acked_refused_fast + b->delivered_fast +
                           b->acked_ok_large + b->acked_refused_large + b->delivered_large;
        if (cur_tot != prev_tot) {
            prev_tot = cur_tot;
            last_progress = now;
        }
        bool acks_done = (b->qos == 0) ||
                         (b->acked_ok_fast + b->acked_refused_fast >= b->submitted_fast &&
                          b->acked_ok_large + b->acked_refused_large >= b->submitted_large);
        bool delivs_done = (b->delivered_fast >= b->expected_submitted_fast_deliveries &&
                            b->delivered_large >= b->expected_submitted_large_deliveries);
        if (acks_done && delivs_done) break;
        if (now >= drain_end) break;
        uint64_t q0_quiet = hook ? (20ULL * NS_PER_MS) : (250ULL * NS_PER_MS);
        if (b->qos == 0 && (now - last_progress) > q0_quiet) break;

        uint64_t dl = now + (hook ? (NS_PER_MS / 2) : (5ULL * NS_PER_MS));
        uint64_t ping_dl = next_idle_ping_deadline(b);
        if (ping_dl < dl) dl = ping_dl;
        if (drain_end < dl) dl = drain_end;
        poll_once_ns(b, (dl > now) ? (int64_t)(dl - now) : 0);
    }

    uint64_t gen_cpu_drain_end = proc_cpu_ns();
    if (!meas_started) {
        meas_wall_start = meas_start;
        gen_cpu_start = gen_cpu_drain_end;
    }
    sync_emit(b->sync_fd, "DRAIN_END\n");

    double dur_s = (double)b->duration_ms / 1000.0;
    double wall_win_s = (meas_wall_end > meas_wall_start)
                            ? (double)(meas_wall_end - meas_wall_start) / 1e9
                            : dur_s;
    double gen_cpu_win_s = (double)(gen_cpu_win_end - gen_cpu_start) / 1e9;
    double gen_cpu_steady_s = (double)(gen_cpu_drain_end - gen_cpu_start) / 1e9;
    double gen_cpu_util = (wall_win_s > 0.0) ? (gen_cpu_win_s / wall_win_s) : 0.0;

    compute_summary(b, gen_cpu_win_s, gen_cpu_steady_s, gen_cpu_util, out_s);
}

/* ---------------- Broker-free real-loop socketpair self-tests ---------------- */

#define CHECK(cond, msg) do { \
    if (!(cond)) { \
        fprintf(stderr, "SELFTEST FAIL (%s:%d): %s\n", __FILE__, __LINE__, msg); \
        return 1; \
    } \
} while (0)

struct mfake_peer {
    int fd;
    enum conn_role role;
    unsigned group;
    uint8_t rbuf[65536];
    size_t rlen;
    uint16_t sub_pid;
};

struct delayed_ack {
    int fd;
    uint16_t pid;
    uint64_t due_ns;
};

struct mfake_broker {
    struct mfake_peer *peers;
    unsigned npeers;
    uint16_t advertise_rm;
    unsigned drop_every_n;
    unsigned dup_once_at;
    unsigned drop_once_at;
    uint64_t group0_ack_delay_ns; /* slows group 0 only to test NO cross-group diversion */
    bool saw_connect_rm_prop;
    uint64_t pub_seen;
    uint64_t group0_pubs_seen;
    uint64_t group1_pubs_seen;
    struct delayed_ack dacks[1024];
    size_t ndacks;
};

static void mfb_send(int fd, const uint8_t *buf, size_t len) {
    size_t off = 0;
    while (off < len) {
        ssize_t n = send(fd, buf + off, len - off, MSG_NOSIGNAL);
        if (n > 0) off += (size_t)n;
        else break;
    }
}

static void mfb_handle(struct mfake_broker *fb, struct mfake_peer *p,
                       uint8_t first, const uint8_t *body, size_t len, uint64_t now) {
    uint8_t ptype = first >> 4;
    if (ptype == 1) { /* CONNECT */
        /* Check if CONNECT properties contain 0x21 (Receive Maximum) */
        if (len >= 11 && body[10] > 0) {
            size_t plen = body[10];
            for (size_t i = 0; i < plen && 11 + i < len; i++) {
                if (body[11 + i] == 0x21) fb->saw_connect_rm_prop = true;
            }
        }
        uint8_t pkt[16];
        size_t pos = 0;
        pkt[pos++] = 0x20;
        if (fb->advertise_rm > 0) {
            pkt[pos++] = 6; pkt[pos++] = 0; pkt[pos++] = 0; pkt[pos++] = 3;
            pkt[pos++] = 0x21;
            pkt[pos++] = (uint8_t)(fb->advertise_rm >> 8);
            pkt[pos++] = (uint8_t)(fb->advertise_rm & 0xff);
        } else {
            pkt[pos++] = 3; pkt[pos++] = 0; pkt[pos++] = 0; pkt[pos++] = 0;
        }
        mfb_send(p->fd, pkt, pos);
    } else if (ptype == 8) { /* SUBSCRIBE */
        if (len < 2) return;
        uint8_t pkt[6] = {0x90, 4, body[0], body[1], 0, 1};
        mfb_send(p->fd, pkt, sizeof(pkt));
    } else if (ptype == 12) { /* PINGREQ */
        uint8_t pkt[2] = {0xd0, 0x00};
        mfb_send(p->fd, pkt, sizeof(pkt));
    } else if (ptype == 3) { /* PUBLISH */
        uint8_t qos = (first >> 1) & 3;
        if (len < 2) return;
        size_t tlen = ((size_t)body[0] << 8) | body[1];
        size_t pos = 2 + tlen;
        if (pos + (qos ? 2 : 0) + 1 > len) return;
        if (qos == 1) {
            uint16_t pid = ((uint16_t)body[pos] << 8) | body[pos + 1];
            if (p->group == 0 && fb->group0_ack_delay_ns > 0 && fb->ndacks < 1024) {
                fb->dacks[fb->ndacks++] = (struct delayed_ack){p->fd, pid, now + fb->group0_ack_delay_ns};
            } else {
                uint8_t ack[5] = {0x40, 3, (uint8_t)(pid >> 8), (uint8_t)(pid & 0xff), 0};
                mfb_send(p->fd, ack, sizeof(ack));
            }
        }
        fb->pub_seen++;
        if (p->group == 0) fb->group0_pubs_seen++;
        else if (p->group == 1) fb->group1_pubs_seen++;

        if (fb->drop_every_n > 0 && (fb->pub_seen % fb->drop_every_n) == 0) return;
        if (fb->drop_once_at > 0 && fb->pub_seen == fb->drop_once_at) return;

        /* Fan-out to all non-paused subscribers in the same group */
        for (unsigned i = 0; i < fb->npeers; i++) {
            struct mfake_peer *sub = &fb->peers[i];
            if ((sub->role != ROLE_SUB_FAST && sub->role != ROLE_SUB_SLOW) || sub->group != p->group) {
                continue;
            }
            if (sub->role == ROLE_SUB_SLOW) continue; /* paused reader */
            uint8_t fwd[4096];
            size_t hp = 0;
            fwd[hp++] = first;
            hp += encode_varint(fwd + hp, len);
            if (hp + len <= sizeof(fwd)) {
                memcpy(fwd + hp, body, len);
                if (qos == 1) {
                    uint16_t spid = ++sub->sub_pid;
                    if (spid == 0) spid = ++sub->sub_pid;
                    fwd[hp + 2 + tlen] = (uint8_t)(spid >> 8);
                    fwd[hp + 2 + tlen + 1] = (uint8_t)(spid & 0xff);
                }
                mfb_send(sub->fd, fwd, hp + len);
                if (fb->dup_once_at > 0 && fb->pub_seen == fb->dup_once_at) {
                    if (qos == 1) {
                        uint16_t spid2 = ++sub->sub_pid;
                        if (spid2 == 0) spid2 = ++sub->sub_pid;
                        fwd[hp + 2 + tlen] = (uint8_t)(spid2 >> 8);
                        fwd[hp + 2 + tlen + 1] = (uint8_t)(spid2 & 0xff);
                    }
                    mfb_send(sub->fd, fwd, hp + len);
                }
            }
        }
    }
}

static void mfb_step(void *ctx, uint64_t now) {
    struct mfake_broker *fb = ctx;
    size_t w = 0;
    for (size_t i = 0; i < fb->ndacks; i++) {
        if (fb->dacks[i].due_ns <= now) {
            uint8_t ack[5] = {0x40, 3, (uint8_t)(fb->dacks[i].pid >> 8), (uint8_t)(fb->dacks[i].pid & 0xff), 0};
            mfb_send(fb->dacks[i].fd, ack, sizeof(ack));
        } else {
            fb->dacks[w++] = fb->dacks[i];
        }
    }
    fb->ndacks = w;

    for (unsigned i = 0; i < fb->npeers; i++) {
        struct mfake_peer *p = &fb->peers[i];
        if (p->fd < 0) continue;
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
                mfb_handle(fb, p, first, p->rbuf + pos, rem, now);
                off = pos + rem;
            }
            if (off > 0) {
                if (off < p->rlen) memmove(p->rbuf, p->rbuf + off, p->rlen - off);
                p->rlen -= off;
            }
        }
    }
}

static int run_matrix_socketpair_case(unsigned groups, unsigned pubs_per_group,
                                      unsigned subs_per_group, unsigned slow_subs,
                                      unsigned qos, uint64_t rate_fast,
                                      uint64_t warmup_ms, uint64_t duration_ms, uint64_t drain_ms,
                                      unsigned send_window, bool send_connect_rm,
                                      uint16_t advertise_rm, unsigned drop_every_n,
                                      unsigned drop_once_at, unsigned dup_once_at,
                                      uint64_t group0_ack_delay_ns,
                                      struct bench **out_b, struct matrix_summary *out_s,
                                      struct mfake_broker *out_fb, char *sync_out, size_t sync_cap) {
    struct bench *b = calloc(1, sizeof(*b));
    if (!b) die("calloc sp matrix");
    b->epfd = epoll_create1(0);
    if (b->epfd < 0) die("epoll_create1");
    b->groups = groups;
    b->pubs_per_group = pubs_per_group;
    b->subs_per_group = subs_per_group;
    b->slow_subs = slow_subs;
    b->qos = qos;
    b->payload_size = 64;
    b->large_payload_size = 64;
    b->send_window = send_window;
    b->large_window = 4;
    b->send_connect_rm = send_connect_rm;
    b->max_wbuf_fast = 256 * 1024;
    b->max_wbuf_large = 256 * 1024;
    b->rate_fast = rate_fast;
    b->warmup_ms = warmup_ms;
    b->duration_ms = duration_ms;
    b->drain_ms = drain_ms;
    b->keepalive_s = 30;
    b->late_threshold_ns = NS_PER_MS;
    b->max_gen_util = 0.70;
    b->max_lag_ms = 15.0; /* in-process fake broker shares thread on loaded hosts */
    b->min_submit_ratio = 0.99;
    b->max_qos0_loss_pct = 0.0;

    int sync_pipe[2] = {-1, -1};
    if (sync_out && pipe(sync_pipe) == 0) b->sync_fd = sync_pipe[1];
    else b->sync_fd = -1;

    b->conns_cap = groups * (pubs_per_group + subs_per_group);
    b->conns = calloc(b->conns_cap, sizeof(*b->conns));
    b->fast_pub_indices = calloc(groups * pubs_per_group + 1, sizeof(unsigned));
    b->payload_fast = calloc(1, b->payload_size);
    b->payload_large = calloc(1, b->large_payload_size);

    struct mfake_broker fb = {
        .peers = calloc(b->conns_cap, sizeof(struct mfake_peer)),
        .npeers = 0,
        .advertise_rm = advertise_rm,
        .drop_every_n = drop_every_n,
        .dup_once_at = dup_once_at,
        .drop_once_at = drop_once_at,
        .group0_ack_delay_ns = group0_ack_delay_ns,
    };

    for (unsigned g = 0; g < groups; g++) {
        for (unsigned s = 0; s < subs_per_group; s++) {
            int sv[2];
            if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sv) != 0) die("socketpair");
            struct conn *c = &b->conns[b->nconns];
            c->idx = b->nconns++;
            c->group = g;
            c->role = (g == 0 && s < slow_subs) ? ROLE_SUB_SLOW : ROLE_SUB_FAST;
            snprintf(c->client_id, sizeof(c->client_id), "sub-g%u-s%u", g, s);
            snprintf(c->topic, sizeof(c->topic), "bench/g%u", g);
            c->topic_len = strlen(c->topic);
            fb.peers[fb.npeers++] = (struct mfake_peer){.fd = sv[1], .role = c->role, .group = g};
            attach_conn_fd(b, c, sv[0]);
            send_connect(b, c);
            update_epoll(b, c);
        }
        for (unsigned p = 0; p < pubs_per_group; p++) {
            int sv[2];
            if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sv) != 0) die("socketpair");
            struct conn *c = &b->conns[b->nconns];
            c->idx = b->nconns++;
            c->group = g;
            c->role = ROLE_PUB_FAST;
            c->max_inflight = send_window;
            c->pid_meta = calloc(65536, sizeof(*c->pid_meta));
            snprintf(c->client_id, sizeof(c->client_id), "pub-g%u-p%u", g, p);
            snprintf(c->topic, sizeof(c->topic), "bench/g%u", g);
            c->topic_len = strlen(c->topic);
            b->fast_pub_indices[b->n_fast_pubs++] = c->idx;
            fb.peers[fb.npeers++] = (struct mfake_peer){.fd = sv[1], .role = c->role, .group = g};
            attach_conn_fd(b, c, sv[0]);
            send_connect(b, c);
            update_epoll(b, c);
        }
    }

    run_matrix_engine(b, 2ULL * NS_PER_MS, mfb_step, &fb, out_s);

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
    fb.peers = NULL;
    if (out_fb) *out_fb = fb;
    *out_b = b;
    return 0;
}

static int run_selftest(void) {
    /* 1. Nearest-rank quantile & +inf undelivered math */
    {
        size_t n = 10000;
        uint64_t *arr = malloc(n * sizeof(uint64_t));
        CHECK(arr != NULL, "alloc q");
        for (size_t i = 0; i < n; i++) arr[i] = (uint64_t)(i + 1) * NS_PER_MS;
        double qi[4];
        fill_quantiles_with_inf(arr, 9500, 10000, qi);
        CHECK(abs_d(qi[0] - 5000.0) < 1e-6 && abs_d(qi[1] - 9500.0) < 1e-6, "p50/p95 finite");
        CHECK(qi[2] < 0.0 && qi[3] < 0.0, "5% drop forces p99/p99.9 to +inf");
        free(arr);
    }

    /* 2. Real-loop socketpair multi-group (2 groups) + slow sub (group 0) + RM clamp + 3 markers + warm-up */
    {
        struct bench *b = NULL;
        struct matrix_summary s;
        struct mfake_broker fb;
        char markers[128] = {0};
        /* Group 0: 1 fast + 1 slow sub; Group 1: 2 fast subs; 100 msgs -> 50*1 + 50*2 = 150 expected fast delivs */
        run_matrix_socketpair_case(2, 1, 2, 1, 1, 1000, 30, 100, 150, 64, true,
                                   10, 0, 0, 0, 0, &b, &s, &fb, markers, sizeof(markers));
        CHECK(fb.saw_connect_rm_prop, "default v2 CONNECT includes Receive Maximum property");
        CHECK(s.broker_receive_maximum == 10 && s.effective_window_min == 10 && s.effective_window_max == 10,
              "matrix effective window clamped to CONNACK RM=10");
        CHECK(strcmp(markers, "MEAS_START\nMEAS_END\nDRAIN_END\n") == 0, "exact 3-marker sync");
        CHECK(b->scheduled_fast == 100 && b->submitted_fast == 100, "all 100 submitted");
        CHECK(b->expected_fast_deliveries == 150 && b->delivered_fast == 150,
              "exact per-group slow-sub expected & delivered count (50*1 + 50*2)");
        CHECK(s.unclassified_fast == 0 && !s.flag_accounting_error, "falsifiable accounting exact");
        CHECK(s.valid, "healthy multi-group + slow-sub run valid");
        bench_free(b);
    }

    /* 3. Per-group schedule isolation: slowing group 0 MUST NOT divert slots to group 1 */
    {
        struct bench *b = NULL;
        struct matrix_summary s;
        struct mfake_broker fb;
        /* Window=2, group0 ACK delay=25ms -> group 0 throttles heavily; group 1 must stay <= 50 pubs (no diversion!) */
        run_matrix_socketpair_case(2, 1, 2, 1, 1, 1000, 0, 100, 150, 2, true,
                                   2, 0, 0, 0, 25ULL * NS_PER_MS, &b, &s, &fb, NULL, 0);
        CHECK(fb.group1_pubs_seen <= 50, "group 1 never receives diverted group 0 traffic");
        CHECK(fb.group0_pubs_seen < 25, "group 0 throttled by its own full window");
        CHECK(b->dropped_by_window_fast > 25 && s.unclassified_fast == 0,
              "group 0 window drops explicitly classified");
        CHECK(s.shortfall_fast_pct > 15.0 && abs_d(s.submit_loss_fast_pct) < 1e-6,
              "shortfall_fast_pct exposes group 0 backlog while submit_loss is 0");
        CHECK(s.flag_dropped_by_window && s.flag_under_submitted && !s.valid, "invalidated cleanly");
        bench_free(b);
    }

    /* 4. Real-loop socketpair QoS 0 with 5% drop -> INVALID & CO-free p99/p99.9 == +inf */
    {
        struct bench *b = NULL;
        struct matrix_summary s;
        run_matrix_socketpair_case(1, 1, 2, 0, 0, 2000, 0, 100, 60, 64, true,
                                   0, 20, 0, 0, 0, &b, &s, NULL, NULL, 0);
        CHECK(b->scheduled_fast == 200 && b->expected_fast_deliveries == 400, "1x2 scheduled expected=400");
        CHECK(b->delivered_fast == 380 && s.undelivered_fast == 20, "5% QoS 0 drop exact");
        CHECK(abs_d(s.shortfall_fast_pct - 5.0) < 0.1, "shortfall_fast_pct == 5%");
        CHECK(s.deliv_fast_ms[2] < 0.0 && s.deliv_fast_ms[3] < 0.0, "QoS 0 drop forces p99/p99.9 to +inf");
        CHECK(s.flag_delivery_incomplete && !s.valid, "QoS 0 loss invalidates run");
        bench_free(b);
    }

    /* 5. Real-loop duplicate redelivery CANNOT hide a dropped message (bitset dedup) */
    {
        struct bench *b = NULL;
        struct matrix_summary s;
        /* Drop publish #10, duplicate publish #20 -> delivered must be expected-1 (NOT expected!) */
        run_matrix_socketpair_case(1, 1, 1, 0, 1, 1000, 0, 50, 80, 64, true,
                                   64, 0, 10, 20, 0, &b, &s, NULL, NULL, 0);
        CHECK(b->delivered_fast == 49, "duplicate did NOT mask lost publish #10");
        CHECK(b->duplicates_fast == 1, "duplicate detected by per-subscriber bitset");
        CHECK(s.flag_duplicates && s.flag_delivery_incomplete && !s.valid,
              "both duplicates and delivery_incomplete flagged");
        bench_free(b);
    }

    /* 6. --no-connect-rm (compat-0050) omits Receive Maximum property in CONNECT */
    {
        struct bench *b = NULL;
        struct matrix_summary s;
        struct mfake_broker fb;
        run_matrix_socketpair_case(1, 1, 1, 0, 1, 500, 0, 40, 80, 8, false,
                                   0, 0, 0, 0, 0, &b, &s, &fb, NULL, 0);
        CHECK(!fb.saw_connect_rm_prop, "--no-connect-rm omits 0x21 from CONNECT");
        CHECK(s.effective_window_min == 8 && s.broker_receive_maximum == 0, "compat window=8 preserved");
        CHECK(s.valid, "compat-0050 healthy run valid");
        bench_free(b);
    }

    /* 7. Real epoll_pwait2 nanosecond pacing (no busy-spin) */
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
        CHECK((double)(cpu1 - cpu0) / (double)(wall ? wall : 1) < 0.25, "no busy-spin");
        bench_free(b);
    }

    printf("{\"selftest\":\"pass\",\"suite\":\"arm64_matrix_bench\",\"tests\":7}\n");
    return 0;
}

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    if (argc >= 2 && strcmp(argv[1], "--selftest") == 0) {
        return run_selftest();
    }

    const char *host = "127.0.0.1";
    int port = 1883;
    struct bench *b = calloc(1, sizeof(*b));
    if (!b) die("calloc bench");
    b->epfd = -1;
    b->groups = 1;
    b->pubs_per_group = 1;
    b->subs_per_group = 1;
    b->qos = 1;
    b->payload_size = 256;
    b->large_payload_size = 65536;
    b->send_window = 64;
    b->large_window = 0; /* 0 = auto min(send_window, 16) */
    b->send_connect_rm = true;
    b->rate_fast = 20000;
    b->rate_large = 500;
    b->warmup_ms = 0;
    b->duration_ms = 2000;
    b->keepalive_s = 30;
    b->sync_fd = -1;
    double late_ms = 1.0;
    b->max_gen_util = 0.70;
    b->max_lag_ms = 2.0;
    b->min_submit_ratio = 0.99;
    b->max_qos0_loss_pct = 0.0;

    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--host") && i + 1 < argc) host = argv[++i];
        else if (!strcmp(argv[i], "--port") && i + 1 < argc) port = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--groups") && i + 1 < argc) b->groups = (unsigned)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--pubs-per-group") && i + 1 < argc) b->pubs_per_group = (unsigned)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--subs-per-group") && i + 1 < argc) b->subs_per_group = (unsigned)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--slow-subs") && i + 1 < argc) b->slow_subs = (unsigned)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--large-pairs") && i + 1 < argc) b->large_pairs = (unsigned)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--churners") && i + 1 < argc) b->churners = (unsigned)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--idle-conns") && i + 1 < argc) b->idle_conns = (unsigned)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--keepalive") && i + 1 < argc) b->keepalive_s = (unsigned)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--qos") && i + 1 < argc) b->qos = (unsigned)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--payload") && i + 1 < argc) b->payload_size = (unsigned)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--large-payload") && i + 1 < argc) b->large_payload_size = (unsigned)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--window") && i + 1 < argc) b->send_window = (unsigned)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--large-window") && i + 1 < argc) b->large_window = (unsigned)atoi(argv[++i]);
        else if (!strcmp(argv[i], "--no-connect-rm")) b->send_connect_rm = false;
        else if (!strcmp(argv[i], "--rate") && i + 1 < argc) b->rate_fast = (uint64_t)atoll(argv[++i]);
        else if (!strcmp(argv[i], "--large-rate") && i + 1 < argc) b->rate_large = (uint64_t)atoll(argv[++i]);
        else if (!strcmp(argv[i], "--warmup-ms") && i + 1 < argc) b->warmup_ms = (uint64_t)atoll(argv[++i]);
        else if (!strcmp(argv[i], "--duration-ms") && i + 1 < argc) b->duration_ms = (uint64_t)atoll(argv[++i]);
        else if (!strcmp(argv[i], "--sync-fd") && i + 1 < argc) b->sync_fd = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--late-ms") && i + 1 < argc) late_ms = atof(argv[++i]);
        else if (!strcmp(argv[i], "--max-gen-util") && i + 1 < argc) b->max_gen_util = atof(argv[++i]);
        else if (!strcmp(argv[i], "--max-lag-ms") && i + 1 < argc) b->max_lag_ms = atof(argv[++i]);
        else if (!strcmp(argv[i], "--min-submit-ratio") && i + 1 < argc) b->min_submit_ratio = atof(argv[++i]);
        else if (!strcmp(argv[i], "--max-qos0-loss-pct") && i + 1 < argc) b->max_qos0_loss_pct = atof(argv[++i]);
        else {
            fprintf(stderr, "unknown option: %s\n", argv[i]);
            bench_free(b);
            return 2;
        }
    }

    if (b->payload_size < 32 || b->large_payload_size < 32 || b->duration_ms == 0 ||
        b->send_window == 0 || b->idle_conns > MAX_IDLE_CONNS) {
        die("invalid args");
    }
    if (b->large_window == 0) b->large_window = (b->send_window < 16) ? b->send_window : 16;
    if (b->keepalive_s < 1) b->keepalive_s = 1;
    if (b->keepalive_s > 65535) b->keepalive_s = 65535;
    b->late_threshold_ns = (uint64_t)(late_ms * 1e6);
    b->max_wbuf_fast = (4ULL * (b->payload_size + 128ULL) > 256ULL * 1024ULL)
                           ? (size_t)(4ULL * (b->payload_size + 128ULL))
                           : (256ULL * 1024ULL);
    b->max_wbuf_large = (4ULL * (b->large_payload_size + 128ULL) > 512ULL * 1024ULL)
                            ? (size_t)(4ULL * (b->large_payload_size + 128ULL))
                            : (512ULL * 1024ULL);

    b->epfd = epoll_create1(0);
    if (b->epfd < 0) die("epoll_create1");
    b->addr.sin_family = AF_INET;
    b->addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, host, &b->addr.sin_addr) != 1) die("inet_pton");

    b->conns_cap = b->groups * (b->pubs_per_group + b->subs_per_group) +
                   2 * b->large_pairs + b->churners + b->idle_conns;
    if (b->conns_cap == 0) die("zero connections");
    b->conns = calloc(b->conns_cap, sizeof(*b->conns));
    b->fast_pub_indices = calloc(b->groups * b->pubs_per_group + 1, sizeof(unsigned));
    b->large_pub_indices = calloc(b->large_pairs + 1, sizeof(unsigned));
    b->churn_indices = calloc(b->churners + 1, sizeof(unsigned));
    b->payload_fast = malloc(b->payload_size);
    b->payload_large = malloc(b->large_payload_size);
    if (!b->conns || !b->fast_pub_indices || !b->large_pub_indices ||
        !b->churn_indices || !b->payload_fast || !b->payload_large) {
        die("alloc matrix buffers");
    }
    memset(b->payload_fast, 'F', b->payload_size);
    memset(b->payload_large, 'L', b->large_payload_size);

    for (unsigned g = 0; g < b->groups; g++) {
        for (unsigned s = 0; s < b->subs_per_group; s++) {
            struct conn *c = &b->conns[b->nconns];
            c->fd = -1;
            c->idx = b->nconns++;
            c->group = g;
            c->role = (g == 0 && s < b->slow_subs) ? ROLE_SUB_SLOW : ROLE_SUB_FAST;
            snprintf(c->client_id, sizeof(c->client_id), "sub-g%u-s%u", g, s);
            snprintf(c->topic, sizeof(c->topic), "bench/g%u", g);
            c->topic_len = strlen(c->topic);
            open_nonblocking_socket(b, c);
            send_connect(b, c);
            update_epoll(b, c);
        }
        for (unsigned p = 0; p < b->pubs_per_group; p++) {
            struct conn *c = &b->conns[b->nconns];
            c->fd = -1;
            c->idx = b->nconns++;
            c->group = g;
            c->role = ROLE_PUB_FAST;
            c->max_inflight = b->send_window;
            c->pid_meta = calloc(65536, sizeof(*c->pid_meta));
            if (!c->pid_meta) die("calloc pid_meta");
            snprintf(c->client_id, sizeof(c->client_id), "pub-g%u-p%u", g, p);
            snprintf(c->topic, sizeof(c->topic), "bench/g%u", g);
            c->topic_len = strlen(c->topic);
            b->fast_pub_indices[b->n_fast_pubs++] = c->idx;
            open_nonblocking_socket(b, c);
            send_connect(b, c);
            update_epoll(b, c);
        }
    }

    for (unsigned lp = 0; lp < b->large_pairs; lp++) {
        struct conn *sub = &b->conns[b->nconns];
        sub->fd = -1;
        sub->idx = b->nconns++;
        sub->role = ROLE_SUB_LARGE;
        snprintf(sub->client_id, sizeof(sub->client_id), "lsub-%u", lp);
        snprintf(sub->topic, sizeof(sub->topic), "bench/large/%u", lp);
        sub->topic_len = strlen(sub->topic);
        open_nonblocking_socket(b, sub);
        send_connect(b, sub);
        update_epoll(b, sub);

        struct conn *pub = &b->conns[b->nconns];
        pub->fd = -1;
        pub->idx = b->nconns++;
        pub->role = ROLE_PUB_LARGE;
        pub->max_inflight = b->large_window;
        pub->pid_meta = calloc(65536, sizeof(*pub->pid_meta));
        if (!pub->pid_meta) die("calloc pid_meta large");
        snprintf(pub->client_id, sizeof(pub->client_id), "lpub-%u", lp);
        snprintf(pub->topic, sizeof(pub->topic), "bench/large/%u", lp);
        pub->topic_len = strlen(pub->topic);
        b->large_pub_indices[b->n_large_pubs++] = pub->idx;
        open_nonblocking_socket(b, pub);
        send_connect(b, pub);
        update_epoll(b, pub);
    }

    for (unsigned ch = 0; ch < b->churners; ch++) {
        struct conn *c = &b->conns[b->nconns];
        c->fd = -1;
        c->idx = b->nconns++;
        c->role = ROLE_CHURN;
        c->group = ch;
        b->churn_indices[b->n_churn++] = c->idx;
    }

    b->idle_start_idx = b->nconns;
    for (unsigned k = 0; k < b->idle_conns; k++) {
        struct conn *c = &b->conns[b->nconns];
        c->fd = -1;
        c->idx = b->nconns++;
        c->role = ROLE_IDLE;
        c->group = k;
        snprintf(c->client_id, sizeof(c->client_id), "idle-%u", k);
        open_nonblocking_socket(b, c);
        send_connect(b, c);
        update_epoll(b, c);
        if ((k & 31) == 31) poll_once_ns(b, NS_PER_MS);
    }

    struct matrix_summary s;
    run_matrix_engine(b, 20ULL * NS_PER_MS, NULL, NULL, &s);

    printf("{\"schema_version\":%u,\"groups\":%u,\"pubs_per_group\":%u,\"subs_per_group\":%u,"
           "\"slow_subs\":%u,\"large_pairs\":%u,\"churners\":%u,"
           "\"idle_conns\":%u,\"keepalive_s\":%u,\"qos\":%u,"
           "\"requested_window\":%u,\"window\":%u,\"requested_large_window\":%u,"
           "\"effective_window_min\":%u,\"effective_window_max\":%u,"
           "\"effective_large_window_min\":%u,\"effective_large_window_max\":%u,"
           "\"connect_receive_maximum\":",
           SCHEMA_VERSION, b->groups, b->pubs_per_group, b->subs_per_group,
           b->slow_subs, b->large_pairs, b->churners,
           b->idle_conns, b->keepalive_s, b->qos,
           b->send_window, b->send_window, b->large_window,
           s.effective_window_min, s.effective_window_max,
           s.effective_large_window_min, s.effective_large_window_max);
    if (b->send_connect_rm) printf("%u", b->send_window);
    else fputs("null", stdout);
    fputs(",\"broker_receive_maximum\":", stdout);
    if (s.broker_receive_maximum > 0) printf("%u", s.broker_receive_maximum);
    else fputs("null", stdout);
    printf(",\"warmup_ms\":%" PRIu64 ",\"duration_ms\":%" PRIu64 ",\"max_qos0_loss_pct\":%.3f,"
           "\"scheduled_fast\":%" PRIu64 ",\"submitted_fast\":%" PRIu64 ","
           "\"submitted_late_fast\":%" PRIu64 ",\"dropped_by_window_fast\":%" PRIu64 ","
           "\"dropped_by_wbuf_fast\":%" PRIu64 ",\"dropped_failed_fast\":%" PRIu64 ","
           "\"unreached_at_end_fast\":%" PRIu64 ",\"unclassified_fast\":%" PRIu64 ","
           "\"warmup_submitted_fast\":%" PRIu64 ",\"warmup_delivered_fast\":%" PRIu64 ","
           "\"warmup_dropped_by_window_fast\":%" PRIu64 ","
           "\"acked_ok_fast\":%" PRIu64 ",\"acked_refused_fast\":%" PRIu64 ","
           "\"refused_0x80\":%" PRIu64 ",\"refused_0x97\":%" PRIu64 ",\"refused_other\":%" PRIu64 ","
           "\"expected_fast_deliveries\":%" PRIu64 ",\"expected_submitted_fast_deliveries\":%" PRIu64 ","
           "\"delivered_fast\":%" PRIu64 ",\"undelivered_fast\":%" PRIu64 ","
           "\"duplicates_fast\":%" PRIu64 ",\"duplicates_large\":%" PRIu64 ","
           "\"window_deliveries\":%" PRIu64 ",\"window_deliveries_fast\":%" PRIu64 ","
           "\"window_deliveries_large\":%" PRIu64 ","
           "\"pub_mps\":%.1f,\"deliv_fast_mps\":%.1f,"
           "\"shortfall_fast_pct\":%.3f,\"submit_loss_fast_pct\":%.3f,"
           "\"scheduled_large\":%" PRIu64 ",\"submitted_large\":%" PRIu64 ","
           "\"submitted_late_large\":%" PRIu64 ",\"dropped_by_window_large\":%" PRIu64 ","
           "\"dropped_by_wbuf_large\":%" PRIu64 ",\"dropped_failed_large\":%" PRIu64 ","
           "\"unreached_at_end_large\":%" PRIu64 ",\"unclassified_large\":%" PRIu64 ","
           "\"acked_ok_large\":%" PRIu64 ",\"acked_refused_large\":%" PRIu64 ","
           "\"delivered_large\":%" PRIu64 ",\"delivered_slow\":%" PRIu64 ","
           "\"churn_completed\":%" PRIu64 ",\"disconnects_fast\":%" PRIu64 ","
           "\"disconnects_slow\":%" PRIu64 ",\"invalid\":%" PRIu64 ",\"stray_ack\":%" PRIu64 ","
           "\"idle_pings_sent\":%" PRIu64 ",\"idle_pings_recv\":%" PRIu64 ","
           "\"idle_ping_timeouts\":%" PRIu64 ",\"idle_disconnects\":%" PRIu64 ",",
           b->warmup_ms, b->duration_ms, b->max_qos0_loss_pct,
           b->scheduled_fast, b->submitted_fast,
           b->submitted_late_fast, b->dropped_by_window_fast,
           b->dropped_by_wbuf_fast, b->dropped_failed_fast,
           b->unreached_at_end_fast, s.unclassified_fast,
           b->warmup_submitted_fast, b->warmup_delivered_fast, b->warmup_dropped_by_window_fast,
           b->acked_ok_fast, b->acked_refused_fast,
           b->refused_0x80, b->refused_0x97, b->refused_other,
           b->expected_fast_deliveries, b->expected_submitted_fast_deliveries,
           b->delivered_fast, s.undelivered_fast,
           b->duplicates_fast, b->duplicates_large,
           b->window_deliveries_fast + b->window_deliveries_large,
           b->window_deliveries_fast, b->window_deliveries_large,
           s.pub_mps, s.deliv_fast_mps,
           s.shortfall_fast_pct, s.submit_loss_fast_pct,
           b->scheduled_large, b->submitted_large,
           b->submitted_late_large, b->dropped_by_window_large,
           b->dropped_by_wbuf_large, b->dropped_failed_large,
           b->unreached_at_end_large, s.unclassified_large,
           b->acked_ok_large, b->acked_refused_large,
           b->delivered_large, b->delivered_slow,
           b->churn_completed, b->disconnects_fast,
           b->disconnects_slow, b->invalid, b->stray_ack,
           b->idle_pings_sent, b->idle_pings_recv,
           b->idle_ping_timeouts, b->idle_disconnects);
    fputs("\"deliv_fast_ms\":", stdout); print_lat4_json(s.deliv_fast_ms);
    fputs(",\"deliv_fast_submit_ms\":", stdout); print_lat4_json(s.deliv_fast_submit_ms);
    fputs(",\"ack_fast_ms\":", stdout); print_lat4_json(s.ack_fast_ms);
    fputs(",\"ack_fast_submit_ms\":", stdout); print_lat4_json(s.ack_fast_submit_ms);
    fputs(",\"schedule_lag_ms\":", stdout); print_lat4_json(s.schedule_lag_ms);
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
           s.schedule_lag_max_ms,
           s.generator_cpu_window_s, s.generator_cpu_steady_s,
           s.generator_cpu_util,
           s.valid ? "true" : "false",
           s.flag_generator_saturated ? "true" : "false",
           s.flag_schedule_lag_exceeded ? "true" : "false",
           s.flag_under_submitted ? "true" : "false",
           s.flag_dropped_by_window ? "true" : "false",
           s.flag_dropped_by_wbuf ? "true" : "false",
           s.flag_delivery_incomplete ? "true" : "false",
           s.flag_duplicates ? "true" : "false",
           s.flag_refusals ? "true" : "false",
           s.flag_disconnects ? "true" : "false",
           s.flag_invalid_packets ? "true" : "false",
           s.flag_idle_ping_missed ? "true" : "false",
           s.flag_accounting_error ? "true" : "false");
    print_invalid_reasons_json(&s);
    printf("}\n");

    for (unsigned i = 0; i < b->nconns; i++) {
        struct conn *c = &b->conns[i];
        if (c->fd >= 0 && !c->failed) {
            send_disconnect(c);
            flush_conn(b, c);
        }
    }
    bench_free(b);
    return 0;
}
