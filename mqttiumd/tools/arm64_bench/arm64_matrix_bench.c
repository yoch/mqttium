/* Adversarial & balanced ARM64 MQTT 5 load driver (epoll, plain TCP).
 *
 * Measures scenarios beyond simple 1:1 pairs:
 *  - Fan-out (1:N and P:S per topic) in QoS 0 and QoS 1
 *  - Fan-in (N:1) in QoS 0 and QoS 1
 *  - Slow/stalled subscriber isolation (fast subscribers measured separately)
 *  - Concurrent unrelated session churn (connect -> subscribe -> close) during QoS 1
 *  - Mixed payload sizes (small 256B pairs alongside large 64 KiB pairs)
 *  - Idle keep-alive connections (--idle-conns, --keepalive)
 *
 * Open-loop schedule with zero silent skips, coordinated-omission-free latency
 * from scheduled_ns alongside from-submission latency at p50/p95/p99/p99.9,
 * epoll_pwait2 nanosecond pacing (no busy-spin), excluded warm-up (--warmup-ms),
 * steady-state sync pipe (--sync-fd), explicit run invalidation flags, and a
 * broker-free internal self-test (--selftest).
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

#define IO_BUF_SIZE 65536
#define MAX_IDLE_CONNS 65536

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

static void fill_quantiles(const uint64_t *sorted_ns, size_t n, double out[4]) {
    out[0] = quantile_u64_ms(sorted_ns, n, 500);
    out[1] = quantile_u64_ms(sorted_ns, n, 950);
    out[2] = quantile_u64_ms(sorted_ns, n, 990);
    out[3] = quantile_u64_ms(sorted_ns, n, 999);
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
        size_t ncap = q->cap ? q->cap * 2 : 512;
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
    bool read_paused; /* for slow/stalled consumer */

    uint16_t next_pid;
    unsigned inflight;
    unsigned max_inflight;
    struct pid_meta *pid_meta;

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
    int churn_phase; /* 0=disconnected, 1=connecting, 2=subscribing */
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
    size_t max_wbuf_fast;
    size_t max_wbuf_large;
    uint64_t rate_fast;
    uint64_t rate_large;
    uint64_t warmup_ms;
    uint64_t duration_ms;
    int sync_fd;

    /* Validation thresholds */
    uint64_t late_threshold_ns;
    double max_gen_util;
    double max_lag_ms;
    double min_submit_ratio;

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

    /* Schedule & accounting */
    uint64_t fast_warmup_count;
    uint64_t fast_meas_count;
    uint64_t large_warmup_count;
    uint64_t large_meas_count;

    uint64_t scheduled_fast;
    uint64_t submitted_fast;
    uint64_t submitted_late_fast;
    uint64_t dropped_by_window_fast;
    uint64_t dropped_failed_fast;

    uint64_t scheduled_large;
    uint64_t submitted_large;
    uint64_t submitted_late_large;
    uint64_t dropped_by_window_large;
    uint64_t dropped_failed_large;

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
    uint64_t window_deliveries_fast;
    uint64_t window_deliveries_large;
    uint64_t meas_window_start_ns;
    uint64_t meas_window_end_ns;
    bool meas_window_active;
    uint64_t expected_fast_deliveries;
    uint64_t expected_submitted_fast_deliveries;
    uint64_t expected_large_deliveries;
    uint64_t expected_submitted_large_deliveries;
    uint64_t disconnects_fast;
    uint64_t disconnects_slow;
    uint64_t invalid;
    uint64_t stray_ack;
    uint64_t churn_completed;

    /* Idle keep-alive O(1) ring */
    uint64_t ping_interval_ns;
    unsigned idle_ping_cursor;
    uint64_t idle_pings_sent;
    uint64_t idle_pings_recv;
    uint64_t idle_ping_timeouts;
    uint64_t idle_disconnects;

    /* Latency vectors (nanoseconds) */
    struct u64_vec lat_deliv_fast_co;
    struct u64_vec lat_deliv_fast_sub;
    struct u64_vec lat_ack_fast_co;
    struct u64_vec lat_ack_fast_sub;
    struct u64_vec lat_sched_lag;
    uint64_t max_sched_lag_ns;
};

struct matrix_summary {
    double deliv_fast_ms[4];
    double deliv_fast_submit_ms[4];
    double ack_fast_ms[4];
    double ack_fast_submit_ms[4];
    double schedule_lag_ms[4];
    double schedule_lag_max_ms;

    double pub_mps;
    double deliv_fast_mps;
    double loss_fast_pct;        /* shortfall vs scheduled expected deliveries */
    double submit_loss_fast_pct; /* loss vs submitted expected deliveries */
    double generator_cpu_window_s;
    double generator_cpu_steady_s;
    double generator_cpu_util;

    bool valid;
    bool flag_generator_saturated;
    bool flag_schedule_lag_exceeded;
    bool flag_under_submitted;
    bool flag_dropped_by_window;
    bool flag_delivery_incomplete;
    bool flag_refusals;
    bool flag_disconnects;
    bool flag_invalid_packets;
    bool flag_idle_ping_missed;
};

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
    body[p++] = 5;    /* MQTT 5 */
    body[p++] = 0x02; /* Clean Start */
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
    body[p++] = 0; /* properties */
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

static bool any_pub_ready(const struct bench *b, const unsigned *indices, unsigned n, bool is_large) {
    for (unsigned i = 0; i < n; i++) {
        if (can_send_publish(b, &b->conns[indices[i]], is_large)) return true;
    }
    return false;
}

static bool any_pub_alive(const struct bench *b, const unsigned *indices, unsigned n) {
    for (unsigned i = 0; i < n; i++) {
        const struct conn *c = &b->conns[indices[i]];
        if (c->fd >= 0 && c->connected && !c->failed) return true;
    }
    return false;
}

/* Payload header: bytes 0..7 = scheduled_ns, 8..15 = submitted_ns, 16 = flags (bit0=large, bit1=warmup) */
static bool send_publish(struct bench *b, struct conn *c, uint64_t scheduled_ns,
                         uint64_t submitted_ns, bool is_large, bool is_warmup) {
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
    tmpl[16] = (uint8_t)((is_large ? 1 : 0) | (is_warmup ? 2 : 0));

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
    hdr[p++] = 0; /* empty MQTT 5 properties */
    conn_append(c, hdr, p);
    conn_append(c, tmpl, plen);
    update_epoll(b, c);
    return true;
}

static void close_conn(struct bench *b, struct conn *c, bool count_disc) {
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
    return 0;
}

static void handle_packet(struct bench *b, struct conn *c, uint8_t hdr, const uint8_t *body, size_t len, uint64_t now) {
    uint8_t ptype = hdr & 0xf0;
    if (ptype == 0x20) { /* CONNACK */
        if (len < 2 || body[1] != 0) {
            b->invalid++;
            close_conn(b, c, true);
            return;
        }
        /* Parse Receive Maximum if announced in CONNACK properties */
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
        if (c->role == ROLE_SUB_FAST || c->role == ROLE_SUB_SLOW) {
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
            c->next_churn_ns = now + 2000000ULL;
        }
    } else if (ptype == 0x40) { /* PUBACK */
        if (len < 2) {
            b->invalid++;
            return;
        }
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
        if (pos + 17 <= len) {
            uint64_t sched_ns = 0, sub_ns = 0;
            memcpy(&sched_ns, body + pos, 8);
            memcpy(&sub_ns, body + pos + 8, 8);
            uint8_t flags = body[pos + 16];
            bool is_large = (flags & 1) != 0;
            bool is_warmup = (flags & 2) != 0;
            bool in_meas_win = b->meas_window_active &&
                               now >= b->meas_window_start_ns &&
                               (b->meas_window_end_ns == 0 || now <= b->meas_window_end_ns);
            if (in_meas_win && c->role != ROLE_SUB_SLOW) {
                if (is_large) b->window_deliveries_large++;
                else b->window_deliveries_fast++;
            }
            if (is_warmup) {
                if (!is_large && c->role != ROLE_SUB_SLOW) b->warmup_delivered_fast++;
                return;
            }
            if (c->role == ROLE_SUB_SLOW) {
                b->delivered_slow++;
            } else if (is_large) {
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

static void pump_io(struct bench *b, struct conn *c, uint32_t events, uint64_t now) {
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
            handle_packet(b, c, hdr, c->rbuf + pos, rlen, now);
            if (c->fd < 0) return;
            off = pos + rlen;
        }
        if (off > 0) {
            if (off < c->rlen) memmove(c->rbuf, c->rbuf + off, c->rlen - off);
            c->rlen -= off;
        }
    }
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
    uint64_t now = now_ns();
    for (int k = 0; k < nf; k++) {
        if (evs[k].data.ptr) pump_io(b, evs[k].data.ptr, evs[k].events, now);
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
    if (idx < warmup_count) {
        return warmup_start + (idx * NS_PER_SEC) / rate;
    }
    return meas_start + ((idx - warmup_count) * NS_PER_SEC) / rate;
}

static void enqueue_stream_due(struct bench *b, struct slot_q *q, uint64_t *next_idx,
                               uint64_t warmup_count, uint64_t meas_count, uint64_t rate,
                               uint64_t warmup_start, uint64_t meas_start, uint64_t end_ns,
                               uint64_t now, bool *warmup_flushed, bool is_large,
                               bool pubs_ready, bool pubs_alive) {
    uint64_t total = warmup_count + meas_count;
    if (!*warmup_flushed && now >= meas_start) {
        *warmup_flushed = true;
        while (q->len > 0 && sq_peek(q).is_warmup) {
            (void)sq_pop(q);
            if (!is_large) b->warmup_dropped_by_window_fast++;
        }
        if (*next_idx < warmup_count) {
            if (!is_large) b->warmup_dropped_by_window_fast += (warmup_count - *next_idx);
            *next_idx = warmup_count;
        }
    }
    if (rate == 0 || total == 0) return;
    while (*next_idx < total && now < end_ns) {
        uint64_t sched = stream_slot_ns(*next_idx, warmup_count, rate, warmup_start, meas_start);
        if (sched > now) break;
        bool is_wu = (*next_idx < warmup_count);
        (*next_idx)++;
        if (is_wu && now >= meas_start) {
            if (!is_large) b->warmup_dropped_by_window_fast++;
            continue;
        }
        if (!pubs_alive) {
            if (!is_wu) {
                if (is_large) b->dropped_failed_large++;
                else b->dropped_failed_fast++;
            }
            continue;
        }
        struct slot_item it = {
            .scheduled_ns = sched,
            .is_warmup = is_wu ? 1 : 0,
            .delayed_by_window = (q->len > 0 || !pubs_ready) ? 1 : 0,
        };
        sq_push(q, it);
    }
}

static void account_unsubmitted_tail(struct bench *b, struct slot_q *q, uint64_t next_idx,
                                     uint64_t warmup_count, uint64_t meas_count,
                                     bool is_large, bool pubs_alive) {
    uint64_t rem = 0;
    while (q->len > 0) {
        struct slot_item it = sq_pop(q);
        if (!it.is_warmup) rem++;
    }
    uint64_t total = warmup_count + meas_count;
    uint64_t start_m = (next_idx > warmup_count) ? next_idx : warmup_count;
    if (start_m < total) rem += (total - start_m);
    if (is_large) {
        if (pubs_alive) b->dropped_by_window_large += rem;
        else b->dropped_failed_large += rem;
    } else {
        if (pubs_alive) b->dropped_by_window_fast += rem;
        else b->dropped_failed_fast += rem;
    }
}

static uint64_t calc_expected_scheduled_fast(const struct bench *b) {
    if (b->n_fast_pubs == 0 || b->scheduled_fast == 0) return 0;
    unsigned g0_fast_subs =
        (b->subs_per_group > b->slow_subs) ? (b->subs_per_group - b->slow_subs) : 0;
    if (b->groups <= 1) return b->scheduled_fast * g0_fast_subs;
    uint64_t p = b->pubs_per_group ? b->pubs_per_group : 1;
    uint64_t n = (uint64_t)b->n_fast_pubs;
    uint64_t cycles = b->scheduled_fast / n;
    uint64_t tail = b->scheduled_fast % n;
    uint64_t g0_slots = cycles * p + (tail < p ? tail : p);
    uint64_t other_slots = b->scheduled_fast - g0_slots;
    return g0_slots * g0_fast_subs + other_slots * b->subs_per_group;
}

static void compute_summary(struct bench *b, double gen_cpu_win_s, double gen_cpu_steady_s,
                            double gen_cpu_util, struct matrix_summary *s) {
    memset(s, 0, sizeof(*s));
    s->generator_cpu_window_s = gen_cpu_win_s;
    s->generator_cpu_steady_s = gen_cpu_steady_s;
    s->generator_cpu_util = gen_cpu_util;

    b->expected_fast_deliveries = calc_expected_scheduled_fast(b);
    b->expected_large_deliveries = b->scheduled_large;

    if (b->lat_deliv_fast_co.len > 1) {
        qsort(b->lat_deliv_fast_co.data, b->lat_deliv_fast_co.len, sizeof(uint64_t), cmp_u64);
    }
    if (b->lat_deliv_fast_sub.len > 1) {
        qsort(b->lat_deliv_fast_sub.data, b->lat_deliv_fast_sub.len, sizeof(uint64_t), cmp_u64);
    }
    if (b->lat_ack_fast_co.len > 1) {
        qsort(b->lat_ack_fast_co.data, b->lat_ack_fast_co.len, sizeof(uint64_t), cmp_u64);
    }
    if (b->lat_ack_fast_sub.len > 1) {
        qsort(b->lat_ack_fast_sub.data, b->lat_ack_fast_sub.len, sizeof(uint64_t), cmp_u64);
    }
    if (b->lat_sched_lag.len > 1) {
        qsort(b->lat_sched_lag.data, b->lat_sched_lag.len, sizeof(uint64_t), cmp_u64);
    }

    fill_quantiles(b->lat_deliv_fast_co.data, b->lat_deliv_fast_co.len, s->deliv_fast_ms);
    fill_quantiles(b->lat_deliv_fast_sub.data, b->lat_deliv_fast_sub.len, s->deliv_fast_submit_ms);
    fill_quantiles(b->lat_ack_fast_co.data, b->lat_ack_fast_co.len, s->ack_fast_ms);
    fill_quantiles(b->lat_ack_fast_sub.data, b->lat_ack_fast_sub.len, s->ack_fast_submit_ms);
    fill_quantiles(b->lat_sched_lag.data, b->lat_sched_lag.len, s->schedule_lag_ms);
    s->schedule_lag_max_ms = (double)b->max_sched_lag_ns / 1e6;

    double dur_s = (double)b->duration_ms / 1000.0;
    s->pub_mps = (dur_s > 0.0) ? (double)b->submitted_fast / dur_s : 0.0;
    s->deliv_fast_mps = (dur_s > 0.0) ? (double)b->delivered_fast / dur_s : 0.0;
    if (b->expected_fast_deliveries > 0 && b->delivered_fast < b->expected_fast_deliveries) {
        s->loss_fast_pct = 100.0 * (double)(b->expected_fast_deliveries - b->delivered_fast) /
                           (double)b->expected_fast_deliveries;
    }
    if (b->expected_submitted_fast_deliveries > 0 &&
        b->delivered_fast < b->expected_submitted_fast_deliveries) {
        s->submit_loss_fast_pct =
            100.0 * (double)(b->expected_submitted_fast_deliveries - b->delivered_fast) /
            (double)b->expected_submitted_fast_deliveries;
    }

    bool under_fast = (b->scheduled_fast > 0 &&
                       (double)b->submitted_fast < b->min_submit_ratio * (double)b->scheduled_fast);
    bool under_large = (b->scheduled_large > 0 &&
                        (double)b->submitted_large < b->min_submit_ratio * (double)b->scheduled_large);
    bool incomp_fast = (b->qos == 1) &&
                       (b->delivered_fast < b->expected_submitted_fast_deliveries ||
                        b->acked_ok_fast + b->acked_refused_fast < b->submitted_fast);
    bool incomp_large = (b->qos == 1 && b->submitted_large > 0) &&
                        (b->delivered_large < b->expected_submitted_large_deliveries ||
                         b->acked_ok_large + b->acked_refused_large < b->submitted_large);

    s->flag_generator_saturated = (s->generator_cpu_util > b->max_gen_util);
    s->flag_schedule_lag_exceeded = (s->schedule_lag_ms[2] > b->max_lag_ms);
    s->flag_under_submitted = under_fast || under_large;
    s->flag_dropped_by_window = (b->dropped_by_window_fast > 0 || b->dropped_by_window_large > 0);
    s->flag_delivery_incomplete = incomp_fast || incomp_large;
    s->flag_refusals = (b->acked_refused_fast > 0 || b->acked_refused_large > 0);
    s->flag_disconnects = (b->disconnects_fast > 0 || b->dropped_failed_fast > 0 || b->dropped_failed_large > 0);
    s->flag_invalid_packets = (b->invalid > 0 || b->stray_ack > 0);
    s->flag_idle_ping_missed = (b->idle_disconnects > 0 || b->idle_ping_timeouts > 0);

    s->valid = !(s->flag_generator_saturated || s->flag_schedule_lag_exceeded ||
                 s->flag_under_submitted || s->flag_dropped_by_window ||
                 s->flag_delivery_incomplete || s->flag_refusals ||
                 s->flag_disconnects || s->flag_invalid_packets ||
                 s->flag_idle_ping_missed);
}

static void print_invalid_reasons_json(const struct matrix_summary *s) {
    struct { bool flag; const char *name; } items[] = {
        {s->flag_generator_saturated, "generator_saturated"},
        {s->flag_schedule_lag_exceeded, "schedule_lag_exceeded"},
        {s->flag_under_submitted, "under_submitted"},
        {s->flag_dropped_by_window, "dropped_by_window"},
        {s->flag_delivery_incomplete, "delivery_incomplete"},
        {s->flag_refusals, "refusals"},
        {s->flag_disconnects, "disconnects"},
        {s->flag_invalid_packets, "invalid_packets"},
        {s->flag_idle_ping_missed, "idle_ping_missed"},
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
            free(b->conns[i].rbuf);
            free(b->conns[i].wbuf);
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

/* ---------------- Broker-free internal self-test (--selftest) ---------------- */

struct sim_ev {
    uint64_t scheduled_ns;
    uint64_t submitted_ns;
    uint64_t complete_ns;
    unsigned pub_idx;
    unsigned fanout;
    uint8_t is_warmup;
};

static int run_matrix_sim_case(unsigned pubs, unsigned subs_per_group, uint64_t rate_fast,
                               uint64_t warmup_ms, uint64_t duration_ms, unsigned send_window,
                               uint64_t warmup_echo_ns, uint64_t meas_echo_ns,
                               double fake_gen_util, struct bench **out_b,
                               struct matrix_summary *out_s) {
    struct bench *b = calloc(1, sizeof(*b));
    if (!b) die("calloc sim matrix");
    b->epfd = -1;
    b->groups = 1;
    b->pubs_per_group = pubs;
    b->subs_per_group = subs_per_group;
    b->qos = 1;
    b->send_window = send_window;
    b->max_wbuf_fast = 256 * 1024;
    b->max_wbuf_large = 512 * 1024;
    b->rate_fast = rate_fast;
    b->warmup_ms = warmup_ms;
    b->duration_ms = duration_ms;
    b->late_threshold_ns = NS_PER_MS;
    b->max_gen_util = 0.70;
    b->max_lag_ms = 2.0;
    b->min_submit_ratio = 0.99;

    b->conns_cap = pubs + subs_per_group;
    b->conns = calloc(b->conns_cap, sizeof(*b->conns));
    b->fast_pub_indices = calloc(pubs, sizeof(unsigned));
    if (!b->conns || !b->fast_pub_indices) die("alloc sim matrix");

    for (unsigned p = 0; p < pubs; p++) {
        struct conn *c = &b->conns[b->nconns];
        c->fd = 1; /* virtual connected marker for sim only; cleared before free */
        c->idx = b->nconns++;
        c->role = ROLE_PUB_FAST;
        c->connected = true;
        c->max_inflight = send_window;
        b->fast_pub_indices[b->n_fast_pubs++] = c->idx;
    }

    b->fast_warmup_count = rate_fast * warmup_ms / 1000ULL;
    b->fast_meas_count = rate_fast * duration_ms / 1000ULL;
    b->scheduled_fast = b->fast_meas_count;

    uint64_t warmup_start = 1000ULL * NS_PER_MS;
    uint64_t meas_start = warmup_start + warmup_ms * NS_PER_MS;
    uint64_t end_ns = meas_start + duration_ms * NS_PER_MS;

    struct slot_q fast_pq = {0};
    uint64_t fast_next = 0;
    bool warmup_flushed = (warmup_ms == 0);
    unsigned fast_rr = 0;

    size_t ev_cap = (size_t)(pubs * send_window + 16);
    struct sim_ev *evs = calloc(ev_cap, sizeof(*evs));
    if (!evs) die("calloc sim_ev");
    size_t ev_n = 0;
    uint64_t vnow = warmup_start;

    for (;;) {
        size_t w = 0;
        for (size_t i = 0; i < ev_n; i++) {
            if (evs[i].complete_ns <= vnow) {
                struct conn *pub = &b->conns[evs[i].pub_idx];
                pub->inflight--;
                if (evs[i].complete_ns >= meas_start && evs[i].complete_ns <= end_ns) {
                    b->window_deliveries_fast += evs[i].fanout;
                }
                if (evs[i].is_warmup) {
                    b->warmup_delivered_fast += evs[i].fanout;
                } else {
                    b->acked_ok_fast++;
                    u64_vec_push(&b->lat_ack_fast_co, evs[i].complete_ns - evs[i].scheduled_ns);
                    u64_vec_push(&b->lat_ack_fast_sub, evs[i].complete_ns - evs[i].submitted_ns);
                    for (unsigned f = 0; f < evs[i].fanout; f++) {
                        b->delivered_fast++;
                        u64_vec_push(&b->lat_deliv_fast_co, evs[i].complete_ns - evs[i].scheduled_ns);
                        u64_vec_push(&b->lat_deliv_fast_sub, evs[i].complete_ns - evs[i].submitted_ns);
                    }
                }
            } else {
                evs[w++] = evs[i];
            }
        }
        ev_n = w;

        if (vnow < end_ns) {
            bool ready = any_pub_ready(b, b->fast_pub_indices, b->n_fast_pubs, false);
            bool alive = any_pub_alive(b, b->fast_pub_indices, b->n_fast_pubs);
            enqueue_stream_due(b, &fast_pq, &fast_next, b->fast_warmup_count, b->fast_meas_count,
                               b->rate_fast, warmup_start, meas_start, end_ns, vnow,
                               &warmup_flushed, false, ready, alive);
            while (fast_pq.len > 0) {
                struct conn *chosen = NULL;
                for (unsigned t = 0; t < b->n_fast_pubs; t++) {
                    struct conn *cand = &b->conns[b->fast_pub_indices[fast_rr % b->n_fast_pubs]];
                    fast_rr++;
                    if (can_send_publish(b, cand, false)) {
                        chosen = cand;
                        break;
                    }
                }
                if (!chosen) break;
                struct slot_item it = sq_pop(&fast_pq);
                chosen->inflight++;
                if (it.is_warmup) {
                    b->warmup_submitted_fast++;
                } else {
                    b->submitted_fast++;
                    b->expected_submitted_fast_deliveries += subs_per_group;
                    uint64_t lag = (vnow >= it.scheduled_ns) ? (vnow - it.scheduled_ns) : 0;
                    u64_vec_push(&b->lat_sched_lag, lag);
                    if (lag > b->max_sched_lag_ns) b->max_sched_lag_ns = lag;
                    if (it.delayed_by_window || lag > b->late_threshold_ns) b->submitted_late_fast++;
                }
                uint64_t delay = it.is_warmup ? warmup_echo_ns : meas_echo_ns;
                evs[ev_n++] = (struct sim_ev){
                    .scheduled_ns = it.scheduled_ns,
                    .submitted_ns = vnow,
                    .complete_ns = vnow + delay,
                    .pub_idx = chosen->idx,
                    .fanout = subs_per_group,
                    .is_warmup = it.is_warmup,
                };
            }
        }

        uint64_t next_ev = UINT64_MAX;
        if (vnow < end_ns) {
            if (fast_next < b->fast_warmup_count + b->fast_meas_count) {
                uint64_t s = stream_slot_ns(fast_next, b->fast_warmup_count, b->rate_fast,
                                            warmup_start, meas_start);
                if (s < next_ev) next_ev = s;
            }
            if (!warmup_flushed && meas_start < next_ev) next_ev = meas_start;
            if (end_ns < next_ev) next_ev = end_ns;
        }
        for (size_t i = 0; i < ev_n; i++) {
            if (evs[i].complete_ns < next_ev) next_ev = evs[i].complete_ns;
        }
        if (next_ev == UINT64_MAX) break;
        vnow = (next_ev > vnow) ? next_ev : vnow;
    }

    account_unsubmitted_tail(b, &fast_pq, fast_next, b->fast_warmup_count, b->fast_meas_count,
                             false, any_pub_alive(b, b->fast_pub_indices, b->n_fast_pubs));
    sq_free(&fast_pq);
    free(evs);

    /* Clear virtual fd markers so bench_free does not close stdout */
    for (unsigned i = 0; i < b->nconns; i++) b->conns[i].fd = -1;

    compute_summary(b, fake_gen_util * ((double)duration_ms / 1000.0),
                    fake_gen_util * ((double)duration_ms / 1000.0), fake_gen_util, out_s);
    *out_b = b;
    return 0;
}

#define CHECK(cond, msg) do { \
    if (!(cond)) { \
        fprintf(stderr, "SELFTEST FAIL (%s:%d): %s\n", __FILE__, __LINE__, msg); \
        return 1; \
    } \
} while (0)

static int run_selftest(void) {
    /* 1. Nearest-rank quantile math (p50, p95, p99, p99.9) */
    {
        size_t n = 10000;
        uint64_t *arr = malloc(n * sizeof(uint64_t));
        CHECK(arr != NULL, "alloc quantile test");
        for (size_t i = 0; i < n; i++) arr[i] = (uint64_t)(i + 1) * NS_PER_MS;
        double q[4];
        fill_quantiles(arr, n, q);
        CHECK(abs_d(q[0] - 5000.0) < 1e-6, "p50 exact");
        CHECK(abs_d(q[1] - 9500.0) < 1e-6, "p95 exact");
        CHECK(abs_d(q[2] - 9900.0) < 1e-6, "p99 exact");
        CHECK(abs_d(q[3] - 9990.0) < 1e-6, "p99.9 exact");
        CHECK(abs_d(quantile_u64_ms(arr, 100, 999) - 100.0) < 1e-6, "p99.9 ceiling");
        free(arr);
    }

    /* 2. Healthy 1x4 fan-out + excluded 80ms warm-up */
    {
        struct bench *b = NULL;
        struct matrix_summary s;
        run_matrix_sim_case(2, 4, 1000, 200, 500, 64, 80 * NS_PER_MS, 3 * NS_PER_MS, 0.10, &b, &s);
        CHECK(b->scheduled_fast == 500 && b->submitted_fast == 500, "healthy submitted == scheduled");
        CHECK(b->submitted_late_fast == 0 && b->dropped_by_window_fast == 0, "no late or dropped");
        CHECK(b->expected_fast_deliveries == 2000 && b->delivered_fast == 2000, "1x4 fan-out exact");
        CHECK(b->expected_submitted_fast_deliveries == 2000, "submitted expected matches scheduled");
        CHECK(b->window_deliveries_fast >= 1980 && b->window_deliveries_fast <= 2340,
              "window_deliveries_fast tracks in-window deliveries");
        CHECK(abs_d(s.loss_fast_pct) < 1e-6 && abs_d(s.submit_loss_fast_pct) < 1e-6,
              "zero loss on healthy fan-out");
        CHECK(b->warmup_submitted_fast == 200 && b->warmup_delivered_fast == 800, "warmup accounted");
        CHECK(abs_d(s.deliv_fast_ms[3] - 3.0) < 1e-3, "80ms warmup excluded from p99.9");
        CHECK(abs_d(s.deliv_fast_submit_ms[3] - 3.0) < 1e-3, "submit p99.9 == 3ms");
        CHECK(s.valid, "healthy fan-out valid");
        bench_free(b);
    }

    /* 3. Full window + slow echo: zero silent skips, scheduled expected deliveries, CO-free divergence */
    {
        struct bench *b = NULL;
        struct matrix_summary s;
        run_matrix_sim_case(1, 2, 500, 0, 400, 4, 20 * NS_PER_MS, 20 * NS_PER_MS, 0.10, &b, &s);
        CHECK(b->scheduled_fast == 200, "window-full scheduled == 200");
        CHECK(b->expected_fast_deliveries == 400, "expected_fast_deliveries computed from scheduled");
        CHECK(b->submitted_fast + b->dropped_by_window_fast + b->dropped_failed_fast == b->scheduled_fast,
              "window-full conservation");
        CHECK(b->submitted_fast > 0 && b->submitted_fast < 100, "throttled submission");
        CHECK(b->dropped_by_window_fast > 100, "dropped_by_window counted");
        CHECK(s.loss_fast_pct > 50.0 && abs_d(s.submit_loss_fast_pct) < 1e-6,
              "loss_fast_pct exposes scheduled shortfall while submit_loss_fast_pct is 0");
        CHECK(b->submitted_late_fast > 0, "submitted_late > 0");
        CHECK(abs_d(s.deliv_fast_submit_ms[2] - 20.0) < 1e-3, "submit p99 hides backlog (20ms)");
        CHECK(s.deliv_fast_ms[2] > 150.0, "CO-free p99 exposes backlog (>150ms)");
        CHECK(!s.valid && s.flag_under_submitted && s.flag_dropped_by_window &&
              s.flag_schedule_lag_exceeded && !s.flag_generator_saturated,
              "expected invalidation flags set");
        bench_free(b);
    }

    /* 4. Generator saturation flag */
    {
        struct bench *b = NULL;
        struct matrix_summary s;
        run_matrix_sim_case(2, 1, 1000, 0, 200, 32, 2 * NS_PER_MS, 2 * NS_PER_MS, 0.85, &b, &s);
        CHECK(!s.valid && s.flag_generator_saturated && !s.flag_under_submitted,
              "generator_saturated flag isolated");
        bench_free(b);
    }

    /* 5. Real epoll_pwait2 nanosecond pacing (no busy-spin) */
    {
        struct bench *b = calloc(1, sizeof(*b));
        CHECK(b != NULL, "alloc pacing bench");
        b->epfd = epoll_create1(0);
        CHECK(b->epfd >= 0, "epoll_create1");
        const unsigned ticks = 25;
        uint64_t lags[25];
        uint64_t start = now_ns() + NS_PER_MS;
        uint64_t cpu0 = proc_cpu_ns();
        for (unsigned i = 0; i < ticks; i++) {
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
        qsort(lags, ticks, sizeof(uint64_t), cmp_u64);
        double lag_p99 = quantile_u64_ms(lags, ticks, 990);
        double util = (double)(cpu1 - cpu0) / (double)(wall ? wall : 1);
        bench_free(b);
        CHECK(lag_p99 < 2.0, "epoll_pwait2 lag p99 < 2.0ms");
        CHECK(util < 0.25, "epoll_pwait2 must not busy-spin");
    }

    /* 6. Idle keep-alive O(1) cursor & missed-PINGRESP invalidation */
    {
        struct bench *b = calloc(1, sizeof(*b));
        CHECK(b != NULL, "alloc idle matrix bench");
        b->epfd = -1;
        b->idle_conns = 50;
        b->keepalive_s = 2;
        b->idle_start_idx = 0;
        b->nconns = 50;
        b->conns = calloc(50, sizeof(*b->conns));
        CHECK(b->conns != NULL, "alloc idle conns");
        for (unsigned k = 0; k < 50; k++) {
            b->conns[k].fd = -1;
            b->conns[k].role = ROLE_IDLE;
        }
        uint64_t t0 = 10ULL * NS_PER_SEC;
        init_idle_ping_ring(b, t0);
        for (uint64_t t = t0; t <= t0 + 2500ULL * NS_PER_MS; t += 20ULL * NS_PER_MS) {
            step_idle_pings(b, t, false);
            for (unsigned k = 1; k < 50; k++) {
                if (b->conns[k].ping_outstanding) {
                    b->conns[k].ping_outstanding = false;
                    b->idle_pings_recv++;
                }
            }
        }
        CHECK(b->idle_pings_sent >= 125 && b->idle_ping_timeouts >= 2, "idle ping timeout detected");
        struct matrix_summary s;
        compute_summary(b, 0.01, 0.01, 0.01, &s);
        CHECK(s.flag_idle_ping_missed && !s.valid, "idle_ping_missed invalidates run");
        bench_free(b);
    }

    printf("{\"selftest\":\"pass\",\"suite\":\"arm64_matrix_bench\",\"tests\":6}\n");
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
        else if (!strcmp(argv[i], "--rate") && i + 1 < argc) b->rate_fast = (uint64_t)atoll(argv[++i]);
        else if (!strcmp(argv[i], "--large-rate") && i + 1 < argc) b->rate_large = (uint64_t)atoll(argv[++i]);
        else if (!strcmp(argv[i], "--warmup-ms") && i + 1 < argc) b->warmup_ms = (uint64_t)atoll(argv[++i]);
        else if (!strcmp(argv[i], "--duration-ms") && i + 1 < argc) b->duration_ms = (uint64_t)atoll(argv[++i]);
        else if (!strcmp(argv[i], "--sync-fd") && i + 1 < argc) b->sync_fd = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--late-ms") && i + 1 < argc) late_ms = atof(argv[++i]);
        else if (!strcmp(argv[i], "--max-gen-util") && i + 1 < argc) b->max_gen_util = atof(argv[++i]);
        else if (!strcmp(argv[i], "--max-lag-ms") && i + 1 < argc) b->max_lag_ms = atof(argv[++i]);
        else if (!strcmp(argv[i], "--min-submit-ratio") && i + 1 < argc) b->min_submit_ratio = atof(argv[++i]);
        else {
            fprintf(stderr, "unknown option: %s\n", argv[i]);
            bench_free(b);
            return 2;
        }
    }

    if (b->payload_size < 24 || b->large_payload_size < 24 || b->duration_ms == 0 ||
        b->send_window == 0 || b->idle_conns > MAX_IDLE_CONNS) {
        die("invalid args");
    }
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

    /* Build fast groups */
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

    /* Optional mixed large-payload pairs */
    for (unsigned lp = 0; lp < b->large_pairs; lp++) {
        struct conn *sub = &b->conns[b->nconns];
        sub->fd = -1;
        sub->idx = b->nconns++;
        sub->role = ROLE_SUB_FAST;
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
        pub->max_inflight = (b->send_window < 16) ? b->send_window : 16;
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

    /* Churn slots */
    for (unsigned ch = 0; ch < b->churners; ch++) {
        struct conn *c = &b->conns[b->nconns];
        c->fd = -1;
        c->idx = b->nconns++;
        c->role = ROLE_CHURN;
        c->group = ch;
        b->churn_indices[b->n_churn++] = c->idx;
    }

    /* Optional idle keep-alive connections */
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

    /* Wait until all non-churn connections are connected & subscribed */
    uint64_t ready_deadline = now_ns() + 30ULL * NS_PER_SEC;
    for (;;) {
        bool all_ready = true;
        for (unsigned i = 0; i < b->nconns; i++) {
            struct conn *c = &b->conns[i];
            if (c->role == ROLE_CHURN) continue;
            if (!c->connected) { all_ready = false; break; }
            if ((c->role == ROLE_SUB_FAST || c->role == ROLE_SUB_SLOW) && !c->subscribed) {
                all_ready = false;
                break;
            }
        }
        if (all_ready) break;
        if (now_ns() > ready_deadline) die("setup timeout waiting for CONNACK/SUBACK");
        poll_once_ns(b, 5 * NS_PER_MS);
    }

    /* Freeze slow subscribers so they stop reading TCP sockets during load */
    for (unsigned i = 0; i < b->nconns; i++) {
        struct conn *c = &b->conns[i];
        if (c->role == ROLE_SUB_SLOW) {
            c->read_paused = true;
            update_epoll(b, c);
        }
    }

    b->fast_warmup_count = (b->n_fast_pubs > 0) ? (b->rate_fast * b->warmup_ms / 1000ULL) : 0;
    b->fast_meas_count = (b->n_fast_pubs > 0) ? (b->rate_fast * b->duration_ms / 1000ULL) : 0;
    b->scheduled_fast = b->fast_meas_count;

    b->large_warmup_count = (b->n_large_pubs > 0) ? (b->rate_large * b->warmup_ms / 1000ULL) : 0;
    b->large_meas_count = (b->n_large_pubs > 0) ? (b->rate_large * b->duration_ms / 1000ULL) : 0;
    b->scheduled_large = b->large_meas_count;

    uint64_t warmup_start = now_ns() + 20ULL * NS_PER_MS;
    uint64_t meas_start = warmup_start + b->warmup_ms * NS_PER_MS;
    uint64_t end_ns = meas_start + b->duration_ms * NS_PER_MS;

    init_idle_ping_ring(b, warmup_start);
    for (unsigned i = 0; i < b->n_churn; i++) {
        b->conns[b->churn_indices[i]].next_churn_ns = warmup_start + (uint64_t)i * NS_PER_MS;
    }

    struct slot_q fast_pq = {0};
    struct slot_q large_pq = {0};
    uint64_t fast_next = 0, large_next = 0;
    bool fast_wu_flushed = (b->warmup_ms == 0);
    bool large_wu_flushed = (b->warmup_ms == 0);
    unsigned fast_rr = 0, large_rr = 0;

    bool meas_started = false;
    uint64_t meas_wall_start = 0, meas_wall_end = 0;
    uint64_t gen_cpu_start = 0, gen_cpu_win_end = 0;

    /* Main publish window (warm-up + measurement) */
    for (;;) {
        uint64_t now = now_ns();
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

        /* Drive churners */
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

        /* Open-loop fast arrival enqueue & submission */
        if (b->n_fast_pubs > 0) {
            bool ready = any_pub_ready(b, b->fast_pub_indices, b->n_fast_pubs, false);
            bool alive = any_pub_alive(b, b->fast_pub_indices, b->n_fast_pubs);
            enqueue_stream_due(b, &fast_pq, &fast_next, b->fast_warmup_count, b->fast_meas_count,
                               b->rate_fast, warmup_start, meas_start, end_ns, now,
                               &fast_wu_flushed, false, ready, alive);
            int budget = 256;
            while (budget-- > 0 && fast_pq.len > 0) {
                struct slot_item it = sq_peek(&fast_pq);
                bool sent = false;
                for (unsigned tries = 0; tries < b->n_fast_pubs; tries++) {
                    struct conn *pub = &b->conns[b->fast_pub_indices[fast_rr % b->n_fast_pubs]];
                    fast_rr++;
                    uint64_t sub_ts = now_ns();
                    if (send_publish(b, pub, it.scheduled_ns, sub_ts, false, it.is_warmup != 0)) {
                        (void)sq_pop(&fast_pq);
                        if (it.is_warmup) {
                            b->warmup_submitted_fast++;
                        } else {
                            b->submitted_fast++;
                            unsigned fast_subs = b->subs_per_group - (pub->group == 0 ? b->slow_subs : 0);
                            b->expected_submitted_fast_deliveries += fast_subs;
                            uint64_t lag = (sub_ts >= it.scheduled_ns) ? (sub_ts - it.scheduled_ns) : 0;
                            u64_vec_push(&b->lat_sched_lag, lag);
                            if (lag > b->max_sched_lag_ns) b->max_sched_lag_ns = lag;
                            if (it.delayed_by_window || lag > b->late_threshold_ns) {
                                b->submitted_late_fast++;
                            }
                        }
                        sent = true;
                        break;
                    }
                }
                if (!sent) break;
            }
            for (unsigned i = 0; i < b->n_fast_pubs; i++) {
                flush_conn(b, &b->conns[b->fast_pub_indices[i]]);
            }
        }

        /* Open-loop large arrival enqueue & submission */
        if (b->n_large_pubs > 0) {
            bool ready = any_pub_ready(b, b->large_pub_indices, b->n_large_pubs, true);
            bool alive = any_pub_alive(b, b->large_pub_indices, b->n_large_pubs);
            enqueue_stream_due(b, &large_pq, &large_next, b->large_warmup_count, b->large_meas_count,
                               b->rate_large, warmup_start, meas_start, end_ns, now,
                               &large_wu_flushed, true, ready, alive);
            int lbudget = 16;
            while (lbudget-- > 0 && large_pq.len > 0) {
                struct slot_item it = sq_peek(&large_pq);
                bool sent = false;
                for (unsigned tries = 0; tries < b->n_large_pubs; tries++) {
                    struct conn *pub = &b->conns[b->large_pub_indices[large_rr % b->n_large_pubs]];
                    large_rr++;
                    uint64_t sub_ts = now_ns();
                    if (send_publish(b, pub, it.scheduled_ns, sub_ts, true, it.is_warmup != 0)) {
                        (void)sq_pop(&large_pq);
                        if (!it.is_warmup) {
                            b->submitted_large++;
                            b->expected_submitted_large_deliveries += 1;
                            uint64_t lag = (sub_ts >= it.scheduled_ns) ? (sub_ts - it.scheduled_ns) : 0;
                            if (it.delayed_by_window || lag > b->late_threshold_ns) {
                                b->submitted_late_large++;
                            }
                        }
                        sent = true;
                        break;
                    }
                }
                if (!sent) break;
            }
            for (unsigned i = 0; i < b->n_large_pubs; i++) {
                flush_conn(b, &b->conns[b->large_pub_indices[i]]);
            }
        }

        /* Exact nanosecond sleep until earliest next event (no busy-spin) */
        now = now_ns();
        bool ready_now = (fast_pq.len > 0 && any_pub_ready(b, b->fast_pub_indices, b->n_fast_pubs, false)) ||
                         (large_pq.len > 0 && any_pub_ready(b, b->large_pub_indices, b->n_large_pubs, true));
        int64_t timeout_ns = 0;
        if (!ready_now) {
            uint64_t deadline = end_ns;
            if (!meas_started && meas_start < deadline) deadline = meas_start;
            if (b->n_fast_pubs > 0 && fast_next < b->fast_warmup_count + b->fast_meas_count) {
                uint64_t s = stream_slot_ns(fast_next, b->fast_warmup_count, b->rate_fast,
                                            warmup_start, meas_start);
                if (s < deadline) deadline = s;
            }
            if (b->n_large_pubs > 0 && large_next < b->large_warmup_count + b->large_meas_count) {
                uint64_t s = stream_slot_ns(large_next, b->large_warmup_count, b->rate_large,
                                            warmup_start, meas_start);
                if (s < deadline) deadline = s;
            }
            for (unsigned i = 0; i < b->n_churn; i++) {
                struct conn *c = &b->conns[b->churn_indices[i]];
                if (c->churn_phase == 0 && c->next_churn_ns < deadline) deadline = c->next_churn_ns;
            }
            uint64_t ping_dl = next_idle_ping_deadline(b);
            if (ping_dl < deadline) deadline = ping_dl;
            timeout_ns = (deadline > now) ? (int64_t)(deadline - now) : 0;
        }
        poll_once_ns(b, timeout_ns);
    }

    account_unsubmitted_tail(b, &fast_pq, fast_next, b->fast_warmup_count, b->fast_meas_count,
                             false, any_pub_alive(b, b->fast_pub_indices, b->n_fast_pubs));
    account_unsubmitted_tail(b, &large_pq, large_next, b->large_warmup_count, b->large_meas_count,
                             true, any_pub_alive(b, b->large_pub_indices, b->n_large_pubs));
    sq_free(&fast_pq);
    sq_free(&large_pq);

    /* Stop churners cleanly */
    for (unsigned i = 0; i < b->n_churn; i++) {
        close_conn(b, &b->conns[b->churn_indices[i]], false);
    }

    /* Drain window: wait up to 2.5s for remaining ACKs and fast deliveries */
    uint64_t drain_end = now_ns() + 2500ULL * NS_PER_MS;
    uint64_t last_progress = now_ns();
    uint64_t prev_tot = 0;
    for (;;) {
        uint64_t now = now_ns();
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
        if (b->qos == 0 && (now - last_progress) > 250ULL * NS_PER_MS) break;

        uint64_t dl = now + 5ULL * NS_PER_MS;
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

    struct matrix_summary s;
    compute_summary(b, gen_cpu_win_s, gen_cpu_steady_s, gen_cpu_util, &s);

    printf("{\"groups\":%u,\"pubs_per_group\":%u,\"subs_per_group\":%u,"
           "\"slow_subs\":%u,\"large_pairs\":%u,\"churners\":%u,"
           "\"idle_conns\":%u,\"keepalive_s\":%u,\"qos\":%u,"
           "\"window\":%u,\"warmup_ms\":%" PRIu64 ",\"duration_ms\":%" PRIu64 ","
           "\"scheduled_fast\":%" PRIu64 ",\"submitted_fast\":%" PRIu64 ","
           "\"submitted_late_fast\":%" PRIu64 ",\"dropped_by_window_fast\":%" PRIu64 ","
           "\"dropped_failed_fast\":%" PRIu64 ","
           "\"warmup_submitted_fast\":%" PRIu64 ",\"warmup_delivered_fast\":%" PRIu64 ","
           "\"warmup_dropped_by_window_fast\":%" PRIu64 ","
           "\"acked_ok_fast\":%" PRIu64 ",\"acked_refused_fast\":%" PRIu64 ","
           "\"refused_0x80\":%" PRIu64 ",\"refused_0x97\":%" PRIu64 ",\"refused_other\":%" PRIu64 ","
           "\"expected_fast_deliveries\":%" PRIu64 ",\"expected_submitted_fast_deliveries\":%" PRIu64 ","
           "\"delivered_fast\":%" PRIu64 ","
           "\"window_deliveries\":%" PRIu64 ",\"window_deliveries_fast\":%" PRIu64 ","
           "\"window_deliveries_large\":%" PRIu64 ","
           "\"pub_mps\":%.1f,\"deliv_fast_mps\":%.1f,"
           "\"loss_fast_pct\":%.3f,\"submit_loss_fast_pct\":%.3f,"
           "\"scheduled_large\":%" PRIu64 ",\"submitted_large\":%" PRIu64 ","
           "\"submitted_late_large\":%" PRIu64 ",\"dropped_by_window_large\":%" PRIu64 ","
           "\"dropped_failed_large\":%" PRIu64 ","
           "\"acked_ok_large\":%" PRIu64 ",\"acked_refused_large\":%" PRIu64 ","
           "\"delivered_large\":%" PRIu64 ",\"delivered_slow\":%" PRIu64 ","
           "\"churn_completed\":%" PRIu64 ",\"disconnects_fast\":%" PRIu64 ","
           "\"disconnects_slow\":%" PRIu64 ",\"invalid\":%" PRIu64 ",\"stray_ack\":%" PRIu64 ","
           "\"idle_pings_sent\":%" PRIu64 ",\"idle_pings_recv\":%" PRIu64 ","
           "\"idle_ping_timeouts\":%" PRIu64 ",\"idle_disconnects\":%" PRIu64 ","
           "\"deliv_fast_ms\":[%.3f,%.3f,%.3f,%.3f],"
           "\"deliv_fast_submit_ms\":[%.3f,%.3f,%.3f,%.3f],"
           "\"ack_fast_ms\":[%.3f,%.3f,%.3f,%.3f],"
           "\"ack_fast_submit_ms\":[%.3f,%.3f,%.3f,%.3f],"
           "\"schedule_lag_ms\":[%.3f,%.3f,%.3f,%.3f],"
           "\"schedule_lag_max_ms\":%.3f,"
           "\"generator_cpu_window_s\":%.4f,\"generator_cpu_steady_s\":%.4f,"
           "\"generator_cpu_util\":%.4f,"
           "\"valid\":%s,"
           "\"invalid_flags\":{\"generator_saturated\":%s,\"schedule_lag_exceeded\":%s,"
           "\"under_submitted\":%s,\"dropped_by_window\":%s,\"delivery_incomplete\":%s,"
           "\"refusals\":%s,\"disconnects\":%s,\"invalid_packets\":%s,\"idle_ping_missed\":%s},"
           "\"invalid_reasons\":",
           b->groups, b->pubs_per_group, b->subs_per_group,
           b->slow_subs, b->large_pairs, b->churners,
           b->idle_conns, b->keepalive_s, b->qos,
           b->send_window, b->warmup_ms, b->duration_ms,
           b->scheduled_fast, b->submitted_fast,
           b->submitted_late_fast, b->dropped_by_window_fast, b->dropped_failed_fast,
           b->warmup_submitted_fast, b->warmup_delivered_fast, b->warmup_dropped_by_window_fast,
           b->acked_ok_fast, b->acked_refused_fast,
           b->refused_0x80, b->refused_0x97, b->refused_other,
           b->expected_fast_deliveries, b->expected_submitted_fast_deliveries, b->delivered_fast,
           b->window_deliveries_fast + b->window_deliveries_large,
           b->window_deliveries_fast, b->window_deliveries_large,
           s.pub_mps, s.deliv_fast_mps, s.loss_fast_pct, s.submit_loss_fast_pct,
           b->scheduled_large, b->submitted_large,
           b->submitted_late_large, b->dropped_by_window_large, b->dropped_failed_large,
           b->acked_ok_large, b->acked_refused_large,
           b->delivered_large, b->delivered_slow,
           b->churn_completed, b->disconnects_fast,
           b->disconnects_slow, b->invalid, b->stray_ack,
           b->idle_pings_sent, b->idle_pings_recv,
           b->idle_ping_timeouts, b->idle_disconnects,
           s.deliv_fast_ms[0], s.deliv_fast_ms[1], s.deliv_fast_ms[2], s.deliv_fast_ms[3],
           s.deliv_fast_submit_ms[0], s.deliv_fast_submit_ms[1], s.deliv_fast_submit_ms[2], s.deliv_fast_submit_ms[3],
           s.ack_fast_ms[0], s.ack_fast_ms[1], s.ack_fast_ms[2], s.ack_fast_ms[3],
           s.ack_fast_submit_ms[0], s.ack_fast_submit_ms[1], s.ack_fast_submit_ms[2], s.ack_fast_submit_ms[3],
           s.schedule_lag_ms[0], s.schedule_lag_ms[1], s.schedule_lag_ms[2], s.schedule_lag_ms[3],
           s.schedule_lag_max_ms,
           s.generator_cpu_window_s, s.generator_cpu_steady_s,
           s.generator_cpu_util,
           s.valid ? "true" : "false",
           s.flag_generator_saturated ? "true" : "false",
           s.flag_schedule_lag_exceeded ? "true" : "false",
           s.flag_under_submitted ? "true" : "false",
           s.flag_dropped_by_window ? "true" : "false",
           s.flag_delivery_incomplete ? "true" : "false",
           s.flag_refusals ? "true" : "false",
           s.flag_disconnects ? "true" : "false",
           s.flag_invalid_packets ? "true" : "false",
           s.flag_idle_ping_missed ? "true" : "false");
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
