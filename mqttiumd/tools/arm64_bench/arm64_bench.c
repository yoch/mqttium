/* Fast non-blocking epoll MQTT 5 benchmark driver (plain TCP or TLS 1.3 mTLS via OpenSSL).
 *
 * Open-loop schedule with zero silent skips:
 *  - Tracks scheduled, submitted, submitted_late, dropped_by_window, dropped_failed.
 *  - Measures coordinated-omission-free latency from scheduled_ns (deliv_ms, ack_ms)
 *    alongside from-submission latency (deliv_submit_ms, ack_submit_ms) at p50/p95/p99/p99.9.
 *  - Uses epoll_pwait2 nanosecond timeouts (no busy-spin) and reports generator CPU
 *    utilisation and schedule_lag_ms p50/p95/p99/p99.9.
 *  - Supports excluded warm-up (--warmup-ms), steady-state sync pipe (--sync-fd),
 *    idle keep-alive connections (--idle-conns, --keepalive), explicit run invalidation
 *    flags, and a broker-free internal self-test (--selftest).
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

#define MAX_PAIRS 16384
#define MAX_IDLE_CONNS 65536
#define MAX_EVENTS 8000000
#define IO_BUF_SIZE 65536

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

static void sync_emit(int fd, const char *msg) {
    if (fd < 0) return;
    size_t len = strlen(msg);
    size_t off = 0;
    while (off < len) {
        ssize_t n = write(fd, msg + off, len - off);
        if (n > 0) {
            off += (size_t)n;
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            break;
        }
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
    uint8_t dropped_by_disconnect;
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
    uint32_t *pid_to_idx; /* 1-based msg index */
    struct pending_q pq;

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
    unsigned payload_size;
    unsigned send_window;
    size_t max_wbuf_bytes;
    int sync_fd;

    /* Validation thresholds */
    uint64_t late_threshold_ns;
    double max_gen_util;
    double max_lag_ms;
    double min_submit_ratio;

    uint64_t warmup_count;
    uint64_t meas_count;
    uint64_t total_count;
    struct msg_rec *recs;

    unsigned total_conns;
    struct conn *conns;
    uint8_t *payload_template;

    /* Idle keep-alive O(1) ring state */
    uint64_t ping_interval_ns;
    unsigned idle_ping_cursor;
    uint64_t idle_pings_sent;
    uint64_t idle_pings_recv;
    uint64_t idle_ping_timeouts;
    uint64_t idle_disconnects;

    uint64_t invalid;
    uint64_t disconnects;
    uint64_t stray_ack;
};

struct bench_stats {
    uint64_t scheduled;
    uint64_t submitted;
    uint64_t submitted_late;
    uint64_t dropped_by_window;
    uint64_t dropped_failed;

    uint64_t warmup_scheduled;
    uint64_t warmup_submitted;
    uint64_t warmup_delivered;
    uint64_t warmup_dropped_by_window;

    uint64_t acked_ok;
    uint64_t acked_refused;
    uint64_t ack_missing;
    uint64_t received;
    uint64_t in_window;
    uint64_t window_deliveries; /* all deliveries with recv_ns in [meas_start, end] */
    uint64_t duplicates;
    uint64_t ack_no_deliv;
    double shortfall_pct;       /* vs scheduled */
    double submit_loss_pct;     /* vs submitted */

    double deliv_ms[4];        /* CO-free: recv_ns - scheduled_ns */
    double deliv_submit_ms[4]; /* Legacy:  recv_ns - submitted_ns */
    double ack_ms[4];          /* CO-free: ack_ns - scheduled_ns */
    double ack_submit_ms[4];   /* Legacy:  ack_ns - submitted_ns */
    double schedule_lag_ms[4]; /* submitted_ns - scheduled_ns */
    double schedule_lag_max_ms;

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

static int cmp_u64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

/* Exact nearest-rank quantile at permille in (0, 1000] (500=p50, 950=p95, 990=p99, 999=p99.9). */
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
            if (b->recs && idx < b->total_count && b->recs[idx].submitted_ns == 0) {
                b->recs[idx].dropped_by_disconnect = 1;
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
    /* Properties: Receive Maximum */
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
    body[p++] = 0; body[p++] = 1; /* pid = 1 */
    body[p++] = 0; /* prop len */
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
    if (b->qos == 1 && c->inflight >= c->max_inflight) return false;
    if (c->wlen - c->woff >= b->max_wbuf_bytes) return false;
    return true;
}

static bool send_publish(struct bench *b, struct conn *c, uint64_t idx, uint64_t submit_ts_ns) {
    if (!can_send_publish(b, c)) return false;

    uint16_t pid = 0;
    if (b->qos == 1) {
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
    if (b->qos == 1) {
        hdr[hp++] = (uint8_t)(pid >> 8);
        hdr[hp++] = (uint8_t)(pid & 0xff);
    }
    hdr[hp++] = 0; /* property len = 0 */

    memcpy(b->payload_template, &idx, sizeof(idx));
    b->recs[idx].submitted_ns = submit_ts_ns;
    conn_append(c, hdr, hp);
    conn_append(c, b->payload_template, b->payload_size);
    if (b->qos == 1) {
        c->pid_to_idx[pid] = (uint32_t)(idx + 1);
        c->inflight++;
    }
    return true;
}

static void handle_packet(struct bench *b, struct conn *c, uint8_t first, const uint8_t *body, size_t len) {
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
    } else if (ptype == 4) { /* PUBACK */
        if (len < 2 || c->role != ROLE_PUB) return;
        uint16_t pid = ((uint16_t)body[0] << 8) | body[1];
        int reason = (len >= 3) ? body[2] : 0;
        uint32_t idx1 = c->pid_to_idx[pid];
        if (!idx1) {
            b->stray_ack++;
            return;
        }
        c->pid_to_idx[pid] = 0;
        if (c->inflight > 0) c->inflight--;
        struct msg_rec *r = &b->recs[idx1 - 1];
        r->ack_ns = now_ns();
        r->ack_reason = reason;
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
            r->recv_ns = now_ns();
        }
        if (qos == 1) {
            uint8_t ack[4] = {0x40, 2, (uint8_t)(pid >> 8), (uint8_t)(pid & 0xff)};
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
        if (c->use_tls) {
            n = SSL_read(c->ssl, c->rbuf + c->rlen, (int)(c->rcap - c->rlen));
            if (n <= 0) {
                int err = SSL_get_error(c->ssl, (int)n);
                if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE) break;
                conn_close(b, c);
                return;
            }
        } else {
            n = recv(c->fd, c->rbuf + c->rlen, c->rcap - c->rlen, 0);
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
            handle_packet(b, c, first, c->rbuf + pos, rem);
            if (c->failed) return;
            off = pos + rem;
        }
        if (off > 0) {
            if (off < c->rlen) memmove(c->rbuf, c->rbuf + off, c->rlen - off);
            c->rlen -= off;
        }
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

    c->fd = fd;
    c->use_tls = b->use_tls;
    c->next_pid = 1;
    c->max_inflight = b->send_window;
    if (c->role == ROLE_PUB && b->qos == 1) {
        c->pid_to_idx = calloc(65536, sizeof(uint32_t));
        if (!c->pid_to_idx) die("calloc pid");
    }
    if (b->use_tls) {
        c->ssl = SSL_new(c->role == ROLE_PUB ? b->pub_ctx : b->sub_ctx);
        SSL_set_fd(c->ssl, fd);
        if (SSL_connect(c->ssl) != 1) {
            ERR_print_errors_fp(stderr);
            die("SSL_connect");
        }
    }
    int flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    struct epoll_event ev = {0};
    ev.events = EPOLLIN;
    ev.data.ptr = c;
    if (epoll_ctl(b->epfd, EPOLL_CTL_ADD, fd, &ev) != 0) die("epoll_ctl add");
}

/* Sleep up to timeout_ns with nanosecond precision via epoll_pwait2 (no busy-spin). */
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
    if (n < 0) return;
    for (int i = 0; i < n; i++) {
        struct conn *c = evs[i].data.ptr;
        if (!c || c->failed) continue;
        if (evs[i].events & (EPOLLIN | EPOLLHUP | EPOLLERR)) conn_read(b, c);
        if (!c->failed && (evs[i].events & EPOLLOUT)) conn_flush(b, c);
    }
}

/* Open-loop arrival enqueue: every scheduled slot enters its publisher's FIFO
 * queue without silent skipping. Leftover unsubmitted warm-up slots are flushed
 * cleanly at the warm-up/measurement boundary so they do not delay measurement. */
static void schedule_enqueue_due(struct bench *b, uint64_t *next_idx, uint64_t now,
                                 uint64_t meas_start, uint64_t end, bool *warmup_flushed) {
    if (!*warmup_flushed && now >= meas_start) {
        *warmup_flushed = true;
        for (unsigned p = 0; p < b->pairs; p++) {
            struct conn *pub = &b->conns[b->pairs + p];
            while (pub->pq.len > 0 && pq_peek(&pub->pq) < b->warmup_count) {
                (void)pq_pop(&pub->pq);
            }
        }
        if (*next_idx < b->warmup_count) {
            *next_idx = b->warmup_count;
        }
    }
    while (*next_idx < b->total_count && now < end && b->recs[*next_idx].scheduled_ns <= now) {
        uint64_t idx = *next_idx;
        (*next_idx)++;
        if (idx < b->warmup_count && now >= meas_start) continue;
        struct conn *pub = &b->conns[b->pairs + (idx % b->pairs)];
        if (pub->failed) {
            b->recs[idx].dropped_by_disconnect = 1;
            continue;
        }
        if (pub->pq.len > 0 || !can_send_publish(b, pub)) {
            b->recs[idx].delayed_by_window = 1;
        }
        pq_push(&pub->pq, idx);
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

static void compute_stats(const struct bench *b, uint64_t meas_start_ns, uint64_t end_ns,
                          double gen_cpu_win_s, double gen_cpu_steady_s,
                          double gen_cpu_util, struct bench_stats *st) {
    memset(st, 0, sizeof(*st));
    st->scheduled = b->meas_count;
    st->warmup_scheduled = b->warmup_count;
    st->generator_cpu_window_s = gen_cpu_win_s;
    st->generator_cpu_steady_s = gen_cpu_steady_s;
    st->generator_cpu_util = gen_cpu_util;

    for (uint64_t i = 0; i < b->warmup_count; i++) {
        const struct msg_rec *r = &b->recs[i];
        if (r->submitted_ns) st->warmup_submitted++;
        else st->warmup_dropped_by_window++;
        if (r->recv_ns) {
            st->warmup_delivered++;
            if (r->recv_ns >= meas_start_ns && r->recv_ns <= end_ns) {
                st->window_deliveries++;
            }
        }
    }

    size_t cap = (size_t)(b->meas_count ? b->meas_count : 1);
    uint64_t *deliv_co = malloc(cap * sizeof(uint64_t));
    uint64_t *deliv_sub = malloc(cap * sizeof(uint64_t));
    uint64_t *ack_co = malloc(cap * sizeof(uint64_t));
    uint64_t *ack_sub = malloc(cap * sizeof(uint64_t));
    uint64_t *sched_lag = malloc(cap * sizeof(uint64_t));
    if (!deliv_co || !deliv_sub || !ack_co || !ack_sub || !sched_lag) die("malloc lat arrays");

    size_t deliv_co_n = 0, deliv_sub_n = 0, ack_co_n = 0, ack_sub_n = 0, lag_n = 0;
    uint64_t max_lag_ns = 0;

    for (uint64_t i = b->warmup_count; i < b->total_count; i++) {
        const struct msg_rec *r = &b->recs[i];
        if (r->submitted_ns) {
            st->submitted++;
            uint64_t lag = (r->submitted_ns >= r->scheduled_ns) ? (r->submitted_ns - r->scheduled_ns) : 0;
            sched_lag[lag_n++] = lag;
            if (lag > max_lag_ns) max_lag_ns = lag;
            if (r->delayed_by_window || lag > b->late_threshold_ns) {
                st->submitted_late++;
            }
            if (b->qos == 1) {
                if (r->ack_ns) {
                    if (r->ack_reason < 128) {
                        st->acked_ok++;
                        if (r->ack_ns >= r->scheduled_ns) ack_co[ack_co_n++] = r->ack_ns - r->scheduled_ns;
                        if (r->ack_ns >= r->submitted_ns) ack_sub[ack_sub_n++] = r->ack_ns - r->submitted_ns;
                        if (!r->recv_ns) st->ack_no_deliv++;
                    } else {
                        st->acked_refused++;
                    }
                } else {
                    st->ack_missing++;
                }
            }
        } else if (r->dropped_by_disconnect) {
            st->dropped_failed++;
        } else {
            st->dropped_by_window++;
        }

        if (r->recv_ns) {
            st->received++;
            if (r->recv_ns <= end_ns) {
                st->in_window++;
                if (r->recv_ns >= meas_start_ns) st->window_deliveries++;
            }
            if (r->submitted_ns) {
                if (r->recv_ns >= r->scheduled_ns) deliv_co[deliv_co_n++] = r->recv_ns - r->scheduled_ns;
                if (r->recv_ns >= r->submitted_ns) deliv_sub[deliv_sub_n++] = r->recv_ns - r->submitted_ns;
            }
            if (r->copies > 1) st->duplicates += r->copies - 1;
        }
    }

    if (st->scheduled > 0 && st->received < st->scheduled) {
        st->shortfall_pct = 100.0 * (double)(st->scheduled - st->received) / (double)st->scheduled;
    }
    if (st->submitted > 0 && st->received < st->submitted) {
        st->submit_loss_pct = 100.0 * (double)(st->submitted - st->received) / (double)st->submitted;
    }

    qsort(deliv_co, deliv_co_n, sizeof(uint64_t), cmp_u64);
    qsort(deliv_sub, deliv_sub_n, sizeof(uint64_t), cmp_u64);
    qsort(ack_co, ack_co_n, sizeof(uint64_t), cmp_u64);
    qsort(ack_sub, ack_sub_n, sizeof(uint64_t), cmp_u64);
    qsort(sched_lag, lag_n, sizeof(uint64_t), cmp_u64);

    fill_quantiles(deliv_co, deliv_co_n, st->deliv_ms);
    fill_quantiles(deliv_sub, deliv_sub_n, st->deliv_submit_ms);
    fill_quantiles(ack_co, ack_co_n, st->ack_ms);
    fill_quantiles(ack_sub, ack_sub_n, st->ack_submit_ms);
    fill_quantiles(sched_lag, lag_n, st->schedule_lag_ms);
    st->schedule_lag_max_ms = (double)max_lag_ns / 1e6;

    free(deliv_co);
    free(deliv_sub);
    free(ack_co);
    free(ack_sub);
    free(sched_lag);

    st->flag_generator_saturated = (st->generator_cpu_util > b->max_gen_util);
    st->flag_schedule_lag_exceeded = (st->schedule_lag_ms[2] > b->max_lag_ms);
    st->flag_under_submitted =
        (st->scheduled > 0 && (double)st->submitted < b->min_submit_ratio * (double)st->scheduled);
    st->flag_dropped_by_window = (st->dropped_by_window > 0);
    st->flag_delivery_incomplete =
        (b->qos == 1 &&
         (st->received < st->submitted || st->ack_missing > 0 || st->ack_no_deliv > 0));
    st->flag_refusals = (st->acked_refused > 0);
    st->flag_disconnects = (b->disconnects > 0 || st->dropped_failed > 0);
    st->flag_invalid_packets = (b->invalid > 0 || b->stray_ack > 0);
    st->flag_idle_ping_missed = (b->idle_disconnects > 0 || b->idle_ping_timeouts > 0);

    st->valid = !(st->flag_generator_saturated || st->flag_schedule_lag_exceeded ||
                  st->flag_under_submitted || st->flag_dropped_by_window ||
                  st->flag_delivery_incomplete || st->flag_refusals ||
                  st->flag_disconnects || st->flag_invalid_packets ||
                  st->flag_idle_ping_missed);
}

static void print_invalid_reasons_json(const struct bench_stats *st) {
    struct { bool flag; const char *name; } items[] = {
        {st->flag_generator_saturated, "generator_saturated"},
        {st->flag_schedule_lag_exceeded, "schedule_lag_exceeded"},
        {st->flag_under_submitted, "under_submitted"},
        {st->flag_dropped_by_window, "dropped_by_window"},
        {st->flag_delivery_incomplete, "delivery_incomplete"},
        {st->flag_refusals, "refusals"},
        {st->flag_disconnects, "disconnects"},
        {st->flag_invalid_packets, "invalid_packets"},
        {st->flag_idle_ping_missed, "idle_ping_missed"},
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
    printf("{\"pairs\":%u,\"idle_conns\":%u,\"keepalive_s\":%u,\"qos\":%u,\"rate\":%u,"
           "\"window\":%u,\"warmup_ms\":%u,\"duration_ms\":%u,\"tls\":%s,"
           "\"scheduled\":%" PRIu64 ",\"submitted\":%" PRIu64 ",\"submitted_late\":%" PRIu64 ","
           "\"dropped_by_window\":%" PRIu64 ",\"dropped_failed\":%" PRIu64 ","
           "\"warmup_scheduled\":%" PRIu64 ",\"warmup_submitted\":%" PRIu64 ","
           "\"warmup_delivered\":%" PRIu64 ",\"warmup_dropped_by_window\":%" PRIu64 ","
           "\"acked_ok\":%" PRIu64 ",\"acked_refused\":%" PRIu64 ",\"ack_missing\":%" PRIu64 ","
           "\"received\":%" PRIu64 ",\"delivered_after_drain\":%" PRIu64 ",\"in_window\":%" PRIu64 ","
           "\"window_deliveries\":%" PRIu64 ",\"shortfall_pct\":%.3f,\"submit_loss_pct\":%.3f,"
           "\"delivered_mps\":%.1f,\"wire_mps\":%.1f,\"duplicates\":%" PRIu64 ","
           "\"ack_no_deliv\":%" PRIu64 ",\"invalid\":%" PRIu64 ",\"stray_ack\":%" PRIu64 ","
           "\"disconnects\":%" PRIu64 ","
           "\"idle_pings_sent\":%" PRIu64 ",\"idle_pings_recv\":%" PRIu64 ","
           "\"idle_ping_timeouts\":%" PRIu64 ",\"idle_disconnects\":%" PRIu64 ","
           "\"deliv_ms\":[%.3f,%.3f,%.3f,%.3f],"
           "\"deliv_submit_ms\":[%.3f,%.3f,%.3f,%.3f],"
           "\"ack_ms\":[%.3f,%.3f,%.3f,%.3f],"
           "\"ack_submit_ms\":[%.3f,%.3f,%.3f,%.3f],"
           "\"schedule_lag_ms\":[%.3f,%.3f,%.3f,%.3f],"
           "\"schedule_lag_max_ms\":%.3f,"
           "\"generator_cpu_window_s\":%.4f,\"generator_cpu_steady_s\":%.4f,"
           "\"generator_cpu_util\":%.4f,"
           "\"valid\":%s,"
           "\"invalid_flags\":{\"generator_saturated\":%s,\"schedule_lag_exceeded\":%s,"
           "\"under_submitted\":%s,\"dropped_by_window\":%s,\"delivery_incomplete\":%s,"
           "\"refusals\":%s,\"disconnects\":%s,\"invalid_packets\":%s,\"idle_ping_missed\":%s},"
           "\"invalid_reasons\":",
           b->pairs, b->idle_conns, b->keepalive_s, b->qos, b->rate,
           b->send_window, b->warmup_ms, b->duration_ms, b->use_tls ? "true" : "false",
           st->scheduled, st->submitted, st->submitted_late,
           st->dropped_by_window, st->dropped_failed,
           st->warmup_scheduled, st->warmup_submitted,
           st->warmup_delivered, st->warmup_dropped_by_window,
           st->acked_ok, st->acked_refused, st->ack_missing,
           st->received, st->received, st->in_window,
           st->window_deliveries, st->shortfall_pct, st->submit_loss_pct,
           (double)st->received / dur_s, (double)st->in_window / dur_s, st->duplicates,
           st->ack_no_deliv, b->invalid, b->stray_ack,
           b->disconnects,
           b->idle_pings_sent, b->idle_pings_recv,
           b->idle_ping_timeouts, b->idle_disconnects,
           st->deliv_ms[0], st->deliv_ms[1], st->deliv_ms[2], st->deliv_ms[3],
           st->deliv_submit_ms[0], st->deliv_submit_ms[1], st->deliv_submit_ms[2], st->deliv_submit_ms[3],
           st->ack_ms[0], st->ack_ms[1], st->ack_ms[2], st->ack_ms[3],
           st->ack_submit_ms[0], st->ack_submit_ms[1], st->ack_submit_ms[2], st->ack_submit_ms[3],
           st->schedule_lag_ms[0], st->schedule_lag_ms[1], st->schedule_lag_ms[2], st->schedule_lag_ms[3],
           st->schedule_lag_max_ms,
           st->generator_cpu_window_s, st->generator_cpu_steady_s,
           st->generator_cpu_util,
           st->valid ? "true" : "false",
           st->flag_generator_saturated ? "true" : "false",
           st->flag_schedule_lag_exceeded ? "true" : "false",
           st->flag_under_submitted ? "true" : "false",
           st->flag_dropped_by_window ? "true" : "false",
           st->flag_delivery_incomplete ? "true" : "false",
           st->flag_refusals ? "true" : "false",
           st->flag_disconnects ? "true" : "false",
           st->flag_invalid_packets ? "true" : "false",
           st->flag_idle_ping_missed ? "true" : "false");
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

/* ---------------- Broker-free internal self-test (--selftest) ---------------- */

struct sim_inflight {
    uint64_t idx;
    unsigned pub_idx;
    uint64_t complete_ns;
};

static int run_sim_echo_case(unsigned pairs, unsigned rate, unsigned warmup_ms,
                             unsigned duration_ms, unsigned send_window,
                             uint64_t warmup_echo_ns, uint64_t meas_echo_ns,
                             double fake_gen_util, struct bench_stats *out_stats) {
    struct bench *b = calloc(1, sizeof(*b));
    if (!b) die("calloc sim bench");
    b->epfd = -1;
    b->pairs = pairs;
    b->qos = 1;
    b->rate = rate;
    b->warmup_ms = warmup_ms;
    b->duration_ms = duration_ms;
    b->send_window = send_window;
    b->max_wbuf_bytes = 256 * 1024;
    b->late_threshold_ns = NS_PER_MS;
    b->max_gen_util = 0.70;
    b->max_lag_ms = 2.0;
    b->min_submit_ratio = 0.99;
    b->warmup_count = (uint64_t)rate * warmup_ms / 1000ULL;
    b->meas_count = (uint64_t)rate * duration_ms / 1000ULL;
    b->total_count = b->warmup_count + b->meas_count;
    b->recs = calloc(b->total_count, sizeof(*b->recs));
    b->total_conns = 2 * pairs;
    b->conns = calloc(b->total_conns, sizeof(*b->conns));
    if (!b->recs || !b->conns) die("calloc sim arrays");

    for (unsigned i = 0; i < b->total_conns; i++) {
        b->conns[i].fd = -1;
        b->conns[i].pair = i % pairs;
        b->conns[i].role = (i >= pairs) ? ROLE_PUB : ROLE_SUB;
        b->conns[i].max_inflight = send_window;
    }

    uint64_t base = 1000ULL * NS_PER_MS;
    uint64_t meas_start = base + (uint64_t)warmup_ms * NS_PER_MS;
    uint64_t end = meas_start + (uint64_t)duration_ms * NS_PER_MS;
    for (uint64_t i = 0; i < b->warmup_count; i++) {
        b->recs[i].scheduled_ns = base + (i * NS_PER_SEC) / rate;
        b->recs[i].ack_reason = -1;
    }
    for (uint64_t i = 0; i < b->meas_count; i++) {
        b->recs[b->warmup_count + i].scheduled_ns = meas_start + (i * NS_PER_SEC) / rate;
        b->recs[b->warmup_count + i].ack_reason = -1;
    }

    size_t inflight_cap = (size_t)(pairs * send_window + 16);
    struct sim_inflight *in_flight = calloc(inflight_cap, sizeof(*in_flight));
    if (!in_flight) die("calloc sim_inflight");
    size_t in_flight_n = 0;

    uint64_t next_idx = 0;
    uint64_t vnow = base;
    bool warmup_flushed = (warmup_ms == 0);

    for (;;) {
        /* Complete any simulated echo deliveries due by vnow */
        size_t w = 0;
        for (size_t i = 0; i < in_flight_n; i++) {
            if (in_flight[i].complete_ns <= vnow) {
                uint64_t idx = in_flight[i].idx;
                struct conn *pub = &b->conns[in_flight[i].pub_idx];
                pub->inflight--;
                b->recs[idx].ack_ns = in_flight[i].complete_ns;
                b->recs[idx].ack_reason = 0;
                b->recs[idx].recv_ns = in_flight[i].complete_ns;
                b->recs[idx].copies = 1;
            } else {
                in_flight[w++] = in_flight[i];
            }
        }
        in_flight_n = w;

        /* Enqueue open-loop arrivals & submit up to each publisher's window */
        if (vnow < end) {
            schedule_enqueue_due(b, &next_idx, vnow, meas_start, end, &warmup_flushed);
            for (unsigned p = 0; p < pairs; p++) {
                struct conn *pub = &b->conns[pairs + p];
                while (pub->pq.len > 0 && can_send_publish(b, pub)) {
                    uint64_t idx = pq_pop(&pub->pq);
                    b->recs[idx].submitted_ns = vnow;
                    pub->inflight++;
                    uint64_t delay = (idx < b->warmup_count) ? warmup_echo_ns : meas_echo_ns;
                    in_flight[in_flight_n++] = (struct sim_inflight){
                        .idx = idx,
                        .pub_idx = pairs + p,
                        .complete_ns = vnow + delay,
                    };
                }
            }
        }

        /* Advance virtual clock to earliest next event */
        uint64_t next_ev = UINT64_MAX;
        if (vnow < end) {
            if (next_idx < b->total_count && b->recs[next_idx].scheduled_ns < next_ev) {
                next_ev = b->recs[next_idx].scheduled_ns;
            }
            if (!warmup_flushed && meas_start < next_ev) next_ev = meas_start;
            if (end < next_ev) next_ev = end;
        }
        for (size_t i = 0; i < in_flight_n; i++) {
            if (in_flight[i].complete_ns < next_ev) next_ev = in_flight[i].complete_ns;
        }
        if (next_ev == UINT64_MAX) break;
        vnow = (next_ev > vnow) ? next_ev : vnow;
    }

    compute_stats(b, meas_start, end, fake_gen_util * ((double)duration_ms / 1000.0),
                  fake_gen_util * ((double)duration_ms / 1000.0), fake_gen_util, out_stats);
    free(in_flight);
    bench_free(b);
    return 0;
}

static double abs_d(double x) {
    return x < 0.0 ? -x : x;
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
        /* Small n=100 must not under-report p99.9 */
        CHECK(abs_d(quantile_u64_ms(arr, 100, 999) - 100.0) < 1e-6, "p99.9 small-n ceiling");
        CHECK(abs_d(quantile_u64_ms(arr, 1, 500) - 1.0) < 1e-6, "n=1 safe");
        free(arr);
    }

    /* 2. Healthy open-loop run + warm-up exclusion (80ms warmup delay vs 3ms meas delay;
     *    window=64 > 500/s*0.08s=40 so warm-up packets stay in flight across meas_start
     *    without filling the window and must not leak into measurement stats). */
    {
        struct bench_stats st;
        run_sim_echo_case(2, 1000, 200, 500, 64, 80 * NS_PER_MS, 3 * NS_PER_MS, 0.12, &st);
        CHECK(st.scheduled == 500, "healthy scheduled == 500");
        CHECK(st.submitted == 500, "healthy submitted == 500");
        CHECK(st.submitted_late == 0, "healthy submitted_late == 0");
        CHECK(st.dropped_by_window == 0, "healthy dropped_by_window == 0");
        CHECK(st.submitted + st.dropped_by_window + st.dropped_failed == st.scheduled,
              "healthy conservation");
        CHECK(st.warmup_scheduled == 200 && st.warmup_delivered == 200, "warmup tracked");
        /* window_deliveries counts all deliveries arriving during [meas_start, end],
         * matching the pre-drain [MEAS_START, MEAS_END] broker CPU interval. */
        CHECK(st.window_deliveries >= 495 && st.window_deliveries <= 585,
              "window_deliveries reflects in-window work");
        CHECK(abs_d(st.shortfall_pct) < 1e-6 && abs_d(st.submit_loss_pct) < 1e-6,
              "healthy zero shortfall and submit loss");
        CHECK(abs_d(st.deliv_ms[0] - 3.0) < 1e-3, "healthy CO-free p50 == 3ms");
        CHECK(abs_d(st.deliv_ms[3] - 3.0) < 1e-3, "warmup 80ms delay excluded from p99.9");
        CHECK(abs_d(st.deliv_submit_ms[3] - 3.0) < 1e-3, "healthy submit p99.9 == 3ms");
        CHECK(st.valid, "healthy run must be valid");
    }

    /* 3. Full window + slow echo: proves CO-free latency divergence, zero silent skips, invalidation */
    {
        /* 1 pair, 500 msg/s (2ms spacing), 400ms => 200 scheduled; window=4, delay=20ms => max 200/s */
        struct bench_stats st;
        run_sim_echo_case(1, 500, 0, 400, 4, 20 * NS_PER_MS, 20 * NS_PER_MS, 0.10, &st);
        CHECK(st.scheduled == 200, "window-full scheduled == 200");
        CHECK(st.submitted + st.dropped_by_window + st.dropped_failed == st.scheduled,
              "window-full conservation (no silent skips)");
        CHECK(st.submitted > 0 && st.submitted < 100, "window-full throttled submission");
        CHECK(st.dropped_by_window > 100, "window-full dropped_by_window counted");
        CHECK(st.shortfall_pct > 50.0 && abs_d(st.submit_loss_pct) < 1e-6,
              "shortfall_pct exposes skipped arrivals while submit_loss_pct is 0");
        CHECK(st.submitted_late > 0, "window-full submitted_late > 0");
        /* Submit-based latency hides the queue wait (stays ~20ms); CO-free captures full wait (>150ms) */
        CHECK(abs_d(st.deliv_submit_ms[2] - 20.0) < 1e-3, "submit p99 stays 20ms");
        CHECK(st.deliv_ms[2] > 150.0, "CO-free p99 captures queue wait (>150ms)");
        CHECK(st.deliv_ms[3] >= st.deliv_ms[2], "p99.9 >= p99");
        CHECK(st.schedule_lag_ms[2] > 100.0, "schedule lag p99 captures backlog");
        CHECK(!st.valid, "overloaded window run must be invalid");
        CHECK(st.flag_under_submitted, "under_submitted flag set");
        CHECK(st.flag_dropped_by_window, "dropped_by_window flag set");
        CHECK(st.flag_schedule_lag_exceeded, "schedule_lag_exceeded flag set");
        CHECK(!st.flag_generator_saturated, "generator itself not saturated");
    }

    /* 4. Generator saturation invalidation flag */
    {
        struct bench_stats st;
        run_sim_echo_case(2, 1000, 0, 200, 16, 2 * NS_PER_MS, 2 * NS_PER_MS, 0.85, &st);
        CHECK(!st.valid, "saturated generator must be invalid");
        CHECK(st.flag_generator_saturated, "generator_saturated flag set");
        CHECK(!st.flag_under_submitted, "other flags remain false");
    }

    /* 5. Real epoll_pwait2 nanosecond pacing: proves no busy-spin and sub-ms schedule accuracy */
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
        CHECK(lag_p99 < 2.0, "epoll_pwait2 schedule lag p99 < 2.0ms");
        CHECK(util < 0.25, "epoll_pwait2 must not busy-spin (util < 0.25)");
    }

    /* 6. Idle keep-alive O(1) cursor scheduling & missed-PINGRESP detection */
    {
        struct bench *b = calloc(1, sizeof(*b));
        CHECK(b != NULL, "alloc idle bench");
        b->epfd = -1;
        b->pairs = 1;
        b->idle_conns = 100;
        b->keepalive_s = 2; /* ping_interval = 1.0s */
        b->total_conns = 2 * b->pairs + b->idle_conns;
        b->conns = calloc(b->total_conns, sizeof(*b->conns));
        CHECK(b->conns != NULL, "alloc idle conns");
        for (unsigned i = 0; i < b->total_conns; i++) {
            b->conns[i].fd = -1;
            b->conns[i].role = (i < b->pairs) ? ROLE_SUB : (i < 2 * b->pairs ? ROLE_PUB : ROLE_IDLE);
        }
        uint64_t t0 = 10ULL * NS_PER_SEC;
        init_idle_ping_ring(b, t0);
        /* Step virtual clock in 20ms increments across 2.5s; conn 0 drops PINGRESP */
        for (uint64_t t = t0; t <= t0 + 2500ULL * NS_PER_MS; t += 20ULL * NS_PER_MS) {
            step_idle_pings(b, t, false);
            for (unsigned k = 1; k < b->idle_conns; k++) {
                struct conn *ic = &b->conns[2 * b->pairs + k];
                if (ic->ping_outstanding) {
                    ic->ping_outstanding = false;
                    b->idle_pings_recv++;
                }
            }
        }
        CHECK(b->idle_pings_sent >= 250 && b->idle_pings_sent <= 260, "staggered idle pings sent");
        CHECK(b->idle_ping_timeouts >= 2, "missed PINGRESP on idle conn 0 detected");
        struct bench_stats st;
        compute_stats(b, t0, t0 + 2500ULL * NS_PER_MS, 0.01, 0.01, 0.01, &st);
        CHECK(st.flag_idle_ping_missed && !st.valid, "idle_ping_missed invalidates run");
        bench_free(b);
    }

    /* 7. Mid-window publisher disconnect: pending + future slots go to dropped_failed */
    {
        struct bench *b = calloc(1, sizeof(*b));
        CHECK(b != NULL, "alloc disc bench");
        b->epfd = -1;
        b->pairs = 1;
        b->qos = 1;
        b->rate = 100;
        b->duration_ms = 200;
        b->send_window = 2;
        b->max_wbuf_bytes = 256 * 1024;
        b->late_threshold_ns = NS_PER_MS;
        b->max_gen_util = 0.70;
        b->max_lag_ms = 2.0;
        b->min_submit_ratio = 0.99;
        b->meas_count = 20;
        b->total_count = 20;
        b->total_conns = 2;
        b->recs = calloc(20, sizeof(*b->recs));
        b->conns = calloc(2, sizeof(*b->conns));
        CHECK(b->recs && b->conns, "alloc disc arrays");
        b->conns[0].fd = -1; b->conns[0].role = ROLE_SUB; b->conns[0].pair = 0;
        b->conns[1].fd = -1; b->conns[1].role = ROLE_PUB; b->conns[1].pair = 0;
        b->conns[1].max_inflight = 2;
        uint64_t t0 = 1000ULL * NS_PER_MS;
        uint64_t end = t0 + 200ULL * NS_PER_MS;
        for (uint64_t i = 0; i < 20; i++) {
            b->recs[i].scheduled_ns = t0 + i * 10ULL * NS_PER_MS;
            b->recs[i].ack_reason = -1;
        }
        uint64_t next_idx = 0;
        bool wf = true;
        /* Queue first 5 slots while window is full (inflight=2), then disconnect */
        b->conns[1].inflight = 2;
        schedule_enqueue_due(b, &next_idx, t0 + 45ULL * NS_PER_MS, t0, end, &wf);
        CHECK(b->conns[1].pq.len == 5, "5 slots queued before disconnect");
        conn_close(b, &b->conns[1]);
        schedule_enqueue_due(b, &next_idx, end - 1, t0, end, &wf);
        struct bench_stats st;
        compute_stats(b, t0, end, 0.01, 0.01, 0.05, &st);
        CHECK(st.submitted == 0 && st.dropped_by_window == 0 && st.dropped_failed == 20,
              "all 20 slots accounted as dropped_failed");
        CHECK(st.submitted + st.dropped_by_window + st.dropped_failed == st.scheduled,
              "disconnect conservation");
        CHECK(st.flag_disconnects && !st.valid, "disconnect invalidates run");
        bench_free(b);
    }

    printf("{\"selftest\":\"pass\",\"suite\":\"arm64_bench\",\"tests\":7}\n");
    return 0;
}

static void usage(void) {
    fprintf(stderr,
            "usage: arm64_bench --selftest\n"
            "       arm64_bench PORT PKI_OR_NONE PAIRS QOS RATE DURATION_MS PAYLOAD_BYTES [WINDOW] [OPTIONS]\n"
            "options:\n"
            "  --window N            max QoS 1 inflight per publisher (default 64)\n"
            "  --warmup-ms MS        warm-up interval excluded from statistics (default 0)\n"
            "  --idle-conns N        extra idle keep-alive connections (default 0)\n"
            "  --keepalive S         keep-alive interval in seconds for idle conns (default 30)\n"
            "  --sync-fd FD          control pipe fd for MEAS_START / MEAS_END markers\n"
            "  --late-ms MS          late-submission threshold in ms (default 1.0)\n"
            "  --max-gen-util F      generator CPU util invalidation threshold (default 0.70)\n"
            "  --max-lag-ms MS       schedule lag p99 invalidation threshold (default 2.0)\n"
            "  --min-submit-ratio F  submitted/scheduled invalidation threshold (default 0.99)\n");
}

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    if (argc >= 2 && strcmp(argv[1], "--selftest") == 0) {
        return run_selftest();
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

    unsigned send_window = 64;
    unsigned warmup_ms = 0;
    unsigned idle_conns = 0;
    unsigned keepalive_s = 30;
    int sync_fd = -1;
    double late_ms = 1.0;
    double max_gen_util = 0.70;
    double max_lag_ms = 2.0;
    double min_submit_ratio = 0.99;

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
    if (keepalive_s < 1) keepalive_s = 1;
    if (keepalive_s > 65535) keepalive_s = 65535;

    uint64_t warmup_count = (uint64_t)rate * warmup_ms / 1000ULL;
    uint64_t meas_count = (uint64_t)rate * duration_ms / 1000ULL;
    uint64_t total_count = warmup_count + meas_count;
    if (meas_count == 0 || total_count > MAX_EVENTS) die("invalid count");

    struct bench *b = calloc(1, sizeof(*b));
    if (!b) die("calloc bench");
    b->epfd = epoll_create1(0);
    if (b->epfd < 0) die("epoll_create1");
    b->use_tls = use_tls;
    b->pairs = pairs;
    b->idle_conns = idle_conns;
    b->keepalive_s = keepalive_s;
    b->qos = qos;
    b->rate = rate;
    b->warmup_ms = warmup_ms;
    b->duration_ms = duration_ms;
    b->payload_size = payload_size;
    b->send_window = send_window;
    b->max_wbuf_bytes = (4ULL * (payload_size + 128ULL) > 256ULL * 1024ULL)
                            ? (size_t)(4ULL * (payload_size + 128ULL))
                            : (256ULL * 1024ULL);
    b->sync_fd = sync_fd;
    b->late_threshold_ns = (uint64_t)(late_ms * 1e6);
    b->max_gen_util = max_gen_util;
    b->max_lag_ms = max_lag_ms;
    b->min_submit_ratio = min_submit_ratio;
    b->warmup_count = warmup_count;
    b->meas_count = meas_count;
    b->total_count = total_count;
    b->total_conns = 2 * pairs + idle_conns;

    b->recs = calloc(total_count, sizeof(*b->recs));
    b->conns = calloc(b->total_conns, sizeof(*b->conns));
    b->payload_template = malloc(payload_size);
    if (!b->recs || !b->conns || !b->payload_template) die("alloc bench buffers");
    memset(b->payload_template, 'A', payload_size);
    for (uint64_t i = 0; i < total_count; i++) b->recs[i].ack_reason = -1;

    if (use_tls) {
        b->pub_ctx = make_tls_ctx(pki, "sensor");
        b->sub_ctx = make_tls_ctx(pki, "dashboard");
    }

    /* Connect subscribers, publishers, then optional idle keep-alive clients */
    for (unsigned i = 0; i < b->total_conns; i++) {
        struct conn *c = &b->conns[i];
        c->fd = -1;
        if (i < pairs) {
            c->role = ROLE_SUB;
            c->pair = i;
            snprintf(c->client_id, sizeof(c->client_id), "dashboard-%u", c->pair);
            snprintf(c->topic, sizeof(c->topic), "atelier/load/%u", c->pair);
            c->topic_len = strlen(c->topic);
        } else if (i < 2 * pairs) {
            c->role = ROLE_PUB;
            c->pair = i - pairs;
            snprintf(c->client_id, sizeof(c->client_id), "sensor-%u", c->pair);
            snprintf(c->topic, sizeof(c->topic), "atelier/load/%u", c->pair);
            c->topic_len = strlen(c->topic);
        } else {
            unsigned idle_idx = i - 2 * pairs;
            c->role = ROLE_IDLE;
            c->pair = idle_idx;
            snprintf(c->client_id, sizeof(c->client_id), "idle-%u", idle_idx);
            c->topic[0] = '\0';
            c->topic_len = 0;
        }
        connect_blocking_then_nonblock(b, c, port);
        send_connect(b, c);
        if ((i & 15) == 15) poll_once_ns(b, NS_PER_MS);
    }

    uint64_t ready_deadline = now_ns() + 30ULL * NS_PER_SEC;
    while (now_ns() < ready_deadline) {
        unsigned ready_cnt = 0;
        for (unsigned i = 0; i < b->total_conns; i++) {
            struct conn *c = &b->conns[i];
            if (c->failed) die("client failed during handshake");
            if (c->connected && (c->role != ROLE_SUB || c->subscribed)) ready_cnt++;
        }
        if (ready_cnt == b->total_conns) break;
        poll_once_ns(b, 2 * NS_PER_MS);
    }
    for (unsigned i = 0; i < b->total_conns; i++) {
        struct conn *c = &b->conns[i];
        if (!c->connected || (c->role == ROLE_SUB && !c->subscribed)) die("handshake timeout");
    }

    uint64_t warmup_start = now_ns() + 20ULL * NS_PER_MS;
    uint64_t meas_start = warmup_start + (uint64_t)warmup_ms * NS_PER_MS;
    uint64_t end = meas_start + (uint64_t)duration_ms * NS_PER_MS;
    uint64_t drain_ms = (qos == 1) ? 15000ULL : 800ULL;
    uint64_t stop = end + drain_ms * NS_PER_MS;

    for (uint64_t i = 0; i < warmup_count; i++) {
        b->recs[i].scheduled_ns = warmup_start + (i * NS_PER_SEC) / rate;
    }
    for (uint64_t i = 0; i < meas_count; i++) {
        b->recs[warmup_count + i].scheduled_ns = meas_start + (i * NS_PER_SEC) / rate;
    }

    init_idle_ping_ring(b, warmup_start);

    uint64_t next_idx = 0;
    unsigned pub_rr = 0;
    bool warmup_flushed = (warmup_ms == 0);
    bool meas_started = false;
    bool meas_ended = false;
    uint64_t meas_wall_start = 0, meas_wall_end = 0;
    uint64_t gen_cpu_start = 0, gen_cpu_win_end = 0;

    while (true) {
        uint64_t now = now_ns();
        if (now >= stop) break;

        if (!meas_started && now >= meas_start) {
            meas_started = true;
            meas_wall_start = now;
            gen_cpu_start = proc_cpu_ns();
            sync_emit(b->sync_fd, "MEAS_START\n");
        }
        if (meas_started && !meas_ended && now >= end) {
            meas_ended = true;
            meas_wall_end = now;
            gen_cpu_win_end = proc_cpu_ns();
            sync_emit(b->sync_fd, "MEAS_END\n");
        }

        step_idle_pings(b, now, true);

        if (now < end) {
            schedule_enqueue_due(b, &next_idx, now, meas_start, end, &warmup_flushed);
            unsigned sent_batch = 0;
            bool flushed_any = false;
            while (sent_batch < 256) {
                bool progress = false;
                for (unsigned k = 0; k < pairs && sent_batch < 256; k++) {
                    unsigned p = (pub_rr + k) % pairs;
                    struct conn *pub = &b->conns[pairs + p];
                    if (pub->pq.len == 0 || !can_send_publish(b, pub)) continue;
                    uint64_t idx = pq_peek(&pub->pq);
                    uint64_t submit_ts = now_ns();
                    if (send_publish(b, pub, idx, submit_ts)) {
                        (void)pq_pop(&pub->pq);
                        sent_batch++;
                        flushed_any = true;
                        progress = true;
                    }
                }
                pub_rr = (pub_rr + 1) % pairs;
                if (!progress) break;
            }
            if (flushed_any) {
                for (unsigned p = 0; p < pairs; p++) {
                    struct conn *pub = &b->conns[pairs + p];
                    if (!pub->failed && pub->wlen > pub->woff) conn_flush(b, pub);
                }
            }
        } else {
            /* Post-window drain: flush subscriber PUBACKs and wait for inflight QoS 1 */
            bool any_pending = false;
            for (unsigned i = 0; i < b->total_conns; i++) {
                struct conn *c = &b->conns[i];
                if (!c->failed && c->wlen > c->woff) {
                    conn_flush(b, c);
                    any_pending = true;
                }
                if (qos == 1 && c->role == ROLE_PUB && !c->failed && c->inflight > 0) {
                    any_pending = true;
                }
            }
            if (qos == 1 && !any_pending && now >= end + 150ULL * NS_PER_MS) {
                bool all_acked_delivered = true;
                for (uint64_t i = warmup_count; i < total_count; i++) {
                    if (b->recs[i].ack_ns && b->recs[i].ack_reason < 128 && !b->recs[i].recv_ns) {
                        all_acked_delivered = false;
                        break;
                    }
                }
                if (all_acked_delivered) break;
            }
        }

        /* Compute exact nanosecond sleep deadline so we never busy-spin */
        now = now_ns();
        bool ready_to_send = false;
        if (now < end) {
            for (unsigned p = 0; p < pairs; p++) {
                struct conn *pub = &b->conns[pairs + p];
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
                if (next_idx < total_count && b->recs[next_idx].scheduled_ns < deadline) {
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
        }
        poll_once_ns(b, timeout_ns);
    }

    uint64_t gen_cpu_drain_end = proc_cpu_ns();
    if (!meas_started) {
        meas_wall_start = meas_start;
        gen_cpu_start = gen_cpu_drain_end;
    }
    if (!meas_ended) {
        meas_wall_end = now_ns();
        gen_cpu_win_end = gen_cpu_drain_end;
        sync_emit(b->sync_fd, "MEAS_END\n");
    }
    sync_emit(b->sync_fd, "DRAIN_END\n");

    double dur_s = (double)duration_ms / 1000.0;
    double wall_win_s = (meas_wall_end > meas_wall_start)
                            ? (double)(meas_wall_end - meas_wall_start) / 1e9
                            : dur_s;
    double gen_cpu_win_s = (double)(gen_cpu_win_end - gen_cpu_start) / 1e9;
    double gen_cpu_steady_s = (double)(gen_cpu_drain_end - gen_cpu_start) / 1e9;
    double gen_cpu_util = (wall_win_s > 0.0) ? (gen_cpu_win_s / wall_win_s) : 0.0;

    struct bench_stats st;
    compute_stats(b, meas_wall_start, meas_wall_end, gen_cpu_win_s, gen_cpu_steady_s, gen_cpu_util, &st);
    print_stats_json(b, &st, dur_s);

    for (unsigned i = 0; i < b->total_conns; i++) {
        if (b->conns[i].fd >= 0 && !b->conns[i].failed) {
            uint8_t disc[2] = {0xe0, 0};
            conn_append(&b->conns[i], disc, 2);
            conn_flush(b, &b->conns[i]);
        }
    }
    bench_free(b);
    return 0;
}
