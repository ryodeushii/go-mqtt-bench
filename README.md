# mqtt-bench – Docker Compose setup

Spin up a Mosquitto broker + N bench worker containers with a single command.  
Each worker container has its **own network namespace and port range**, so there
is no need to touch the host OS — all `ulimits` and `sysctls` are applied
per-container inside Compose.

---

## Quick start

```bash
# 1 – copy the example env file and tweak as needed
cp .env.example .env

# 2 – build and launch: broker + 5 bench workers
docker compose up --build --scale bench=5

# Stop cleanly
docker compose down
```

> **Important:** set `BENCH_INSTANCES=` in `.env` to the same number you pass
> to `--scale bench=`.  The entrypoint uses this value to shard clients and
> message-rate evenly across workers.

---

## How the sharding works

```
TOTAL_CLIENTS=50000   BENCH_INSTANCES=5
─────────────────────────────────────────
bench-1  →  10 000 clients,  10 000 msg/s
bench-2  →  10 000 clients,  10 000 msg/s
bench-3  →  10 000 clients,  10 000 msg/s
bench-4  →  10 000 clients,  10 000 msg/s
bench-5  →  10 000 clients,  10 000 msg/s  (+ any remainder)
           ──────────────────────────────
           50 000 clients,  50 000 msg/s  total
```

Each worker is assigned a **unique client-ID prefix** (`bench-0-`, `bench-1-`,
…) so there are never ID collisions on the broker.

---

## Scaling examples

### 100 000 connections, 100 000 msg/s (10 workers)

```bash
# .env
TOTAL_CLIENTS=100000
MSG_RATE=100000
CONNECT_RATE=500        # 500 conn/s × 10 workers = 5 000 conn/s ramp
BENCH_INSTANCES=10

docker compose up --build --scale bench=10
```

Each worker handles 10 000 clients and 10 000 msg/s.  
Each container's port range is `1024–65535` (~64 k ports) → well within limits.

### Finite test – 5 workers, 200 messages each, QoS 1

```bash
# .env
TOTAL_CLIENTS=50000
MESSAGES=200
MSG_RATE=20000
QOS=1
BENCH_INSTANCES=5

docker compose up --build --scale bench=5
```

### Rate-controlled ramp – slow connect, fast publish

```bash
# .env
TOTAL_CLIENTS=20000
CONNECT_RATE=100          # 100 conn/s per worker = very gentle ramp
MSG_RATE=40000
BENCH_INSTANCES=4

docker compose up --build --scale bench=4
```

---

## Per-container resource limits

| Setting | Broker container | Bench container |
|---------|-----------------|-----------------|
| `ulimit nofile` | 300 000 | 150 000 |
| `net.ipv4.ip_local_port_range` | *(not needed)* | `1024 65535` |
| `net.core.somaxconn` | 65 535 | – |
| `net.ipv4.tcp_fin_timeout` | 15 | 15 |
| `net.ipv4.tcp_tw_reuse` | 1 | 1 |

These are applied inside each container's network/OS namespace.  
**No host-level changes required.**

---

## Watching live output

```bash
# Follow all bench workers
docker compose logs -f bench

# Follow a specific shard
docker compose logs -f bench-3
```

Each worker prints a live line every second:

```
[14:32:01]  active= 10000  conn_err=0  published=  843201  pub_err=0  rate=   9982 msg/s
```

And a final summary when finished or interrupted:

```
══════════════════════ Results ══════════════════════
  Total duration  : 30.412s
  Published       : 300000
  Pub errors      : 0
  Conn errors     : 0
  Throughput      : 9861.33 msg/s
  Avg latency     : 1.823ms
  Min latency     : 312µs
  Max latency     : 48.7ms
═════════════════════════════════════════════════════
```

---

## File layout

```
.
├── docker-compose.yml       # broker + bench services
├── Dockerfile               # multi-stage Go build → minimal Alpine image
├── entrypoint.sh            # shards env-vars, calls mqtt-bench
├── .env.example             # all knobs in one place
├── mosquitto/
│   └── mosquitto.conf       # broker tuning (max_connections, logging, …)
├── main.go                  # bench tool source
├── go.mod
└── go.sum
```

---

## Notes on port-range capacity

| Containers per host | Max connections (theoretical) |
|--------------------:|------------------------------:|
| 1 | ~64 000 |
| 2 | ~128 000 |
| 5 | ~320 000 |
| 10 | ~640 000 |

The broker is the real bottleneck at scale; Mosquitto is single-threaded per
listener.  For >200 k connections consider running multiple broker containers
behind an L4 load-balancer (HAProxy / Nginx stream), each on a different port.