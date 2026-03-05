#!/usr/bin/env sh
# ─────────────────────────────────────────────────────────────────────────────
# Entrypoint: shard TOTAL_CLIENTS and MSG_RATE evenly across BENCH_INSTANCES.
#
# Docker Compose assigns the replica index via the hostname in the format
#   <service>-<index>   (e.g.  bench-1, bench-3)
# We extract the trailing integer and use it as the shard index (0-based).
# ─────────────────────────────────────────────────────────────────────────────
set -e

INSTANCES="${BENCH_INSTANCES:-1}"
TOTAL_CLIENTS="${TOTAL_CLIENTS:-1000}"
MSG_RATE="${MSG_RATE:-0}"
CONNECT_RATE="${CONNECT_RATE:-200}"

# ── Derive shard index from hostname ──────────────────────────────────────────
HOSTNAME_RAW="$(hostname)"
# hostname format: bench-1, bench-2, …  (Docker Compose default)
INDEX="$(echo "$HOSTNAME_RAW" | grep -oE '[0-9]+$' || echo '1')"
INDEX=$(( INDEX - 1 ))   # make 0-based
[ "$INDEX" -lt 0 ] && INDEX=0

# ── Shard clients ─────────────────────────────────────────────────────────────
# Integer division; last shard gets the remainder.
BASE=$(( TOTAL_CLIENTS / INSTANCES ))
REMAINDER=$(( TOTAL_CLIENTS % INSTANCES ))
LAST=$(( INSTANCES - 1 ))

if [ "$INDEX" -eq "$LAST" ]; then
    MY_CLIENTS=$(( BASE + REMAINDER ))
else
    MY_CLIENTS=$BASE
fi

# ── Shard message rate ────────────────────────────────────────────────────────
if [ "$MSG_RATE" -gt 0 ]; then
    BASE_RATE=$(( MSG_RATE / INSTANCES ))
    RATE_REM=$(( MSG_RATE % INSTANCES ))
    if [ "$INDEX" -eq "$LAST" ]; then
        MY_MSG_RATE=$(( BASE_RATE + RATE_REM ))
    else
        MY_MSG_RATE=$BASE_RATE
    fi
else
    MY_MSG_RATE=0
fi

# ── Unique client-ID prefix per shard ────────────────────────────────────────
MY_PREFIX="${CLIENT_PREFIX:-bench}-${INDEX}"

echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo " Shard ${INDEX}/${INSTANCES}"
echo "  clients      : ${MY_CLIENTS}"
echo "  msg rate     : ${MY_MSG_RATE} msg/s"
echo "  connect rate : ${CONNECT_RATE} conn/s"
echo "  client prefix: ${MY_PREFIX}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

# ── Build flag arguments ───────────────���───────────────────────────────────────
ARGS="\
  -broker        ${BROKER:-tcp://broker:1883} \
  -topic         ${TOPIC:-bench/test} \
  -size          ${PAYLOAD_SIZE:-256} \
  -clients       ${MY_CLIENTS} \
  -messages      ${MESSAGES:-0} \
  -connect-rate  ${CONNECT_RATE} \
  -msg-rate      ${MY_MSG_RATE} \
  -qos           ${QOS:-0} \
  -keepalive     ${KEEPALIVE:-60} \
  -client-prefix ${MY_PREFIX} \
  -conn-timeout  ${CONN_TIMEOUT:-30} \
  -pub-timeout   ${PUB_TIMEOUT:-10}"

[ -n "${PAYLOAD}"  ] && ARGS="${ARGS} -payload  '${PAYLOAD}'"
[ "${RETAIN:-false}"  = "true"   ] && ARGS="${ARGS} -retain"
[ "${VERBOSE:-false}" = "true"   ] && ARGS="${ARGS} -verbose"
[ -n "${USERNAME}" ] && ARGS="${ARGS} -username ${USERNAME}"
[ -n "${PASSWORD}" ] && ARGS="${ARGS} -password ${PASSWORD}"

# shellcheck disable=SC2086
exec /app/mqtt-bench $ARGS