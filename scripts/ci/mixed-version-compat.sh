#!/usr/bin/env bash
# SPDX-License-Identifier: MIT OR Apache-2.0
#
# MIXED-VERSION compatibility SMOKE (#527, rolling-upgrade + #391/#392 upgrade epic).
#
# The load-bearing direction for a rolling upgrade is FORWARD-LOAD: a NEW binary (vN, HEAD) must
# load a snapshot a PREVIOUS binary (vN-1, the latest release) wrote. If the on-disk snapshot format
# silently drifts, a rolling upgrade would start the new node with an EMPTY keyspace (or refuse to
# boot). This script proves the forward-load direction end to end, plus a small RESP wire smoke, so
# a format regression is caught in CI rather than in a live upgrade.
#
# The way back counts as well: if the new version does not run as it should, `ironcache upgrade` puts
# the old one back, and that gets what the new one has saved when it was stopped (docs/UPGRADE.md,
# "Rollback").
#
# What it does:
#   1. boot OLD (vN-1) with a data_dir, seed a representative multi-type dataset, SAVE, stop it;
#   2. assert the on-disk snapshot files exist (dump.manifest + per-shard dump-shard-*.icss);
#   3. boot NEW (vN, HEAD) on the SAME data_dir (load-on-boot), wait until /readyz reports every
#      shard finished loading, then read every seeded key back and assert the values MATCH;
#   4. run a handful of representative RESP commands against BOTH servers as a wire smoke;
#   5. let NEW write a dataset of its own, and stop it without a SAVE;
#   6. boot OLD on the SAME data_dir once more, and read back what both of them have written.
#
# SCOPE (deliberately BOUNDED, this is a smoke not the full suite): a curated set of the core value
# types (string, integer-shaped string, large string, a string changed in place, bits, HyperLogLog,
# TTL, list, hash, a hash field with a TTL, set, zset) round-tripped across versions, small ones and
# some with a thousand elements. The DEEP cross-version RESP surface (every command, RESP2 vs RESP3,
# a vN client against a vN-1 server for the whole command table) is DEFERRED; the differential gate
# already pins an exact Redis and asserts the RESP surface per version, so the highest-value
# cross-VERSION check here is that each version loads what the other one has saved, which no other
# gate covers.
#
# Usage:
#   OLD_IRONCACHE_BIN=/path/to/old/ironcache NEW_IRONCACHE_BIN=/path/to/new/ironcache \
#     scripts/ci/mixed-version-compat.sh
#   (or positionally: scripts/ci/mixed-version-compat.sh OLD_BIN NEW_BIN)
#
# A local self-test passes the SAME HEAD binary as both OLD and NEW: it exercises the whole
# save -> reload -> readback path (proving the script + the snapshot round-trip), while the REAL
# cross-version guarantee can only be confirmed once CI runs it with an actual prior-release binary.
set -euo pipefail

OLD_BIN="${1:-${OLD_IRONCACHE_BIN:-}}"
NEW_BIN="${2:-${NEW_IRONCACHE_BIN:-}}"

if [ -z "${OLD_BIN}" ] || [ -z "${NEW_BIN}" ]; then
  echo "usage: OLD_IRONCACHE_BIN=... NEW_IRONCACHE_BIN=... $0 (or: $0 OLD_BIN NEW_BIN)" >&2
  exit 2
fi
for b in "${OLD_BIN}" "${NEW_BIN}"; do
  if [ ! -x "${b}" ]; then echo "not an executable: ${b}" >&2; exit 2; fi
done
if ! command -v python3 >/dev/null 2>&1; then
  echo "python3 is required (the RESP client is a tiny embedded python3 script)" >&2
  exit 2
fi

echo "OLD (vN-1): ${OLD_BIN}"
"${OLD_BIN}" --version || true
echo "NEW (vN)  : ${NEW_BIN}"
"${NEW_BIN}" --version || true

WORK="$(mktemp -d)"
DATA_DIR="${WORK}/data"
mkdir -p "${DATA_DIR}"
# A tiny, dependency-free RESP2 client: connect, send ONE command array, print the reply in a
# normalized textual form (OK/PONG/int/bulk/array), exit 3 on an unexpected RESP error, 4 on a
# connection failure. Kept in a temp file so the orchestration below stays readable.
RESP_PY="${WORK}/resp.py"
cat > "${RESP_PY}" <<'PY'
import socket, sys

def read_reply(f):
    line = f.readline()
    if not line:
        raise SystemExit(4)
    t, rest = line[:1], line[1:].rstrip(b"\r\n")
    if t == b"+":
        return rest.decode("utf-8", "replace")
    if t == b"-":
        sys.stderr.write("RESP error: " + rest.decode("utf-8", "replace") + "\n")
        raise SystemExit(3)
    if t == b":":
        return rest.decode()
    if t == b"$":
        n = int(rest)
        if n < 0:
            return "(nil)"
        data = b""
        while len(data) < n:
            chunk = f.read(n - len(data))
            if not chunk:
                raise SystemExit(4)
            data += chunk
        f.read(2)  # trailing CRLF
        return data.decode("utf-8", "replace")
    if t == b"*":
        n = int(rest)
        if n < 0:
            return "(nil)"
        return "\n".join(read_reply(f) for _ in range(n))
    raise SystemExit("unexpected RESP type: %r" % t)

def main():
    host, port = sys.argv[1], int(sys.argv[2])
    args = [a.encode() for a in sys.argv[3:]]
    frame = b"*%d\r\n" % len(args)
    for a in args:
        frame += b"$%d\r\n%s\r\n" % (len(a), a)
    try:
        s = socket.create_connection((host, port), timeout=5)
    except OSError:
        raise SystemExit(4)
    with s:
        s.sendall(frame)
        f = s.makefile("rb")
        sys.stdout.write(read_reply(f))

main()
PY

resp() { python3 "${RESP_PY}" 127.0.0.1 "$@"; }

# The server that runs, if there is one.
PID=""
cleanup() {
  if [ -n "${PID}" ]; then kill "${PID}" 2>/dev/null || true; fi
  # A server saves its data when it stops, so there are new files until it is gone.
  wait
  rm -rf "${WORK}"
}
trap cleanup EXIT

# Grab a free TCP port by binding :0 and releasing it (racy in theory, fine for a CI smoke).
free_port() {
  python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
}

# Poll RESP PING until the server answers PONG (it accepts connections only after its shards bind).
wait_ping() {
  local port="$1"
  for _ in $(seq 1 150); do
    if [ "$(resp "${port}" PING 2>/dev/null || true)" = "PONG" ]; then return 0; fi
    sleep 0.2
  done
  echo "server on :${port} never answered PING" >&2
  return 1
}

# Poll /readyz until HTTP 200: on a load-on-boot restart this flips to ready ONLY after EVERY shard
# has finished loading its snapshot, so it is the correct gate before reading a reloaded keyspace.
wait_readyz() {
  local mport="$1"
  for _ in $(seq 1 150); do
    if curl -fsS -o /dev/null "http://127.0.0.1:${mport}/readyz" 2>/dev/null; then return 0; fi
    sleep 0.2
  done
  echo "/readyz on :${mport} never reported ready" >&2
  return 1
}

# The representative corpus. Each entry is a set of write commands; the checks run after reload.
BIG_VALUE="$(python3 -c 'print("x" * 512)')"
MANY="$(seq 1 1000)"

# seed_dataset PORT PREFIX: keys whose names begin with PREFIX.
seed_dataset() {
  local port="$1" key="$2" pairs
  resp "${port}" SET "${key}:str" "hello world" >/dev/null
  resp "${port}" SET "${key}:int" 1234567890 >/dev/null
  resp "${port}" SET "${key}:big" "${BIG_VALUE}" >/dev/null
  # Changed where they are: short, but not stored like a short value that was SET.
  resp "${port}" SET "${key}:appended" hello >/dev/null
  resp "${port}" APPEND "${key}:appended" " world" >/dev/null
  resp "${port}" APPEND "${key}:digits" 12 >/dev/null
  resp "${port}" APPEND "${key}:digits" 34 >/dev/null
  resp "${port}" SETBIT "${key}:bits" 7 1 >/dev/null
  # A comfortably-long TTL so it is still positive after the reload.
  resp "${port}" SET "${key}:ttl" persists EX 100000 >/dev/null
  resp "${port}" RPUSH "${key}:list" a b c >/dev/null
  resp "${port}" HSET "${key}:hash" f1 v1 f2 v2 >/dev/null
  resp "${port}" SADD "${key}:set" x y z >/dev/null
  resp "${port}" ZADD "${key}:zset" 1 one 2 two >/dev/null
  resp "${port}" PFADD "${key}:hll" x y z >/dev/null
  # One of its fields has a TTL of its own.
  resp "${port}" HSET "${key}:fields" stays v1 goes v2 >/dev/null
  resp "${port}" HEXPIRE "${key}:fields" 100000 FIELDS 1 goes >/dev/null
  # Large ones are stored in another way.
  pairs="$(seq 1 1000 | sed 's/.*/& &/')"
  # shellcheck disable=SC2086 # each number is a word
  {
    resp "${port}" RPUSH "${key}:long-list" ${MANY} >/dev/null
    resp "${port}" SADD "${key}:large-set" ${MANY} >/dev/null
    resp "${port}" HSET "${key}:large-hash" ${pairs} >/dev/null
    resp "${port}" ZADD "${key}:large-zset" ${pairs} >/dev/null
  }
}

FAILED=0
check() {
  local what="$1" got="$2" want="$3"
  if [ "${got}" = "${want}" ]; then
    got="${got//$'\n'/ }"
    echo "  ok   ${what}: '${got:0:60}'"
  else
    echo "  FAIL ${what}: got '${got}' want '${want}'" >&2
    FAILED=1
  fi
}

# A TTL must be a positive integer (it persisted across the version boundary): -2 = missing, -1 = no TTL,
# both are failures here.
check_ttl() {
  local what="$1" ttl="$2"
  if [ "${ttl}" -gt 0 ] 2>/dev/null; then
    echo "  ok   ${what}: ${ttl} (>0)"
  else
    echo "  FAIL ${what}: got '${ttl}', want a positive TTL" >&2
    FAILED=1
  fi
}

# verify_dataset PORT PREFIX
verify_dataset() {
  local port="$1" key="$2"
  check "GET ${key}:str"         "$(resp "${port}" GET "${key}:str")"         "hello world"
  check "GET ${key}:int"         "$(resp "${port}" GET "${key}:int")"         "1234567890"
  check "GET ${key}:big"         "$(resp "${port}" GET "${key}:big")"         "${BIG_VALUE}"
  check "GET ${key}:appended"    "$(resp "${port}" GET "${key}:appended")"    "hello world"
  check "INCR ${key}:digits"     "$(resp "${port}" INCR "${key}:digits")"     "1235"
  check "DECR ${key}:digits"     "$(resp "${port}" DECR "${key}:digits")"     "1234"
  check "BITCOUNT ${key}:bits"   "$(resp "${port}" BITCOUNT "${key}:bits")"   "1"
  check "LRANGE ${key}:list"     "$(resp "${port}" LRANGE "${key}:list" 0 -1)" "$(printf 'a\nb\nc')"
  check "HGET ${key}:hash f1"    "$(resp "${port}" HGET "${key}:hash" f1)"    "v1"
  check "HGET ${key}:hash f2"    "$(resp "${port}" HGET "${key}:hash" f2)"    "v2"
  check "SISMEMBER ${key}:set y" "$(resp "${port}" SISMEMBER "${key}:set" y)" "1"
  check "ZSCORE ${key}:zset two" "$(resp "${port}" ZSCORE "${key}:zset" two)" "2"
  check "LRANGE ${key}:long-list"  "$(resp "${port}" LRANGE "${key}:long-list" 0 -1)"       "${MANY}"
  check "SORT ${key}:large-set"    "$(resp "${port}" SORT "${key}:large-set")"              "${MANY}"
  check "HKEYS ${key}:large-hash"  "$(resp "${port}" HKEYS "${key}:large-hash" | sort -n)"  "${MANY}"
  check "HVALS ${key}:large-hash"  "$(resp "${port}" HVALS "${key}:large-hash" | sort -n)"  "${MANY}"
  check "ZRANGE ${key}:large-zset" "$(resp "${port}" ZRANGE "${key}:large-zset" 0 -1)"      "${MANY}"
  check "PFCOUNT ${key}:hll"       "$(resp "${port}" PFCOUNT "${key}:hll")"                 "3"
  check "HTTL ${key}:fields stays" "$(resp "${port}" HTTL "${key}:fields" FIELDS 1 stays)"  "-1"
  check_ttl "HTTL ${key}:fields goes" "$(resp "${port}" HTTL "${key}:fields" FIELDS 1 goes)"
  check_ttl "TTL ${key}:ttl"          "$(resp "${port}" TTL "${key}:ttl")"
}

# A minimal RESP wire smoke: representative reads across types must answer (non-error) on this
# server version. Used against BOTH servers to confirm each speaks the shared RESP surface.
resp_wire_smoke() {
  local port="$1" label="$2"
  echo "RESP wire smoke against ${label} (:${port})"
  check "${label} PING"                 "$(resp "${port}" PING)"                 "PONG"
  check "${label} GET compat:str"       "$(resp "${port}" GET compat:str)"       "hello world"
  check "${label} LLEN compat:list"     "$(resp "${port}" LLEN compat:list)"     "3"
  check "${label} HLEN compat:hash"     "$(resp "${port}" HLEN compat:hash)"     "2"
  check "${label} SCARD compat:set"     "$(resp "${port}" SCARD compat:set)"     "3"
  check "${label} ZCARD compat:zset"    "$(resp "${port}" ZCARD compat:zset)"    "2"
}

# boot LABEL BIN: start this program with the data_dir, and wait until it has loaded that. Sets PORT and PID.
boot() {
  local label="$1" bin="$2" mport log
  log="${WORK}/${label}.log"
  PORT="$(free_port)"
  mport="$(free_port)"
  echo "== boot ${label} on :${PORT} =="
  IRONCACHE_DATA_DIR="${DATA_DIR}" "${bin}" server --bind 127.0.0.1 --port "${PORT}" \
    --metrics-addr "127.0.0.1:${mport}" >>"${log}" 2>&1 &
  PID=$!
  # /readyz says 200 only after EVERY shard has loaded its part of the snapshot.
  if ! wait_ping "${PORT}" || ! wait_readyz "${mport}"; then
    tail -n 40 "${log}" >&2
    exit 1
  fi
}

# Stop it, and reap it BEFORE the next one boots (so nothing races on the data_dir or ports). Sets EXIT.
stop() {
  kill -TERM "${PID}" 2>/dev/null || true
  EXIT=0
  wait "${PID}" 2>/dev/null || EXIT=$?
  PID=""
}

# ---- phase 1: OLD writes the snapshot -------------------------------------------------
boot OLD "${OLD_BIN}"
seed_dataset "${PORT}" compat
resp_wire_smoke "${PORT}" "OLD"
check "OLD SAVE" "$(resp "${PORT}" SAVE)" "OK"

# The snapshot must be committed on disk: the manifest (the single commit point) plus at least one
# per-shard file. A missing manifest here means SAVE did not persist (a hard failure).
if [ ! -f "${DATA_DIR}/dump.manifest" ]; then
  echo "FAIL: no dump.manifest written by OLD SAVE" >&2
  ls -la "${DATA_DIR}" >&2 || true
  FAILED=1
fi
shard_files="$(find "${DATA_DIR}" -name 'dump-shard-*.icss' | wc -l | tr -d ' ')"
echo "OLD wrote manifest + ${shard_files} per-shard snapshot file(s) in ${DATA_DIR}"
stop

# ---- phase 2: NEW loads the OLD snapshot (the load-bearing forward-load) --------------
boot NEW "${NEW_BIN}"
echo "== verify NEW loaded every seeded key from the OLD-written snapshot =="
verify_dataset "${PORT}" compat
resp_wire_smoke "${PORT}" "NEW"

# ---- phase 3: NEW goes on, and OLD gets that ------------------------------------------
seed_dataset "${PORT}" since
# It is not told to save. It does that when it is stopped.
stop
check "NEW exit code" "${EXIT}" "0"
boot OLD "${OLD_BIN}"
echo "== verify OLD loaded every key from the NEW-written snapshot =="
verify_dataset "${PORT}" compat
verify_dataset "${PORT}" since
resp_wire_smoke "${PORT}" "OLD"
stop

if [ "${FAILED}" -ne 0 ]; then
  echo "MIXED-VERSION COMPAT: FAILED" >&2
  for label in OLD NEW; do
    echo "---- ${label} server log tail ----" >&2
    tail -n 40 "${WORK}/${label}.log" >&2 || true
  done
  exit 1
fi
echo "MIXED-VERSION COMPAT: PASS (each loaded a snapshot written by the other; RESP surface answered on both)"
