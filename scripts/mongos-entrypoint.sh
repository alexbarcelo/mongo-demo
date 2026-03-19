#!/bin/bash
# mongos-entrypoint.sh
#
# Bootstraps all three replica sets (configRS, rs1, rs2) before starting mongos.
# This runs inside the mongos container, which can reach all mongod containers
# via the shared Docker network.
#
# Execution flow:
#   1. Wait for all mongod instances to accept connections
#   2. Init configRS  → wait for primary election
#   3. Init rs1       → wait for primary election
#   4. Init rs2       → wait for primary election
#   5. exec mongos    (replaces this shell process)

set -euo pipefail

MONGOSH="mongosh --quiet --norc"

# ── Helpers ────────────────────────────────────────────────────────────────────

wait_for_mongo() {
  local host="$1"
  echo "  ⏳  Waiting for $host to accept connections..."
  until $MONGOSH --host "$host" --eval "db.adminCommand('ping').ok" 2>/dev/null | grep -q "1"; do
    sleep 2
  done
  echo "  ✅  $host is up"
}

init_rs() {
  local host="$1"
  local config="$2"
  local name="$3"

  # rs.initiate() is idempotent: it fails if the RS is already initialized,
  # which we catch and ignore.
  echo "  🔧  Initiating replica set $name..."
  $MONGOSH --host "$host" --eval "
    try {
      rs.status();
      print('  ↩   $name already initialized, skipping');
    } catch (e) {
      var result = rs.initiate($config);
      print('  rs.initiate result: ' + JSON.stringify(result));
    }
  " 2>/dev/null || true
}

wait_for_primary() {
  local host="$1"
  local name="$2"
  echo "  ⏳  Waiting for a primary in $name..."
  until $MONGOSH --host "$host" --eval "db.hello().isWritablePrimary" 2>/dev/null | grep -q "true"; do
    sleep 2
  done
  echo "  ✅  $name has elected a primary"
}

# ── Step 1: Wait for all mongod instances ─────────────────────────────────────

echo ""
echo "════════════════════════════════════════════"
echo " Phase 1: Waiting for all mongod instances"
echo "════════════════════════════════════════════"

wait_for_mongo configsvr1:27017
wait_for_mongo configsvr2:27017
wait_for_mongo configsvr3:27017
wait_for_mongo shard1a:27017
wait_for_mongo shard1b:27017
wait_for_mongo shard1-arbiter:27017
wait_for_mongo shard2a:27017
wait_for_mongo shard2b:27017
wait_for_mongo shard2-arbiter:27017

# ── Step 2: Config Server Replica Set ─────────────────────────────────────────
#
# configRS is a SPECIAL replica set dedicated to storing cluster metadata.
# It must be declared with configsvr: true.
# mongos will not start unless this RS has an elected primary.

echo ""
echo "════════════════════════════════════════════"
echo " Phase 2: Config Server Replica Set (configRS)"
echo "════════════════════════════════════════════"

init_rs "configsvr1:27017" '{
  _id: "configRS",
  configsvr: true,
  members: [
    { _id: 0, host: "configsvr1:27017" },
    { _id: 1, host: "configsvr2:27017" },
    { _id: 2, host: "configsvr3:27017" }
  ]
}' "configRS"

wait_for_primary "configsvr1:27017" "configRS"

# ── Step 3: Shard 1 Replica Set ───────────────────────────────────────────────
#
# rs1 is a standard replica set acting as Shard 1.
# priority:2 on shard1a makes it the preferred primary.
# shard1-arbiter has arbiterOnly:true — it votes but holds no data.

echo ""
echo "════════════════════════════════════════════"
echo " Phase 3: Shard 1 Replica Set (rs1)"
echo "════════════════════════════════════════════"

init_rs "shard1a:27017" '{
  _id: "rs1",
  members: [
    { _id: 0, host: "shard1a:27017",       priority: 2 },
    { _id: 1, host: "shard1b:27017",       priority: 1 },
    { _id: 2, host: "shard1-arbiter:27017", arbiterOnly: true }
  ]
}' "rs1"

wait_for_primary "shard1a:27017" "rs1"

# ── Step 4: Shard 2 Replica Set ───────────────────────────────────────────────

echo ""
echo "════════════════════════════════════════════"
echo " Phase 4: Shard 2 Replica Set (rs2)"
echo "════════════════════════════════════════════"

init_rs "shard2a:27017" '{
  _id: "rs2",
  members: [
    { _id: 0, host: "shard2a:27017",       priority: 2 },
    { _id: 1, host: "shard2b:27017",       priority: 1 },
    { _id: 2, host: "shard2-arbiter:27017", arbiterOnly: true }
  ]
}' "rs2"

wait_for_primary "shard2a:27017" "rs2"

# ── Step 5: Start mongos ───────────────────────────────────────────────────────
#
# Now that configRS has a primary, mongos can read its metadata and start.
# exec replaces this shell so mongos becomes PID 1 (catches SIGTERM properly).

echo ""
echo "════════════════════════════════════════════"
echo " Phase 5: Starting mongos"
echo "════════════════════════════════════════════"
echo "  🚀  exec mongos --configdb configRS/configsvr1:27017,configsvr2:27017,configsvr3:27017"
echo ""

exec mongos \
  --configdb configRS/configsvr1:27017,configsvr2:27017,configsvr3:27017 \
  --bind_ip_all \
  --port 27017
