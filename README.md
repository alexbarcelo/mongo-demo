# MongoDB Sharded Cluster — Demo

A self-contained local deployment of a MongoDB sharded cluster.

The goal is to make the core concepts of sharding and distributed metadata
**visible and explorable**, not just described.

## AI Disclaimer

There is a lot of AI generated text in this repository —both "code" (YAML, scripts, JS)
and documentation.

However, there is also a lot of human fine tunning and fixed allucinations here and there.
This means that the purpose and goals have been vetted by a human but maybe some comments
or some direction might be partially allucinated. Take with a grain of salt and, 
when in doubt, always check the documentation or other reliable resources.

---

## What is sharding?

A single MongoDB server can only hold as much data as its disk allows and handle
as many requests as its CPU/RAM allow. **Sharding** is MongoDB's answer to
horizontal scaling: data is split across multiple servers called **shards**, and
a router called **mongos** makes the split invisible to the application.

Three key ideas underpin everything in this demo:

| Concept | What it means |
|---|---|
| **Shard** | A replica set that owns a subset of the data |
| **Chunk** | A contiguous range of the shard key; the unit of data movement |
| **mongos** | A stateless query router; the only thing clients talk to |

The **config servers** are the source of truth for the cluster's metadata: which
shard owns which chunk range, which collections are sharded, and where all the
shards are.

---

## Architecture

```
                 ┌──────────────────────────────────────────┐
                 │           Config Server RS               │
                 │   configsvr1 — configsvr2 — configsvr3   │
                 │             (replSet: configRS)          │
                 └────────────────┬─────────────────────────┘
                                  │  metadata
                             ┌────▼─────┐
                             │  mongos  │  ← query router  (localhost:27017)
                             └────┬─────┘
                   ┌──────────────┴──────────────┐
            ┌──────▼──────┐               ┌──────▼──────┐
            │   Shard 1   │               │   Shard 2   │
            │ (replSet:   │               │ (replSet:   │
            │    rs1)     │               │    rs2)     │
            │ ─────────── │               │ ─────────── │
            │  shard1a    │               │  shard2a    │
            │  shard1b    │               │  shard2b    │
            │  shard1-arb │               │  shard2-arb │
            └─────────────┘               └─────────────┘
```

Each shard is a **3-member replica set**: two data-bearing nodes and one
**arbiter**. The arbiter participates in elections to avoid split-brain, but
holds no data, keeping the resource footprint small for a local demo.

---

## Prerequisites

- Docker with the Compose plugin (`docker compose version`)

Optional:
- `mongosh` installed locally (for connecting from the host)

The steps below will use the `mongosh` binary within the containers,
to minimize the external dependencies.

---

## Step 1 — Start the cluster

Run

```bash
$ docker compose up -d
```

This launches severval containers:
- 3 config servers
- 6 shard nodes (3 per shard, including arbiters)
- 1 mongos (the entry point for all queries)
- 1 cluster-init (seeds the cluster, then exits)
- 1 mongo-express (web UI at http://localhost:8081)

### What happens during startup

Startup is orchestrated in five phases by `scripts/mongos-entrypoint.sh`, which
runs inside the mongos container:

1. **Wait for all mongod instances** to accept connections. All 9 mongod
   containers start in parallel; the entrypoint polls each one until it
   responds to a ping.

2. **Initialize configRS** — calls `rs.initiate()` on the config server replica
   set. The three config servers elect a primary among themselves.

3. **Initialize rs1** — same process for Shard 1's replica set.

4. **Initialize rs2** — same for Shard 2.

5. **Start mongos** — only now, after all replica sets have elected a primary,
   does mongos start. mongos needs configRS to be up because it reads the chunk
   map at startup.

After mongos is healthy, the **cluster-init** container runs
`scripts/init-cluster.js` to register shards, enable sharding, and seed data.

### How to follow the progress

```bash
# All containers together
docker compose logs -f

# Only the cluster-init output (shows the step-by-step init progress)
docker compose logs cluster-init

# Quick container status (cluster-init should end as "Exited (0)")
docker compose ps
```

The first run takes long. This is because all images must be downloaded
(which might be a couple of minutes, depending on your internet connectivity)
and then internal processes, such as replica set elections, must complete 
(which might be a few minutes). Then, cluster-init is able to run and initialize
all dummy data and sharding configuration.

---

## Step 2 — Looking at the cluster's guts

Wait for `cluster-init` to finish (either you can see an `Exited (0)`
when running the `docker compose ps` or its logs show `✅  Cluster fully initialized!`.

Then we can open a mongo shell:

```bash
docker compose exec -it mongos /bin/mongosh
```

(If you have `mongosh` executed locally or wanted to run some code that uses MongoDB,
you would connect to `localhost:27017` because the mongos is exposing that port. 
That would be the Query Router in the architecture and that would be the endpoint that
you would use within your application).

### 2.1 — Overall cluster status (`sh.status()`)

`sh.status()` is the quickest way to see the whole cluster at a glance. It
prints:
- The registered shards and their replica set connection strings
- Active mongos instances
- For each sharded collection: the shard key and how chunks are distributed

**What to look for:** both `rs1` and `rs2` appear under "shards", and both
collections (`ecommerce.orders`, `ecommerce.products`) appear with chunks on
each shard.

### 2.2 — Registered shards

We can use Mongo Express (available through the exposed port at [localhost:8081](http://localhost:8081)) 
and go to the config database. This is a special database (with metadata, used internally)
and see the following in the `shards` collection:

```
rs1  host: rs1/shard1a:27017,shard1b:27017  state: 1
rs2  host: rs2/shard2a:27017,shard2b:27017  state: 1
```

mongos stores one document per shard in `config.shards`. `state: 1` means
active. The host string is the full replica set connection string — mongos uses
this to find all members of each shard.

### 2.3 — Document distribution

Let's look at the distribution in the `ecommerce.orders`:

```js
use ecommerce
db.orders.getShardDistribution()
```

This shows the actual number of documents and bytes on each
shard. After inserting 500 orders with hashed sharding, you should see roughly
250 documents on each shard. Statistically speaking, we expect a good balancing
(assuming the hash function behaves nicely).

The same can be run in the `products` collection:

```
db.products.getShardDistribution()
```

### 2.4 — Query routing: targeted vs scatter-gather

This is one of the most important concepts in sharding:

**Targeted query** — mongos knows exactly which shard to ask:

```js
// Hashed key: hash("CUST-007") maps to one chunk on one shard
db.orders.find({ customer_id: "CUST-007" })

// Ranged key: category "Electronics" falls in rs1's range
db.products.find({ category: "Electronics" })
```

**Scatter-gather** — mongos cannot determine the target from the query alone:
```js
// "status" is not the shard key — mongos must ask every shard
db.orders.find({ status: "delivered" })
```

To see the `queryPlanner` information we can use the `explain`ability from MongoDB, i.e.:

```js
db.orders.explain().find({ customer_id: "CUST-007" })
```

### 2.5 — Inspecting the chunk map

Chunks are the unit of data distribution. Each chunk owns a contiguous range of
the shard key space, and the config servers track which shard owns which chunk.
When a chunk grows beyond the size threshold (1 MB in this demo), the balancer
splits it and may migrate the new chunk to a less-loaded shard.

The chunk metadata lives in the `config` database, accessible through mongos:

```js
use config
for (const ns of ['ecommerce.orders', 'ecommerce.products']) {
  const coll = db.collections.findOne({ _id: ns })
  print('\n' + ns)
  db.chunks.aggregate([
    { $match: { uuid: coll.uuid } },
    { $group: { _id: '$shard', chunks: { $sum: 1 } } },
    { $sort:  { _id: 1 } }
  ]).forEach(r => print('  ' + r._id + ' → ' + r.chunks + ' chunk(s)'))
}
```

Expected:
```
ecommerce.orders
  rs1 → 1 chunk(s)
  rs2 → 1 chunk(s)

ecommerce.products
  rs1 → 1 chunk(s)
  rs2 → 1 chunk(s)
```

To see the actual key boundaries of each chunk:

```js
use config
const productsUUID = db.collections.findOne({_id: 'ecommerce.products'}).uuid
db.chunks.find({ uuid: productsUUID }, { shard:1, min:1, max:1, _id:0 })
  .sort({ 'min.category': 1 })
  .forEach(c => print(c.shard + '  ' + EJSON.stringify(c.min) + ' → ' + EJSON.stringify(c.max)))
```

Expected:
```
rs1  {"category":{"$minKey":1},"_id":{"$minKey":1}} → {"category":"Food","_id":{"$minKey":1}}
rs2  {"category":"Food","_id":{"$minKey":1}} → {"category":{"$maxKey":1},"_id":{"$maxKey":1}}
```

This directly shows the split point chosen in `init-cluster.js`: categories that
sort before "Food" (Beauty, Books, Clothing, Electronics) live on rs1; "Food"
and above (Food, Home, Sports, Toys) live on rs2.

When sharding by hash, the boundaries will not be human-friendly:

```js
use config
const ordersUUID = db.collections.findOne({ _id: 'ecommerce.orders' }).uuid
db.chunks.find({ uuid: ordersUUID }, { shard:1, min:1, max:1, _id:0 })
  .sort({ 'min.customer_id': 1 })
  .forEach(c => print('  ' + c.shard + '  ' + EJSON.stringify(c.min) + ' → ' + EJSON.stringify(c.max)))
```

The output here looks like:
```
  rs1  {"customer_id":{"$minKey":1}} → {"customer_id":0}
  rs2  {"customer_id":0} → {"customer_id":{"$maxKey":1}}
```

Unlike the ranged case, we are seeing the **hash** boundaries. What matters is that each shard owns 
a disjoint slice of the hash space, so writes are spread evenly regardless of the actual `customer_id` values.

---

## Stopping and resetting

**Stop the cluster (keep data):**
```bash
docker compose down
```
Containers are removed but Docker volumes are preserved. `docker compose up -d`
resumes the cluster in its previous state.

However, given that there are initialization containers that create dummy data and so on,
maybe it is a better idea to do the full reset as to ensure that nothing breaks
(keep reading).

**Full reset (delete all data):**
```bash
docker compose down -v
```
The `-v` flag removes all Docker volumes. The next `docker compose up -d` starts
completely from scratch, including re-running cluster-init.
