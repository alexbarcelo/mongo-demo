// init-cluster.js
// Executed by the cluster-init container via:
//   mongosh --host mongos --port 27017 /scripts/init-cluster.js
//
// Responsibilities:
//   1. Register both shards with mongos
//   2. Enable sharding on the "ecommerce" database
//   3. Shard two collections with DIFFERENT strategies (hashed vs ranged)
//   4. Pre-split chunks so both shards hold data from the start
//   5. Seed realistic dummy data

"use strict";

// ── Idempotency guard ─────────────────────────────────────────────────────────
const ecommerce = db.getSiblingDB("ecommerce");
if (ecommerce.orders.countDocuments() > 0) {
  print("✅  Data already seeded. Nothing to do.");
  quit(0);
}

// ─────────────────────────────────────────────────────────────────────────────
// STEP 1 — Set cluster-wide default write concern
//
// The replicasets include an arbiter, which does not hold data (only votes).
//
// This means that writes should be acknowledged by the primary only (w:1) to 
// maintain high availability, otherwise a failure in any of the two nodes
// will result in the loss of majority acknowledgment (w:majority) and cause 
// all writes to block.
// ─────────────────────────────────────────────────────────────────────────────

print("\n══════════════════════════════════════════════");
print(" Step 1: Setting cluster-wide default write concern");
print("══════════════════════════════════════════════");

db.adminCommand({
  setDefaultRWConcern: 1,
  defaultWriteConcern: { w: 1 },
});
print("  ✅  Default write concern set to {w:1}");

// ─────────────────────────────────────────────────────────────────────────────
// STEP 2 — Register shards
// sh.addShard() tells mongos where each shard lives.
// We pass the full replica set connection string so mongos knows all members.
// ─────────────────────────────────────────────────────────────────────────────

print("\n══════════════════════════════════════════════");
print(" Step 2: Adding shards");
print("══════════════════════════════════════════════");

sh.addShard("rs1/shard1a:27017,shard1b:27017");
print("  ✅  rs1 (Shard 1) added");

sh.addShard("rs2/shard2a:27017,shard2b:27017");
print("  ✅  rs2 (Shard 2) added");

// Give the balancer a moment to register the shards
sleep(3000);

// ─────────────────────────────────────────────────────────────────────────────
// STEP 3 — Reduce chunk size for demo visibility
// Default chunk size is 128 MB. With small demo data, no auto-splitting occurs.
// We set it to 1 MB so that even our seed data can trigger splits over time.
// ─────────────────────────────────────────────────────────────────────────────

print("\n══════════════════════════════════════════════");
print(" Step 3: Setting chunk size to 1 MB (demo mode)");
print("══════════════════════════════════════════════");

db.getSiblingDB("config").settings.updateOne(
  { _id: "chunksize" },
  { $set: { value: 1 } },
  { upsert: true }
);
print("  ✅  Chunk size → 1 MB");

// ─────────────────────────────────────────────────────────────────────────────
// STEP 4 — Enable sharding on the database
// This registers "ecommerce" in the config server's database registry.
// Collections are NOT yet sharded; you shard them individually.
// ─────────────────────────────────────────────────────────────────────────────

print("\n══════════════════════════════════════════════");
print(" Step 4: Enabling sharding on database 'ecommerce'");
print("══════════════════════════════════════════════");

sh.enableSharding("ecommerce");
print("  ✅  ecommerce sharding enabled");

// ─────────────────────────────────────────────────────────────────────────────
// STEP 4a — Shard 'orders' with a HASHED shard key
//
// Hashed sharding:
//   MongoDB hashes the value of customer_id before assigning it to a chunk.
//   This guarantees a uniform distribution regardless of the key's value
//   distribution (even if 80% of orders come from the same customer).
//
//   sh.shardAndDistributeCollection():
//   It shards the collection AND immediately distributes the initial chunks
//   evenly across all shards — no need to wait for the balancer.
//
// Good for: uniform scatter reads, write-heavy workloads, avoiding hotspots.
// Bad for:  range queries on customer_id (they scatter to all shards).
// ─────────────────────────────────────────────────────────────────────────────

print("\n══════════════════════════════════════════════");
print(" Step 4a: Sharding 'orders' — HASHED on customer_id");
print("══════════════════════════════════════════════");

ecommerce.orders.createIndex({ customer_id: "hashed" });
sh.shardCollection(
  "ecommerce.orders",
  { customer_id: "hashed" },
  false  // unique: false
);
print("  ✅  orders sharded (hashed), 1 chunk per shard distributed across rs1 and rs2");

// ─────────────────────────────────────────────────────────────────────────────
// STEP 4b — Shard 'products' with a RANGED shard key
//
// Ranged sharding:
//   Documents are grouped into contiguous ranges of the shard key value.
//   { category: 1, _id: 1 } — compound key to ensure uniqueness within a range.
//   category is the leading field, so range queries like
//   db.products.find({ category: "Electronics" }) hit a SINGLE shard.
//
//   Without pre-splitting, all data starts on one shard and the balancer
//   migrates chunks over time. We pre-split to make both shards active
//   immediately and make the demo more interesting.
//
// Good for: range queries on category, co-locating related documents.
// Bad for:  monotonically increasing keys (creates write hotspots).
// ─────────────────────────────────────────────────────────────────────────────

print("\n══════════════════════════════════════════════");
print(" Step 4b: Sharding 'products' — RANGED on {category, _id}");
print("══════════════════════════════════════════════");

ecommerce.products.createIndex({ category: 1, _id: 1 });
sh.shardCollection("ecommerce.products", { category: 1, _id: 1 });

// Pre-split at "Food" to create two chunks:
//   Chunk A: { MinKey } → { category: "Food", _id: MinKey }   (Beauty, Books, Clothing, Electronics)
//   Chunk B: { category: "Food", _id: MinKey } → { MaxKey }   (Food, Home, Sports, Toys)
sh.splitAt("ecommerce.products", { category: "Food", _id: MinKey() });

// Explicitly place each chunk on a different shard.
// Without this both chunks could end up on the same shard (the primary shard)
// and the balancer would only migrate them later, if at all with our small dataset.
sh.moveChunk("ecommerce.products", { category: MinKey(), _id: MinKey() }, "rs1");  // Chunk A → rs1
sh.moveChunk("ecommerce.products", { category: "Food",   _id: MinKey() }, "rs2");  // Chunk B → rs2

print("  ✅  products sharded (ranged), split at 'Food'");
print("       rs1 ← { MinKey .. 'Food' }   (Beauty, Books, Clothing, Electronics)");
print("       rs2 ← { 'Food' .. MaxKey }   (Food, Home, Sports, Toys)");

// ─────────────────────────────────────────────────────────────────────────────
// STEP 5 — Seed data
// ─────────────────────────────────────────────────────────────────────────────

print("\n══════════════════════════════════════════════");
print(" Step 5: Seeding data");
print("══════════════════════════════════════════════");

// ── 5a. Products ──────────────────────────────────────────────────────────────
// 8 categories × 5 products = 40 documents.
// Categories A–E map to rs1 (Beauty, Books, Clothing, Electronics); F–Z map to rs2 (Food, Home, Sports, Toys).

const catalog = {
  Books:       [["Clean Code",                35], ["The Pragmatic Programmer", 45],
                ["Designing Data-Intensive Apps", 55], ["MongoDB: The Definitive Guide", 40],
                ["Database Internals",         50]],
  Clothing:    [["Classic T-Shirt",           20], ["Slim-Fit Jeans",           60],
                ["Winter Jacket",            120], ["Canvas Sneakers",          90],
                ["Wool Scarf",               35]],
  Electronics: [["Laptop Pro 15\"",         1200], ["Smartphone X",            800],
                ["Noise-Cancelling Headphones", 150], ["Tablet Air",           500],
                ["Mechanical Keyboard",       110]],
  Food:        [["Single-Origin Coffee",      15], ["Extra Virgin Olive Oil",   12],
                ["Artisan Pasta",              5], ["Dark Chocolate 85%",        8],
                ["Himalayan Pink Salt",        6]],
  Home:        [["Ceramic Table Lamp",        45], ["Memory Foam Pillow",       30],
                ["Handmade Mug",              10], ["Terracotta Plant Pot",      20],
                ["Linen Throw Blanket",       55]],
  Sports:      [["Premium Yoga Mat",          35], ["Adjustable Dumbbell Set",  80],
                ["Trail Running Shoes",      110], ["Insulated Water Bottle",   20],
                ["Foam Roller",              25]],
  Toys:        [["Architecture LEGO Set",     60], ["1000-Piece Puzzle",        25],
                ["Strategy Board Game",       40], ["Giant Plush Bear",         15],
                ["Remote Control Car",        55]],
  Beauty:      [["SPF 50 Sunscreen",          18], ["Argan Oil Shampoo",        12],
                ["Vitamin C Face Cream",      35], ["Tinted Lip Balm",           8],
                ["Retinol Night Serum",       45]],
};

const productDocs = [];
for (const [category, items] of Object.entries(catalog)) {
  for (const [name, price] of items) {
    productDocs.push({
      name,
      category,
      price,
      stock:  Math.floor(Math.random() * 200) + 10,
      rating: Math.round((3.5 + Math.random() * 1.5) * 10) / 10,
    });
  }
}

ecommerce.products.insertMany(productDocs);
print(`  ✅  Inserted ${productDocs.length} products across ${Object.keys(catalog).length} categories`);

// ── 5b. Orders ────────────────────────────────────────────────────────────────
// 500 orders from 50 distinct customers.
// With hashed sharding, hash(customer_id) determines the chunk — documents
// end up spread evenly across rs1 and rs2 regardless of customer frequency.

const allProducts = ecommerce.products.find({}, { _id: 1, name: 1, price: 1 }).toArray();
const statuses    = ["pending", "processing", "shipped", "delivered", "cancelled"];
const orderDocs   = [];

for (let i = 0; i < 500; i++) {
  const customerId = `CUST-${String(Math.floor(Math.random() * 50) + 1).padStart(3, "0")}`;
  const numItems   = Math.floor(Math.random() * 4) + 1;
  const items      = [];
  let   total      = 0;

  for (let j = 0; j < numItems; j++) {
    const p   = allProducts[Math.floor(Math.random() * allProducts.length)];
    const qty = Math.floor(Math.random() * 3) + 1;
    items.push({ product_id: p._id, name: p.name, qty, unit_price: p.price });
    total += p.price * qty;
  }

  orderDocs.push({
    order_ref:   `ORD-${String(i + 1).padStart(5, "0")}`,
    customer_id: customerId,
    items,
    total:       Math.round(total * 100) / 100,
    status:      statuses[Math.floor(Math.random() * statuses.length)],
    created_at:  new Date(Date.now() - Math.floor(Math.random() * 90) * 86_400_000),
  });
}

ecommerce.orders.insertMany(orderDocs);
print(`  ✅  Inserted ${orderDocs.length} orders from 50 customers`);

// ─────────────────────────────────────────────────────────────────────────────
// Done
// ─────────────────────────────────────────────────────────────────────────────

print("\n══════════════════════════════════════════════");
print(" ✅  Cluster fully initialized!");
print("══════════════════════════════════════════════");
print("  mongos  → localhost:27017");
print("  Web UI  → http://localhost:8081");
print("══════════════════════════════════════════════\n");
