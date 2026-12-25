#!/usr/bin/env node
'use strict';
// ──────────────────────────────────────────────────────────
// Bem na Mosca — one-off repairs after the 2026-12-25 Neon clean-up
// ──────────────────────────────────────────────────────────
// 1. callfarma — from 21/08 to 25/12 its ~05h UTC scrape came without
//    promotions, so on days the sync's afternoon pass never reached Callfarma
//    (budget-saturated runs) the false no-promo price stayed as that day's
//    PriceEntry. Each day is checked against the CLEANED Neon price_history;
//    only wrong days are deleted, and each pair's newest entry is kept.
// 2. farmaconde — new site: product_url changed for every product. The sync
//    writes only when a PRICE changes, so the app kept the old, broken links.
//    The current URL is written to StoreRecentPriceEntry and to the newest
//    PriceEntry. The shared Product doc is not touched.
//
// Runs daily from the mirror repo (repair-store-history.yml) until both are
// done; progress lives in SystemHealth/repair-store-history. Every run stays
// inside the free-tier guard: deletes, writes and reads are each capped at a
// share of what the guard says is left today.
//
// Usage (dry-run by default):
//   node scripts/repair-store-history.cjs [--apply] [--max-deletes N]
//        [--max-reads N] --service-account <path> --project-id <id>
// ──────────────────────────────────────────────────────────

const path = require('path');
const syncConfig = require('./sync-config.cjs');
const core = require('./lib/neonSyncCore.cjs');
const { SyncMirror } = require('./lib/syncMirror.cjs');
const { planPairRepair } = require('./lib/storeHistoryRepair.cjs');

const ROOT = path.resolve(__dirname, '..');
try { require('dotenv').config({ path: path.resolve(ROOT, '.env.local') }); } catch { /* CI */ }

const CALLFARMA = { slug: 'callfarma', since: '2026-08-21', until: '2026-12-25' };
const FARMACONDE = 'farmaconde';
const PROGRESS_DOC = 'repair-store-history';
const SAFETY_PERCENT = 50;          // half of what is left: prune and compaction share the day
const DEFAULT_MAX_DELETES = 5000;
const DEFAULT_MAX_READS = 8000;     // reads are far from the guard; this only bounds a run
const MAX_URL_WRITES = 400;
const NEON_CHUNK = 50;              // barcodes per price_history query

function parseArgs(argv) {
  const a = { apply: false, maxDeletes: DEFAULT_MAX_DELETES, maxReads: DEFAULT_MAX_READS, serviceAccount: null, projectId: null };
  for (let i = 0; i < argv.length; i++) {
    const t = argv[i];
    if (t === '--apply') a.apply = true;
    else if (t === '--dry-run') a.apply = false;
    else if (t === '--max-deletes' && argv[i + 1]) a.maxDeletes = Number(argv[++i]) || DEFAULT_MAX_DELETES;
    else if (t === '--max-reads' && argv[i + 1]) a.maxReads = Number(argv[++i]) || DEFAULT_MAX_READS;
    else if (t === '--service-account' && argv[i + 1]) a.serviceAccount = path.resolve(ROOT, argv[++i]);
    else if (t === '--project-id' && argv[i + 1]) a.projectId = argv[++i];
  }
  return a;
}

const args = parseArgs(process.argv.slice(2));
const isEmulatorRun = !!process.env.FIRESTORE_EMULATOR_HOST;

// Budgets from the guard snapshot. A missing or unreadable guard means no
// work today rather than guessing (fail CLOSED: this is optional clean-up).
async function guardBudgets(db) {
  const snap = await db.collection('SystemHealth').doc('firestore-free-tier-guard').get();
  const g = snap.exists ? (snap.data() || {}) : {};
  const ageMs = Date.now() - Date.parse(String(g.checkedAt || ''));
  if (!g.usage || !g.limits || !(ageMs < 2 * 60 * 60 * 1000) || g.paused || g.maintenanceActive) {
    return null;
  }
  const share = (used, limit, cap) => {
    const r = core.calculateDynamicWriteBudget({ writesUsed: used, writeLimit: limit, requestedMax: cap, safetyPercent: SAFETY_PERCENT });
    return r.budget;
  };
  return {
    deletes: share(g.usage.deletes, g.limits.deletes, args.maxDeletes),
    writes: share(g.usage.writes, g.limits.writes, MAX_URL_WRITES),
    // Reads: the guard limit is far above the free tier's 50k; stay under both.
    reads: Math.max(0, Math.min(args.maxReads, Math.floor((Math.min(Number(g.limits.reads) || 50000, 50000) - (Number(g.usage.reads) || 0)) * SAFETY_PERCENT / 100))),
    usage: g.usage,
  };
}

function storeEnv(slug) {
  const cfg = syncConfig.stores.find((s) => s.slug === slug);
  const url = cfg && process.env[cfg.envVar];
  if (!url) throw new Error(`missing Neon connection for ${slug}`);
  return url;
}

async function pairEntries(db, productId, storeId) {
  const snap = await db.collection('PriceEntry')
    .where('product_id', '==', productId).where('store_id', '==', storeId)
    .select('date_recorded', 'price').get();
  return snap.docs.map((d) => ({ id: d.id, ref: d.ref, date: String(d.get('date_recorded') || ''), price: Number(d.get('price')) }));
}

async function repairCallfarma(db, mirror, budgets, progress, report) {
  const st = progress.callfarma || {};
  if (st.done) { report.callfarma = 'already done'; return; }
  const storeId = core.buildStoreDocId(CALLFARMA.slug);
  const barcodes = mirror.listBarcodes(CALLFARMA.slug).sort();
  const todo = barcodes.filter((b) => !st.lastBarcode || b > st.lastBarcode);
  const r = { pairs: 0, checked: 0, removed: 0, unknown: 0, reads: 0 };

  const client = core.createNeonClient(storeEnv(CALLFARMA.slug), CALLFARMA.slug);
  await client.connect();
  let last = st.lastBarcode || '';
  let stopped = false;
  try {
    for (let i = 0; i < todo.length && !stopped; i += NEON_CHUNK) {
      const chunk = todo.slice(i, i + NEON_CHUNK);
      const { rows } = await client.query(
        `select ean, recorded_at, ${core.EFFECTIVE_PRICE_SQL} as price
           from price_history
          where ean = any($1) and is_available = true
          order by ean, recorded_at`,
        [chunk],
      );
      const hist = new Map();
      for (const row of rows) {
        if (row.price === null) continue;
        if (!hist.has(row.ean)) hist.set(row.ean, []);
        hist.get(row.ean).push({ ts: new Date(row.recorded_at).getTime(), price: Number(row.price) });
      }

      for (const barcode of chunk) {
        // ~60 entries a pair: stop before a pair could overrun either budget.
        if (r.reads + 120 > budgets.reads || r.removed + 120 > budgets.deletes) { stopped = true; break; }
        const productId = core.buildProductDocId(barcode);
        const entries = await pairEntries(db, productId, storeId);
        r.reads += Math.max(1, entries.length);
        const plan = planPairRepair(entries, hist.get(barcode) || [], CALLFARMA);
        if (args.apply && plan.remove.length) {
          const batch = db.batch();
          const byId = new Map(entries.map((e) => [e.id, e.ref]));
          plan.remove.forEach((id) => batch.delete(byId.get(id)));
          await batch.commit();
        }
        r.pairs += 1;
        r.checked += entries.length;
        r.removed += plan.remove.length;
        r.unknown += plan.unknown;
        last = barcode;
      }
    }
  } finally {
    await client.end().catch(() => {});
  }
  const done = !stopped;
  if (args.apply) progress.callfarma = { lastBarcode: done ? null : last, done, updatedAt: new Date().toISOString(),
    totals: addTotals(st.totals, r) };
  report.callfarma = { ...r, done, remainingPairs: done ? 0 : todo.length - r.pairs };
  report.reads += r.reads;
  report.deletes += r.removed;
}

function addTotals(prev = {}, r) {
  return { pairs: (prev.pairs || 0) + r.pairs, removed: (prev.removed || 0) + r.removed, unknown: (prev.unknown || 0) + r.unknown };
}

async function repairFarmacondeUrls(db, mirror, budgets, progress, report) {
  if ((progress.farmaconde || {}).done) { report.farmaconde = 'already done'; return; }
  const storeId = core.buildStoreDocId(FARMACONDE);
  const storeRecentKey = core.buildStoreRecentKey(storeId);
  const barcodes = mirror.listBarcodes(FARMACONDE);
  // Two writes per pair; all or nothing so the job never ends half-done.
  if (barcodes.length * 2 > budgets.writes) { report.farmaconde = `deferred (needs ${barcodes.length * 2} writes, budget ${budgets.writes})`; return; }

  const client = core.createNeonClient(storeEnv(FARMACONDE), FARMACONDE);
  await client.connect();
  let urls;
  try {
    const { rows } = await client.query(
      'select distinct on (ean) ean, product_url from offers where ean = any($1) and is_available = true order by ean, updated_at desc',
      [barcodes],
    );
    urls = new Map(rows.filter((x) => x.product_url).map((x) => [x.ean, String(x.product_url).trim()]));
  } finally {
    await client.end().catch(() => {});
  }

  const r = { pairs: barcodes.length, withUrl: urls.size, writes: 0, reads: 0 };
  for (const [barcode, url] of urls) {
    const productId = core.buildProductDocId(barcode);
    const recentRef = db.collection('StoreRecentPriceEntry').doc(core.buildRecentDocId(productId, storeRecentKey));
    const entries = await pairEntries(db, productId, storeId);
    r.reads += Math.max(1, entries.length);
    const newest = entries.sort((a, b) => b.date.localeCompare(a.date))[0];
    if (args.apply) {
      const batch = db.batch();
      batch.set(recentRef, { product_url: url }, { merge: true });
      if (newest) batch.set(newest.ref, { product_url: url }, { merge: true });
      await batch.commit();
    }
    r.writes += newest ? 2 : 1;
  }
  if (args.apply) progress.farmaconde = { done: true, updatedAt: new Date().toISOString(), totals: r };
  report.farmaconde = r;
  report.reads += r.reads;
  report.writes += r.writes;
}

async function run() {
  const db = core.initFirestore(args, isEmulatorRun);
  const mirror = new SyncMirror(path.join(ROOT, syncConfig.mirror.localPath));
  console.log(`\n=== Repair store history (${isEmulatorRun ? 'EMULATOR' : 'PRODUCTION'} | ${args.apply ? 'APPLY' : 'DRY-RUN'}) ===`);

  const progressRef = db.collection('SystemHealth').doc(PROGRESS_DOC);
  const progress = (await progressRef.get()).data() || {};
  if ((progress.callfarma || {}).done && (progress.farmaconde || {}).done) {
    console.log('Both repairs are done — nothing to do. Remove repair-store-history.yml from the mirror.');
    return;
  }

  const budgets = await guardBudgets(db);
  if (!budgets) { console.log('Guard snapshot missing, stale, paused or in maintenance — skipping today.'); return; }
  console.log(`Guard usage today: reads ${budgets.usage.reads} | writes ${budgets.usage.writes} | deletes ${budgets.usage.deletes}`);
  console.log(`This run may use: reads ${budgets.reads} | writes ${budgets.writes} | deletes ${budgets.deletes}`);

  const report = { reads: 0, writes: 0, deletes: 0 };
  await repairFarmacondeUrls(db, mirror, budgets, progress, report);
  await repairCallfarma(db, mirror, { ...budgets, reads: budgets.reads - report.reads }, progress, report);

  if (args.apply) await progressRef.set(progress, { merge: true });
  console.log('\n=== Report ===');
  console.log(JSON.stringify(report, null, 2));
  if (!args.apply) console.log('\nDry-run only — nothing was deleted or written.');
}

run().catch((err) => {
  console.error('\nRepair failed:', err?.stack || err?.message || err);
  process.exit(1);
});
