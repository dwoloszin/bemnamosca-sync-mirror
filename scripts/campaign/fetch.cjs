// Campaign data, step 1 of 2: read what the price campaign needs from the
// store DBs, READ-ONLY, one store at a time (never in parallel), connect()
// first. Two passes, like the sync itself:
//   1. discovery — the barcodes whose product name matches the campaign's
//      themes (GLP-1 pens, cancer and diabetes actives, glucose strips and
//      meters) in ANY store;
//   2. those barcodes in EVERY store, whatever the name there (similars carry
//      their own brand: "Linadib 5mg" is linagliptina, and most chains never
//      write the active), plus their price history.
// A few tens of thousands of rows in all, against 1.5M offers / 8M history
// rows in the whole catalogue.
//
// Output: <out>/<slug>.offers.csv.gz and <out>/<slug>.history.csv.gz, in the
// runner's temp dir. Nothing is printed but counts: this repo and its
// Actions logs are PUBLIC.
//
// Usage: node scripts/campaign/fetch.cjs <outDir> <patternFile>
'use strict';

const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { createNeonClient } = require('../lib/neonSyncCore.cjs');
const syncConfig = require('../sync-config.cjs');

const [outDir, patternFile] = process.argv.slice(2);
if (!outDir || !patternFile) {
  console.error('usage: fetch.cjs <outDir> <patternFile>');
  process.exit(2);
}
const PATTERN = fs.readFileSync(patternFile, 'utf8').trim();
const CHUNK = 500;              // barcodes per `ean = any($1)`, as in the sync

const OFFER_COLS = ['product_id', 'product_name', 'brand', 'ean', 'regular_price', 'promo_price',
  'is_available', 'updated_at'];
const HIST_COLS = ['product_id', 'ean', 'regular_price', 'promo_price', 'is_available', 'recorded_at'];

function cell(v) {
  if (v === null || v === undefined) return '';
  if (v instanceof Date) return v.toISOString();
  const s = String(v);
  return /[",\n\r]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
}

function writeCsv(file, cols, rows) {
  const lines = [cols.join(',')];
  for (const r of rows) lines.push(cols.map((c) => cell(r[c])).join(','));
  fs.writeFileSync(file, zlib.gzipSync(lines.join('\n') + '\n'));
}

async function withStore(store, fn) {
  const client = createNeonClient(process.env[store.envVar], store.slug);
  try {
    await client.connect();
    await client.query('set default_transaction_read_only = on');
    await client.query("set statement_timeout = '170s'");
    return await fn(client);
  } finally {
    try { await client.end(); } catch { /* best-effort */ }
  }
}

(async () => {
  fs.mkdirSync(outDir, { recursive: true });
  const stores = syncConfig.stores.filter((s) => process.env[s.envVar]);
  const failures = new Set();

  // 1. discovery — same shape as the sync's own discovery query
  const eans = new Set();
  for (const store of stores) {
    try {
      const rows = await withStore(store, async (client) => (await client.query(
        `select distinct ean
           from offers
          where is_available = true
            and ean is not null and ean <> ''
            and product_name ~* $1`,
        [PATTERN],
      )).rows);
      rows.forEach((r) => eans.add(r.ean));
    } catch (e) {
      failures.add(store.slug);
      console.log(`${store.slug.padEnd(24)} ERRO na descoberta: ${String(e.message).slice(0, 80)}`);
    }
  }
  const list = [...eans];
  console.log(`descoberta: ${list.length} códigos de barras`);

  // 2. those barcodes everywhere, and their history
  let nOffers = 0;
  let nHistory = 0;
  for (const store of stores) {
    const t0 = Date.now();
    try {
      const { offers, history } = await withStore(store, async (client) => {
        const offers = [];
        for (let i = 0; i < list.length; i += CHUNK) {
          const { rows } = await client.query(
            `select ${OFFER_COLS.join(', ')}
               from offers
              where is_available = true and ean = any($1)`,
            [list.slice(i, i + CHUNK)],
          );
          offers.push(...rows);
        }
        const here = [...new Set(offers.map((r) => r.ean))];
        const history = [];
        for (let i = 0; i < here.length; i += CHUNK) {
          const { rows } = await client.query(
            `select ${HIST_COLS.join(', ')}
               from price_history
              where ean = any($1)`,
            [here.slice(i, i + CHUNK)],
          );
          history.push(...rows);
        }
        return { offers, history };
      });
      writeCsv(path.join(outDir, `${store.slug}.offers.csv.gz`), OFFER_COLS, offers);
      writeCsv(path.join(outDir, `${store.slug}.history.csv.gz`), HIST_COLS, history);
      nOffers += offers.length;
      nHistory += history.length;
      console.log(`${store.slug.padEnd(24)} ofertas ${String(offers.length).padStart(5)}  histórico ${String(history.length).padStart(6)}  (${((Date.now() - t0) / 1000).toFixed(1)}s)`);
    } catch (e) {
      failures.add(store.slug);
      console.log(`${store.slug.padEnd(24)} ERRO: ${String(e.message).slice(0, 80)}`);
    }
  }
  console.log(`total: ${stores.length} lojas, ${nOffers} ofertas, ${nHistory} linhas de histórico; falhas: ${failures.size ? [...failures].join(',') : 'nenhuma'}`);
  // A partial read would publish medians from a few chains as if they were
  // the market: refuse when more than a tenth of the stores failed.
  if (failures.size > stores.length / 10) process.exit(1);
})();
