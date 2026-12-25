'use strict';
// Pure decisions for scripts/repair-store-history.cjs (no I/O, unit-tested).
//
// The sync keeps ONE PriceEntry per (product, store, UTC day): a later write
// the same day overwrites it. A day's entry is therefore wrong only when the
// last price written that day was wrong. "Right" is judged against the
// store's cleaned Neon price_history: on day D a customer could have seen the
// price in force when D began, or any price recorded during D.

const DAY_MS = 24 * 60 * 60 * 1000;

function round2(n) {
  return Math.round(Number(n) * 100) / 100;
}

/**
 * @param {Array<{ts: number, price: number}>} history  clean rows, any order
 * @param {string} day  'YYYY-MM-DD' (UTC)
 * @returns {Set<number>|null}  prices valid on that day, or null when the
 *   history says nothing about it (no row before or during the day) — an
 *   unknown day is never judged wrong.
 */
function validPricesOnDay(history, day) {
  const start = Date.parse(`${day}T00:00:00Z`);
  if (!Number.isFinite(start)) return null;
  const end = start + DAY_MS;
  const rows = history.filter((r) => Number.isFinite(r.ts) && Number.isFinite(r.price))
    .sort((a, b) => a.ts - b.ts);
  const valid = new Set();
  let before = null;
  for (const r of rows) {
    if (r.ts < start) before = r;
    else if (r.ts < end) valid.add(round2(r.price));
    else break;
  }
  if (before) valid.add(round2(before.price));
  return valid.size ? valid : null;
}

/**
 * Which of one (product, store) pair's PriceEntry docs to delete.
 * The newest entry is always kept so the store never vanishes from the
 * product page; entries outside [since, until] are left alone.
 *
 * @param {Array<{id: string, date: string, price: number}>} entries
 * @param {Array<{ts: number, price: number}>} history
 * @param {{since: string, until: string}} window  inclusive 'YYYY-MM-DD'
 * @returns {{remove: string[], kept: number, unknown: number}}
 */
function planPairRepair(entries, history, { since, until }) {
  const sorted = [...entries].sort((a, b) => String(b.date).localeCompare(String(a.date)));
  const newestId = sorted.length ? sorted[0].id : null;
  const remove = [];
  let kept = 0;
  let unknown = 0;
  for (const e of sorted) {
    if (e.id === newestId || e.date < since || e.date > until) { kept += 1; continue; }
    const valid = validPricesOnDay(history, e.date);
    if (!valid) { unknown += 1; kept += 1; continue; }
    if (valid.has(round2(e.price))) kept += 1;
    else remove.push(e.id);
  }
  return { remove, kept, unknown };
}

module.exports = { validPricesOnDay, planPairRepair, round2 };
