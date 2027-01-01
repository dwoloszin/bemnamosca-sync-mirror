'use strict';
// ──────────────────────────────────────────────────────────────────────────────
// Always-sync groups: product families synced at ANY price, in the priority
// tier, regardless of MIN_VALUE.
//
// MIN_VALUE keeps the catalogue (and the Firestore bill) to expensive items.
// Some families matter to the people the app serves even when they are cheap:
// diabetes medicines are the first (2027-01-01, the owner's call). Their
// generics sit well below R$300 — empagliflozina at R$83 against Jardiance at
// R$303 — so without this rule the app shows the brand and hides the cheaper
// option, which is the comparison people need.
//
// Matching is by NAME, on purpose: it is what makes the rule responsive. A new
// generic or a new brand of the same active ingredient enters the app the
// first time a scraper lists it, with no EAN list to maintain. The name is
// folded (lower case, no accents) and every term must match as a whole word,
// because substring filters bite: "uti" matched "utilizar", and "libre"
// matches the Yves Saint Laurent perfume as well as the FreeStyle sensor.
//
// Measured on the 2027-01-01 Neon copy, the diabetes group (medicines,
// monitoring and treatment supplies) adds ~1,100 EANs / ~7.3k (store,
// product) pairs / ~620 writes a day — about 4% of the sync's daily budget.
// ──────────────────────────────────────────────────────────────────────────────

function foldText(value) {
  return String(value || '')
    .normalize('NFKD')
    .replace(/[\u0300-\u036f]/g, '')
    .toLowerCase();
}

function escapeRegex(text) {
  return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

// A term may contain spaces or hyphens ("accu-chek", "sensor de glicose").
// Inside it, any run of spaces/hyphens matches any other, so "accu chek",
// "accu-chek" and "accuchek"-style spellings are listed once.
function termSource(term) {
  return foldText(term).trim().split(/[\s-]+/).map(escapeRegex).join('[\\s-]*');
}

function wordRegex(terms) {
  if (!terms || terms.length === 0) return null;
  return new RegExp(`(?:^|[^a-z0-9])(?:${terms.map(termSource).join('|')})(?![a-z0-9])`);
}

function compileGroups(groups) {
  return (groups || []).map((g) => ({
    id: String(g.id),
    label: String(g.label || g.id),
    include: wordRegex(g.include),
    exclude: wordRegex(g.exclude),
  })).filter((g) => g.include);
}

// Returns the id of the first group the product name belongs to, or null.
function matchGroup(productName, compiledGroups) {
  const name = foldText(productName);
  if (!name) return null;
  for (const g of compiledGroups) {
    if (!g.include.test(name)) continue;
    if (g.exclude && g.exclude.test(name)) continue;
    return g.id;
  }
  return null;
}

// A deliberately LOOSE Postgres pre-filter for discovery: every include term
// of every group, accent-tolerant, case-insensitive. It only has to be a
// superset — matchGroup() above makes the real decision in JS on the rows it
// returns, so the two can never disagree about what is synced.
// Both cases are spelled out: `~*` folds ASCII case everywhere, but whether it
// folds "Í" to "í" depends on the database's locale, which we do not control.
const ACCENT_CLASSES = {
  a: '[aáàâãäÁÀÂÃÄ]', e: '[eéèêëÉÈÊË]', i: '[iíìîïÍÌÎÏ]', o: '[oóòôõöÓÒÔÕÖ]', u: '[uúùûüÚÙÛÜ]',
  c: '[cçÇ]', n: '[nñÑ]',
};

function postgresPattern(groups) {
  const parts = [];
  for (const g of groups || []) {
    for (const term of g.include || []) {
      const words = foldText(term).trim().split(/[\s-]+/).map((w) => w
        .replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
        .split('')
        .map((ch) => ACCENT_CLASSES[ch] || ch)
        .join(''));
      parts.push(words.join('[[:space:]-]*'));
    }
  }
  return parts.length ? `(${parts.join('|')})` : null;
}

module.exports = { foldText, compileGroups, matchGroup, postgresPattern };
