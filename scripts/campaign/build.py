"""Campaign data, step 2 of 2: turn what fetch.cjs read into the files the
ubt-bemnamosca content project reads from the PRIVATE repo
bemnamosca-campaign-data. DATA ONLY: no copy, no research, no product links.

  pool/latest.json          every same-active group of the three themes
                            (canetas, diabetes, câncer)
  semana/latest.json        the week's candidates (9), picked on Sunday
                            evening for the next ISO week, prices refreshed on
                            the post days (Mon, Wed, Fri, Sun mornings)
  semana/AAAA-Www.json      the same, kept as the week's archive

Rules (owner, 2027-01-01, and the content project's review of the first week):
- price = median across NETWORKS: Drogasil/Raia, DSP/Pacheco and
  Rosário/Drogasmil count once each; Farmácias APP is left out (its lowest
  prices come with tiny stock); stores whose catalogue stopped updating too;
- a network price more than 2.5x away from the product's median is set aside
  (real listings near the CMED ceiling, but not what the product costs);
  a product needs 3 networks left to be `comparavel`; no "min price";
- reference = the original-brand box sold by the most networks;
- trend = price CHARGED, median of 7 daily as-of prices, today vs 90 days ago;
- no group two weeks running unless its price is falling or it is new.

This repo's Actions logs are PUBLIC: print counts, never products or prices.

Usage:
  python build.py pattern                      # the Postgres name pre-filter
  python build.py build --data DIR --repo DIR  # [--now ISO] [--mode ...] [--full-copy]
"""
import argparse, glob, html, json, os, re, sys, unicodedata, warnings
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

warnings.filterwarnings('ignore')

NETWORK = {'drogaraia': 'RD', 'drogasil': 'RD', 'pacheco': 'DPSP', 'drogariasaopaulo': 'DPSP',
           'drogasmil': 'Rosário/Drogasmil', 'rosario': 'Rosário/Drogasmil'}
EXCLUDED = {'farmaciasapp'}
STALE_AFTER = pd.Timedelta(days=3)      # a store whose newest row is older than this is not the market
ROW_LAG = pd.Timedelta(hours=48)        # a row not refreshed within 48h of its store's newest is gone
BAND = 2.5
MIN_NETWORKS = 3

# ── câncer / diabetes: active -> reference brand(s) ──────────────────────────
ONCO = {
 'imatinibe': ['glivec'], 'capecitabina': ['xeloda'], 'abiraterona': ['zytiga'], 'enzalutamida': ['xtandi'],
 'lenalidomida': ['revlimid'], 'temozolomida': ['temodal'], 'everolimo': ['afinitor'], 'palbociclibe': ['ibrance'],
 'ribociclibe': ['kisqali'], 'abemaciclibe': ['verzenios'], 'olaparibe': ['lynparza'], 'osimertinibe': ['tagrisso'],
 'erlotinibe': ['tarceva'], 'gefitinibe': ['iressa'], 'sunitinibe': ['sutent'], 'sorafenibe': ['nexavar'],
 'dasatinibe': ['sprycel'], 'nilotinibe': ['tasigna'], 'ibrutinibe': ['imbruvica'], 'pazopanibe': ['votrient'],
 'letrozol': ['femara'], 'anastrozol': ['arimidex'], 'exemestano': ['aromasin'], 'tamoxifeno': ['nolvadex'],
 'bicalutamida': ['casodex'], 'apalutamida': ['erleada'], 'darolutamida': ['nubeqa'], 'ruxolitinibe': ['jakavi'],
 'axitinibe': ['inlyta'], 'regorafenibe': ['stivarga'], 'lapatinibe': ['tykerb'], 'niraparibe': ['zejula'],
 'acalabrutinibe': ['calquence'], 'venetoclax': ['venclexta'], 'lenvatinibe': ['lenvima'], 'cabozantinibe': ['cabometyx'],
 'alectinibe': ['alecensa'], 'crizotinibe': ['xalkori'], 'trametinibe': ['mekinist'], 'dabrafenibe': ['tafinlar'],
 'pomalidomida': ['pomalyst', 'imnovid'], 'talidomida': [], 'hidroxiureia': ['hydrea'], 'bortezomibe': ['velcade'],
 'goserelina': ['zoladex'], 'leuprorrelina': ['lupron', 'eligard'], 'fulvestranto': ['faslodex'],
 'trifluridina': ['lonsurf'], 'anagrelida': ['agrylin'], 'megestrol': ['megestat'], 'mercaptopurina': ['purinethol'],
 'metotrexato': [], 'ciclofosfamida': ['genuxal'], 'fludarabina': [], 'clorambucila': ['leukeran'],
}
DIAB = {
 'empagliflozina': ['jardiance'], 'dapagliflozina': ['forxiga'], 'sitagliptina': ['januvia'],
 'linagliptina': ['trayenta'], 'vildagliptina': ['galvus'], 'saxagliptina': ['onglyza'], 'alogliptina': ['nesina'],
 'canagliflozina': ['invokana'],
}
COMBO = r'\b(metformina|\+|/ ?\d|duo|met\b|xr\b|glyxambi|xigduo|janumet|jentadueto|qtern|kombiglyze)'

# ── canetas: curated by EAN (names are messy) ────────────────────────────────
# ean: (active, brand, maker, comparison group, units of that group in the box)
S, L, T, D = 'Semaglutida', 'Liraglutida', 'Tirzepatida', 'Dulaglutida'
PENS = {
 # semaglutide injectable — group = a month of treatment at a weekly dose
 '7897705202548': (S, 'Ozempic', 'Novo Nordisk', 'início 0,25/0,5 mg (1 caneta)', 1),
 '7891142985200': (S, 'Semavy', 'Hypera', 'início 0,25/0,5 mg (1 caneta)', 1),
 '7896004796574': (S, 'Ozivy', 'EMS', 'início 0,25/0,5 mg (1 caneta)', 1),
 '7901047800048': (S, 'Owozy', 'Biolab', 'início 0,25/0,5 mg (1 caneta)', 1),
 '7897705203583': (S, 'Extensior', 'Novo Nordisk', 'início 0,25/0,5 mg (1 caneta)', 1),
 '7897705203071': (S, 'Wegovy', 'Novo Nordisk', '0,25 mg/semana — 1 mês', 1),
 '7897705203606': (S, 'Poviztra', 'Novo Nordisk', '0,25 mg/semana — 1 mês', 1),
 '7897705203088': (S, 'Wegovy', 'Novo Nordisk', '0,5 mg/semana — 1 mês', 1),
 '7897705203613': (S, 'Poviztra', 'Novo Nordisk', '0,5 mg/semana — 1 mês', 1),
 '7897705202586': (S, 'Ozempic', 'Novo Nordisk', '1 mg/semana — 1 mês', 1),
 '7897705203651': (S, 'Ozempic', 'Novo Nordisk', '1 mg/semana — 1 mês', 1),
 '7897705203095': (S, 'Wegovy', 'Novo Nordisk', '1 mg/semana — 1 mês', 1),
 '7897705203620': (S, 'Poviztra', 'Novo Nordisk', '1 mg/semana — 1 mês', 1),
 '7897705203590': (S, 'Extensior', 'Novo Nordisk', '1 mg/semana — 1 mês', 1),
 '7896004796581': (S, 'Ozivy', 'EMS', '1 mg/semana — 1 mês', 1),
 '7896004798059': (S, 'Ozivy (2 canetas)', 'EMS', '1 mg/semana — 1 mês', 2),
 '7891142985217': (S, 'Semavy', 'Hypera', '1 mg/semana — 1 mês', 1),
 '7901047800055': (S, 'Owozy', 'Biolab', '1 mg/semana — 1 mês', 1),
 '7896004823775': (S, 'Semaclique', 'Brace Pharma', '1 mg/semana — 1 mês', 1),
 '7897705203101': (S, 'Wegovy', 'Novo Nordisk', '1,7 mg/semana — 1 mês', 1),
 '7897705203637': (S, 'Poviztra', 'Novo Nordisk', '1,7 mg/semana — 1 mês', 1),
 '7896004799605': (S, 'Ozivy', 'EMS', '1,7 mg/semana — 1 mês', 1),
 '7897705203118': (S, 'Wegovy', 'Novo Nordisk', '2,4 mg/semana — 1 mês', 1),
 '7897705203644': (S, 'Poviztra', 'Novo Nordisk', '2,4 mg/semana — 1 mês', 1),
 '7896004799612': (S, 'Ozivy', 'EMS', '2,4 mg/semana — 1 mês', 1),
 # semaglutide oral — 30 tablets = 1 month
 '7897705202678': (S, 'Rybelsus (oral)', 'Novo Nordisk', 'oral 3 mg — 1 mês', 1),
 '7897705202715': (S, 'Rybelsus (oral)', 'Novo Nordisk', 'oral 7 mg — 1 mês', 1),
 '7897705202753': (S, 'Rybelsus (oral)', 'Novo Nordisk', 'oral 14 mg — 1 mês', 1),
 # liraglutide — every pen/carpule is 3 ml x 6 mg/ml = 18 mg: compare per pen
 '7897705201770': (L, 'Victoza', 'Novo Nordisk', 'por caneta de 18 mg', 2),
 '7897705202340': (L, 'Saxenda', 'Novo Nordisk', 'por caneta de 18 mg', 3),
 '7896004793771': (L, 'Olire (3 canetas)', 'EMS', 'por caneta de 18 mg', 3),
 '7896004793764': (L, 'Olire (1 caneta)', 'EMS', 'por caneta de 18 mg', 1),
 '7896004793795': (L, 'Lirux (2 canetas)', 'EMS', 'por caneta de 18 mg', 2),
 '7896004793856': (L, 'Lirux (1 caneta)', 'EMS', 'por caneta de 18 mg', 1),
 '7894916517676': (L, 'Lirux (1 caneta)', 'EMS', 'por caneta de 18 mg', 1),
 '7894916517683': (L, 'Lirux (2 carpules)', 'EMS', 'por caneta de 18 mg', 2),
 # tirzepatide — one brand; 4 pens = 1 month at each dose
 '7896382709111': (T, 'Mounjaro', 'Eli Lilly', '2,5 mg/semana — 1 mês', 1),
 '7896382709135': (T, 'Mounjaro', 'Eli Lilly', '5 mg/semana — 1 mês', 1),
 '7896382709104': (T, 'Mounjaro (seringas)', 'Eli Lilly', '5 mg/semana — 1 mês', 1),
 '7896382709159': (T, 'Mounjaro', 'Eli Lilly', '7,5 mg/semana — 1 mês', 1),
 '7896382709173': (T, 'Mounjaro', 'Eli Lilly', '10 mg/semana — 1 mês', 1),
 '7896382709197': (T, 'Mounjaro', 'Eli Lilly', '12,5 mg/semana — 1 mês', 1),
 '7896382709210': (T, 'Mounjaro', 'Eli Lilly', '15 mg/semana — 1 mês', 1),
 # dulaglutide
 '7896382707889': (D, 'Trulicity', 'Eli Lilly', '0,75 mg/semana — 1 mês', 1),
 '7896382707742': (D, 'Trulicity', 'Eli Lilly', '1,5 mg/semana — 2 semanas', 1),
}
PEN_REF = {S: ('Ozempic', 'Wegovy', 'Rybelsus (oral)'), L: ('Victoza', 'Saxenda'), T: ('Mounjaro',), D: ('Trulicity',)}
PEN_NAMES = ['semaglutida', 'liraglutida', 'tirzepatida', 'dulaglutida', 'ozempic', 'wegovy', 'rybelsus',
             'victoza', 'saxenda', 'mounjaro', 'trulicity', 'olire', 'lirux', 'ozivy', 'semavy', 'owozy',
             'extensior', 'poviztra', 'semaclique']

# ── glucose strips: (system, maker, regex on the folded name), specific first ─
SYSTEMS = [
    ('Accu-Chek Guide', 'Roche', r'accu[\s-]*chek.*guide|guide.*accu[\s-]*chek'),
    ('Accu-Chek Performa', 'Roche', r'accu[\s-]*che[ck]k?.*performa'),
    ('Accu-Chek Instant', 'Roche', r'accu[\s-]*chek.*instant'),
    ('Accu-Chek Active', 'Roche', r'accu[\s-]*chek.*active|active.*accu[\s-]*chek'),
    ('OneTouch Select Plus', 'OneTouch/LifeScan', r'one ?touch.*select'),
    ('OneTouch Ultra', 'OneTouch/LifeScan', r'one ?touch.*ultra'),
    ('OneTouch Verio', 'OneTouch/LifeScan', r'one ?touch.*verio'),
    ('FreeStyle Optium / Opti Neo', 'Abbott', r'freestyle.*(optium|opti)'),
    ('FreeStyle Lite / Freedom Lite', 'Abbott', r'freestyle.*(lite|freedom)'),
    ('On Call Plus', 'ACON', r'on ?call.*plus'),
    ('On Call Extra', 'ACON', r'on ?call.*extra'),
    ('G-Tech Free', 'G-Tech', r'g[\s-]*tech.*free'),
    ('Contour Plus', 'Ascensia', r'contour.*plus'),
    ('Medisign', 'Medisign', r'medisign'),
    ('Bioland', 'Bioland', r'bioland'),
    ('Incoterm Glycemic Control', 'Incoterm', r'incoterm|glycemic control'),
    ('Biopress', 'Biopress', r'biopress'),
    ('Polimix', 'Polimix', r'polimix'),
]
# Loose on purpose (a superset): the exact decision is made here, in Python,
# on the accent-folded name. Written without accents and without \s inside
# brackets so Postgres and Python read it the same way.
STRIP_SQL = ['tira', 'fita', 'glicos', 'monitor', 'medidor', 'glicemia', 'accu', 'one ?touch', 'freestyle',
             'on ?call', 'g[ -]*tech', 'contour', 'medisign', 'bioland', 'incoterm', 'biopress', 'polimix']


def name_pattern():
    terms = set(PEN_NAMES)
    for table in (ONCO, DIAB):
        for a, brands in table.items():
            terms |= {a, *brands}
    terms = {'hidroxiur' if t == 'hidroxiureia' else t for t in terms}   # hidroxiuréia
    return '|'.join(sorted(terms) + STRIP_SQL)


def fold(s):
    return unicodedata.normalize('NFKD', str(s)).encode('ascii', 'ignore').decode().lower()


# ── load ──────────────────────────────────────────────────────────────────────
def norm_ean(s):
    s = s.fillna('').astype(str).str.strip()
    sci = s.str.contains(r'e\+?\d+$', case=False, regex=True)
    out = s.str.replace(r'\.0+$', '', regex=True).str.replace(r'\D', '', regex=True)
    if sci.any():
        out[sci] = pd.to_numeric(s[sci].str.replace(',', '.'), errors='coerce').round().astype('Int64').astype(str)
    ok = out.str.fullmatch(r'\d{8,14}') & ~out.str.fullmatch(r'0+')
    return out.where(ok, None)


def eff(promo, reg):
    promo = pd.to_numeric(promo, errors='coerce'); reg = pd.to_numeric(reg, errors='coerce')
    use_promo = (promo > 0) & (~(reg > 0) | (promo < reg))
    return np.where(use_promo, promo, np.where(reg > 0, reg, np.nan))


def truthy(s):
    return s.astype(str).str.lower().isin(['true', 't', '1'])


def load(data_dir, now, full_copy=False):
    pat = re.compile(name_pattern(), re.I)
    offs, hists = [], []
    for f in sorted(glob.glob(os.path.join(data_dir, '*.offers.csv.gz'))):
        slug = os.path.basename(f).split('.')[0]
        o = pd.read_csv(f, dtype=str, keep_default_na=False, na_values=[''])
        o['store'] = slug
        offs.append(o)
        h = pd.read_csv(f.replace('.offers.', '.history.'), dtype=str, keep_default_na=False, na_values=[''])
        h['store'] = slug
        hists.append(h)
    o = pd.concat(offs, ignore_index=True)
    if full_copy:               # a whole-catalogue dump (local test): keep what fetch.cjs would read
        hit = o.product_name.fillna('').str.contains(pat) & truthy(o.is_available)
        o = o[o.ean.isin(set(o.ean[hit]))]
    o['product_name'] = o.product_name.map(html.unescape)
    o['brand'] = o.brand.map(lambda b: html.unescape(b) if isinstance(b, str) else b)
    o['upd'] = pd.to_datetime(o.updated_at, utc=True, errors='coerce', format='ISO8601')
    newest = o.groupby('store').upd.max()
    o['fresh'] = o.upd >= o.store.map(newest) - ROW_LAG
    o['ean_n'] = norm_ean(o.ean)
    o['price'] = eff(o.promo_price, o.regular_price)
    o['avail'] = truthy(o.is_available) & o.fresh
    o = o[o.avail & o.ean_n.notna() & (o.price > 0)].copy()
    stale = set(newest[newest < now - STALE_AFTER].index)

    h = pd.concat(hists, ignore_index=True)
    h['ts'] = pd.to_datetime(h.recorded_at, utc=True, errors='coerce', format='ISO8601')
    h['price'] = eff(h.promo_price, h.regular_price)
    h['avail'] = truthy(h.is_available)
    h['ean_n'] = norm_ean(h.ean)
    h = h[['store', 'product_id', 'ean_n', 'ts', 'price', 'avail']]
    return o, h, newest, stale


# ── the numbers ───────────────────────────────────────────────────────────────
class Market:
    def __init__(self, o, h, stale, now):
        self.now = now
        self.all = o                                    # every store: "is it in the app" (>= R$300 anywhere)
        self.o = o[~o.store.isin(EXCLUDED | stale)].copy()
        self.o['net'] = self.o.store.map(NETWORK).fillna(self.o.store)
        self.o['n'] = self.o.product_name.map(fold)
        netp = self.o.groupby(['ean_n', 'net']).price.min()
        self.by_ean = {e: g.droplevel(0) for e, g in netp.groupby(level=0)}
        self.max_price = o.groupby('ean_n').price.max()
        # First time we saw it, by its barcode OR by the store listing that now
        # carries it — whichever is older: a box that got a new barcode
        # (Ozempic 1 mg, 11/2026) is not a new product.
        by_ean = h.dropna(subset=['ean_n', 'ts']).groupby('ean_n').ts.min()
        listing = o[['store', 'product_id', 'ean_n']].drop_duplicates(['store', 'product_id'])
        by_listing = h[['store', 'product_id', 'ts']].dropna().merge(listing, on=['store', 'product_id']).groupby('ean_n').ts.min()
        self.first_seen = pd.concat([by_ean, by_listing], axis=1).min(axis=1)
        pairs = self.o[['store', 'product_id', 'ean_n', 'net']].drop_duplicates(['store', 'product_id'])
        hh = h.drop(columns=['ean_n']).merge(pairs, on=['store', 'product_id'])
        self.h = hh[hh.price > 0].sort_values('ts')
        self._trend = self._trends()

    def _window(self, day):
        vals = []
        for k in range(7):
            x = self.h[self.h.ts <= day - pd.Timedelta(days=k)].groupby(['store', 'product_id']).last()
            x = x[x.avail.astype(bool)]
            vals.append(x.set_index(['ean_n', 'net'], append=True).price)
        return pd.concat(vals, axis=1).median(axis=1).groupby(level=['ean_n', 'net']).median()

    def _trends(self):
        t = pd.DataFrame({'hoje': self._window(self.now), 'd90': self._window(self.now - pd.Timedelta(days=90))}).dropna()
        t['v'] = t.hoje / t.d90 - 1
        g = t.groupby(level=0).v

        def direction(v):           # under 1% either way is "stable"
            return np.where(v >= 0.01, 1, np.where(v <= -0.01, -1, 0))

        def agreement(s):
            return float((direction(s.values) == direction(np.array([s.median()]))[0]).mean())

        return pd.DataFrame({'var_90d': g.median(), 'redes_90d': g.size(), 'concordam': g.apply(agreement)})

    def trend(self, ean):
        """(var %, networks, share of them moving the same way). The variation is
        only published when it is a trend: 3+ networks and 2/3 of them agreeing
        (owner's rule from the study). A new product measured on a handful of
        launch prices flipped from -20% to +29% when the base date moved two
        days (dapagliflozina Nova Química, 01/01/2027) — that is not a trend."""
        if ean in self._trend.index:
            r = self._trend.loc[ean]
            n, agree = int(r.redes_90d), round(float(r.concordam), 2)
            ok = n >= MIN_NETWORKS and agree >= 2 / 3
            return (pct(r.var_90d) if ok else None), n, agree
        return None, 0, None

    def seen(self, ean):
        t = self.first_seen.get(ean)
        return None if t is None or pd.isna(t) else t.strftime('%Y-%m-%d')


def r2(x):
    return None if x is None or pd.isna(x) else round(float(x), 2)


def pct(x):
    return None if x is None or pd.isna(x) else round(float(x) * 100, 1)


def parse(n):
    mg = re.search(r'(\d+(?:[.,]\d+)?) ?(mg|mcg|g)\b', n)
    cnt = re.search(r'\b(\d{1,3}) ?(comprimidos|comprimido|comp|cpr|capsulas|capsula|caps|cps|cp|drageas|frasco|seringa|ampola|unidades|un)\b', n)
    mg = (mg.group(1).replace(',', '.') + mg.group(2)) if mg else None
    return mg, int(cnt.group(1)) if cnt else None


def finalize(m, tema, ativo, comparacao, unidade, prods, dropped):
    """Rules of every group (content project's review, 2027-01-01):
    - a product sold by fewer than 2 networks is not listed (a truncated EAN lived there);
    - a network price > 2.5x away from the product's median is set aside;
    - `comparavel` needs 3 networks left; the alternative must be comparável;
    - reference = original-brand EAN sold by the MOST networks (ties: cheaper);
    - a price band (p25 / median / p75), no min price;
    - a group whose alternative is not cheaper than the reference is not a story."""
    keep, drop = [], []
    eans = {p['ean'] for p in prods}
    for p in prods:
        s = m.by_ean.get(p['ean'])
        u = p.pop('_unidades', 1)
        if s is None or len(s) < 2:
            drop.append((p, 'vendido_em_menos_de_2_redes')); continue
        if len(p['ean']) == 12 and any(e != p['ean'] and e.startswith(p['ean']) for e in eans):
            drop.append((p, 'ean_cortado')); continue
        med = s.median()
        inside = s[(s <= med * BAND) & (s >= med / BAND)]
        p.update({'redes': int(len(inside)), 'precos_fora_da_faixa': int(len(s) - len(inside)),
                  'preco_mediano': r2(inside.median() / u),
                  'faixa_p25': r2(inside.quantile(.25) / u), 'faixa_p75': r2(inside.quantile(.75) / u)})
        p['comparavel'] = p['redes'] >= MIN_NETWORKS
        keep.append(p)
    dropped.extend(why for _, why in drop)
    if not keep:
        return None
    refs = sorted([p for p in keep if p['tipo'] == 'referência' and p['redes'] >= 2], key=lambda p: (-p['redes'], p['preco_mediano']))
    alts = sorted([p for p in keep if p['tipo'] != 'referência' and p['comparavel']], key=lambda p: p['preco_mediano'])
    ref = refs[0] if refs else None
    alt = alts[0] if alts else None
    econ = round((1 - alt['preco_mediano'] / ref['preco_mediano']) * 100, 1) if ref and alt else None
    if econ is not None and econ <= 0:
        dropped.append('alternativa_nao_e_mais_barata')
        return None
    return {'tema': tema, 'principio_ativo': ativo, 'comparacao': comparacao, 'unidade_de_preco': unidade,
            'produtos': sorted(keep, key=lambda p: p['preco_mediano']),
            'referencia_ean': ref['ean'] if ref else None,
            'preco_referencia': ref['preco_mediano'] if ref else None,
            'alternativa_ean': alt['ean'] if alt else None,
            'alternativa_mais_barata': alt['preco_mediano'] if alt else None,
            'economia_pct': econ,
            'descartados': [{'nome': p.get('marca') or p.get('produto'), 'ean': p['ean'], 'motivo': why} for p, why in drop]}


def pen_groups(m, dropped):
    cat = pd.DataFrame.from_dict(PENS, orient='index', columns=['ativo', 'marca', 'fabricante', 'comparacao', 'unidades'])
    out = []
    for (a, comp), g in cat.groupby(['ativo', 'comparacao']):
        prods = []
        for ean, r in g.iterrows():
            v, n, agree = m.trend(ean)
            prods.append({'marca': r.marca, 'fabricante': r.fabricante,
                          'tipo': 'referência' if r.marca.split(' (')[0] in PEN_REF.get(a, ()) else 'outra marca',
                          'ean': ean, 'unidades_na_caixa': int(r.unidades), '_unidades': int(r.unidades),
                          'var_90d_pct': v, 'redes_90d': n, 'concordancia_90d': agree, 'visto_desde': m.seen(ean)})
        unidade = 'por mês de tratamento na dose' if 'mês' in comp else ('por caneta de 18 mg' if 'caneta' in comp else 'por caixa')
        gr = finalize(m, 'canetas', a, comp, unidade, prods, dropped)
        if gr:
            out.append(gr)
    return out


def active_groups(m, tema, table, dropped):
    o = m.o
    rows = []
    for act, brands in table.items():
        hit = o[o.n.str.contains(r'\b(' + '|'.join([act] + brands) + r')\b', regex=True)]
        if tema == 'diabetes':
            hit = hit[~hit.n.str.contains(COMBO, regex=True)]
        for e, g in hit.groupby('ean_n'):
            name = g.product_name.value_counts().index[0]
            n = fold(name)
            mg, cnt = parse(n)
            if not mg or not cnt:
                continue
            ref = any(re.search(r'\b' + b + r'\b', n) for b in brands)
            gen = bool(re.search(r'\bgenerico\b', n))
            rows.append(dict(ativo=act, ean=e, produto=name, dose=mg, qtd=cnt,
                             tipo='referência' if ref else ('genérico' if gen else 'genérico/similar'),
                             fabricante=g.brand.dropna().value_counts().index[0] if g.brand.notna().any() else '',
                             no_app=bool(m.max_price.get(e, 0) >= 300)))
    d = pd.DataFrame(rows)
    out = []
    if d.empty:
        return out
    for (a, dose, q), g in d.groupby(['ativo', 'dose', 'qtd']):
        if not ((g.tipo == 'referência').any() and (g.tipo != 'referência').any()):
            continue
        prods = []
        for r in g.itertuples():
            v, n, agree = m.trend(r.ean)
            prods.append({'produto': r.produto, 'fabricante': r.fabricante, 'tipo': r.tipo, 'ean': r.ean,
                          'var_90d_pct': v, 'redes_90d': n, 'concordancia_90d': agree, 'visto_desde': m.seen(r.ean),
                          # diabetes is synced at any price (alwaysSync); cancer only >= R$300
                          'no_app': True if tema == 'diabetes' else r.no_app})
        gr = finalize(m, tema, a, f'{dose} x {int(q)}', 'por caixa', prods, dropped)
        if gr and gr['referencia_ean'] and gr['alternativa_ean']:
            out.append(gr)
    return out


def _system_of(n):
    for s, fab, rx in SYSTEMS:
        if re.search(rx, n):
            return s, fab
    return None, None


def _kind_of(n):
    if re.search(r'\b(lanceta|lancetas|lancetador|microlanceta|microlancetas)\b', n): return None
    if re.search(r'\b(cetona|cetonemia|bandagem|termometro|pressao)\b', n): return None
    if not re.search(r'glic|accu|one ?touch|freestyle|on ?call|contour', n): return None
    if re.search(r'\b(leve \d|pague \d)', n): return None       # promo bundles distort the per-strip price
    is_strip = bool(re.search(r'\b(tira|tiras|fita|fitas)\b', n))
    if re.search(r'\b(glicosimetro|monitor|aparelho|leitor)\b', n): return 'aparelho'
    if is_strip: return 'fitas'
    if re.search(r'\b(medidor|kit)\b', n): return 'aparelho'
    return None


def _strip_count(n):
    boxes = re.search(r'\b(\d)\s*caixas?\s*(com|c/)\s*(\d{2,3})', n)
    if boxes: return int(boxes.group(1)) * int(boxes.group(3))
    for rx in [r'\b(\d{2,3})\s*(tiras|fitas|unidades|und|un|testes)\b', r'\b(?:c/|com|x)\s*(\d{2,3})\b', r'^(\d{2,3})\s']:
        mm = re.search(rx, n)
        if mm: return int(mm.group(1))
    return None


def strips_group(m):
    o = m.o.copy()
    sysfab = o.n.map(_system_of)
    o['sistema'] = sysfab.str[0]; o['fabricante'] = sysfab.str[1]
    o['tipo'] = o.n.map(_kind_of)
    o = o[o.sistema.notna() & o.tipo.notna()]
    per = o.groupby(['sistema', 'fabricante', 'tipo', 'ean_n', 'net']).price.min().reset_index()
    ean = per.groupby(['sistema', 'fabricante', 'tipo', 'ean_n']).agg(mediana=('price', 'median'), redes=('net', 'nunique')).reset_index()
    names = o.groupby('ean_n').product_name.agg(lambda s: s.value_counts().index[0])
    ean['qtd'] = ean.ean_n.map(names).map(lambda x: _strip_count(fold(x)))
    st = ean[(ean.tipo == 'fitas') & ean.qtd.notna() & (ean.qtd >= 10)].copy()
    st['por_fita'] = st.mediana / st.qtd
    st = st[st.por_fita >= 0.30]            # R$1 for 50 strips is a data error, not a price
    meters = ean[ean.tipo == 'aparelho']
    systems = []
    for (s, fab), g in st.groupby(['sistema', 'fabricante']):
        best = g.sort_values('por_fita').iloc[0]
        mt = meters[meters.sistema == s]
        systems.append({'sistema': s, 'fabricante': fab, 'preco_por_fita': r2(best.por_fita),
                        'mes_1_teste_dia': r2(best.por_fita * 30), 'mes_3_testes_dia': r2(best.por_fita * 90),
                        'aparelho_mais_barato': r2(mt.mediana.min()) if len(mt) else None,
                        'apresentacoes_de_fita': int(len(g))})
    systems.sort(key=lambda s: s['preco_por_fita'])
    return {'tema': 'diabetes', 'principio_ativo': 'fitas de glicose (custo por sistema)',
            'comparacao': 'fita + aparelho do mesmo sistema', 'unidade_de_preco': 'por fita e por mês',
            'sistemas': systems, 'produtos': [], 'referencia_ean': None, 'preco_referencia': None,
            'alternativa_ean': None, 'alternativa_mais_barata': None, 'economia_pct': None, 'descartados': []}


def highlights(g, novo_desde):
    out = []
    if g['economia_pct'] is not None and g['economia_pct'] >= 30:
        out.append('diferenca_entre_marcas')
    # var_90d_pct is already None unless it is a trend; the product must also
    # be comparável today (3+ networks) to carry the group's headline.
    trend = [p['var_90d_pct'] for p in g['produtos'] if p.get('comparavel') and p.get('var_90d_pct') is not None]
    if any(v <= -5 for v in trend):
        out.append('queda_de_preco')
    if any(v >= 5 for v in trend):
        out.append('alta_de_preco')
    if any(p.get('visto_desde') and pd.Timestamp(p['visto_desde'], tz='UTC') >= novo_desde for p in g['produtos']):
        out.append('novidade')
    return out


def build_groups(m):
    dropped = []
    groups = pen_groups(m, dropped)
    groups += active_groups(m, 'câncer', ONCO, dropped)
    groups += active_groups(m, 'diabetes', DIAB, dropped)
    groups.append(strips_group(m))
    novo_desde = m.now - pd.Timedelta(days=90)
    for g in groups:
        plain = unicodedata.normalize('NFKD', f"{g['tema']} {g['principio_ativo']} {g['comparacao']}".lower())
        g['id'] = re.sub(r'[^a-z0-9]+', '-', plain.encode('ascii', 'ignore').decode()).strip('-')
        g['destaques'] = highlights(g, novo_desde) if g['produtos'] else ['custo_mensal']
        g['avisos'] = {'exige_receita': 'fitas' not in g['principio_ativo'],
                       'troca_de_marca_so_com_medico': 'fitas' not in g['principio_ativo']}
    return groups, dropped


# ── the week ──────────────────────────────────────────────────────────────────
NEWS = {'queda_de_preco', 'novidade'}


def score(g):
    s = {'diferenca_entre_marcas': 2, 'queda_de_preco': 3, 'novidade': 2, 'alta_de_preco': 1, 'custo_mensal': 2}
    return sum(s.get(d, 0) for d in g['destaques']) + (g['economia_pct'] or 0) / 100


def pick(groups, prev):
    """3 per theme, an active ingredient once. A group from last week comes
    back only with news (falling price, new product), and for 3 weeks at most;
    the glucose-strips cost has a slot every other week."""
    out = []
    for tema in ['canetas', 'diabetes', 'câncer']:
        used = set()
        strips = next((g for g in groups if tema == 'diabetes' and 'fitas' in g['principio_ativo']), None)
        if strips and strips['id'] not in prev:
            used.add(strips['principio_ativo'])
            out.append({'id': strips['id'], 'motivo': strips['destaques'], 'semana_no_rodizio': 1})
        for g in sorted([g for g in groups if g['tema'] == tema], key=score, reverse=True):
            if g['principio_ativo'] in used or not g['destaques'] or 'fitas' in g['principio_ativo']:
                continue
            if tema == 'câncer' and not any(p['no_app'] for p in g['produtos']):
                continue            # the post would send people to an app without the product
            week_n = 1
            if g['id'] in prev:
                if not (NEWS & set(g['destaques'])) or prev[g['id']] >= 3:
                    continue
                week_n = prev[g['id']] + 1
            used.add(g['principio_ativo'])
            out.append({'id': g['id'], 'motivo': g['destaques'], 'semana_no_rodizio': week_n})
            if len(used) >= 3:
                break
    return out


def iso_week(ts):
    y, w, _ = ts.isocalendar()
    return f'{y}-W{w:02d}'


def read_json(path):
    try:
        with open(path, encoding='utf-8') as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def write_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
        f.write('\n')


def main_build(a):
    now = pd.Timestamp(a.now) if a.now else pd.Timestamp.now(tz='UTC')
    if now.tzinfo is None:
        now = now.tz_localize('UTC')
    o, h, newest, stale = load(a.data, now, a.full_copy)
    m = Market(o, h, stale, now)
    groups, dropped = build_groups(m)
    by_theme = {t: sum(g['tema'] == t for g in groups) for t in ['canetas', 'diabetes', 'câncer']}
    n_files = len(glob.glob(os.path.join(a.data, '*.offers.csv.gz')))
    print(f'lojas lidas: {n_files} ({len(newest)} com estes produtos, {len(stale)} paradas há mais de 3 dias) | grupos: {len(groups)} {by_theme} | produtos descartados: {len(dropped)}')
    # A broken read must not replace good data: keep last week's files instead.
    if min(by_theme.values()) < 3 or len(groups) < 20:
        sys.exit('poucos grupos — os arquivos NÃO foram trocados')

    # Sunday evening picks the NEXT week; every other run refreshes this one.
    week = iso_week(now + pd.Timedelta(hours=6))
    latest = read_json(os.path.join(a.repo, 'semana', 'latest.json')) or {}
    mode = a.mode
    if mode == 'auto':
        # A week picked in advance (Sunday evening, or by hand) is refreshed,
        # never replaced: the content project may have planned its posts on it.
        mode = 'precos' if latest.get('semana', '') >= week else 'nova_semana'
    if mode == 'precos':
        if not latest.get('semana'):
            sys.exit('sem semana/latest.json para atualizar')
        week = latest['semana']
    by_id = {g['id']: g for g in groups}
    if mode == 'nova_semana':
        prev_week = iso_week(now + pd.Timedelta(hours=6) - pd.Timedelta(days=7))
        prev_doc = latest if latest.get('semana') == prev_week else read_json(os.path.join(a.repo, 'semana', f'{prev_week}.json')) or {}
        prev = {i['id']: i.get('semana_no_rodizio', 1) for i in prev_doc.get('itens', [])}
        chosen, picked_on = pick(groups, prev), now.strftime('%Y-%m-%d')
    else:
        chosen = [{k: i[k] for k in ('id', 'motivo', 'semana_no_rodizio') if k in i} for i in latest.get('itens', [])]
        chosen += [{k: i[k] for k in ('id', 'motivo', 'semana_no_rodizio') if k in i} for i in latest.get('sem_dados_nesta_atualizacao', [])]
        picked_on = latest.get('escolhida_em', latest.get('gerado_em', '')[:10])
    itens = [by_id[c['id']] | c for c in chosen if c['id'] in by_id]
    missing = [c for c in chosen if c['id'] not in by_id]

    meta = {'gerado_em': now.strftime('%Y-%m-%dT%H:%M:%SZ'), 'semana': week, 'escolhida_em': picked_on,
            'atualizacao': mode,
            'fonte': f'Neon ({n_files} lojas lidas; {len(newest) - len(stale)} vendem estes produtos e estão atualizadas)',
            'regras': ['preços = mediana entre redes (Drogasil/Raia, DSP/Pacheco, Rosário/Drogasmil contam uma vez)',
                       'Farmácias APP fora das comparações', 'sem links de produto',
                       f'preço de uma rede a mais de {BAND}x da mediana do produto fica de fora',
                       f'comparavel = {MIN_NETWORKS}+ redes; referência = caixa da marca original em mais redes',
                       'var_90d compara a mediana de 7 dias de hoje com a de 90 dias atrás (preço cobrado); só sai com 3+ redes e 2/3 delas na mesma direção',
                       'visto_desde = primeira vez nos nossos dados (histórico de até 180 dias)']}
    write_json(os.path.join(a.repo, 'pool', 'latest.json'), {**meta, 'grupos': groups})
    week_doc = {**meta, 'itens': itens}
    if missing:                 # out of today's data (too few networks, no longer cheaper): skip it today
        week_doc['sem_dados_nesta_atualizacao'] = missing
    write_json(os.path.join(a.repo, 'semana', 'latest.json'), week_doc)
    write_json(os.path.join(a.repo, 'semana', f'{week}.json'), week_doc)
    print(f'semana {week} ({mode}): {len(itens)} itens, {len(missing)} sem dados hoje')


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest='cmd', required=True)
    sub.add_parser('pattern')
    b = sub.add_parser('build')
    b.add_argument('--data', required=True)
    b.add_argument('--repo', required=True)
    b.add_argument('--now')
    b.add_argument('--full-copy', action='store_true', help='--data is a whole-catalogue dump (local test)')
    b.add_argument('--mode', choices=['auto', 'nova_semana', 'precos'], default='auto')
    a = ap.parse_args()
    if a.cmd == 'pattern':
        print(name_pattern())
    else:
        main_build(a)
