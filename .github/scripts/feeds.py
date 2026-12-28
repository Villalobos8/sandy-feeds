#!/usr/bin/env python3
"""Sandy data job, step-5 feeds (open data only, Tier A of Sandy's data-source policy).

Run from .github/workflows/data-feeds.yml once per round:  python .github/scripts/feeds.py out
Each feed keeps the last good file when its source fails (a ::warning:: is printed) and refreshes
only when its file is older than its own interval, so a 10-minute round is cheap.

  crp.json             Damodaran country and equity risk premiums (yearly dataset, checked daily)
  macro.json           FRED US macro series (public-domain series only) + IMF World Economic Outlook by country
  members.json         Index members from ETF holdings filed with the SEC (form N-PORT), tickers from OpenFIGI
  world.json           Listings outside the US for the search list (fund holdings, N-PORT), exchanges that chart only
  sectors.json         S&P 500 members by sector: holdings of the 11 Select Sector SPDR ETFs (N-PORT), tickers from OpenFIGI
  edgar/<TICKER>.json  SEC XBRL company facts, trimmed to the statement lines Sandy uses (needs SEC_CONTACT)
  edgar/index.json     Which companies are covered and when each was fetched
  filings.json         Live SEC filings stream (8-K with items, Forms 3/4/5, 10-Q/K, 13D/G, offerings…) for covered companies, 14 days

Environment: FRED_API_KEY (FRED), SEC_CONTACT (the contact email the SEC asks automated clients to send in
their User-Agent; kept as a repository secret so it is never written to a file or a log).
"""
import datetime as dt, gzip, html, io, json, os, re, sys, time, urllib.error, urllib.parse, urllib.request

OUT = sys.argv[1] if len(sys.argv) > 1 else "out"
REPO = os.environ.get("GITHUB_REPOSITORY", "Villalobos8/sandy-feeds")
SEC_CONTACT = os.environ.get("SEC_CONTACT", "").strip()
FRED_KEY = os.environ.get("FRED_API_KEY", "").strip()
UA = "Mozilla/5.0 (personal market terminal; github.com/%s)" % REPO
SEC_UA = "Sandy Terminal personal research github.com/%s %s" % (REPO, SEC_CONTACT)
NOW = dt.datetime.now(dt.timezone.utc)
STAMP = NOW.strftime("%Y-%m-%dT%H:%M:%SZ")


WARNINGS = []   # this round's warnings, published as feeds-status.json (contact address masked)
def warn(msg):
    msg = str(msg).replace(SEC_CONTACT, "<contact>") if SEC_CONTACT else str(msg)
    WARNINGS.append(msg); print("::warning::" + msg, flush=True)
def log(msg): print(msg, flush=True)


def get(url, ua=UA, data=None, headers=None, timeout=60, tries=2):
    h = {"User-Agent": ua, "Accept-Encoding": "gzip"}
    h.update(headers or {})
    for i in range(tries):
        try:
            req = urllib.request.Request(url, data=data, headers=h)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                b = r.read()
                if r.headers.get("Content-Encoding") == "gzip":
                    b = gzip.decompress(b)
                return b
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and i + 1 < tries:
                time.sleep(3 + 5 * i); continue
            raise
        except Exception:
            if i + 1 < tries: time.sleep(3); continue
            raise


def path(name): return os.path.join(OUT, name)


# Private state: a second folder the workflow syncs to the bucket's "private" prefix, which the site never serves (only
# data/ and data-pos/ are public). It holds what must not be public: the stocks the site asked to cover (prospects) and
# their state. Everything in OUT is published.
PRIV = sys.argv[2] if len(sys.argv) > 2 else "priv"
def ppath(name): return os.path.join(PRIV, name)


def pload(name, default=None):
    try:
        with open(ppath(name)) as f: return json.load(f)
    except Exception: return default


def psave(name, obj):
    p = ppath(name); os.makedirs(os.path.dirname(p) or ".", exist_ok=True)
    with open(p + ".tmp", "w") as f: json.dump(obj, f, separators=(",", ":"), ensure_ascii=False)
    os.replace(p + ".tmp", p)


# Coverage requests from the site (worker writes requests/cover.json in the bucket, outside the public prefixes; the
# workflow downloads it as cover.json): {"symbols": [["XETR:SIE", "DE0007236101"], ["NASDAQ:XYZ", ""], ...]}, symbols
# only, no labels. US symbols join the SEC company data, European ones the ESEF annual reports. Requested-only stocks
# are kept out of every public list (edgar/index.json, europe/index.json, filings stream, world.json).
US_PRE = ("NASDAQ", "NYSE", "AMEX", "CBOE")
ISIN_RE = re.compile(r"[A-Z]{2}[A-Z0-9]{9}[0-9]")
SYM_RE = re.compile(r"([A-Z_]{2,12}):([A-Z0-9][A-Z0-9._]{0,14})")
REQ = None   # (US tickers, {European symbol: ISIN or ""}), read once per run


def requests_():
    global REQ
    if REQ is not None: return REQ
    us, eu = set(), {}
    try:
        with open("cover.json", encoding="utf-8") as f: rows = (json.load(f) or {}).get("symbols") or []
    except FileNotFoundError: rows = []
    except Exception as e: rows = []; warn("coverage requests unreadable: %s" % type(e).__name__)
    for r in rows[:500]:
        sym = str((r or [""])[0] if isinstance(r, list) else r).upper()
        isin = str(r[1] if isinstance(r, list) and len(r) > 1 and r[1] else "").upper()
        m = SYM_RE.fullmatch(sym)
        if not m: continue
        if m.group(1) in US_PRE: us.add(m.group(2).replace("_", "."))
        elif m.group(1) in EU_EXCH: eu[sym] = isin if ISIN_RE.fullmatch(isin) else ""
    REQ = (us, eu)
    return REQ


def load(name, default=None):
    try:
        with open(path(name)) as f: return json.load(f)
    except Exception: return default


def save(name, obj):
    p = path(name); os.makedirs(os.path.dirname(p) or ".", exist_ok=True)
    tmp = p + ".tmp"
    with open(tmp, "w") as f: json.dump(obj, f, separators=(",", ":"), ensure_ascii=False)
    os.replace(tmp, p)


def age_h(obj, key="fetched_at"):
    try:
        t = dt.datetime.strptime((obj or {}).get(key, ""), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
        return (NOW - t).total_seconds() / 3600
    except Exception: return 1e9


def rnd(v, d=6):
    if v is None: return None
    try:
        f = float(v)
        return int(f) if f == int(f) and abs(f) < 1e15 else round(f, d)
    except Exception: return None


# --------------------------------------------------------------------------------------------- CRP
def crp():
    old = load("crp.json")
    if age_h(old) < 24: return
    try:
        import openpyxl
        b = get("https://pages.stern.nyu.edu/~adamodar/pc/datasets/ctryprem.xlsx", timeout=90)
        wb = openpyxl.load_workbook(io.BytesIO(b), data_only=True, read_only=True)
        ws = wb["ERPs by country"]
        rows = list(ws.iter_rows(values_only=True))
        updated = next((r[1] for r in rows[:4] if r and r[0] and str(r[0]).startswith("Date of update")), None)
        mature = next((r[4] for r in rows[:6] if r and r[0] and "mature equity market" in str(r[0])), None)
        us_erp = next((r[4] for r in rows[:6] if r and r[0] and "risk premium for the US" in str(r[0])), None)
        relvol = next((r[4] for r in rows[:8] if r and r[0] and "multiplier" in str(r[0])), None)
        hdr = next(i for i, r in enumerate(rows) if r and r[0] == "Country")
        num = lambda v: rnd(v) if isinstance(v, (int, float)) else None
        countries = []
        for r in rows[hdr + 1:]:
            if not r or not r[0] or not isinstance(r[4], (int, float)): continue
            countries.append({"c": str(r[0]).strip(), "reg": r[1], "rt": r[2], "ds": num(r[3]), "erp": num(r[4]), "crp": num(r[5]),
                              "cds": num(r[6]), "erp_cds": num(r[7]), "crp_cds": num(r[8])})
        # GDP and corporate tax rate per country from the regional breakdown sheet
        try:
            rb = list(wb["Regional breakdown"].iter_rows(values_only=True))
            h = rb[0]; ig, it = h.index(next(x for x in h if x and str(x).startswith("GDP"))), h.index("Corporate Tax Rate")
            extra = {str(r[0]).strip(): (num(r[ig]), num(r[it])) for r in rb[1:] if r and r[0]}
            for c in countries:
                if c["c"] in extra: c["gdp"], c["tax"] = extra[c["c"]]
        except Exception as e: warn("Damodaran regional sheet not read: %s" % e)
        if len(countries) < 100: raise ValueError("only %d countries" % len(countries))
        save("crp.json", {"fetched_at": STAMP, "updated": updated.strftime("%Y-%m-%d") if hasattr(updated, "strftime") else str(updated),
                          "mature_erp": num(mature), "us_erp": num(us_erp), "rel_vol": num(relvol),
                          "source": "Aswath Damodaran, Country Default Spreads and Risk Premiums (NYU Stern), ctryprem.xlsx",
                          "url": "https://pages.stern.nyu.edu/~adamodar/New_Home_Page/datafile/ctryprem.html",
                          "countries": countries})
        log("CRP ok: %d countries, mature ERP %s" % (len(countries), mature))
    except Exception as e:
        warn("Damodaran country risk premiums failed, keeping previous data: %s" % e)


# ------------------------------------------------------------------------------------------- MACRO
# FRED series that are public domain (FRED flags third-party copyrighted ones; those are left out).
# id: (label, group, frequency, transform)  transform: lvl = as published, yoy = % change on a year earlier
FRED = {
    "A191RL1Q225SBEA": ("Real GDP growth (q/q, annualised)", "GROWTH", "Q", "lvl"),
    "INDPRO":   ("Industrial production", "GROWTH", "M", "yoy"),
    "RSAFS":    ("Retail sales", "GROWTH", "M", "yoy"),
    "HOUST":    ("Housing starts (thousands, annualised)", "GROWTH", "M", "lvl"),
    "CPIAUCSL": ("CPI, all items", "INFLATION", "M", "yoy"),
    "CPILFESL": ("Core CPI (ex food and energy)", "INFLATION", "M", "yoy"),
    "PCEPI":    ("PCE price index", "INFLATION", "M", "yoy"),
    "PCEPILFE": ("Core PCE price index", "INFLATION", "M", "yoy"),
    "T10YIE":   ("10-year breakeven inflation", "INFLATION", "D", "lvl"),
    "T5YIE":    ("5-year breakeven inflation", "INFLATION", "D", "lvl"),
    "T5YIFR":   ("5y5y forward inflation expectation", "INFLATION", "D", "lvl"),
    "UNRATE":   ("Unemployment rate", "LABOUR", "M", "lvl"),
    "PAYEMS":   ("Nonfarm payrolls (thousands)", "LABOUR", "M", "lvl"),
    "ICSA":     ("Initial jobless claims", "LABOUR", "W", "lvl"),
    "CES0500000003": ("Average hourly earnings", "LABOUR", "M", "yoy"),
    "DFF":      ("Fed funds effective rate", "RATES · MONEY", "D", "lvl"),
    "SOFR":     ("SOFR", "RATES · MONEY", "D", "lvl"),
    "DFII10":   ("10-year TIPS real yield", "RATES · MONEY", "D", "lvl"),
    "DFII5":    ("5-year TIPS real yield", "RATES · MONEY", "D", "lvl"),
    "DGS2":     ("2-year Treasury yield", "RATES · MONEY", "D", "lvl"),
    "DGS10":    ("10-year Treasury yield", "RATES · MONEY", "D", "lvl"),
    "T10Y2Y":   ("10Y minus 2Y Treasury spread", "RATES · MONEY", "D", "lvl"),
    "T10Y3M":   ("10Y minus 3M Treasury spread", "RATES · MONEY", "D", "lvl"),
    "ECBDFR":   ("ECB deposit facility rate", "RATES · MONEY", "D", "lvl"),
    "NFCICREDIT": ("NFCI credit subindex", "RATES · MONEY", "W", "lvl"),
    "M2SL":     ("M2 money stock", "RATES · MONEY", "M", "yoy"),
    "WALCL":    ("Fed balance sheet, total assets ($M)", "RATES · MONEY", "W", "lvl"),
    "NFCI":     ("Chicago Fed financial conditions (NFCI)", "RATES · MONEY", "W", "lvl"),
    "DTWEXBGS": ("Trade-weighted dollar, broad", "MARKETS", "D", "lvl"),
    "DCOILWTICO": ("WTI crude ($/bbl)", "MARKETS", "D", "lvl"),
    "DCOILBRENTEU": ("Brent crude ($/bbl)", "MARKETS", "D", "lvl"),
    "GASREGW":  ("US regular gasoline ($/gal)", "MARKETS", "W", "lvl"),
}
IMF = {"NGDP_RPCH": "Real GDP growth %", "PCPIPCH": "Inflation %", "LUR": "Unemployment %", "GGXWDG_NGDP": "Gov. debt % GDP",
       "GGXCNL_NGDP": "Fiscal balance % GDP", "BCA_NGDPD": "Current account % GDP", "NGDPD": "GDP, US$ bn", "NGDPDPC": "GDP per capita, US$"}


def macro():
    old = load("macro.json") or {}
    out = dict(old)
    changed = False
    missing = set(FRED) - set(((old.get("fred") or {}).get("series") or {}))   # a series just added (or failing) is retried hourly
    if FRED_KEY and (age_h(old.get("fred"), "fetched_at") > (1 if missing else 6)):
        series, bad = {}, []
        for sid, (lab, grp, fq, tr) in FRED.items():
            try:
                n = {"D": 300, "W": 120, "M": 40, "Q": 24}[fq]
                j = json.loads(get("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                    {"series_id": sid, "api_key": FRED_KEY, "file_type": "json", "sort_order": "desc", "limit": n})))
                obs = [[o["date"], rnd(o["value"], 4)] for o in j["observations"] if o["value"] != "."]
                obs.reverse()
                if tr == "yoy":
                    by = {d: v for d, v in obs}
                    yo = []
                    for d, v in obs:
                        p = by.get(str(int(d[:4]) - 1) + d[4:])
                        if p: yo.append([d, round((v / p - 1) * 100, 2)])
                    obs = yo
                if not obs: raise ValueError("no observations")
                series[sid] = {"n": lab, "g": grp, "f": fq, "u": "% y/y" if tr == "yoy" else "", "obs": obs}
            except Exception as e:
                bad.append(sid); warn("FRED %s failed: %s" % (sid, str(e).replace(FRED_KEY, "***")))
        if series:
            prev = (old.get("fred") or {}).get("series", {})
            for sid in bad:
                if sid in prev: series[sid] = prev[sid]
            out["fred"] = {"fetched_at": STAMP, "source": "FRED, Federal Reserve Bank of St. Louis", "series": series}
            changed = True
            log("FRED macro ok: %d series" % len(series))
    elif not FRED_KEY:
        warn("FRED_API_KEY secret is not set: macro.json keeps its US series")
    if age_h(old.get("imf"), "fetched_at") > 24:
        try:
            names = json.loads(get("https://www.imf.org/external/datamapper/api/v1/countries"))["countries"]
            y = NOW.year
            years = [str(x) for x in range(y - 2, y + 3)]
            ind = {}
            for code in IMF:
                v = json.loads(get("https://www.imf.org/external/datamapper/api/v1/" + code, timeout=90))["values"][code]
                ind[code] = {c: [rnd(s.get(yr), 3) for yr in years] for c, s in v.items() if c in names}
                time.sleep(0.5)
            countries = {c: (n or {}).get("label") for c, n in names.items() if any(c in ind[k] for k in ind)}
            out["imf"] = {"fetched_at": STAMP, "years": years, "labels": IMF, "countries": countries, "values": ind,
                          "source": "IMF World Economic Outlook (DataMapper); years from %s are IMF projections" % y}
            changed = True
            log("IMF ok: %d countries" % len(countries))
        except Exception as e:
            warn("IMF DataMapper failed, keeping previous data: %s" % e)
    if changed:
        out["fetched_at"] = STAMP
        save("macro.json", out)


# ------------------------------------------------------------------------------------------- SEC
# SEC asks automated tools to declare themselves as "Company or name  contact@email". If one wording is refused (403),
# the next is tried and the one that works is kept for the run (reported in feeds-status.json, address masked).
SEC_UAS = ["SandyTerminal %s" % SEC_CONTACT, SEC_UA, "Sandy Terminal %s" % SEC_CONTACT]   # the first is the one SEC accepted on 4 Dec 2026
SEC_UA_OK = None


def sec_get(url, timeout=60):
    global SEC_UA_OK
    time.sleep(0.15)   # SEC fair access: at most 10 requests a second; we stay well under
    tried = [SEC_UA_OK] if SEC_UA_OK is not None else range(len(SEC_UAS))
    for k in tried:
        try:
            b = get(url, ua=SEC_UAS[k], headers={"Accept-Encoding": "gzip, deflate", "Host": urllib.parse.urlsplit(url).netloc}, timeout=timeout, tries=3)
            SEC_UA_OK = k; return b
        except urllib.error.HTTPError as e:
            if e.code != 403 or k == tried[-1]: raise
            time.sleep(1)


# Index members from the holdings an ETF tracking the index files with the SEC each quarter (form N-PORT-P,
# public for the third month of each fiscal quarter, about 60 days after it ends). "cik"/"series" may be left out:
# fund_ids() then looks them up in SEC's fund ticker list by the ETF's ticker.
INDICES = {
    "SPX":  {"n": "S&P 500", "etf": "IVV", "cik": 1100663, "series": "S000004310", "home": "US"},
    "NDX":  {"n": "Nasdaq-100", "etf": "QQQ", "cik": 1067839, "series": "S000101292", "home": "US"},
    "MID":  {"n": "S&P MidCap 400", "etf": "IJH", "home": "US"},
    "SML":  {"n": "S&P SmallCap 600", "etf": "IJR", "home": "US"},
    "RIY":  {"n": "Russell 1000", "etf": "IWB", "home": "US"},
    "RTY":  {"n": "Russell 2000", "etf": "IWM", "home": "US"},
    "SX5E": {"n": "Euro Stoxx 50", "etf": "FEZ", "cik": 1168164, "series": "S000006392", "home": "EU"},
    "DAX":  {"n": "DAX 40", "etf": "DAX", "cik": 1432353, "series": "S000063351", "home": "DE"},
}
US_INDICES = ("SPX", "NDX", "MID", "SML", "RIY", "RTY")     # their US members are covered by the SEC company data
# ISIN country → Bloomberg exchange code preferred for the primary listing
EXCH_OF = {"US": "US", "DE": "GY", "FR": "FP", "NL": "NA", "IT": "IM", "ES": "SM", "BE": "BB", "FI": "FH", "IE": "ID", "LU": "NA",
           "GB": "LN", "CH": "SW", "SE": "SS", "DK": "DC", "NO": "NO", "AT": "AV", "PT": "PL", "PL": "PW", "CA": "CN", "BR": "BZ",
           "AU": "AU"}

FUND_IDS = None   # SEC fund ticker → (CIK, series id), read once per run when needed (not published)


def fund_ids(etf):
    global FUND_IDS
    if FUND_IDS is None:
        d = json.loads(sec_get("https://www.sec.gov/files/company_tickers_mf.json"))
        f = d["fields"]; ic, iser, isym = f.index("cik"), f.index("seriesId"), f.index("symbol")
        FUND_IDS = {r[isym]: (int(r[ic]), r[iser]) for r in d["data"] if r[isym] and r[iser]}
    if etf not in FUND_IDS: raise KeyError("fund %s not in SEC's fund ticker list" % etf)
    return FUND_IDS[etf]


# OpenFIGI without a key: 25 requests a minute (10 ISINs each). New lookups stop for the round once FIGI_BUDGET_S is
# used up; the cache keeps every answer, so a large new index (the Russell 2000) is resolved over a few rounds.
FIGI_BUDGET_S = float(os.environ.get("FIGI_BUDGET_S", "75"))
FIGI_SPENT = [0.0]


def figi_map(ids):
    """ISIN → (ticker, exchange code, name) through OpenFIGI. ISINs not looked up yet are simply missing from the result."""
    cache = load("figi-cache.json", {}) or {}
    todo = [i for i in dict.fromkeys(ids) if i not in cache]
    for k in range(0, len(todo), 10):
        if FIGI_SPENT[0] >= FIGI_BUDGET_S: break
        t0 = time.time()
        chunk = todo[k:k + 10]
        body = json.dumps([{"idType": "ID_ISIN", "idValue": i, "marketSecDes": "Equity"} for i in chunk]).encode()
        try:
            res = json.loads(get("https://api.openfigi.com/v3/mapping", data=body, headers={"Content-Type": "application/json"}, tries=3))
        except Exception as e:
            warn("OpenFIGI failed: %s" % e); break
        for isin, r in zip(chunk, res):
            want = EXCH_OF.get(isin[:2])
            rows = r.get("data") or []
            pick = next((x for x in rows if x.get("exchCode") == want), None) or next((x for x in rows if x.get("exchCode") == "US"), None) \
                or (rows[0] if rows else None)
            cache[isin] = [pick.get("ticker"), pick.get("exchCode"), pick.get("name")] if pick else None
        time.sleep(2.6)
        FIGI_SPENT[0] += time.time() - t0
    save("figi-cache.json", cache)
    return cache


def nport_fund(ix):
    """(cik, series) of an index's or list's fund: given, or looked up by its ticker."""
    return (ix["cik"], ix["series"]) if ix.get("cik") and ix.get("series") else fund_ids(ix["etf"])


def members():
    if not SEC_CONTACT: return
    old = load("members.json") or {}
    have = old.get("indices") or {}
    if age_h(old) < 24 and all(c in have and not have[c].get("pending") for c in INDICES): return   # retry any missing or pending index
    out = {"fetched_at": STAMP, "source": "SEC EDGAR form N-PORT holdings of an ETF tracking each index; tickers from OpenFIGI",
           "indices": dict(have)}
    for code, ix in INDICES.items():
        try:
            cik, series = nport_fund(ix)
            acc, filed, rows_of = nport(cik, series)
            if have.get(code, {}).get("acc") == acc and not have[code].get("pending"): continue
            asof, rows = rows_of()
            fig = figi_map([r[0] for r in rows if r[0]])
            pending = sum(1 for r in rows if r[0] and r[0] not in fig)
            mem = []
            for isin, name, w, c in sorted(rows, key=lambda r: -(r[2] or 0)):
                f = fig.get(isin) if isin else None
                mem.append([f[0] if f else None, f[1] if f else None, name, w, isin, c])
            out["indices"][code] = {"n": ix["n"], "etf": ix["etf"], "cik": cik, "acc": acc, "asof": asof, "filed": filed, "count": len(mem),
                                    "cols": ["ticker", "exch", "name", "weight_pct", "isin", "country"], "m": mem,
                                    **({"pending": pending} if pending else {})}
            log("Members %s ok: %d holdings as of %s%s" % (code, len(mem), asof, ", %d tickers still to look up" % pending if pending else ""))
        except Exception as e:
            warn("Index members %s failed, keeping previous list: %s" % (code, e))
    for ix in out["indices"].values():          # lists kept from before the parser unescaped XML text ("Eli Lilly &amp; Co.")
        for r in ix.get("m") or []: r[2] = html.unescape(r[2]) if isinstance(r[2], str) else r[2]
    save("members.json", out)


# Listings outside the US for the search list: holdings of US-registered funds that hold those markets (N-PORT), each
# ISIN mapped to its home listing (OpenFIGI) and written as a TradingView symbol. Only exchanges whose charts the free
# TradingView widgets show are kept (checked 2026-12-19 with sandy-terminal's tools/check_symbols.py; London, Tokyo,
# Hong Kong, Korea, Taiwan, India, Singapore and Mexico answer "Permission denied", so they are left out).
WORLD_FUNDS = {"IEUR": "Europe", "EPOL": "Poland", "EWC": "Canada", "EWZ": "Brazil", "EWA": "Australia"}
TV_PREFIX = {"GY": "XETR", "GR": "XETR", "FP": "EURONEXT", "NA": "EURONEXT", "BB": "EURONEXT", "PL": "EURONEXT", "ID": "EURONEXT",
             "IM": "MIL", "SM": "BME", "SW": "SIX", "SE": "SIX", "VX": "SIX", "SS": "OMXSTO", "DC": "OMXCOP", "FH": "OMXHEX",
             "NO": "OSL", "AV": "VIE", "PW": "GPW", "CN": "TSX", "CT": "TSX", "BZ": "BMFBOVESPA", "BS": "BMFBOVESPA",
             "AU": "ASX", "AT": "ASX"}
NORDIC = {"SS", "DC", "NO"}
# One-off TradingView names (checked with sandy-terminal tools/check_symbols.py): Nordea, listed in three Nordic markets,
# carries a country suffix on each.
TV_FIX = {"OMXHEX:NDA": "OMXHEX:NDA_FI"}
WORLD_MAP = 4   # bump when tv_symbol() or TV_FIX changes: world() then re-maps every fund from the OpenFIGI cache
SHARE_CLASS = re.compile(r"(?:\bclass|\bser(?:ies)?\.?|-|\s)\s*([ABCDR])(?:\s*(?:shs|shares|share|free))?\s*$", re.I)


def tv_symbol(ticker, exch, *names):
    """Bloomberg-style ticker + exchange code (OpenFIGI) → TradingView symbol, or None when its exchange doesn't chart."""
    pre = TV_PREFIX.get(exch)
    if not pre or not ticker: return None
    t = ticker.strip().upper()
    if exch in NORDIC:
        # Bloomberg writes share classes joined (VOLVB, NOVOB), TradingView with an underscore (VOLV_B, NOVO_B)
        t = t.replace("/", "_").replace(" ", "_")
        m = next((x for x in (SHARE_CLASS.search(n or "") for n in names) if x), None)   # OpenFIGI's name first
        if "_" not in t and m and len(t) > 2 and t.endswith(m.group(1).upper()): t = t[:-1] + "_" + t[-1]
    elif exch == "FH":
        t = t.replace("/", "").replace(" ", "")           # Helsinki keeps share classes joined: KESKOB, METSB (not KESKO_B)
    elif exch in ("CN", "CT"):
        t = t.replace("/", ".").replace(" ", ".")         # BBD/B → BBD.B
    else:
        t = t.replace("/", "_").replace(" ", "_")
    if not re.fullmatch(r"[A-Z0-9][A-Z0-9._]{0,14}", t): return None
    return TV_FIX.get(pre + ":" + t, pre + ":" + t)


def world():
    if not SEC_CONTACT: return
    old = load("world-state.json") or {}            # per-fund lists, kept apart so world.json stays small for browsers
    funds = old.get("funds") or {}
    fresh = old.get("map") == WORLD_MAP
    if fresh and age_h(old) < 24 and all(f in funds and not funds[f].get("pending") for f in WORLD_FUNDS): return
    rows_by = dict(old.get("by_fund") or {})
    for etf, region in WORLD_FUNDS.items():
        try:
            cik, series = fund_ids(etf)
            acc, filed, rows_of = nport(cik, series)
            if fresh and (funds.get(etf) or {}).get("acc") == acc and not funds[etf].get("pending"): continue
            asof, rows = rows_of()
            fig = figi_map([r[0] for r in rows if r[0]])
            pending = sum(1 for r in rows if r[0] and r[0] not in fig)
            keep = []
            for isin, name, w, c in rows:
                f = fig.get(isin) if isin else None
                sym = tv_symbol(f[0], f[1], f[2], name) if f else None
                if sym: keep.append([sym, name, "EQ", isin])
            rows_by[etf] = keep
            funds[etf] = {"region": region, "acc": acc, "asof": asof, "filed": filed, "holdings": len(rows), "kept": len(keep),
                          **({"pending": pending} if pending else {})}
            log("World listings %s ok: %d of %d holdings kept%s" % (etf, len(keep), len(rows), ", %d still to look up" % pending if pending else ""))
        except Exception as e:
            warn("World listings %s failed, keeping previous list: %s" % (etf, e))
    seen, out = set(), []
    for etf in WORLD_FUNDS:
        for r in rows_by.get(etf) or []:
            if r[0] not in seen: seen.add(r[0]); out.append(r[:3])
    save("world-state.json", {"fetched_at": STAMP, "map": WORLD_MAP, "funds": funds, "by_fund": rows_by})
    save("world.json", {"fetched_at": STAMP, "date": NOW.strftime("%Y-%m-%d"),
                        "source": "Holdings of US-registered funds (SEC EDGAR form N-PORT: %s); home listings from OpenFIGI" % ", ".join(WORLD_FUNDS),
                        "funds": {k: {x: v[x] for x in ("region", "asof", "kept") if x in v} for k, v in funds.items()}, "rows": sorted(out)})


# European financials: annual reports in the EU's machine-readable format (ESEF, iXBRL; UK: UKSEF), collected by XBRL
# International at filings.xbrl.org ("At present, there are no restrictions on the ways that the data can be used";
# robots.txt Crawl-delay 2). A stock's ISIN gives its LEI (GLEIF, LEI data under CC0), the LEI its reports. Each report's
# xBRL-JSON (every tagged fact) is cut down to the same lines and file shape as the SEC company files (IFRS_LINES), so
# the site's financial functions read both. Each report holds its year and the year before; the latest REPORTS reports are
# kept, the newer report winning for a period both show (restatements). Not collected there: Germany, Ireland;
# Switzerland is outside the scheme. Those are marked and looked at again after a month.
# Interim reports are listed too: only reports where a full year ends on the period end are kept (fye = that month-day).
#   europe/<EXCH>-<TICKER>.json   {t, sym, lei, name, src: "esef", cur, docs{end: [id, added, "ESEF", viewer]}, f{LINE: {u, y, i}}}
#   europe/index.json             public stocks only: covered[], companies{sym: {lei, at, reports[], none}}
EU_EXCH = {"XETR", "EURONEXT", "MIL", "BME", "SIX", "OMXSTO", "OMXCOP", "OMXHEX", "OSL", "VIE", "GPW"}
XBRL_API, GLEIF_API = "https://filings.xbrl.org", "https://api.gleif.org/api/v1"
EU_UA = "sandy-feeds/1.0 (personal research; github.com/%s)" % REPO
EUROPE_BUDGET_S = float(os.environ.get("EUROPE_BUDGET_S", "90"))   # per round; the rest waits for the next round
EUROPE_GAP_S = float(os.environ.get("EUROPE_GAP_S", "2"))            # between requests (filings.xbrl.org Crawl-delay 2)
REPORTS = 3
PROBES = 2            # downloads per company per visit: every company gets its latest year before older years
EUROPE_V = 3          # file version: a change re-reads every company (3: RetainedEarnings)
_last_req = [0.0]


def eu_get(url):
    wait = _last_req[0] + EUROPE_GAP_S - time.time()
    if wait > 0: time.sleep(wait)
    try: return get(url, ua=EU_UA, headers={"Accept": "application/json, application/vnd.api+json"}, timeout=90)
    finally: _last_req[0] = time.time()


def xbrl_day(s, instant):
    """xBRL-JSON periods end at midnight after the last day: "2026-01-01T00:00:00" is 31 Dec 2025."""
    d = dt.date.fromisoformat(s[:10])
    return (d - dt.timedelta(days=1)).isoformat() if s[10:] in ("T00:00:00", "T24:00:00", "") or instant else d.isoformat()


def esef_lines(j):
    """xBRL-JSON of one report → (lines {LINE: {"u", "y": {end: v}, "i": {end: v}}}, currency, main period end).
    Facts with dimensions beyond the period and unit (segments, parent-only statements) are left out."""
    plain, curs = {}, {}
    for f in (j.get("facts") or {}).values():
        dm = f.get("dimensions") or {}
        con = str(dm.get("concept", ""))
        if not con.startswith("ifrs-full:") or set(dm) - {"concept", "entity", "period", "unit", "language"}: continue
        try: v = float(f.get("value"))
        except (TypeError, ValueError): continue
        unit = str(dm.get("unit") or "").replace("iso4217:", "").replace("xbrli:", "")
        if re.fullmatch(r"[A-Z]{3}", unit): curs[unit] = curs.get(unit, 0) + 1
        per = str(dm.get("period", ""))
        plain.setdefault(con[10:], []).append((per, unit, v))
    cur = max(curs, key=curs.get) if curs else None
    out, main = {}, None
    for name, kind, tags in IFRS_LINES:
        unit_seen, vals = None, {}
        for tag in tags:
            for per, unit, v in plain.get(tag, []):
                if unit not in (cur, (cur or "") + "/shares", "shares"): continue
                if unit_seen and unit != unit_seen: continue
                if kind == "i":
                    if "/" in per: continue
                    end = xbrl_day(per, True)
                else:
                    if "/" not in per: continue
                    a, b = per.split("/")
                    end = xbrl_day(b, False)
                    n = days(a[:10], end)
                    if not 350 <= n <= 380: continue                          # a fiscal year (no half-years)
                    main = max(main or end, end)
                if end in vals: continue                                      # first tag in the list wins
                unit_seen = unit_seen or unit
                vals[end] = v
        if vals: out[name] = {"u": unit_seen, ("i" if kind == "i" else "y"): vals}
    return out, cur, main


def esef_merge(old, lines, cur, rank):
    """Adds one report's lines to the company file's f; a report of a later period (rank) wins for a period both show."""
    f, ranks = old.setdefault("f", {}), old.setdefault("_rank", {})
    for name, d in lines.items():
        k = "i" if "i" in d else "y"
        cur_line = f.setdefault(name, {"u": d["u"], k: []})
        if cur_line.get("u") != d["u"]: continue
        have = dict(cur_line.get(k) or [])
        for end, v in d[k].items():
            key = name + "|" + k + "|" + end
            if end not in have or rank >= ranks.get(key, ""):
                have[end] = rnd(v); ranks[key] = rank
        cur_line[k] = [[e, have[e]] for e in sorted(have)][-(YEARS if k == "y" else QUARTERS + 4):]
    old["cur"] = old.get("cur") or cur


def europe():
    t0 = time.time()
    req_eu = requests_()[1]
    state = load("world-state.json") or {}
    isin_of = {r[0]: r[3] for rows in (state.get("by_fund") or {}).values() for r in rows if len(r) > 3 and r[3]}
    public = {s_: i for s_, i in isin_of.items() if s_.split(":")[0] in EU_EXCH}
    priv_only = {s_: i for s_, i in req_eu.items() if s_ not in public}
    want = dict(public); want.update({s_: i for s_, i in priv_only.items() if i})
    idx = load("europe/index.json") or {}
    comp = dict(idx.get("companies") or {})
    comp.update((pload("europe-private.json") or {}).get("companies") or {})

    def due(s_):
        c = comp.get(s_) or {}
        if c.get("v") != EUROPE_V: return True
        if not c.get("none") and not os.path.exists(path("europe/%s.json" % s_.replace(":", "-"))): return True   # file lost
        return age_h(c, "at") > (24 * 30 if c.get("none") else 24 * 7)        # reports are yearly: a weekly look is enough
    order = sorted((s_ for s_ in want if due(s_)), key=lambda s_: (s_ not in priv_only, (comp.get(s_) or {}).get("v") == EUROPE_V,
                                                                    (comp.get(s_) or {}).get("at", "")))
    done = none = fail = 0
    for s_ in order:
        if time.time() - t0 > EUROPE_BUDGET_S: break
        c = dict(comp.get(s_) or {})
        if c.get("v") != EUROPE_V: c = {k: c[k] for k in ("lei", "name", "fye", "interim") if k in c}
        try:
            if not c.get("lei"):
                g = json.loads(eu_get(GLEIF_API + "/lei-records?filter%5Bisin%5D=" + want[s_]))
                rec = (g.get("data") or [None])[0]
                if not rec:
                    comp[s_] = {**c, "at": STAMP, "v": EUROPE_V, "none": "no LEI"}; none += 1; continue
                c["lei"] = rec["id"]
                c["name"] = (((rec.get("attributes") or {}).get("entity") or {}).get("legalName") or {}).get("name", "")
            lst = json.loads(eu_get(XBRL_API + "/api/entities/%s/filings" % c["lei"]))
            reps = [r["attributes"] for r in lst.get("data") or [] if (r.get("attributes") or {}).get("json_url")]
            reps.sort(key=lambda a: (a.get("period_end") or "", a.get("date_added") or ""))
            latest = {}
            for a in reps: latest[a.get("period_end")] = a                     # one report a period: the newest added
            if not latest:
                comp[s_] = {**c, "at": STAMP, "v": EUROPE_V, "none": "no ESEF report"}; none += 1; continue
            # Interim reports (quarters, half-years) are filed too and nothing in the list tells them apart: a report is
            # annual when a full year ends on its period end. Once one is found its month and day (fye) pick the rest.
            interim = set(c.get("interim") or [])
            cands = sorted((a for a in latest.values() if a["fxo_id"] not in interim), key=lambda a: a.get("period_end") or "", reverse=True)
            if c.get("fye"):
                reps = [a for a in cands if (a.get("period_end") or "")[5:] == c["fye"]][:REPORTS]
            else:
                reps = sorted(cands, key=lambda a: (a.get("period_end") or "")[5:] != "12-31")    # most fiscal years end 31 Dec
            if not reps:
                comp[s_] = {**c, "at": STAMP, "v": EUROPE_V, "none": "no annual ESEF report"}; none += 1; continue
            name = "europe/%s.json" % s_.replace(":", "-")
            old = load(name) or {}
            if old.get("v") != EUROPE_V: old = {}
            got = set(c.get("reports") or []) if old else set()
            tries = 0
            for a in reps:
                if a["fxo_id"] in got or (c.get("fye") and (a.get("period_end") or "")[5:] != c["fye"]): continue
                if tries >= PROBES or time.time() - t0 > EUROPE_BUDGET_S: break
                tries += 1
                lines, cur, main = esef_lines(json.loads(eu_get(XBRL_API + a["json_url"])))
                if main != a.get("period_end"):
                    interim.add(a["fxo_id"]); continue                        # no full year ends there: an interim report
                c["fye"] = c.get("fye") or a["period_end"][5:]
                if not lines: got.add(a["fxo_id"]); continue
                esef_merge(old, lines, cur, a.get("period_end") or "")
                end = main or a.get("period_end")
                if end:
                    old.setdefault("docs", {})[end] = [a["fxo_id"], (a.get("date_added") or "")[:10], "ESEF",
                                                       XBRL_API + a["viewer_url"] if a.get("viewer_url") else None]
                got.add(a["fxo_id"])
            c["interim"] = sorted(i for i in interim if i in {a["fxo_id"] for a in latest.values()})
            if not old.get("f"):
                if not c.get("fye") and all(a["fxo_id"] in interim for a in reps):
                    comp[s_] = {**c, "at": STAMP, "v": EUROPE_V, "none": "no annual ESEF report"}; none += 1; continue
                if not got:
                    comp[s_] = {**c, "at": "", "v": EUROPE_V}; continue                # still looking: the next visit goes on
                comp[s_] = {**c, "at": STAMP, "v": EUROPE_V, "none": "no usable figures", "reports": sorted(got)}; none += 1; continue
            old.update({"t": s_.split(":")[1], "sym": s_, "lei": c["lei"], "name": c.get("name", ""), "fetched_at": STAMP, "v": EUROPE_V,
                        "src": "esef", "source": "ESEF annual reports, IFRS as filed (filings.xbrl.org), in %s" % old.get("cur")})
            old["docs"] = {e: old["docs"][e] for e in sorted(old.get("docs") or {})}
            save(name, old)                     # _rank (report period behind each figure) stays: later reports merge against it
            complete = all(a["fxo_id"] in got for a in [r for r in reps if (r.get("period_end") or "")[5:] == c["fye"]][:REPORTS])
            comp[s_] = {**c, "at": STAMP if complete else "", "v": EUROPE_V, "reports": sorted(got)}
            done += 1
        except urllib.error.HTTPError as e:
            fail += 1
            if e.code == 404: comp[s_] = {**c, "at": STAMP, "v": EUROPE_V, "none": "not found"}
            elif e.code == 429: warn("European reports: rate limited, stopping this round"); break
        except Exception as e:
            fail += 1; warn("European reports for one company failed: %s" % type(e).__name__)
    hidden = {s_: comp.pop(s_) for s_ in list(comp) if s_ in priv_only}
    for s_ in list(comp):
        if s_ not in public: comp.pop(s_)                                    # left the funds: forget (file stays until then)
    covered = sorted(s_ for s_, c in comp.items() if not c.get("none") and os.path.exists(path("europe/%s.json" % s_.replace(":", "-"))))
    save("europe/index.json", {"fetched_at": STAMP, "source": "ESEF annual reports (filings.xbrl.org); LEIs from GLEIF",
                               "covered": covered, "companies": comp})
    psave("europe-private.json", {"fetched_at": STAMP, "companies": hidden})
    log("European reports: %d refreshed, %d without reports, %d failed, %d due, %d covered" % (done, none, fail, len(order), len(covered)))


# Sector members: holdings of the 11 Select Sector SPDR ETFs (one series each of the Select Sector SPDR Trust), the
# S&P 500 split by GICS sector. Same N-PORT route as members(); tickers come from the shared OpenFIGI cache.
SECTOR_TRUST = 1064641
SECTOR_ETFS = {"XLK": ("Technology", "S000006415"), "XLC": ("Communication services", "S000062095"), "XLY": ("Consumer discretionary", "S000006408"),
               "XLP": ("Consumer staples", "S000006409"), "XLE": ("Energy", "S000006410"), "XLF": ("Financials", "S000006411"),
               "XLV": ("Health care", "S000006412"), "XLI": ("Industrials", "S000006413"), "XLB": ("Materials", "S000006414"),
               "XLRE": ("Real estate", "S000051152"), "XLU": ("Utilities", "S000006416")}


def nport(cik, series):
    """Latest public N-PORT of one fund series → (accession, filed, as-of date, [(isin, name, weight %, country)…])."""
    atom = sec_get("https://www.sec.gov/cgi-bin/browse-edgar?" + urllib.parse.urlencode(
        {"action": "getcompany", "CIK": series, "type": "NPORT-P", "dateb": "", "owner": "include", "count": 10, "output": "atom"})).decode()
    acc = re.search(r"<accession-num[^>]*>([^<]+)<", atom).group(1).strip()
    filed = (re.search(r"<filing-date>([^<]+)<", atom) or [None, None])[1]
    return acc, filed, lambda: _nport_rows(cik, acc)


def _nport_rows(cik, acc):
    x = sec_get("https://www.sec.gov/Archives/edgar/data/%d/%s/primary_doc.xml" % (cik, acc.replace("-", "")), timeout=120).decode("utf8", "replace")
    asof = (re.search(r"<repPdDate>([^<]+)<", x) or [None, None])[1]
    rows = []
    for blk in re.findall(r"<invstOrSec>(.*?)</invstOrSec>", x, re.S):
        g = lambda t: html.unescape((re.search(r"<%s>([^<]*)</%s>" % (t, t), blk) or [None, ""])[1])   # XML text: &amp; → &
        if g("assetCat") != "EC": continue
        isin = (re.search(r'<isin value="([^"]+)"', blk) or [None, None])[1]
        rows.append((isin, g("name"), rnd(g("pctVal"), 4), g("invCountry")))
    return asof, rows


def sectors():
    if not SEC_CONTACT: return
    old = load("sectors.json") or {}
    if age_h(old) < 24 and all(k in (old.get("sectors") or {}) for k in SECTOR_ETFS): return
    out = {"fetched_at": STAMP, "source": "SEC EDGAR form N-PORT holdings of the Select Sector SPDR ETFs; tickers from OpenFIGI",
           "sectors": dict(old.get("sectors") or {})}
    for etf, (name, series) in SECTOR_ETFS.items():
        try:
            acc, filed, rows_of = nport(SECTOR_TRUST, series)
            if (old.get("sectors") or {}).get(etf, {}).get("acc") == acc: continue
            asof, rows = rows_of()
            fig = figi_map([r[0] for r in rows if r[0]])
            mem = [[(fig.get(i) or [None])[0] if i else None, n, w] for i, n, w, c in sorted(rows, key=lambda r: -(r[2] or 0))]
            out["sectors"][etf] = {"n": name, "acc": acc, "asof": asof, "filed": filed, "count": len(mem), "cols": ["ticker", "name", "weight_pct"], "m": mem}
            log("Sector %s ok: %d holdings as of %s" % (etf, len(mem), asof))
        except Exception as e:
            warn("Sector members %s failed, keeping previous list: %s" % (etf, e))
    for sec in out["sectors"].values():
        for r in sec.get("m") or []: r[1] = html.unescape(r[1]) if isinstance(r[1], str) else r[1]
    save("sectors.json", out)


# SEC XBRL company facts, trimmed. Each line merges several us-gaap tags, first match wins per period,
# because companies switch tags over the years (e.g. Revenues → RevenueFromContractWithCustomer...).
# kind: "d" = duration (income and cash flow), "i" = instant (balance sheet)
LINES = [
    ("Revenue", "d", ["Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "RevenueFromContractWithCustomerIncludingAssessedTax",
                      "SalesRevenueNet", "SalesRevenueGoodsNet", "RevenuesNetOfInterestExpense"]),
    ("CostOfRevenue", "d", ["CostOfRevenue", "CostOfGoodsAndServicesSold", "CostOfGoodsSold", "CostOfServices",
                            "CostOfGoodsAndServiceExcludingDepreciationDepletionAndAmortization"]),   # last: excludes D&A (MasTec, Dycom)
    ("GrossProfit", "d", ["GrossProfit"]),
    ("RnD", "d", ["ResearchAndDevelopmentExpense", "ResearchAndDevelopmentExpenseExcludingAcquiredInProcessCost"]),
    ("SGA", "d", ["SellingGeneralAndAdministrativeExpense"]),
    ("OperatingIncome", "d", ["OperatingIncomeLoss"]),
    ("InterestExpense", "d", ["InterestExpense", "InterestExpenseNonoperating", "InterestExpenseDebt", "InterestAndDebtExpense",
                              "InterestExpenseOperating"]),   # 2024 taxonomy split interest expense into operating / nonoperating
    # net interest, income positive: many companies file only this (Baker Hughes, Emerson, Nike); EBIT = pretax − net interest
    ("NetInterest", "d", ["InterestIncomeExpenseNet", "InterestIncomeExpenseNonoperatingNet"]),
    ("PretaxIncome", "d", ["IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
                           "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments",
                           "IncomeLossFromContinuingOperationsBeforeIncomeTaxesDomestic"]),
    ("IncomeTax", "d", ["IncomeTaxExpenseBenefit"]),
    ("NetIncome", "d", ["NetIncomeLoss", "ProfitLoss", "NetIncomeLossAvailableToCommonStockholdersBasic"]),
    ("EPSBasic", "d", ["EarningsPerShareBasic"]),
    ("EPSDiluted", "d", ["EarningsPerShareDiluted", "EarningsPerShareBasicAndDiluted"]),
    ("SharesDiluted", "d", ["WeightedAverageNumberOfDilutedSharesOutstanding"]),
    ("DandA", "d", ["DepreciationDepletionAndAmortization", "DepreciationAmortizationAndAccretionNet", "DepreciationAndAmortization", "Depreciation"]),
    ("CFO", "d", ["NetCashProvidedByUsedInOperatingActivities", "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations"]),
    ("Capex", "d", ["PaymentsToAcquirePropertyPlantAndEquipment", "PaymentsToAcquireProductiveAssets"]),
    ("CFI", "d", ["NetCashProvidedByUsedInInvestingActivities", "NetCashProvidedByUsedInInvestingActivitiesContinuingOperations"]),
    ("CFF", "d", ["NetCashProvidedByUsedInFinancingActivities", "NetCashProvidedByUsedInFinancingActivitiesContinuingOperations"]),
    ("DividendsPaid", "d", ["PaymentsOfDividendsCommonStock", "PaymentsOfDividends"]),
    ("Buybacks", "d", ["PaymentsForRepurchaseOfCommonStock"]),
    ("DPS", "d", ["CommonStockDividendsPerShareDeclared", "CommonStockDividendsPerShareCashPaid"]),
    ("Cash", "i", ["CashAndCashEquivalentsAtCarryingValue", "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents", "Cash"]),
    ("STInvestments", "i", ["ShortTermInvestments", "MarketableSecuritiesCurrent", "AvailableForSaleSecuritiesDebtSecuritiesCurrent",
                           "DebtSecuritiesCurrent"]),   # NVIDIA switched to DebtSecuritiesCurrent in FY2027
    ("Receivables", "i", ["AccountsReceivableNetCurrent", "ReceivablesNetCurrent"]),
    ("Inventory", "i", ["InventoryNet"]),
    ("CurrentAssets", "i", ["AssetsCurrent"]),
    ("PPE", "i", ["PropertyPlantAndEquipmentNet"]),
    ("Goodwill", "i", ["Goodwill"]),
    ("Assets", "i", ["Assets"]),
    ("Payables", "i", ["AccountsPayableCurrent"]),
    ("CurrentLiabilities", "i", ["LiabilitiesCurrent"]),
    ("ShortTermBorrowings", "i", ["ShortTermBorrowings"]),
    ("CommercialPaper", "i", ["CommercialPaper"]),
    ("DebtCurrent", "i", ["DebtCurrent"]),                       # usually current LTD + short-term borrowings together
    ("LTDebtCurrent", "i", ["LongTermDebtCurrent", "LongTermDebtAndCapitalLeaseObligationsCurrent"]),
    ("LTDebtNoncurrent", "i", ["LongTermDebtNoncurrent", "LongTermDebtAndCapitalLeaseObligations"]),
    ("LTDebtTotal", "i", ["LongTermDebt"]),                      # current + noncurrent, when only the total is tagged
    ("OpLeaseLiab", "i", ["OperatingLeaseLiability"]),
    ("Liabilities", "i", ["Liabilities"]),
    ("Equity", "i", ["StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"]),
    ("RetainedEarnings", "i", ["RetainedEarningsAccumulatedDeficit"]),            # Altman Z (prospects triage)
    ("MinorityInterest", "i", ["MinorityInterest"]),
]
# The same lines for foreign filers that report under IFRS (20-F / 40-F, ifrs-full taxonomy, e.g. BP, TECK). Tag names
# checked against BP's and Teck's company facts. These file once a year (no 10-Q), in their own currency (Teck: CAD).
IFRS_LINES = [
    ("Revenue", "d", ["Revenue", "RevenueFromContractsWithCustomers"]),
    ("CostOfRevenue", "d", ["CostOfSales"]),
    ("GrossProfit", "d", ["GrossProfit"]),
    ("RnD", "d", ["ResearchAndDevelopmentExpense"]),
    ("SGA", "d", ["SellingGeneralAndAdministrativeExpense", "DistributionAndAdministrativeExpense", "GeneralAndAdministrativeExpense"]),
    ("OperatingIncome", "d", ["ProfitLossFromOperatingActivities"]),
    ("InterestExpense", "d", ["FinanceCosts", "InterestExpense", "InterestExpenseOnBorrowings"]),
    ("PretaxIncome", "d", ["ProfitLossBeforeTax"]),
    ("IncomeTax", "d", ["IncomeTaxExpenseContinuingOperations"]),
    ("NetIncome", "d", ["ProfitLossAttributableToOwnersOfParent", "ProfitLossAttributableToOrdinaryEquityHoldersOfParentEntity", "ProfitLoss"]),
    ("EPSBasic", "d", ["BasicEarningsLossPerShare"]),
    ("EPSDiluted", "d", ["DilutedEarningsLossPerShare"]),
    ("SharesDiluted", "d", ["AdjustedWeightedAverageShares"]),
    ("DandA", "d", ["DepreciationAndAmortisationExpense", "AdjustmentsForDepreciationAndAmortisationExpense"]),
    ("CFO", "d", ["CashFlowsFromUsedInOperatingActivities"]),
    ("Capex", "d", ["PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities",
                    "PurchaseOfPropertyPlantAndEquipmentIntangibleAssetsOtherThanGoodwillInvestmentPropertyAndOtherNoncurrentAssets"]),
    ("CFI", "d", ["CashFlowsFromUsedInInvestingActivities"]),
    ("CFF", "d", ["CashFlowsFromUsedInFinancingActivities"]),
    ("DividendsPaid", "d", ["DividendsPaidToEquityHoldersOfParentClassifiedAsFinancingActivities", "DividendsPaidClassifiedAsFinancingActivities",
                            "DividendsPaidOrdinaryShares", "DividendsPaid"]),
    ("Buybacks", "d", ["PaymentsToAcquireOrRedeemEntitysShares"]),
    ("DPS", "d", ["DividendsRecognisedAsDistributionsToOwnersPerShare", "DividendsPaidOrdinarySharesPerShare"]),
    ("Cash", "i", ["CashAndCashEquivalents"]),
    ("Receivables", "i", ["TradeAndOtherCurrentReceivables", "CurrentTradeReceivables"]),
    ("Inventory", "i", ["Inventories"]),
    ("CurrentAssets", "i", ["CurrentAssets"]),
    ("PPE", "i", ["PropertyPlantAndEquipment", "PropertyPlantAndEquipmentIncludingRightofuseAssets"]),
    ("Goodwill", "i", ["Goodwill"]),
    ("Assets", "i", ["Assets"]),
    ("Payables", "i", ["TradeAndOtherCurrentPayables"]),
    ("CurrentLiabilities", "i", ["CurrentLiabilities"]),
    ("ShortTermBorrowings", "i", ["ShorttermBorrowings"]),
    ("DebtCurrent", "i", ["CurrentBorrowingsAndCurrentPortionOfNoncurrentBorrowings"]),
    ("LTDebtCurrent", "i", ["CurrentPortionOfLongtermBorrowings"]),
    ("LTDebtNoncurrent", "i", ["LongtermBorrowings", "NoncurrentPortionOfNoncurrentBorrowings"]),
    ("OpLeaseLiab", "i", ["LeaseLiabilities"]),                  # IFRS 16: every lease, shown separately like US operating leases
    ("Liabilities", "i", ["Liabilities"]),
    ("Equity", "i", ["EquityAttributableToOwnersOfParent", "Equity"]),
    ("RetainedEarnings", "i", ["RetainedEarnings"]),
    ("MinorityInterest", "i", ["NoncontrollingInterests"]),
]
SPLIT_TAGS = {"us-gaap": ("EarningsPerShareDiluted", "EarningsPerShareBasic", "WeightedAverageNumberOfDilutedSharesOutstanding"),
              "ifrs-full": ("DilutedEarningsLossPerShare", "BasicEarningsLossPerShare", "AdjustedWeightedAverageShares")}
YEARS, QUARTERS = 10, 13


def days(a, b): return (dt.date.fromisoformat(b) - dt.date.fromisoformat(a)).days


SPLIT_RATIOS = [2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 25, 30, 40, 50, 1.5]
PER_SHARE = ("EPSBasic", "EPSDiluted", "DPS")


def stock_splits(g, tags=SPLIT_TAGS["us-gaap"], cur="USD"):
    """Stock splits seen in the facts themselves: after a split, filings restate earlier periods' EPS (and weighted
    shares) by the split ratio. Returns [(first filing date showing the restated figures, per-share multiplier)]:
    a value filed before that date is multiplied by it (shares divided) so every period is on today's share basis."""
    ev = {}
    for tag, inv in zip(tags, (False, False, True)):
        units = (g.get(tag) or {}).get("units") or {}
        facts = units.get("shares" if inv else cur + "/shares") or []
        per = {}
        for f in facts:
            if f.get("start") and f.get("val"): per.setdefault((f["start"], f["end"]), []).append((f.get("filed", ""), f["val"]))
        for vals in per.values():
            vals.sort()
            for (f0, v0), (f1, v1) in zip(vals, vals[1:]):
                if not v0 or not v1 or (v0 > 0) != (v1 > 0): continue
                r = (v0 / v1) if inv else (v1 / v0)   # per-share multiplier
                for k in SPLIT_RATIOS:
                    for m in (1 / k, k):
                        if abs(r / m - 1) < 0.006 and abs(k - 1) > 0.4:
                            key = round(m, 6)
                            ev.setdefault(key, []).append(f1)
    out = []
    for m, dates in ev.items():
        dates.sort()
        cluster = []
        for d in dates + [None]:   # the same ratio years apart is a second split
            if cluster and (d is None or days(cluster[-1], d) > 540):
                if len(cluster) >= 2: out.append((cluster[0], m))   # one coincidence is not a split
                cluster = []
            if d: cluster.append(d)
    return sorted(out)


def split_adj(splits, filed):
    m = 1.0
    for d, k in splits:
        if filed < d: m *= k
    return m


def reporting_currency(g):
    """The currency most of an IFRS filer's balance sheet and income lines are in (BP: USD, Teck: CAD)."""
    n = {}
    for tag in ("Assets", "Equity", "Liabilities", "ProfitLoss", "Revenue", "RevenueFromContractsWithCustomers", "CashAndCashEquivalents"):
        for u, fs in ((g.get(tag) or {}).get("units") or {}).items():
            if re.fullmatch(r"[A-Z]{3}", u): n[u] = n.get(u, 0) + len(fs)
    return max(n, key=n.get) if n else None


def trim_facts(j):
    """→ (lines, docs, (taxonomy, currency)). us-gaap when the company files it, else ifrs-full (foreign filers)."""
    facts = j.get("facts", {})
    tax = "ifrs-full" if len(facts.get("ifrs-full") or {}) > len(facts.get("us-gaap") or {}) else "us-gaap"
    g = facts.get(tax, {})
    cur = "USD" if tax == "us-gaap" else reporting_currency(g) or "USD"
    splits = stock_splits(g, SPLIT_TAGS[tax], cur)
    out = {}
    docs = {}   # period end → [accession, filed, form, fiscal year, fiscal period] of the filing whose own period it is
    for name, kind, tags in (LINES if tax == "us-gaap" else IFRS_LINES):
        y, q, i = {}, {}, {}
        unit_seen = None
        for tag in tags:
            units = (g.get(tag) or {}).get("units") or {}
            unit = next((u for u in (cur, cur + "/shares", "shares") if u in units), None)
            if not unit: continue
            unit_seen = unit_seen or unit
            if unit != unit_seen: continue
            # latest filing wins for the same period (restatements)
            for f in sorted(units[unit], key=lambda f: f.get("filed", "")):
                if f.get("form", "") not in ("10-K", "10-K/A", "10-Q", "10-Q/A", "20-F", "40-F", "10-KT"): continue
                end, v = f.get("end"), f.get("val")
                if splits and v is not None and (name in PER_SHARE or name == "SharesDiluted"):
                    m = split_adj(splits, f.get("filed", ""))
                    v = v * m if name in PER_SHARE else v / m
                if kind == "i":
                    if end not in i or i[end][0] == tag: i[end] = (tag, v)
                    continue
                st = f.get("start")
                if not st: continue
                n = days(st, end)
                form = f.get("form", "")
                # a year is a fiscal year from an annual report, not a trailing twelve months some 10-Qs also show
                tgt = y if 350 <= n <= 380 and form.startswith(("10-K", "20-F", "40-F")) else q if 80 <= n <= 100 else None
                if tgt is None: continue
                if (tgt is y) == form.startswith(("10-K", "20-F", "40-F")) and f.get("accn"):
                    d = docs.get(end)   # first filing that reported the period = its own report
                    if not d or f.get("filed", "") < d[1]: docs[end] = [f["accn"], f.get("filed", ""), form]
                if end not in tgt or tgt[end][0] == tag: tgt[end] = (tag, v)
        if not (y or q or i): continue
        if kind == "i":
            ends = sorted(i)[-(QUARTERS + 4):]
            out[name] = {"u": unit_seen, "i": [[e, rnd(i[e][1])] for e in ends]}
        else:
            out[name] = {"u": unit_seen, "y": [[e, rnd(y[e][1])] for e in sorted(y)[-YEARS:]],
                         "q": [[e, rnd(q[e][1])] for e in sorted(q)[-QUARTERS:]]}
    dei = j.get("facts", {}).get("dei", {})
    sh = ((dei.get("EntityCommonStockSharesOutstanding") or {}).get("units") or {}).get("shares") or []
    if sh:
        # cover-page shares outstanding (companies with several share classes tag them by class, which company facts
        # leave out: the pages then fall back to weighted diluted shares)
        last = max(sh, key=lambda f: (f["end"], f.get("filed", "")))
        out["SharesOutstanding"] = {"u": "shares", "i": [[last["end"], rnd(last["val"])]]}
    keep = {e for v in out.values() for k in ("y", "q") for e, _ in v.get(k, [])}
    return out, {e: docs[e] for e in sorted(docs) if e in keep}, (tax, cur)


def edgar_universe():
    """Companies covered: US members of the US indices (S&P 500, Nasdaq-100, S&P 400 and 600, Russell 1000 and 2000)
    and every US stock on Sandy's screens (terminal.html and assets/industries.js, downloaded by the workflow)."""
    tick = set()
    ixs = (load("members.json") or {}).get("indices", {})
    for code in US_INDICES:
        for m in (ixs.get(code, {}) or {}).get("m", []):
            if m[0] and m[1] == "US": tick.add(m[0].replace("/", ".").replace(" ", "."))
    for page in ("terminal.html", "industries.js"):
        try:
            with open(page, encoding="utf-8") as f: text = f.read()
            tick |= {t.replace("_", ".") for t in re.findall(r'"(?:NASDAQ|NYSE|AMEX|CBOE):([A-Z][A-Z._]{0,6})"', text)}
        except Exception: pass
    return tick


FILING_FORMS = re.compile(r"^(8-K|8-K/A|10-K|10-K/A|10-Q|10-Q/A|NT 10-K|NT 10-K/A|NT 10-Q|NT 10-Q/A|NT 20-F|NT 20-F/A|4|4/A|3|5|SC 13D|SC 13D/A|SC 13G|SC 13G/A|SCHEDULE 13D|SCHEDULE 13D/A|SCHEDULE 13G|SCHEDULE 13G/A|"
                          r"S-1|S-1/A|S-3|S-3ASR|S-4|S-8|424B\d|DEF 14A|DEFA14A|PRE 14A|6-K|20-F|40-F|11-K|SD|25-NSE|15-12B|DEF 14C|425|SC TO-T|SC 14D9)$")


def submissions(cik):
    """One read of the SEC submissions file →
       er: earnings releases, 8-K filings with Item 2.02 (results of operations), newest first, last three years → [[date, "amc"|"bmo"|"dmh"]]
       fl: recent filings of the forms Sandy shows, newest first, last 400 days → [[accession, form, accepted "YYYY-MM-DDTHH:MM", items, primary doc]]
    SEC's acceptanceDateTime is Eastern time despite its Z suffix."""
    j = json.loads(sec_get("https://data.sec.gov/submissions/CIK%010d.json" % cik))
    r = (j.get("filings") or {}).get("recent") or {}
    cut = (NOW - dt.timedelta(days=1100)).strftime("%Y-%m-%d"), (NOW - dt.timedelta(days=400)).strftime("%Y-%m-%d")
    er, seen, fl = [], set(), []
    n = len(r.get("form", []))
    col = lambda k: r.get(k) or [""] * n
    for acc_no, form, items, acc, doc in zip(col("accessionNumber"), col("form"), col("items"), col("acceptanceDateTime"), col("primaryDocument")):
        if not acc: continue
        d, hm = acc[:10], acc[11:16]
        if form == "8-K" and "2.02" in (items or "") and d >= cut[0] and d not in seen:
            seen.add(d); er.append([d, "amc" if hm >= "16:00" else "bmo" if hm < "09:30" else "dmh"])
        if d >= cut[1] and FILING_FORMS.match(form or "") and len(fl) < 150:
            fl.append([acc_no, form, acc[:16], items or "", doc or ""])
    return er[:12], fl


EDGAR_V = 5   # file format version: a change re-fetches every company (2: split-adjusted per-share lines, fiscal years only, er;
              # 3: DebtSecuritiesCurrent counted as short-term investments; 4: fl, recent filings;
              # 5: InterestExpenseOperating, NetInterest, cost of revenue excluding D&A, earlier filers merged)
CIKS = None   # SEC ticker → CIK list, fetched once per run (not published)
# A company that moved to a new SEC filer (e.g. a new holding company on top of the old one) starts with an empty history
# under its new CIK. Its earlier filer's facts fill the periods the new one lacks. new CIK → earlier CIK.
CIK_BEFORE = {
    2115436: 34088,   # ExxonMobil Holdings Corporation, holding company formed in 2026 ← Exxon Mobil Corporation
}


def merge_facts(j, old):
    """Add an earlier filer's company facts to j (in place). trim_facts takes the latest filing per period, so where both
    filers reported a period the new filer's later filing wins."""
    for tax, tags in ((old or {}).get("facts") or {}).items():
        dst = j.setdefault("facts", {}).setdefault(tax, {})
        for tag, d in tags.items():
            units = dst.setdefault(tag, {}).setdefault("units", {})
            for u, fs in ((d or {}).get("units") or {}).items(): units.setdefault(u, []).extend(fs)
    return j


def edgar():
    if not SEC_CONTACT:
        warn("SEC_CONTACT secret is not set: SEC company facts (edgar/*.json) are skipped"); return
    idx = load("edgar/index.json") or {"companies": {}}
    global CIKS
    try:
        if not CIKS:
            tk = json.loads(sec_get("https://www.sec.gov/files/company_tickers.json"))
            CIKS = {v["ticker"].upper(): [v["cik_str"], v["title"]] for v in tk.values()}
    except Exception as e:
        warn("SEC ticker list failed: %s" % e); return
    ciks = CIKS
    public = edgar_universe()
    priv_only = requests_()[0] - public                # prospects outside the public coverage: state kept private
    uni = sorted(t for t in public | priv_only if t.replace(".", "-") in ciks or t in ciks)
    comp = idx.setdefault("companies", {})
    comp.update((pload("edgar-private.json") or {}).get("companies") or {})
    # "ifrs": marked unread by an earlier version (us-gaap only), read again now that IFRS filers are covered
    stale = lambda t: (age_h(comp.get(t), "at") > 20 or (comp.get(t) or {}).get("v") != EDGAR_V or (comp.get(t) or {}).get("ifrs")
                       or not ((comp.get(t) or {}).get("none") or os.path.exists(path("edgar/%s.json" % t))))   # file lost: fetch again
    due = sorted((t for t in uni if stale(t)), key=lambda t: ((comp.get(t) or {}).get("v") == EDGAR_V, (comp.get(t) or {}).get("at", "")))
    budget, done, fail = 140, 0, 0     # about 140 companies a round keeps a round under ~3 minutes
    for t in due[:budget]:
        cik, title = ciks.get(t.replace(".", "-")) or ciks.get(t)
        try:
            j = json.loads(sec_get("https://data.sec.gov/api/xbrl/companyfacts/CIK%010d.json" % cik, timeout=90))
            before = CIK_BEFORE.get(cik)
            if before: merge_facts(j, json.loads(sec_get("https://data.sec.gov/api/xbrl/companyfacts/CIK%010d.json" % before, timeout=90)))
            f, docs, (tax, cur) = trim_facts(j)
            if not f: raise ValueError("no us-gaap or ifrs-full facts")
            try: er, fl = submissions(cik)
            except Exception as e: er = fl = None; warn("SEC submissions %s failed: %s" % (t, e))
            if before and er is not None:   # earnings dates filed under the earlier CIK
                try: er = sorted({d[0]: d for d in submissions(before)[0] + er}.values(), reverse=True)[:12]
                except Exception as e: warn("SEC submissions %s (earlier filer) failed: %s" % (t, e))
            save("edgar/%s.json" % t, {"t": t, "cik": cik, "name": j.get("entityName") or title, "fetched_at": STAMP,
                                      "source": "SEC EDGAR XBRL company facts (as filed in 10-K and 10-Q)" if tax == "us-gaap" else
                                          "SEC EDGAR XBRL company facts (IFRS, as filed in 20-F / 40-F, in %s)" % cur,
                                      "cur": cur, "docs": docs, "f": f,
                                      **({"er": er} if er is not None else {}), **({"fl": fl} if fl is not None else {})})
            comp[t] = {"cik": cik, "at": STAMP, "v": EDGAR_V}; done += 1
        except urllib.error.HTTPError as e:
            fail += 1
            if e.code == 404: comp[t] = {"cik": cik, "at": STAMP, "none": True}
            elif e.code == 403:
                warn("SEC refused the request (403): check the SEC_CONTACT secret; stopping this round"); break
        except Exception as e:
            fail += 1; warn("SEC company facts %s failed: %s" % (t, e))
    idx["fetched_at"] = STAMP
    hidden = {t: comp.pop(t) for t in list(comp) if t in priv_only}
    idx["covered"] = sorted(t for t in comp if not comp[t].get("none") and os.path.exists(path("edgar/%s.json" % t)))
    save("edgar/index.json", idx)
    psave("edgar-private.json", {"fetched_at": STAMP, "companies": hidden})
    log("SEC company facts: %d refreshed, %d failed, %d due, %d covered" % (done, fail, len(due), len(idx["covered"])))


# Live filings stream: EDGAR's "latest filings" feed (every form, newest first), read each round until the last
# accession already kept, filtered to the companies Sandy covers (edgar universe) → filings.json, last 14 days.
# Rows: [accession, ticker, form, accepted "YYYY-MM-DDTHH:MM" (Eastern), items (8-K), role ("I" issuer, "R" reporting owner)]
def filings():
    if not SEC_CONTACT or not CIKS: return
    old = load("filings.json") or {}
    if age_h(old) < 0.15: return      # at most every ~9 minutes
    by_cik = {}
    for t in edgar_universe():
        v = CIKS.get(t.replace(".", "-")) or CIKS.get(t)
        if v: by_cik[int(v[0])] = t
    rows = old.get("f") or []
    seen_acc, known = {r[0] for r in rows}, {r[0] + "|" + r[1] for r in rows}
    new, stop = [], False
    for page in range(12):
        try:
            atom = sec_get("https://www.sec.gov/cgi-bin/browse-edgar?" + urllib.parse.urlencode(
                {"action": "getcurrent", "type": "", "company": "", "dateb": "", "owner": "include", "start": page * 100, "count": 100, "output": "atom"})).decode("utf8", "replace")
        except Exception as e:
            warn("EDGAR latest filings failed: %s" % e); break
        ents = re.findall(r"<entry>(.*?)</entry>", atom, re.S)
        if not ents: break
        for e in ents:
            m = re.search(r"<title>(.*?) - (.*?) \((\d{10})\) \((\w+)", e)
            acc = (re.search(r"accession-number=([\d-]+)", e) or [None, None])[1]
            if not m or not acc: continue
            if acc in seen_acc and len(seen_acc) > 50: stop = True   # reached what the last round kept (finish this page, then stop)
            cik, role = int(m.group(3)), m.group(4)
            t = by_cik.get(cik)
            if not t or not FILING_FORMS.match(m.group(1)): continue
            key = acc + "|" + t
            if key in known: continue
            known.add(key)
            upd = (re.search(r"<updated>([^<]+)<", e) or [None, ""])[1][:16]
            items = ",".join(re.findall(r"Item (\d+\.\d+)", e))
            new.append([acc, t, m.group(1), upd, items, "I" if role in ("Filer", "Issuer", "Subject") else "R"])
        if stop: break
    cut = (NOW - dt.timedelta(days=14)).strftime("%Y-%m-%d")
    rows = sorted(new + [r for r in rows if r[3] >= cut], key=lambda r: r[3], reverse=True)[:8000]
    save("filings.json", {"fetched_at": STAMP, "source": "SEC EDGAR latest filings (getcurrent), companies Sandy covers",
                          "cols": ["accession", "ticker", "form", "accepted_et", "items", "role"], "f": rows})
    log("Filings stream: %d new, %d kept" % (len(new), len(rows)))


# ------------------------------------------------------------------------------------------- insider trades (prospects)
# Form 4 filings (SEC: officers, directors and 10% owners report each trade in the company's shares within two business
# days) of the US prospects the site asked to cover (requests_()). Open-market buys (code P) and sales (code S) only:
# grants, option exercises, tax withholding and gifts say little about what insiders think the stock is worth.
#   Each insider is classified as in Cohen, Malloy & Pomorski (2012), "Decoding inside information", Journal of
#   Finance 67(3), 1009-1043: an insider who traded in each of the three calendar years before is "routine" if one
#   calendar month holds a trade in all three of them, otherwise "opportunistic"; with fewer years of history,
#   "unclassified". Opportunistic trades carried the information; routine ones did not. Purchases are the more
#   informative side (Lakonishok & Lee 2001, Review of Financial Studies 14(1), 79-111).
#   Since April 2023 Form 4 has a box for trades under a Rule 10b5-1 plan (set up in advance): marked "planned".
# Written to the PRIVATE folder (insider/<T>.json): a file only for the prospects would show who the fund looks at.
# Every Form 4 is read once and kept in that file (filings never change; an amendment is a filing of its own).
INSIDER_YEARS = 4          # history kept: 3 years before the last one, for the routine test
INSIDER_BUDGET = 120       # Form 4 downloads a round, all prospects together (SEC fair access; about 30 s)
INSIDER_V = 1


def _x(el, p):
    """Text of p (an XPath under el), Form 4 values sit in <value> children; None when missing."""
    n = el.find(p + "/value") if el is not None else None
    if n is None and el is not None: n = el.find(p)
    t = (n.text or "").strip() if n is not None else ""
    return t or None


def _flag(v): return str(v or "").strip().lower() in ("1", "true", "y", "yes")


def form4(xml):
    """One Form 4 XML (ownershipDocument) → {o: owner CIK, n: name, r: role, p: 10b5-1 box, x: [[date, code, shares, price, after, D|I]]}.
    Only the first reporting owner (joint filings repeat the same trades)."""
    import xml.etree.ElementTree as ET
    root = ET.fromstring(xml)
    if root.tag != "ownershipDocument": raise ValueError("not a Form 4 XML")
    own = root.find("reportingOwner")
    rel = own.find("reportingOwnerRelationship") if own is not None else None
    roles = []
    if rel is not None:
        if _flag(_x(rel, "isOfficer")): roles.append((_x(rel, "officerTitle") or "Officer")[:60])
        if _flag(_x(rel, "isDirector")): roles.append("Director")
        if _flag(_x(rel, "isTenPercentOwner")): roles.append("10% owner")
        if _flag(_x(rel, "isOther")) and not roles: roles.append((_x(rel, "otherText") or "Other")[:60])
    num = lambda v: float(v) if v not in (None, "") and re.fullmatch(r"-?\d+(\.\d+)?", v) else None
    rows = []
    for tr in root.findall("nonDerivativeTable/nonDerivativeTransaction"):
        code = _x(tr, "transactionCoding/transactionCode")
        if code not in ("P", "S"): continue
        rows.append([(_x(tr, "transactionDate") or "")[:10], code, num(_x(tr, "transactionAmounts/transactionShares")),
                     num(_x(tr, "transactionAmounts/transactionPricePerShare")), num(_x(tr, "postTransactionAmounts/sharesOwnedFollowingTransaction")),
                     _x(tr, "ownershipNature/directOrIndirectOwnership") or "D"])
    return {"o": _x(own, "reportingOwnerId/rptOwnerCik") if own is not None else None,
            "n": (_x(own, "reportingOwnerId/rptOwnerName") or "")[:80] if own is not None else "",
            "r": ", ".join(roles), "p": _flag(_x(root, "aff10b5One")), "x": rows}


def form4_list(cik, since):
    """[[accession, form, filed, primary doc]] of the company's Form 4 and 4/A since a date, newest first (the submissions
    file's recent block, then its older pages while they reach back that far)."""
    j = json.loads(sec_get("https://data.sec.gov/submissions/CIK%010d.json" % cik))
    out = []
    def take(r):
        n = len(r.get("form") or [])
        col = lambda k: r.get(k) or [""] * n
        for a, f, d, doc in zip(col("accessionNumber"), col("form"), col("filingDate"), col("primaryDocument")):
            if f in ("4", "4/A") and d >= since and doc: out.append([a, f, d, doc.split("/")[-1]])
    take((j.get("filings") or {}).get("recent") or {})
    for page in (j.get("filings") or {}).get("files") or []:
        if (page.get("filingTo") or "") < since: continue
        take(json.loads(sec_get("https://data.sec.gov/submissions/" + page["name"])))
    return sorted(out, key=lambda r: r[2], reverse=True)


def insider_classify(trades, year):
    """{owner: "routine"|"opportunistic"|"unclassified"} for trades in `year`, from each owner's trades in the 3 years before."""
    by = {}
    for t in trades:
        if t["d"][:4].isdigit(): by.setdefault(t["o"], set()).add((int(t["d"][:4]), int(t["d"][5:7])))
    out = {}
    for o, ym in by.items():
        prev = [year - 3, year - 2, year - 1]
        if not all(any(y == p for y, _ in ym) for p in prev): out[o] = "unclassified"; continue
        months = [{m for y, m in ym if y == p} for p in prev]
        out[o] = "routine" if set.intersection(*months) else "opportunistic"
    return out


def insider_summary(trades, today):
    """Last 12 months: buys and sales (count, insiders, value), each split opportunistic / routine / unclassified / planned."""
    cut = (today - dt.timedelta(days=365)).isoformat()
    cls = {}
    for y in {int(t["d"][:4]) for t in trades if t["d"] >= cut}: cls[y] = insider_classify(trades, y)
    s = {}
    for t in trades:
        if t["d"] < cut: continue
        k = "buy" if t["c"] == "P" else "sell"
        kind = "planned" if t["p"] else cls[int(t["d"][:4])].get(t["o"], "unclassified")
        t["k"] = kind
        b = s.setdefault(k, {"n": 0, "who": set(), "value": 0.0, "by": {}})
        b["n"] += 1; b["who"].add(t["o"]); b["value"] += (t["sh"] or 0) * (t["px"] or 0)
        b["by"][kind] = b["by"].get(kind, 0) + 1
    for b in s.values(): b["who"] = len(b["who"]); b["value"] = round(b["value"])
    return s


def insider():
    if not SEC_CONTACT: return
    us = sorted(requests_()[0])
    if not us: return
    global CIKS
    if not CIKS:
        try:
            tk = json.loads(sec_get("https://www.sec.gov/files/company_tickers.json"))
            CIKS = {v["ticker"].upper(): [v["cik_str"], v["title"]] for v in tk.values()}
        except Exception as e: warn("SEC ticker list failed: %s" % e); return
    since = (NOW - dt.timedelta(days=366 * INSIDER_YEARS)).strftime("%Y-%m-%d")
    budget, read, fail, files = INSIDER_BUDGET, 0, 0, 0
    for t in us:
        v = CIKS.get(t.replace(".", "-")) or CIKS.get(t)
        if not v: continue
        cik = int(v[0])
        name = "insider/%s.json" % t
        old = pload(name) or {}
        if old.get("v") != INSIDER_V: old = {}
        seen = old.get("forms") or {}   # accession → parsed Form 4 (or {"bad": 1})
        lst = old.get("list")
        before_n = (len(seen), old.get("listed_at"))
        if lst is None or age_h(old, "listed_at") > 20:
            try:
                lst = []
                for c in [cik] + ([CIK_BEFORE[cik]] if cik in CIK_BEFORE else []):
                    lst += [[a, f, d, doc, c] for a, f, d, doc in form4_list(c, since)]
                old["listed_at"] = STAMP
            except Exception as e:
                fail += 1; warn("SEC insider list %s failed: %s" % (t, type(e).__name__)); lst = old.get("list") or []
        lst = [r for r in lst if r[2] >= since]
        for a, f, d, doc, c in lst:
            if a in seen or budget <= 0: continue
            budget -= 1
            try:
                x = sec_get("https://www.sec.gov/Archives/edgar/data/%d/%s/%s" % (c, a.replace("-", ""), doc)).decode("utf8", "replace")
                seen[a] = form4(x); read += 1
            except urllib.error.HTTPError as e:
                fail += 1
                if e.code == 404: seen[a] = {"bad": 1}
            except Exception: fail += 1; seen[a] = {"bad": 1}   # not a Form 4 XML (paper filing, odd format)
        keep = {r[0] for r in lst}
        seen = {a: v for a, v in seen.items() if a in keep}
        trades = []
        for a, f, d, doc, c in lst:
            p = seen.get(a)
            if not p or p.get("bad"): continue
            for dd, code, sh, px, after, di in p["x"]:
                trades.append({"a": a, "f": f, "o": p.get("o") or p.get("n"), "n": p.get("n"), "r": p.get("r"), "p": p.get("p"),
                               "d": dd or d, "c": code, "sh": sh, "px": px, "after": after, "di": di})
        # an amendment repeating a trade of the original filing counts once
        uniq = {}
        for tr in sorted(trades, key=lambda tr: tr["f"] != "4/A"):
            uniq.setdefault((tr["o"], tr["d"], tr["c"], tr["sh"], tr["px"]), tr)
        trades = sorted(uniq.values(), key=lambda tr: tr["d"], reverse=True)
        summ = insider_summary(trades, NOW.date())
        pending = sum(1 for r in lst if r[0] not in seen)
        if (len(seen), old.get("listed_at")) == before_n and old.get("summary") == summ and old.get("pending") == pending:
            continue   # nothing new: the file stays as it is (not uploaded again)
        psave(name, {"t": t, "cik": cik, "v": INSIDER_V, "fetched_at": STAMP, "listed_at": old.get("listed_at"), "since": since,
                     "source": "SEC EDGAR Form 4 (open-market purchases P and sales S)", "pending": pending,
                     "summary": summ, "trades": [[tr["d"], tr["c"], tr["n"], tr["r"], tr["sh"], tr["px"], tr["after"], tr["di"], tr.get("k"), tr["a"], tr["p"]]
                                                for tr in trades][:2000],
                     "list": lst, "forms": seen})
        files += 1
    log("Insider trades: %d files updated, %d Form 4 read, %d failed" % (files, read, fail))


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    os.makedirs(PRIV, exist_ok=True)
    for feed in (crp, macro, members, sectors, world, europe, edgar, insider, filings):
        try: feed()
        except Exception as e: warn("%s feed crashed: %s: %s" % (feed.__name__, type(e).__name__, e))
    save("feeds-status.json", {"fetched_at": STAMP, "sec_contact_set": bool(SEC_CONTACT),
                                "sec_contact_is_email": bool(re.fullmatch(r"[^@\s]+@[^@\s]+\.[A-Za-z]{2,}", SEC_CONTACT)), "sec_ua_variant": SEC_UA_OK, "warnings": WARNINGS[:50]})
