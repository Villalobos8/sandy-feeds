"""Sandy positioning feeds (open regulatory data only): short interest, short-sale volume, fails-to-deliver and 13F holdings
for the companies Sandy covers, copied to the R2 bucket under data-pos/ by .github/workflows/positioning-feeds.yml.

  short.json      per ticker: FINRA short interest (twice a month, one year), FINRA daily short-sale volume (Reg SHO, 60 days),
                  SEC fails-to-deliver (about three months), shares outstanding (SEC XBRL, from the data job's edgar/ files)
  own13f.json     per ticker: 13F holders and shares for the last two quarters, same-filer changes, top holders, buyers and sellers
  13f/<Q>.json.gz working file of one quarter's holdings in covered securities (13F-HR information tables), reused next run
  pos-status.json this run's warnings and coverage

Sources and terms (Sandy's data-source policy):
  * FINRA equity short interest and Reg SHO daily short-sale volume (cdn.finra.org files, free, no key). FINRA's API terms for
    equity data allow non-commercial redistribution with FINRA named as owner and source, free of charge: Sandy shows that line.
  * SEC fails-to-deliver data and Form 13F filings (EDGAR): US government data, public domain. The SEC asks automated clients to
    send a User-Agent with a contact address (SEC_CONTACT secret) and to stay under 10 requests a second.
Run: python .github/scripts/positioning.py <out dir> <folder with the data job's files>
"""
import csv, datetime as dt, gzip, html, io, json, os, re, sys, time, urllib.error, urllib.parse, urllib.request, zipfile

OUT = sys.argv[1] if len(sys.argv) > 1 else "pos"
DATA = sys.argv[2] if len(sys.argv) > 2 else "data"          # the data job's files, restored from R2 (members.json, edgar/*.json)
REPO = os.environ.get("GITHUB_REPOSITORY", "Villalobos8/sandy-feeds")
SEC_CONTACT = os.environ.get("SEC_CONTACT", "").strip()
BUDGET = float(os.environ.get("POS_BUDGET_MIN", "50")) * 60   # seconds this run may spend crawling 13F filings
UA = "Mozilla/5.0 (personal market terminal; github.com/%s)" % REPO
SEC_UA = "SandyTerminal %s" % SEC_CONTACT                    # the form the SEC accepted on 4 Dec 2026 (feeds.py)
NOW = dt.datetime.now(dt.timezone.utc)
STAMP = NOW.strftime("%Y-%m-%dT%H:%M:%SZ")
T0 = time.time()
WARN = []
def warn(m): WARN.append(m); print("::warning::" + m, flush=True)
def log(m): print(m, flush=True)

_last_sec = [0.0]
def get(url, sec=False, timeout=90, tries=3, head=False):
    if sec:
        wait = 0.125 - (time.time() - _last_sec[0])
        if wait > 0: time.sleep(wait)
        _last_sec[0] = time.time()
    h = {"User-Agent": SEC_UA if sec else UA, "Accept-Encoding": "gzip"}
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers=h, method="HEAD" if head else "GET")
            with urllib.request.urlopen(req, timeout=timeout) as r:
                b = r.read()
                return gzip.decompress(b) if r.headers.get("Content-Encoding") == "gzip" else b
        except urllib.error.HTTPError as e:
            if e.code == 404: raise
            if e.code in (403, 429, 500, 502, 503, 504) and i + 1 < tries: time.sleep(5 + 10 * i); continue
            raise
        except Exception:
            if i + 1 < tries: time.sleep(4); continue
            raise

def p(*a): return os.path.join(OUT, *a)
def load(name, default=None, base=None):
    f = os.path.join(base or OUT, name)
    try:
        if f.endswith(".gz"):
            with gzip.open(f, "rt") as fh: return json.load(fh)
        with open(f) as fh: return json.load(fh)
    except Exception: return default
def save(name, obj):
    f = p(name); os.makedirs(os.path.dirname(f) or ".", exist_ok=True); tmp = f + ".tmp"
    if f.endswith(".gz"):
        with gzip.open(tmp, "wt") as fh: json.dump(obj, fh, separators=(",", ":"))
    else:
        with open(tmp, "w") as fh: json.dump(obj, fh, separators=(",", ":"), ensure_ascii=False)
    os.replace(tmp, f)
def num(v):
    try: f = float(v); return int(f) if f == int(f) else round(f, 4)
    except Exception: return None

# ------------------------------------------------------------------------------------------------ universe
def universe():
    """Tickers Sandy covers (S&P 500, Nasdaq-100, screen stocks) → {ticker: {"cusip", "so" (shares outstanding), "so_d"}}."""
    mem = load("members.json", {}, DATA) or {}
    u = {}
    for code in ("SPX", "NDX"):
        for m in ((mem.get("indices") or {}).get(code) or {}).get("m", []):
            if m[0] and m[1] == "US":
                t = m[0].replace("/", ".").replace(" ", ".")
                isin = m[4] or ""
                u.setdefault(t, {})["cusip"] = isin[2:11] if isin.startswith("US") and len(isin) == 12 else None
    try:
        with open("terminal.html") as f: html = f.read()
        for t in re.findall(r'"(?:NASDAQ|NYSE|AMEX|CBOE):([A-Z][A-Z._]{0,6})"', html): u.setdefault(t.replace("_", "."), {}).setdefault("cusip", None)
    except Exception: pass
    # Shares outstanding (SEC cover page), kept only when it can be trusted for one ticker: dated within 15 months, and the
    # company has one covered share class (a cover page of a multi-class company such as FOX/FOXA or GOOG/GOOGL gives one
    # class's count, or 1 as a placeholder, which would make "% of shares outstanding" meaningless).
    ciks, cut = {}, (NOW - dt.timedelta(days=450)).strftime("%Y-%m-%d")
    for t, x in u.items():
        e = load(os.path.join("edgar", t + ".json"), None, DATA) or {}
        if e.get("cik"): ciks.setdefault(e["cik"], []).append(t)
        so = (((e.get("f") or {}).get("SharesOutstanding") or {}).get("i") or [])
        if so: x["so_d"], x["so"] = so[-1][0], so[-1][1]
    for c, ts in ciks.items():
        for t in ts:
            x = u[t]
            why = "multi-class" if len(ts) > 1 else "stale" if x.get("so_d", "") < cut else "too small" if (x.get("so") or 0) < 1e5 else None
            if why and x.get("so") is not None: x["so"], x["so_why"] = None, why
    return u

# ------------------------------------------------------------------------------------------------ FINRA short interest
SI_TRIED = []
SI_CHECK = []     # [ticker, settlement, file value, FINRA API value]
SI_URL = "https://cdn.finra.org/equity/otcmarket/biweekly/shrt%s.csv"
def si_dates(known):
    """Settlement dates with a published file: FINRA's files page names the latest; earlier ones come from the API's date list."""
    found = set(known)
    try:
        html = get("https://www.finra.org/finra-data/browse-catalog/equity-short-interest/files").decode("utf8", "replace")
        found |= {"%s-%s-%s" % (a, b, c) for a, b, c in re.findall(r"biweekly/shrt(\d{4})(\d{2})(\d{2})\.csv", html)}
    except Exception as e: warn("FINRA files page: %s" % e)
    try:
        body = json.dumps({"limit": 40, "fields": ["settlementDate"], "compareFilters": [{"compareType": "EQUAL", "fieldName": "symbolCode", "fieldValue": "AAPL"}]}).encode()
        req = urllib.request.Request("https://api.finra.org/data/group/otcMarket/name/consolidatedShortInterest", data=body,
                                     headers={"User-Agent": UA, "Content-Type": "application/json", "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as r: found |= {x["settlementDate"] for x in json.load(r) if x.get("settlementDate")}
    except Exception as e: warn("FINRA date list: %s" % e)
    cut = (NOW - dt.timedelta(days=380)).strftime("%Y-%m-%d")
    return sorted(d for d in found if d >= cut)

def si_candidates(tried):
    """Weekdays that can be FINRA settlement dates (mid-month: 10th–16th; month end: last 6 days) over the last year,
    except those already tried more than three weeks ago (a file is out about 7 business days after settlement)."""
    out, d0 = [], NOW.date() - dt.timedelta(days=375)
    d = NOW.date() - dt.timedelta(days=6)
    while d >= d0:
        last = (d.replace(day=28) + dt.timedelta(days=4)).replace(day=1) - dt.timedelta(days=1)
        if d.weekday() < 5 and (10 <= d.day <= 16 or d.day > last.day - 6) and d.isoformat() not in tried: out.append(d.isoformat())
        d -= dt.timedelta(days=1)
    return out

def short_interest(u, prev):
    """→ {ticker: [[settle, short shares, avg daily volume, days to cover, revised], …]} oldest first, one year."""
    hist = {t: [r for r in (prev.get(t) or {}).get("si", [])] for t in u}
    have = {r[0] for rows in hist.values() for r in rows}
    files = (prev.get("_meta") or {}).get("si_files", [])
    tried = set((prev.get("_meta") or {}).get("si_tried", []))
    old_enough = (NOW - dt.timedelta(days=21)).strftime("%Y-%m-%d")
    for d in sorted(set(si_dates(files)) | set(si_candidates(tried))):
        if d in files: continue
        try: raw = get(SI_URL % d.replace("-", ""), timeout=120, tries=1).decode("utf8", "replace")
        except urllib.error.HTTPError as e:
            if e.code in (403, 404):
                if d < old_enough: tried.add(d)
                continue
            warn("FINRA short interest %s: %s" % (d, e)); continue
        except Exception as e: warn("FINRA short interest %s: %s" % (d, e)); continue
        delim = "|" if raw.count("|") > raw.count(",") else ","
        rd = csv.DictReader(io.StringIO(raw), delimiter=delim)
        n = 0
        for row in rd:
            t = (row.get("symbolCode") or "").strip().replace("/", ".")
            if t not in u: continue
            cur = num(row.get("currentShortPositionQuantity"))
            if cur is None: continue
            rec = [d, cur, num(row.get("averageDailyVolumeQuantity")), num(row.get("daysToCoverQuantity")), (row.get("revisionFlag") or "").strip() or None,
                   (row.get("stockSplitFlag") or "").strip() or None]
            # revisionFlag R: FINRA revised the previous cycle's position; keep the revised figure on that earlier row
            prv = num(row.get("previousShortPositionQuantity"))
            earlier = [r for r in hist[t] if r[0] < d]
            if rec[4] == "R" and prv is not None and earlier: max(earlier, key=lambda r: r[0])[1] = prv
            hist[t] = [r for r in hist[t] if r[0] != d] + [rec]; n += 1
        if n: files.append(d); log("FINRA short interest %s: %d covered tickers" % (d, n))
        else: warn("FINRA short interest %s: no covered tickers (format change?)" % d)
    cut = (NOW - dt.timedelta(days=380)).strftime("%Y-%m-%d")
    SI_TRIED[:] = sorted(x for x in tried if x >= cut)
    # Cross-check the parse: the latest file's AAPL and NVDA against FINRA's own query API for the same settlement date
    if files:
        d = max(files)
        for t in ("AAPL", "NVDA"):
            mine = next((r[1] for r in hist.get(t, []) if r[0] == d), None)
            try:
                body = json.dumps({"limit": 5, "compareFilters": [{"compareType": "EQUAL", "fieldName": "symbolCode", "fieldValue": t},
                                                                  {"compareType": "EQUAL", "fieldName": "settlementDate", "fieldValue": d}]}).encode()
                req = urllib.request.Request("https://api.finra.org/data/group/otcMarket/name/consolidatedShortInterest", data=body,
                                             headers={"User-Agent": UA, "Content-Type": "application/json", "Accept": "application/json"})
                with urllib.request.urlopen(req, timeout=60) as r: api = [x.get("currentShortPositionQuantity") for x in json.load(r)]
                api = sum(v for v in api if v)                     # one row per market class
                SI_CHECK.append([t, d, mine, api])
                if mine is None or not api or abs(mine / api - 1) > 0.001: warn("FINRA cross-check %s %s: file %s vs API %s" % (t, d, mine, api))
                else: log("FINRA cross-check %s %s: file and API agree (%s)" % (t, d, mine))
            except Exception as e: warn("FINRA cross-check %s: %s" % (t, e))
    return {t: sorted(r for r in rows if r[0] >= cut) for t, rows in hist.items()}, sorted(set(files))[-30:]

# ------------------------------------------------------------------------------------------------ FINRA Reg SHO daily short-sale volume
SHO_URL = "https://cdn.finra.org/equity/regsho/daily/CNMSshvol%s.txt"
def short_volume(u, prev, days=60):
    """→ {ticker: [[date, short volume, total volume], …]} last `days` trading days (FINRA TRF/ADF/ORF reported volume only)."""
    hist = {t: (prev.get(t) or {}).get("sv", []) for t in u}
    have = set((prev.get("_meta") or {}).get("sv_days", []))
    d, tried, got = NOW.date(), 0, []
    while tried < 100 and len(got) + len(have) < days + 5:
        tried += 1; d -= dt.timedelta(days=1) if tried > 1 else dt.timedelta(0)
        if d.weekday() >= 5: continue
        ds = d.isoformat()
        if ds in have: continue
        try: raw = get(SHO_URL % d.strftime("%Y%m%d"), timeout=60).decode("utf8", "replace")
        except urllib.error.HTTPError as e:
            if e.code in (403, 404): continue            # holiday or not yet published
            warn("FINRA short volume %s: %s" % (ds, e)); continue
        except Exception as e: warn("FINRA short volume %s: %s" % (ds, e)); continue
        n = 0
        for line in raw.splitlines()[1:]:
            f = line.split("|")
            if len(f) < 5: continue
            t = f[1].replace("/", ".")
            if t in hist:
                sv, tv = num(f[2]), num(f[4])
                if sv is not None and tv: hist[t] = [r for r in hist[t] if r[0] != ds] + [[ds, round(sv), round(tv)]]; n += 1
        if n: got.append(ds)
    keep = sorted(have | set(got))[-days:]
    return {t: sorted(r for r in rows if r[0] in keep) for t, rows in hist.items()}, keep

# ------------------------------------------------------------------------------------------------ SEC fails-to-deliver
def fails(u, prev, halves=6):
    """→ {ticker: [[settlement date, fails (shares), price], …]} from the last `halves` half-month SEC files."""
    hist = {t: (prev.get(t) or {}).get("ftd", []) for t in u}
    files = list((prev.get("_meta") or {}).get("ftd_files", []))
    try:
        html = get("https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data", sec=True).decode("utf8", "replace")
        links = re.findall(r'href="([^"]*cnsfails(\d{6}[ab])\.zip)"', html)
    except Exception as e:
        warn("SEC fails-to-deliver page: %s" % e); links = []
    links = sorted({k: l for l, k in links}.items())[-halves:]
    for key, link in links:
        if key in files: continue
        url = link if link.startswith("http") else "https://www.sec.gov" + link
        try: z = zipfile.ZipFile(io.BytesIO(get(url, sec=True, timeout=180)))
        except Exception as e: warn("SEC fails-to-deliver %s: %s" % (key, e)); continue
        txt = z.read(z.namelist()[0]).decode("latin-1")
        n = 0
        for line in txt.splitlines()[1:]:
            f = line.split("|")
            if len(f) < 6: continue
            t = f[2].strip().replace("/", ".")
            if t in hist:
                d = "%s-%s-%s" % (f[0][:4], f[0][4:6], f[0][6:8])
                q = num(f[3]); px = num(f[5]) if f[5].strip() not in ("", ".") else None
                if q is not None: hist[t] = [r for r in hist[t] if r[0] != d] + [[d, q, px]]; n += 1
        files.append(key); log("SEC fails-to-deliver %s: %d rows for covered tickers" % (key, n))
    keepK = sorted(set(files))[-halves:]
    if keepK:
        y, m, h = int(keepK[0][:4]), int(keepK[0][4:6]), keepK[0][6]
        cut = "%04d-%02d-%02d" % (y, m, 1 if h == "a" else 16)
    else: cut = "0000"
    return {t: sorted(r for r in rows if r[0] >= cut) for t, rows in hist.items()}, keepK

# ------------------------------------------------------------------------------------------------ 13F holdings
def quarters():
    """The latest two calendar quarter ends whose 13F deadline (45 days after quarter end) has passed, newest first."""
    d, ends = NOW.date(), []
    y, m = d.year, d.month
    while len(ends) < 2:
        m -= 1
        if m == 0: y, m = y - 1, 12
        if m % 3: continue
        end = dt.date(y, m, 30 if m in (6, 9) else 31)
        if end + dt.timedelta(days=46) <= d: ends.append(end.isoformat())
    return ends

def parse_info(xml, want):
    """Information table XML → [(cusip, shares, value)] for covered CUSIPs, shares only (SH), no put/call rows."""
    out = []
    for blk in re.findall(r"<(?:\w+:)?infoTable>(.*?)</(?:\w+:)?infoTable>", xml, re.S):
        g = lambda tag: (re.search(r"<(?:\w+:)?%s>\s*([^<]*?)\s*</(?:\w+:)?%s>" % (tag, tag), blk) or [None, ""])[1]
        c = g("cusip").upper()
        if c not in want or g("putCall") or g("sshPrnamtType").upper() != "SH": continue
        sh, val = num(g("sshPrnamt")), num(g("value"))
        if sh: out.append((c, sh, val or 0))
    return out

def merge_filer(Q, cik, name, acc, filed, rows, amend):
    """One filing into a quarter's holdings. Original replaces; a RESTATEMENT amendment replaces; NEW HOLDINGS adds."""
    cik = str(int(cik)); f = Q["filers"].get(cik)
    if amend == "NEW HOLDINGS" and f:
        add = {}
        for c, sh, v in rows: add.setdefault(c, [0, 0]); add[c][0] += sh; add[c][1] += v
        for c, (sh, v) in add.items():
            h = Q["h"].setdefault(c, {}); old = h.get(cik, [0, 0]); h[cik] = [old[0] + sh, old[1] + v]
        f[2] = max(f[2], filed); f.append(acc) if acc not in f else None
        return
    if f and amend is None and f[2] >= filed: return          # keep the later original (refiled)
    for c in list(Q["h"]): Q["h"][c].pop(cik, None)
    agg = {}
    for c, sh, v in rows: agg.setdefault(c, [0, 0]); agg[c][0] += sh; agg[c][1] += v
    for c, x in agg.items(): Q["h"].setdefault(c, {})[cik] = x
    Q["filers"][cik] = [name, acc, filed]

def crawl(periods, want, deadline):
    """Read every 13F-HR(/A) filed in the form-index quarters that follow these periods, once each, and file each under its
    own period (from the filing's periodOfReport). Resumes from 13f/<period>.json.gz and 13f/done.json.gz."""
    Qs = {pd: load(os.path.join("13f", pd + ".json.gz")) or {"period": pd, "filers": {}, "h": {}} for pd in periods}
    st = load(os.path.join("13f", "done.json.gz")) or {"done": []}
    done = set(st["done"])
    for Q in Qs.values(): done |= set(Q.pop("done", []))           # older working files kept their own list
    idx_q = set()
    for pd in periods:
        pe = dt.date.fromisoformat(pd)
        for k in (1, 2):    # filings arrive in the next quarter (45-day deadline); late and amended ones in the one after
            m = pe.month + 3 * k; y = pe.year + (m - 1) // 12; m = (m - 1) % 12 + 1
            if dt.date(y, m, 1) <= NOW.date(): idx_q.add((y, (m - 1) // 3 + 1))
    todo, idx_ok = [], True
    for y, q in sorted(idx_q):
        try: idx = get("https://www.sec.gov/Archives/edgar/full-index/%d/QTR%d/form.idx" % (y, q), sec=True, timeout=180).decode("latin-1")
        except Exception as e: warn("EDGAR form index %d Q%d: %s" % (y, q, e)); idx_ok = False; continue
        for line in idx.splitlines():
            if line.startswith("13F-HR ") or line.startswith("13F-HR/A "):
                m = re.match(r"^(13F-HR(?:/A)?)\s+(.*?)\s+(\d+)\s+(\d{4}-\d{2}-\d{2})\s+(edgar/\S+\.txt)\s*$", line)
                if m: todo.append((m.group(4), m.group(1), m.group(2), m.group(3), m.group(5)))
    todo = [x for x in sorted(todo) if x[4] not in done]       # oldest first, so amendments land after their originals
    log("13F %s: %d filings to read, %d read before" % ("/".join(periods), len(todo), len(done)))
    n = skipped = 0
    def checkpoint():
        for pd, Q in Qs.items(): save(os.path.join("13f", pd + ".json.gz"), Q)
        save(os.path.join("13f", "done.json.gz"), {"done": sorted(done)})
    for filed, form, name, cik, path in todo:
        if time.time() > deadline: break
        try: txt = get("https://www.sec.gov/Archives/" + path, sec=True, timeout=120).decode("utf8", "replace")
        except Exception as e:
            if isinstance(e, urllib.error.HTTPError) and e.code == 404: done.add(path)
            else: warn("13F %s: %s" % (path, e))
            continue
        done.add(path)
        prd = re.search(r"<(?:\w+:)?periodOfReport>\s*(\d{2})-(\d{2})-(\d{4})", txt)
        pd = "%s-%s-%s" % (prd.group(3), prd.group(1), prd.group(2)) if prd else None
        rtype = (re.search(r"<(?:\w+:)?reportType>\s*([^<]+?)\s*<", txt) or [None, ""])[1].upper()
        if pd not in Qs or "NOTICE" in rtype: skipped += 1; continue
        amend = None
        if form.endswith("/A"):
            at = (re.search(r"<(?:\w+:)?amendmentType>\s*([^<]+?)\s*<", txt) or [None, ""])[1].upper()
            amend = "NEW HOLDINGS" if "NEW" in at else "RESTATEMENT"
        mgr = (re.search(r"<(?:\w+:)?filingManager>.*?<(?:\w+:)?name>\s*([^<]+?)\s*<", txt, re.S) or [None, name])[1]
        mgr = html.unescape(mgr)
        acc = path.rsplit("/", 1)[-1][:-4]
        merge_filer(Qs[pd], cik, mgr, acc, filed, parse_info(txt, want), amend)
        n += 1
        if n % 1000 == 0: checkpoint(); log("13F: %d read" % n)
    left = len([x for x in todo if x[4] not in done])
    for pd, Q in Qs.items():
        # complete once every index that can hold its filings has been read through (the deadline passed before the newest one)
        Q["complete"] = left == 0 and idx_ok
        Q["left"] = left; Q["updated"] = STAMP
    checkpoint()
    log("13F: %d read this run (%d other periods or notices), %d left; filers %s" % (n, skipped, left, {pd: len(Q["filers"]) for pd, Q in Qs.items()}))
    return Qs

def own13f(u, deadline):
    if not SEC_CONTACT: warn("SEC_CONTACT secret missing: 13F and fails-to-deliver skipped"); return None
    want = {x["cusip"]: t for t, x in u.items() if x.get("cusip")}
    qs = quarters()
    Qs = crawl(qs, set(want), deadline)
    if len(Qs) < 2: return None
    cur, prv = Qs[qs[0]], Qs[qs[1]]
    out = {}
    both = set(cur["filers"]) & set(prv["filers"])
    for c, t in want.items():
        hc, hp = cur["h"].get(c, {}), prv["h"].get(c, {})
        so = u[t].get("so")
        same_c = {k: v for k, v in hc.items() if k in both}; same_p = {k: v for k, v in hp.items() if k in both}
        rows = []
        for k in set(same_c) | set(same_p):
            a, b = same_c.get(k, [0, 0])[0], same_p.get(k, [0, 0])[0]
            if a != b: rows.append([html.unescape(cur["filers"][k][0]), k, a, a - b])
        top = sorted(hc.items(), key=lambda kv: -kv[1][0])[:12]
        out[t] = {
            "q": [len(hc), sum(v[0] for v in hc.values()), sum(v[1] for v in hc.values())],
            "p": [len(hp), sum(v[0] for v in hp.values()), sum(v[1] for v in hp.values())],
            # same filers in both quarters: holders, shares, new and closed positions
            "same": [len(same_c), len(same_p), sum(v[0] for v in same_c.values()), sum(v[0] for v in same_p.values()),
                     len(set(same_c) - set(same_p)), len(set(same_p) - set(same_c))],
            "so": so, "so_d": u[t].get("so_d"), "so_why": u[t].get("so_why"),
            # holder counts that move by more than half among the same managers mean a CUSIP change (spin-off, merger,
            # re-domiciling) or a gap, not trading: flagged and left out of rankings
            "suspect": bool(same_c and same_p and not (0.5 <= len(same_c) / len(same_p) <= 2)) or bool(same_c) != bool(same_p),
            "top": [[html.unescape(cur["filers"][k][0]), k, v[0], v[0] - (hp.get(k, [0])[0] if k in both else 0) if k in both else None] for k, v in top],
            "buy": sorted([r for r in rows if r[3] > 0], key=lambda r: -r[3])[:8],
            "sell": sorted([r for r in rows if r[3] < 0], key=lambda r: r[3])[:8],
        }
    meta = {"period": qs[0], "prev": qs[1], "filers": len(cur["filers"]), "filers_prev": len(prv["filers"]), "same_filers": len(both),
            "complete": cur.get("complete"), "complete_prev": prv.get("complete"), "left": cur.get("left"), "left_prev": prv.get("left")}
    return {"fetched_at": STAMP, "source": "SEC EDGAR Form 13F-HR information tables (public domain)", "meta": meta,
            "cols": {"q": ["holders", "shares", "value_usd"], "same": ["holders_now", "holders_prev", "shares_now", "shares_prev", "new", "closed"],
                     "top": ["manager", "cik", "shares", "change"], "buy": ["manager", "cik", "shares", "change"]}, "t": out}

# ------------------------------------------------------------------------------------------------ main
if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    u = universe()
    log("Universe: %d tickers, %d with a CUSIP, %d with shares outstanding" % (len(u), sum(1 for x in u.values() if x.get("cusip")), sum(1 for x in u.values() if x.get("so"))))
    if len(u) < 100: warn("universe too small (%d): data files not restored?" % len(u))
    prev = (load("short.json") or {}).get("t") or {}
    prev["_meta"] = (load("short.json") or {}).get("meta") or {}
    si = sv = ftd = None
    try: si, si_files = short_interest(u, prev)
    except Exception as e: warn("short interest crashed: %s: %s" % (type(e).__name__, e))
    try: sv, sv_days = short_volume(u, prev)
    except Exception as e: warn("short volume crashed: %s: %s" % (type(e).__name__, e))
    if SEC_CONTACT:
        try: ftd, ftd_files = fails(u, prev)
        except Exception as e: warn("fails-to-deliver crashed: %s: %s" % (type(e).__name__, e))
    meta = dict(prev["_meta"])
    if si is not None: meta["si_files"] = si_files; meta["si_tried"] = SI_TRIED; meta["si_check"] = SI_CHECK
    if sv is not None: meta["sv_days"] = sv_days
    if ftd is not None: meta["ftd_files"] = ftd_files
    t = {}
    for k, x in u.items():
        old = prev.get(k) or {}
        t[k] = {"si": si[k] if si is not None else old.get("si", []), "sv": sv[k] if sv is not None else old.get("sv", []),
                "ftd": ftd[k] if ftd is not None else old.get("ftd", []), "so": x.get("so"), "so_d": x.get("so_d"), "so_why": x.get("so_why")}
    save("short.json", {"fetched_at": STAMP, "meta": meta,
                        "source": "FINRA equity short interest and Reg SHO daily short-sale volume (FINRA is the owner and source of this data); SEC fails-to-deliver; SEC XBRL shares outstanding",
                        "cols": {"si": ["settlement", "short_shares", "avg_daily_volume", "days_to_cover", "revised", "split"],
                                 "sv": ["date", "short_volume", "total_volume"], "ftd": ["settlement", "fails_shares", "price"]}, "t": t})
    log("short.json: %d tickers" % len(t))
    o = None
    try: o = own13f(u, T0 + BUDGET)
    except Exception as e: warn("13F crashed: %s: %s" % (type(e).__name__, e))
    if o: save("own13f.json", o); log("own13f.json: %d tickers, period %s" % (len(o["t"]), o["meta"]["period"]))
    save("pos-status.json", {"fetched_at": STAMP, "warnings": WARN[:50], "seconds": round(time.time() - T0)})
