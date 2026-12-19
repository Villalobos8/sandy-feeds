#!/usr/bin/env python3
"""Sandy data job, alternative data (open, primary sources only; Tier A of Sandy's data-source policy).

Run from .github/workflows/data-feeds.yml once per round, after feeds.py:  python .github/scripts/altdata.py out
Each feed refreshes on its own interval and keeps its last good file when the source fails (::warning:: printed).

  alt/attention.json     Abnormal Wikipedia attention for every covered stock (robust z-score of daily page views
                         against the stock's own trailing baseline, desktop and mobile checked separately)
  alt/wiki/<T>.json      400 days of daily page views of the company's English Wikipedia article (desktop, mobile)
  alt/congress.json      Stock trades disclosed by members of the US House and Senate (STOCK Act periodic transaction
                         reports), parsed from the official filings, every row linked to its source document
  alt/congress-docs.json Parse cache and status of every report read (so each document is fetched once)
  alt/tsa.json           Daily TSA checkpoint travel numbers since 2019 (air-travel demand)
  alt/status.json        Coverage, freshness and warnings of each feed

Sources (all official, free, no key): Wikimedia pageviews API (CC0) and Wikidata (CC0) for the ticker → article map,
checked by SEC CIK; Clerk of the US House (disclosures-clerk.house.gov); US Senate eFD (efdsearch.senate.gov); TSA.
STOCK Act reports may not be used for any commercial purpose or for credit decisions (5 U.S.C. § 13107): Sandy is a
personal, non-commercial terminal.
"""
import concurrent.futures as cf, datetime as dt, gzip, html, http.cookiejar, io, json, math, os, re, sys, time
import urllib.error, urllib.parse, urllib.request, zipfile

OUT = sys.argv[1] if len(sys.argv) > 1 else "out"
REPO = os.environ.get("GITHUB_REPOSITORY", "Villalobos8/sandy-feeds")
UA = "SandyTerminal/1.0 (https://github.com/%s; personal non-commercial research)" % REPO
NOW = dt.datetime.now(dt.timezone.utc)
STAMP = NOW.strftime("%Y-%m-%dT%H:%M:%SZ")
TODAY = NOW.date()
WARN = []


def warn(m): WARN.append(str(m)); print("::warning::" + str(m), flush=True)
def log(m): print(m, flush=True)
def path(n): return os.path.join(OUT, "alt", n)


def load(n, d=None):
    try:
        with open(path(n)) as f: return json.load(f)
    except Exception: return d


def save(n, obj):
    p = path(n); os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p + ".tmp", "w") as f: json.dump(obj, f, separators=(",", ":"), ensure_ascii=False)
    os.replace(p + ".tmp", p)


def age_h(obj, key="fetched_at"):
    try: return (NOW - dt.datetime.strptime((obj or {}).get(key, ""), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)).total_seconds() / 3600
    except Exception: return 1e9


def get(url, data=None, headers=None, timeout=60, tries=3, opener=None):
    h = {"User-Agent": UA, "Accept-Encoding": "gzip"}; h.update(headers or {})
    for i in range(tries):
        try:
            with (opener or urllib.request.build_opener()).open(urllib.request.Request(url, data=data, headers=h), timeout=timeout) as r:
                b = r.read()
                return gzip.decompress(b) if r.headers.get("Content-Encoding") == "gzip" else b
        except urllib.error.HTTPError as e:
            if e.code == 404: raise
            if e.code in (429, 500, 502, 503, 504) and i + 1 < tries: time.sleep(2 + 4 * i); continue
            raise
        except Exception:
            if i + 1 < tries: time.sleep(2); continue
            raise


def raw(name):
    """A file the main job has in out/ (restored from R2 at the start of the run, refreshed this round), or None."""
    try:
        with open(os.path.join(OUT, name)) as f: return json.load(f)
    except Exception: return None


def listed():
    """US-listed symbols from Nasdaq Trader (symbols.json): ticker → (exchange, name, EQ|ETF)."""
    out = {}
    for s, n, ty in (raw("symbols.json") or {}).get("rows", []):
        ex, t = s.split(":", 1); out[t] = (ex, n, ty)
    return out


# ───────────────────────────── Wikipedia attention ─────────────────────────────
WD = "https://query.wikidata.org/sparql?format=json&query="
Q_CIK = ('SELECT ?item ?cik ?art WHERE { ?item wdt:P5531 ?cik . '
         '?art schema:about ?item ; schema:isPartOf <https://en.wikipedia.org/> . }')
# Items listed on NYSE (Q13677) or Nasdaq (Q82059) with a ticker qualifier: used only to settle a CIK shared by two
# items, or for a company whose Wikidata item has no CIK (then the item must not carry a different CIK).
Q_TICK = ('SELECT ?item ?tick ?art ?cik WHERE { ?item p:P414 ?st . ?st ps:P414 ?ex ; pq:P249 ?tick . '
          'VALUES ?ex { wd:Q13677 wd:Q82059 } FILTER NOT EXISTS { ?st pq:P582 ?end } '
          '?art schema:about ?item ; schema:isPartOf <https://en.wikipedia.org/> . OPTIONAL { ?item wdt:P5531 ?cik } }')


# Hand-checked English Wikipedia articles for covered companies that Wikidata can't tie to a ticker (no CIK on the item,
# or two items sharing one). Each was checked against the company's SEC name; the job still drops any that 404s.
WIKI_HAND = {"XOM": "ExxonMobil", "BLK": "BlackRock", "PYPL": "PayPal", "DELL": "Dell_Technologies", "HPQ": "HP_Inc.",
             "FITB": "Fifth_Third_Bank", "IBKR": "Interactive_Brokers", "PDD": "PDD_Holdings", "RDDT": "Reddit", "RKLB": "Rocket_Lab",
             "TT": "Trane_Technologies", "APA": "APA_Corporation", "ARES": "Ares_Management", "TRGP": "Targa_Resources",
             "TPL": "Texas_Pacific_Land_Corporation", "LITE": "Lumentum", "PODD": "Insulet", "SNDK": "Sandisk", "CRWV": "CoreWeave",
             "INVH": "Invitation_Homes", "BE": "Bloom_Energy", "TKO": "TKO_Group_Holdings", "WPM": "Wheaton_Precious_Metals",
             "BHP": "BHP", "FER": "Ferrovial"}


def wikimap(universe):
    """ticker → {title, qid, how}: CIK-verified first, ticker-on-exchange second. Unmatched names are reported, never guessed."""
    def q(s): return json.loads(get(WD + urllib.parse.quote(s), headers={"Accept": "application/sparql-results+json"}, timeout=120))["results"]["bindings"]
    art = lambda r: urllib.parse.unquote(r["art"]["value"].rsplit("/wiki/", 1)[1])
    qid = lambda r: r["item"]["value"].rsplit("/", 1)[1]
    by_cik, by_tick, item_cik = {}, {}, {}
    for r in q(Q_CIK):
        try: c = int(r["cik"]["value"])
        except Exception: continue
        by_cik.setdefault(c, {})[qid(r)] = art(r); item_cik.setdefault(qid(r), set()).add(c)
    for r in q(Q_TICK):
        t = r["tick"]["value"].strip().upper().replace("-", ".").replace("/", ".")
        by_tick.setdefault(t, {})[qid(r)] = art(r)
        if "cik" in r:
            try: item_cik.setdefault(qid(r), set()).add(int(r["cik"]["value"]))
            except Exception: pass
    out, miss = {}, []
    for t, cik in universe.items():
        c = by_cik.get(cik, {})
        tk = by_tick.get(t, {})
        if len(c) == 1:
            (k, v), = c.items(); out[t] = {"title": v, "qid": k, "how": "SEC CIK"}
        elif len(c) > 1 and len(set(c) & set(tk)) == 1:
            k = (set(c) & set(tk)).pop(); out[t] = {"title": c[k], "qid": k, "how": "SEC CIK + ticker"}
        elif not c:
            ok = {k: v for k, v in tk.items() if not item_cik.get(k) or cik in item_cik[k]}
            if len(ok) == 1:
                (k, v), = ok.items(); out[t] = {"title": v, "qid": k, "how": "ticker on exchange (no CIK on Wikidata)"}
            else: miss.append(t)
        else: miss.append(t)
    for t in list(miss):
        if t in WIKI_HAND: out[t] = {"title": WIKI_HAND[t], "qid": "", "how": "hand-checked title"}; miss.remove(t)
    return out, sorted(miss)


def pv(title, access, start, end):
    u = ("https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/%s/user/%s/daily/%s/%s"
         % (access, urllib.parse.quote(title.replace(" ", "_"), safe=""), start.strftime("%Y%m%d"), end.strftime("%Y%m%d")))
    time.sleep(0.05)
    try: items = json.loads(get(u, tries=5))["items"]
    except urllib.error.HTTPError as e:
        if e.code == 404: return {}
        raise
    return {it["timestamp"][:8]: it["views"] for it in items}


def robust_z(xs, i, lo=60, hi=8):
    """z of day i against days i-lo..i-hi (log views, median and MAD). None if the baseline has gaps or no spread."""
    base = [x for x in xs[max(0, i - lo): max(0, i - hi + 1)] if x is not None]
    if len(base) < 40 or xs[i] is None: return None, None
    lb = sorted(math.log1p(x) for x in base); m = lb[len(lb) // 2]
    mad = sorted(abs(x - m) for x in lb)[len(lb) // 2]
    return (math.log1p(xs[i]) - m) / (1.4826 * mad + 0.05), math.expm1(m)


def attention():
    old = load("attention.json") or {}
    last_day = TODAY - dt.timedelta(days=1)   # Wikimedia publishes a UTC day a few hours after it ends
    if old.get("asof") == last_day.isoformat() or (age_h(old) < 3 and old.get("asof")): return
    try:   # is yesterday (UTC) published yet? One cheap request before ~1,000
        if not pv("Apple_Inc.", "all-access", last_day, last_day): return log("attention: Wikimedia has not published %s yet" % last_day)
    except Exception as e: return warn("attention: Wikimedia unavailable (%s)" % e)
    idx = (raw("edgar/index.json") or {}).get("companies") or {}
    sym = listed()
    universe = {t: int(v["cik"]) for t, v in idx.items() if sym.get(t, (0, 0, "EQ"))[2] != "ETF"}
    if not universe: return warn("attention: no covered companies (edgar/index.json missing)")
    try: wmap, miss = wikimap(universe)
    except Exception as e:
        prev = (load("wikimap.json") or {})
        if not prev.get("map"): return warn("attention: Wikidata unavailable (%s)" % e)
        wmap, miss = prev["map"], prev.get("unmatched", []); warn("attention: Wikidata unavailable, using the last map (%s)" % e)
    else: save("wikimap.json", {"fetched_at": STAMP, "map": wmap, "unmatched": miss})
    start = last_day - dt.timedelta(days=399)
    days = [(start + dt.timedelta(days=k)).strftime("%Y%m%d") for k in range(400)]

    def one(t):
        w = wmap[t]
        a, d = pv(w["title"], "all-access", start, last_day), pv(w["title"], "desktop", start, last_day)
        allv = [a.get(k) for k in days]; desk = [d.get(k) for k in days]
        return t, allv, desk
    rows, fails, n_ok, got = [], [], 0, []
    with cf.ThreadPoolExecutor(3) as ex:
        futs = {ex.submit(one, t): t for t in wmap}
        retry = []
        for fut in cf.as_completed(futs):
            try: got.append(fut.result())
            except Exception: retry.append(futs[fut])
    for t in retry:                                  # rate-limited ones again, one at a time, after a pause
        time.sleep(2)
        try: got.append(one(t))
        except Exception as e: fails.append("%s %s: %s" % (t, type(e).__name__, str(e)[:60]))
    for t, allv, desk in got:
        if sum(1 for x in allv if x) < 200: continue          # too little history to judge anything
        n_ok += 1
        mob = [None if a is None else a - (d or 0) for a, d in zip(allv, desk)]
        save("wiki/%s.json" % t, {"t": t, "title": wmap[t]["title"], "qid": wmap[t]["qid"], "how": wmap[t]["how"],
                                  "d0": start.isoformat(), "all": allv, "desk": desk, "fetched_at": STAMP})
        i = len(allv) - 1
        z, base = robust_z(allv, i); zd, _ = robust_z(desk, i); zm, _ = robust_z(mob, i)
        z3 = max([robust_z(allv, k)[0] or -9 for k in (i - 1, i - 2)] + [-9])
        if z is None: continue
        v7 = [x for x in allv[-7:] if x is not None]; v90 = [x for x in allv[-97:-7] if x is not None]
        trend = (sum(v7) / len(v7)) / (sum(v90) / len(v90)) if v7 and v90 and sum(v90) else None
        # A renamed article restarts its history under the new title: a jump in the long-run level is a break, not news
        h1 = sorted(x for x in allv[:90] if x is not None); h2 = sorted(x for x in allv[-90:] if x is not None)
        brk = bool(h1 and h2 and h2[len(h2) // 2] > 8 * max(1, h1[len(h1) // 2]))
        flags = []
        if base < 100: flags.append("low traffic")
        if brk: flags.append("history break (renamed article?)")
        if z >= 3 and not (zd is not None and zm is not None and zd >= 2.5 and zm >= 2.5): flags.append("one channel only (possible automated traffic)")
        rows.append([t, wmap[t]["title"], allv[i], round(base), round(allv[i] / base, 2) if base else None, round(z, 2),
                     None if zd is None else round(zd, 2), None if zm is None else round(zm, 2), round(z3, 2),
                     None if trend is None else round(trend, 2), flags])
    if n_ok < 0.5 * len(wmap): return warn("attention: only %d of %d articles fetched (%s), keeping the last file" % (n_ok, len(wmap), fails[:2]))
    rows.sort(key=lambda r: -r[5])
    save("attention.json", {"fetched_at": STAMP, "asof": last_day.isoformat(),
        "source": "Wikimedia pageviews API (en.wikipedia, user agents only), CC0; ticker → article via Wikidata (CC0), checked by SEC CIK",
        "cols": ["ticker", "article", "views", "baseline", "ratio", "z", "z_desktop", "z_mobile", "z_prev2_max", "trend_7d_vs_90d", "flags"],
        "method": "z = (ln(1+views) − median) / (1.4826·MAD + 0.05) over days −60…−8; confirmed when desktop and mobile both ≥ 2.5",
        "coverage": {"universe": len(universe), "mapped": len(wmap), "with_history": n_ok, "unmatched": miss, "fetch_errors": len(fails), "error_samples": fails[:3]},
        "rows": rows})
    log("Attention ok: %d of %d covered stocks" % (n_ok, len(universe)))   # counts only: Actions logs are public


# ───────────────────────────── Congress trades ─────────────────────────────
AMT = re.compile(r"(Over \$[\d,]+|\$[\d,]+\s*-\s*\$[\d,]+|\$[\d,]+)")


def amount(s):
    s = (s or "").replace(" ", "")
    n = [int(x.replace(",", "")) for x in re.findall(r"\$([\d,]+)", s)]
    if not n: return None, None
    return (n[0], None) if "over" in s.lower() else (n[0], n[-1])


HOUSE_REC = re.compile(r"\[(?P<at>[A-Z]{2})\]\s*(?P<tt>P|S \(partial\)|S|E)\s+(?P<td>\d{2}/\d{2}/\d{4})\s+(?P<nd>\d{2}/\d{2}/\d{4})\s+"
                       r"(?P<amt>(?:Spouse/DC )?Over\s*\$[\d,]+|\$[\d,]+\s*-\s*\$[\d,]+|\$[\d,]+)")
# Near a page break the PDF text layer sometimes puts the transaction line before the end of the asset name:
#   "JT Devon Energy Corporation Common S (partial) 09/02/2026 09/15/2026 $100,001 -\n\n\nStock (DVN) [ST] $250,000"
# REV finds that order (a blank line, then at most two unlabelled lines ending in the asset-type tag, not followed by a
# transaction) and house_parse rewrites it into the usual order before reading.
REV = re.compile(r"(?m)^(?P<pre>[^\n]*?)[ \t]?(?<![A-Za-z])(?P<tt>P|S \(partial\)|S|E)[ \t]+(?P<td>\d{2}/\d{2}/\d{4})[ \t]+(?P<nd>\d{2}/\d{2}/\d{4})[ \t]+"
                 r"(?P<a1>(?:Spouse/DC )?Over\s*\$[\d,]+|\$[\d,]+[ \t]*-[ \t]*\n?\$[\d,]+|\$[\d,]+[ \t]*-|\$[\d,]+)[ \t]*\n[ \t]*\n\s*"
                 r"(?P<rest>[^\n\[:]*(?:\n[^\n\[:]*)?)\[(?P<at>[A-Z]{2})\][ \t]*(?P<a2>\$[\d,]+)?(?!\s*(?:P|S \(partial\)|S|E)\s+\d{2}/)")


def _unrev(m):
    amt = re.sub(r"\s+", " ", m.group("a1") + (" " + m.group("a2") if m.group("a2") else "")).strip()
    return "%s\n%s[%s]\n%s %s %s %s" % (m.group("pre").strip(), m.group("rest").strip(), m.group("at"), m.group("tt"), m.group("td"), m.group("nd"), amt)
# Line boundaries above an asset name: the form's labels, whose letters the PDF text layer mostly drops ("F      S     : New" is
# FILING STATUS, "S          O :" SUBHOLDING OF, "D          :" DESCRIPTION, "C :" COMMENTS), garbled headings ("F     I", "T")
# and the filer block.
META = re.compile(r"^[A-Z](?:\s+[A-Z])?\s+:|^[A-Z](?:\s+[A-Z])*$|^(?:Name|Status|State/District):|^\* For the complete|^I CERTIFY|Digitally Signed")
HDR = re.compile(r"ID Owner Asset Transaction\s*Type\s*Date Notification\s*Date\s*Amount Cap\.\s*Gains >\s*\$200\?")


def mdy(s): m, d, y = s.split("/"); return "%s-%s-%s" % (y, m.zfill(2), d.zfill(2))


def house_parse(text):
    """Rows from an electronically filed House PTR. Returns (rows, markers): markers = asset-type tags seen, to check nothing was missed."""
    t = HDR.sub("\n", text.replace("\x00", " "))
    t = re.sub(r"Filing ID #\d+", "\n", t)
    t = REV.sub(_unrev, t)
    rows, last = [], 0
    for m in HOUSE_REC.finditer(t):
        seg = t[last:m.start()]
        lines = [l.strip() for l in seg.split("\n")]
        # the asset name is the run of lines just before the record, after the previous record's labelled lines
        keep = []
        for l in reversed(lines):
            if not l: continue
            if META.match(l): break
            keep.append(l)
            if len(keep) >= 4: break
        keep.reverse()
        own_at = [k for k, l in enumerate(keep) if re.match(r"^(SP|JT|DC)\s", l)]
        if own_at: keep = keep[own_at[-1]:]          # a wrapped description line above the owner code is not the asset
        name = " ".join(keep).strip()
        owner = ""
        mo = re.match(r"^(SP|JT|DC)\s+(.*)$", name)
        if mo: owner, name = mo.group(1), mo.group(2)
        tk = re.search(r"\(([A-Z][A-Z0-9.\-/]{0,7})\)\s*$", name)
        tick = tk.group(1).replace("/", ".") if tk else ""
        name = re.sub(r"\s*\(([A-Z][A-Z0-9.\-/]{0,7})\)\s*$", "", name)
        # what follows the record up to the next asset: description of options etc.
        nxt = HOUSE_REC.search(t, m.end())
        tail = t[m.end(): nxt.start() if nxt else len(t)]
        desc = re.search(r"^D\s+:\s*(.+)$", tail, re.M)
        lo, hi = amount(m.group("amt"))
        rows.append({"o": owner, "tk": tick, "a": name[:120], "at": m.group("at"), "tt": {"P": "P", "S": "S", "S (partial)": "SP", "E": "E"}[m.group("tt")],
                     "td": mdy(m.group("td")), "nd": mdy(m.group("nd")), "lo": lo, "hi": hi, "d": (desc.group(1).strip()[:160] if desc else "")})
        last = m.end()
    return rows, len(re.findall(r"\[[A-Z]{2}\]", t))


def house(cache, budget):
    from pypdf import PdfReader
    docs = cache.setdefault("house", {})
    years = sorted({TODAY.year, (TODAY - dt.timedelta(days=200)).year})
    filings = []
    for y in years:
        try:
            z = zipfile.ZipFile(io.BytesIO(get("https://disclosures-clerk.house.gov/public_disc/financial-pdfs/%dFD.zip" % y, timeout=120)))
            x = z.read("%dFD.xml" % y).decode("utf-8", "replace")
        except Exception as e:
            warn("House disclosure index %d failed: %s" % (y, e)); return None
        for m in re.findall(r"<Member>(.*?)</Member>", x, re.S):
            g = lambda k: (re.search(r"<%s>(.*?)</%s>" % (k, k), m, re.S) or [None, ""])[1].strip()
            if g("FilingType") != "P": continue
            name = " ".join(p for p in (g("Prefix"), g("First"), g("Last"), g("Suffix")) if p)
            fd = g("FilingDate"); fd = mdy(fd) if re.match(r"\d+/\d+/\d{4}", fd) else ""
            filings.append({"id": g("DocID"), "y": int(g("Year") or y), "who": name, "sd": g("StateDst"), "fd": fd})
    n = 0
    for f in sorted(filings, key=lambda f: f["fd"], reverse=True):
        if f["id"] in docs: docs[f["id"]].update({"who": f["who"], "sd": f["sd"], "fd": f["fd"]}); continue
        if n >= budget: break
        url = "https://disclosures-clerk.house.gov/public_disc/ptr-pdfs/%d/%s.pdf" % (f["y"], f["id"])
        rec = {"who": f["who"], "sd": f["sd"], "fd": f["fd"], "url": url}
        try:
            b = get(url, timeout=60); n += 1; time.sleep(0.3)
            text = "\n".join(p.extract_text() or "" for p in PdfReader(io.BytesIO(b)).pages)
            if len(text.strip()) < 50:
                rec.update(s="paper", r=[])                       # scanned paper filing: an image, nothing to read
            else:
                rows, marks = house_parse(text)
                rec.update(s="ok" if rows and len(rows) == marks else "partial" if rows else "unparsed", r=rows, m=marks)
        except urllib.error.HTTPError as e:
            if e.code == 404: rec.update(s="missing", r=[])
            else: continue
        except Exception as e:
            rec.update(s="error", r=[], e=str(e)[:80])
        docs[f["id"]] = rec
    return {"filings": len(filings), "fetched_now": n, "pending": sum(1 for f in filings if f["id"] not in docs)}


def senate(cache, budget):
    docs = cache.setdefault("senate", {})
    cj = http.cookiejar.CookieJar(); op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
    home = "https://efdsearch.senate.gov/search/home/"
    try:
        b = get(home, opener=op).decode("utf-8", "replace")
        tok = re.search(r'name="csrfmiddlewaretoken" value="([^"]+)"', b).group(1)
        # The site asks every visitor to confirm they know the prohibited uses of these reports (5 U.S.C. § 13107)
        get(home, opener=op, data=urllib.parse.urlencode({"prohibition_agreement": "1", "csrfmiddlewaretoken": tok}).encode(), headers={"Referer": home})
        csrf = next(c.value for c in cj if c.name == "csrftoken")
    except Exception as e:
        warn("Senate eFD session failed: %s" % e); return None
    since = (TODAY - dt.timedelta(days=400)).strftime("%m/%d/%Y")
    reports, start = [], 0
    while True:
        d = urllib.parse.urlencode({"draw": 1, "start": start, "length": 100, "report_types": "[11]", "filer_types": "[]",
                                    "submitted_start_date": since + " 00:00:00", "submitted_end_date": "", "candidate_state": "", "senator_state": "",
                                    "office_id": "", "first_name": "", "last_name": "", "order[0][column]": 4, "order[0][dir]": "desc"}).encode()
        try: j = json.loads(get("https://efdsearch.senate.gov/search/report/data/", opener=op, data=d,
                                headers={"Referer": "https://efdsearch.senate.gov/search/", "X-CSRFToken": csrf}))
        except Exception as e: warn("Senate eFD search failed: %s" % e); return None
        for r in j.get("data", []):
            m = re.search(r'href="([^"]+)"', r[3])
            if not m: continue
            who = re.sub(r"\s*\((Senator|Former Senator|Candidate)\)\s*$", "", html.unescape(r[2])).strip()
            amend = "Amendment" in r[3]
            reports.append({"id": m.group(1).strip("/").split("/")[-1], "url": "https://efdsearch.senate.gov" + m.group(1), "who": who, "fd": mdy(r[4]),
                            "paper": "/paper/" in m.group(1), "amend": amend})
        start += 100
        if start >= int(j.get("recordsFiltered") or 0) or start > 3000: break
        time.sleep(0.5)
    n = 0
    for f in sorted(reports, key=lambda f: f["fd"], reverse=True):
        if f["id"] in docs: continue
        rec = {"who": f["who"], "sd": "", "fd": f["fd"], "url": f["url"], "amend": f["amend"]}
        if f["paper"]: rec.update(s="paper", r=[]); docs[f["id"]] = rec; continue
        if n >= budget: break
        try:
            h = get(f["url"], opener=op).decode("utf-8", "replace"); n += 1; time.sleep(0.5)
        except Exception as e: continue
        body = re.search(r"<tbody>(.*?)</tbody>", h, re.S)
        rows = []
        for tr in re.findall(r"<tr>(.*?)</tr>", body.group(1) if body else "", re.S):
            td = re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)
            if len(td) < 8: continue
            clean = lambda s: html.unescape(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", s))).strip()
            tick = clean(td[3]); tick = "" if tick in ("--", "") else tick.upper().replace("/", ".")
            asset = re.sub(r"\s+", " ", html.unescape(re.sub(r"<div.*", "", td[4], flags=re.S).replace("<br>", " "))).strip()
            asset = clean(asset)
            ty = clean(td[6]); tt = "P" if ty.startswith("Purchase") else "SP" if "Partial" in ty else "S" if ty.startswith("Sale") else "E" if ty.startswith("Exchange") else ty[:12]
            lo, hi = amount(clean(td[7]))
            own = clean(td[2]); own = {"Self": "", "Spouse": "SP", "Joint": "JT", "Child": "DC", "Dependent Child": "DC"}.get(own, own[:12])
            at = clean(td[5]); atc = "ST" if at in ("Stock",) else "OP" if "Option" in at else at[:32]
            rows.append({"o": own, "tk": tick, "a": asset[:120], "at": atc, "tt": tt, "td": mdy(clean(td[1])), "nd": "", "lo": lo, "hi": hi,
                         "d": clean(td[8])[:160] if len(td) > 8 else ""})
        rec.update(s="ok" if rows else "unparsed", r=rows)
        docs[f["id"]] = rec
    return {"filings": len(reports), "fetched_now": n, "pending": sum(1 for f in reports if f["id"] not in docs and not f["paper"])}


PARSER = 2   # 2: Spouse/DC Over amounts, transaction line printed before the asset name near page breaks


def congress():
    old = load("congress.json") or {}
    if age_h(old) < 1: return
    cache = load("congress-docs.json") or {"house": {}, "senate": {}}
    if cache.get("parser") != PARSER:   # a better parser: read again the reports the old one couldn't fully read
        for ch in ("house", "senate"):
            cache[ch] = {k: v for k, v in cache.get(ch, {}).items() if v.get("s") in ("ok", "paper", "missing")}
        cache["parser"] = PARSER
    first = not cache.get("house")
    st = {}
    st["house"] = house(cache, 400 if first else 150)
    st["senate"] = senate(cache, 200 if first else 80)
    sym = listed()
    trades, cut = [], (TODAY - dt.timedelta(days=400)).isoformat()
    status = {}
    for ch, docs in (("H", cache["house"]), ("S", cache["senate"])):
        for did, d in docs.items():
            status[d.get("s", "?")] = status.get(d.get("s", "?"), 0) + 1
            for r in d.get("r", []):
                if r["td"] < cut: continue
                tk = r["tk"]
                ok = tk in sym
                trades.append([ch, d["who"], d.get("sd", ""), r["o"], tk if ok else "", r["a"], r["at"], r["tt"], r["td"], d.get("fd", ""),
                               r["lo"], r["hi"], r.get("d", ""), d["url"], tk if (tk and not ok) else "", bool(d.get("amend"))])
    trades.sort(key=lambda r: (r[9], r[8]), reverse=True)
    save("congress-docs.json", cache)
    if not trades: return warn("congress: no trades parsed, keeping the last file")
    paper = [[ch, d["who"], d.get("fd", ""), d["url"]] for ch, docs in (("H", cache["house"]), ("S", cache["senate"])) for d in docs.values()
             if d.get("s") in ("paper", "unparsed", "partial", "error") and d.get("fd", "") >= cut]
    save("congress.json", {"fetched_at": STAMP,
        "source": "Clerk of the US House (disclosures-clerk.house.gov) and US Senate eFD (efdsearch.senate.gov): STOCK Act periodic transaction reports",
        "cols": ["chamber", "member", "district", "owner", "ticker", "asset", "asset_type", "type", "traded", "filed", "amount_low", "amount_high",
                 "description", "document", "ticker_unlisted", "amendment"],
        "status": {"house": st["house"], "senate": st["senate"], "documents": status},
        "unread": sorted(paper, key=lambda r: r[2], reverse=True)[:300],
        "trades": trades})
    log("Congress ok: %d trades, documents %s, %s" % (len(trades), status, st))


# ───────────────────────────── TSA checkpoint numbers ─────────────────────────────
def tsa():
    old = load("tsa.json") or {}
    if age_h(old) < 6: return
    days = dict(old.get("d") or [])
    pages = ["https://www.tsa.gov/travel/passenger-volumes"]
    if len(days) < 1500: pages += ["https://www.tsa.gov/travel/passenger-volumes/%d" % y for y in range(2019, TODAY.year)]
    got = 0
    for u in pages:
        try: h = get(u).decode("utf-8", "replace")
        except Exception as e: warn("TSA %s failed: %s" % (u, e)); continue
        for d, n in re.findall(r"<td[^>]*>\s*(\d{1,2}/\d{1,2}/\d{4})\s*</td>\s*<td[^>]*>\s*([\d,]+)\s*</td>", h):
            days[mdy(d)] = int(n.replace(",", "")); got += 1
        time.sleep(0.5)
    if not got: return warn("TSA: nothing read, keeping the last file")
    rows = sorted(days.items())
    save("tsa.json", {"fetched_at": STAMP, "source": "TSA checkpoint travel numbers (tsa.gov/travel/passenger-volumes)", "d": rows})
    log("TSA ok: %d days, last %s" % (len(rows), rows[-1]))


if __name__ == "__main__":
    os.makedirs(os.path.join(OUT, "alt"), exist_ok=True)
    for feed in (attention, congress, tsa):
        t0 = time.time()
        try: feed()
        except Exception as e: warn("%s feed crashed: %s: %s" % (feed.__name__, type(e).__name__, e))
        log("%s took %.0fs" % (feed.__name__, time.time() - t0))
    st = load("status.json") or {}
    st.update({"fetched_at": STAMP, "warnings": WARN[:30]})
    save("status.json", st)
