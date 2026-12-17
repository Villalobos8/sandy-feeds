#!/usr/bin/env python3
"""GDELT Global Knowledge Graph (GKG 2.1) raw files → daily news attention and tone per covered name.

GDELT's search API (DOC 2.0) allows one request every 5 seconds per address and mostly answers GitHub's shared runner
addresses with 429, so the data job reads GDELT's raw files instead: one zipped file every 15 minutes
(data.gdeltproject.org/gdeltv2/<YYYYMMDDHHMMSS>.gkg.csv.zip, ~3 MB, English-language sources, free, no key, no rate
limit). Every article in it carries the organizations it names, its themes, its tone (overall, positive score and
negative score kept apart) and its page title.

Each round: the new 15-minute files (newest first, up to NEW_CAP), then older ones for the baseline (one file per hour
going back BACKFILL_DAYS, 48 a round, so the 90-day baseline fills in about 8 hours and then stays filled). A day's numbers
are shares and averages, so a day read from hourly files and a day read in full compare.

  sent/gkg/days.json    {day: {"_n": articles read, "_f": files read, ID: [n, tone_sum, pos_sum, neg_sum, n_pos, n_neg]}}
  sent/gkg/recent.json  {ID: [[time, url, title, tone, pos, neg, title names it], …]} last 7 days, newest first,
                        ≤ 100 per name and day
  sent/gkg/state.json   files read (so none is read twice)
"""
import datetime as dt, html, io, json, os, re, time, urllib.request, zipfile

BASE = "http://data.gdeltproject.org/gdeltv2/"
NEW_CAP = 6
BACKFILL_PER_ROUND = int(os.environ.get("GKG_BACKFILL", "48"))   # ~0.3 s a file on a runner: 98 days fill in ~8 hours
BACKFILL_DAYS = 98
PER_DAY = 100            # articles kept per name and day for headlines (those naming it in the title first)
TITLE_RE = re.compile(r"<PAGE_TITLE>(.*?)</PAGE_TITLE>", re.S)
MARKET_THEMES = ("ECON_STOCKMARKET",)
CORP = set("inc incorporated corp corporation co company companies group holdings holding plc ltd limited llc lp sa nv ag se "
           "technologies technology platforms international intl the class shares stock".split())


def _get(url, ua, timeout=90):
    for i in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": ua}), timeout=timeout) as r: return r.read()
        except urllib.error.HTTPError as e:
            if e.code == 404: return None
            if i == 2: raise
        except Exception:
            if i == 2: raise
        time.sleep(2 + 3 * i)


def _load(p, d):
    try:
        with open(p) as f: return json.load(f)
    except Exception: return d


def _save(p, obj):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p + ".tmp", "w") as f: json.dump(obj, f, separators=(",", ":"), ensure_ascii=False)
    os.replace(p + ".tmp", p)


class Matcher:
    """Article → covered IDs, by the organizations GDELT found in it (lower case: "nvidia" matches "nvidia" and "nvidia
    corp", not "ball state university" for "ball") or by the company's name as a word in the page title. GDELT's tagger
    misses some of the best-known companies (Amazon, Apple and Tesla are also a river, a fruit and a person), so the title
    catches what the organization field misses."""
    def __init__(self, ents):
        self.by = {}
        for e in ents:
            for n in e.get("orgs") or []:
                self.by.setdefault(n.lower(), set()).add(e["id"])
        self.tmap = {}
        for e in ents:
            for n in e.get("title_names") or []: self.tmap.setdefault(n, set()).add(e["id"])
        # One pattern for every name (longest first), so each title is scanned once whatever the number of companies
        alts = "|".join(re.escape(n) for n in sorted(self.tmap, key=len, reverse=True))
        self.tre = re.compile(r"(?<![\w$])(%s)(?!\w)" % alts) if alts else None

    def title_ids(self, title):
        if not title or not self.tre: return set()
        out = set()
        for m in self.tre.findall(title): out |= self.tmap[m]
        return out

    def ids(self, orgs):
        out = set()
        for o in orgs:
            if o in self.by: out |= self.by[o]; continue
            w = o.split(" ")
            # "nvidia corp", "apple inc": the name plus corporate words only ("ball state university" is not Ball Corp)
            for k in range(len(w) - 1, 0, -1):
                if all(x in CORP for x in w[k:]) and " ".join(w[:k]) in self.by: out |= self.by[" ".join(w[:k])]; break
        return out


def parse(raw, matcher, has_market):
    """One zipped GKG file → (total articles, {ID: [n, tone, pos, neg, npos, nneg]}, [(ID, row)])."""
    z = zipfile.ZipFile(io.BytesIO(raw))
    text = z.read(z.namelist()[0]).decode("utf-8", "replace")
    total, agg, rows = 0, {}, []
    for line in text.split("\n"):
        f = line.split("\t")
        if len(f) < 27: continue
        total += 1
        orgs = set()
        for o in (f[13] or f[14]).split(";"):          # V1 organizations are lower case; V2 adds ",offset"
            o = o.split(",", 1)[0].strip().lower()
            if o: orgs.add(o)
        m = TITLE_RE.search(f[26]); title = html.unescape(m.group(1).strip()) if m else ""
        tid = matcher.title_ids(title)
        ids = matcher.ids(orgs) | tid
        if has_market and any(t in f[7] for t in MARKET_THEMES): ids.add("_MARKET")
        if not ids: continue
        try:
            tv = f[15].split(","); tone, pos, neg = float(tv[0]), float(tv[1]), float(tv[2])
        except Exception: continue
        for i in ids:
            a = agg.setdefault(i, [0, 0.0, 0.0, 0.0, 0, 0])
            a[0] += 1; a[1] += tone; a[2] += pos; a[3] += neg; a[4] += tone >= 2; a[5] += tone <= -2
            # last field: 1 when the title names the company (an article that only mentions it in passing has 0)
            rows.append((i, [f[1][:12], f[4], title[:300], round(tone, 2), round(pos, 2), round(neg, 2), 1 if i in tid else 0]))
    return total, agg, rows


def _stamp(t): return t.strftime("%Y%m%d%H%M%S")


def update(out_dir, ents, ua, now=None, budget_s=120, log=print):
    """Read new and backfill GKG files within budget_s seconds. Returns a status dict."""
    now = now or dt.datetime.now(dt.timezone.utc)
    p = lambda n: os.path.join(out_dir, "sent", "gkg", n)
    days, recent, st = _load(p("days.json"), {}), _load(p("recent.json"), {}), _load(p("state.json"), {})
    matcher = Matcher([e for e in ents if e["kind"] == "stock"])
    has_market = any(e["id"] == "_MARKET" for e in ents)
    sig = sorted([(e["id"], tuple(e.get("orgs") or ())) for e in ents])
    if st.get("sig") != json.dumps(sig):          # the covered names changed: names new since then have no history yet
        st["names_since"] = {e["id"]: st.get("names_since", {}).get(e["id"]) or now.strftime("%Y-%m-%d") for e in ents}
        st["sig"] = json.dumps(sig)
    done = set(st.get("done", []))
    t0, read, failed = time.time(), [], []
    # Newest files: lastupdate.txt names the latest; walk back 15 minutes at a time over what isn't read yet
    try:
        lu = (_get(BASE + "lastupdate.txt", ua, 30) or b"").decode()
        m = re.search(r"/(\d{14})\.gkg\.csv\.zip", lu)
        latest = dt.datetime.strptime(m.group(1), "%Y%m%d%H%M%S").replace(tzinfo=dt.timezone.utc) if m else None
    except Exception as e:
        latest = None; failed.append("lastupdate: %s" % str(e)[:60])
    queue = []
    if latest:
        t = latest
        while len(queue) < NEW_CAP and t > latest - dt.timedelta(hours=6):
            if _stamp(t) not in done: queue.append(t)
            t -= dt.timedelta(minutes=15)
        # Backfill: one file per hour (on the hour), newest missing hour first, back BACKFILL_DAYS
        hours = {x[:10] for x in done}
        t = latest.replace(minute=0) - dt.timedelta(hours=1); k = 0
        while k < BACKFILL_PER_ROUND and t > latest - dt.timedelta(days=BACKFILL_DAYS):
            if _stamp(t)[:10] not in hours: queue.append(t); k += 1
            t -= dt.timedelta(hours=1)
    tg = tp_ = 0.0
    for t in queue:
        if time.time() - t0 > budget_s: break
        s = _stamp(t)
        try:
            a0 = time.time(); raw = _get(BASE + s + ".gkg.csv.zip", ua); tg += time.time() - a0
            if raw is None: done.add(s); continue                   # GDELT sometimes skips a slot
            a0 = time.time(); total, agg, rows = parse(raw, matcher, has_market); tp_ += time.time() - a0
            if len(read) % 250 == 249: log("GKG: %d files, %.0fs downloading, %.0fs parsing" % (len(read) + 1, tg, tp_))
        except Exception as e:
            failed.append("%s: %s" % (s, str(e)[:60])); continue
        d = "%s-%s-%s" % (s[:4], s[4:6], s[6:8])
        day = days.setdefault(d, {"_n": 0, "_f": 0})
        day["_n"] += total; day["_f"] += 1
        for i, a in agg.items():
            x = day.setdefault(i, [0, 0.0, 0.0, 0.0, 0, 0])
            for j in range(6): x[j] = round(x[j] + a[j], 2) if j in (1, 2, 3) else x[j] + a[j]
        if t > now - dt.timedelta(days=7):
            for i, r in rows: recent.setdefault(i, []).append(r)
        done.add(s); read.append(s)
    # Trim: days older than the backfill window, recent rows older than 7 days, file list older than the window
    cut = (now - dt.timedelta(days=BACKFILL_DAYS + 2)).strftime("%Y-%m-%d")
    days = {d: v for d, v in days.items() if d >= cut}
    rc = (now - dt.timedelta(days=7)).strftime("%Y%m%d%H%M")
    for i in list(recent):
        seen, keep, per_day = set(), [], {}
        for r in sorted(recent[i], key=lambda r: (r[6] if len(r) > 6 else 0, r[0]), reverse=True):   # title matches first
            if r[0] < rc or r[1] in seen: continue
            if per_day.get(r[0][:8], 0) >= PER_DAY: continue
            seen.add(r[1]); keep.append(r); per_day[r[0][:8]] = per_day.get(r[0][:8], 0) + 1
        recent[i] = sorted(keep, key=lambda r: r[0], reverse=True)
        if not keep: recent.pop(i)
    cutf = (now - dt.timedelta(days=BACKFILL_DAYS + 2)).strftime("%Y%m%d%H%M%S")
    st["done"] = sorted(x for x in done if x >= cutf)
    st["fetched_at"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    st["last_file"] = max(st["done"]) if st["done"] else None
    _save(p("days.json"), days); _save(p("recent.json"), recent); _save(p("state.json"), st)
    full = sorted(d for d, v in days.items() if v.get("_f", 0) >= 12)
    res = {"read": len(read), "queued": len(queue), "failed": failed[:5], "seconds": round(time.time() - t0), "download_s": round(tg), "parse_s": round(tp_),
           "days_with_data": len(full), "first_day": full[0] if full else None, "last_file": st["last_file"]}
    log("GKG: read %d files in %ds (%d days with ≥ 12 files, from %s), failures %s" % (len(read), res["seconds"], len(full), res["first_day"], failed[:3]))
    return res
