#!/usr/bin/env python3
"""Sandy data job, Crowd Psychology (free, open sources only; no scraping against any platform's terms).

Run from .github/workflows/data-feeds.yml once per round, after altdata.py:  python .github/scripts/sentiment.py out
News: GDELT's raw 15-minute files are read every round (gdeltgkg.py) and each card is rebuilt hourly from them. Social:
each name's Bluesky posts refresh every REFRESH_H hours, a few names per round within a time budget, so one round never
holds up the others. A source that fails keeps the name's last good numbers and is reported, never filled in.

  sent/index.json        every covered name with its cycle label and headline numbers, source status, warnings
  sent/e/<ID>.json       one name's card: attention (Wikipedia, news, Bluesky) against a 90-day baseline, news and
                         social tone (positive and negative apart), bull/bear ratio, disagreement, dominant emotion,
                         narratives by share, cycle label with its reasons, sample sizes, example posts and headlines
  sent/hist/<ID>.json    one row per day per name (what the 90-day baselines are built from; Bluesky has no history API)
  sent/finbert-cache.json FinBERT scores by text hash, so a text is scored once
  sent/gkg/*.json        GDELT aggregates by day and name, the last 7 days' articles, files read (gdeltgkg.py)

Sources:
  GDELT Global Knowledge Graph 2.1 raw files (free, no key, no rate limit; the search API rate-limits GitHub's runners):
    articles naming each company (organization field) or carrying the stock-market theme, as a share of all articles,
    their tone (positive and negative word scores apart) and page titles.
  Bluesky (AT Protocol) app.bsky.feed.searchPosts: public posts. Logs in with an app password when the BSKY_HANDLE and
    BSKY_APP_PASSWORD secrets are set (the public endpoint is sometimes closed to anonymous search).
  Wikipedia page views: alt/wiki/<T>.json, written by altdata.py the same round.
Text pipeline (dedupe, bot / low-quality filter, FinBERT + Loughran-McDonald + VADER + finance slang): textpipe.py.
"""
import datetime as dt, json, math, os, re, sys, time, urllib.error, urllib.parse, urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import textpipe as tp
import gdeltgkg
import forums

OUT = sys.argv[1] if len(sys.argv) > 1 else "out"
REPO = os.environ.get("GITHUB_REPOSITORY", "Villalobos8/sandy-feeds")
UA = "SandyTerminal/1.0 (https://github.com/%s; personal non-commercial research)" % REPO
NOW = dt.datetime.now(dt.timezone.utc)
STAMP = NOW.strftime("%Y-%m-%dT%H:%M:%SZ")
TODAY = NOW.date().isoformat()
REFRESH_H = float(os.environ.get("SENT_REFRESH_H", "3"))
BUDGET_S = float(os.environ.get("SENT_BUDGET_S", "150"))
GKG_BUDGET_S = float(os.environ.get("SENT_GKG_BUDGET_S", "90"))
NEWS_H = float(os.environ.get("SENT_NEWS_H", "1"))     # cards are rebuilt hourly from the GDELT aggregates
GKG = {"days": {}, "recent": {}, "fetched_at": None, "status": {}}
FORUMS = {"biz": None, "subs": None}
MODEL_DIR = os.environ.get("FINBERT_DIR", os.path.expanduser("~/.cache/sandy-finbert"))
WARN = []

# Names always covered: the most discussed US stocks. Abnormal-attention movers from alt/attention.json are added each round.
CORE = ["NVDA", "AAPL", "MSFT", "AMZN", "GOOGL", "META", "TSLA", "AVGO", "AMD", "PLTR", "NFLX", "JPM", "COIN", "MSTR",
        "INTC", "MU", "ORCL", "LLY", "UNH", "BA", "SMCI", "GME"]
# Names for the news and social queries where the Wikipedia title is not what people write
ALIASES = {"GOOGL": ["Alphabet", "Google"], "GOOG": ["Alphabet", "Google"], "META": ["Meta Platforms", "Facebook"],
           "BRK.B": ["Berkshire Hathaway"], "MSTR": ["MicroStrategy", "Strategy Inc"], "GME": ["GameStop"],
           "SMCI": ["Supermicro", "Super Micro"], "LLY": ["Eli Lilly"], "UNH": ["UnitedHealth"], "BA": ["Boeing"],
           "JPM": ["JPMorgan"], "COIN": ["Coinbase"], "AVGO": ["Broadcom"], "MU": ["Micron"], "PLTR": ["Palantir"]}
TOPICS = {"_MARKET": {"label": "US STOCK MARKET", "news": "GDELT articles with the stock-market theme (ECON_STOCKMARKET)",
                      "bsky": ["stock market", "$SPY", "S&P 500"], "names": ["stock market", "Wall Street"]}}
TITLE_NAMES = {"GOOGL": ["Alphabet", "Google"], "META": ["Meta Platforms", "Meta", "Facebook"], "AMD": ["AMD", "Advanced Micro Devices"],
               "AMZN": ["Amazon", "AWS"], "JPM": ["JPMorgan", "JP Morgan"], "MSTR": ["MicroStrategy", "Michael Saylor"],
               "TSM": ["TSMC", "Taiwan Semiconductor"], "BRK.B": ["Berkshire Hathaway", "Berkshire", "Warren Buffett"], "GME": ["GameStop"],
               "SMCI": ["Supermicro", "Super Micro"], "LLY": ["Eli Lilly", "Lilly"], "UNH": ["UnitedHealth"], "MU": ["Micron"]}
# Organization names as GDELT's GKG writes them (lower case), when the Wikipedia title isn't enough
ORGS = {"GOOGL": ["alphabet", "google"], "GOOG": ["alphabet", "google"], "META": ["meta platforms", "meta", "facebook"],
        "AMD": ["advanced micro devices", "amd"], "JPM": ["jpmorgan", "jpmorgan chase", "jp morgan", "jpmorgan chase co"],
        "MSTR": ["microstrategy"], "SMCI": ["super micro computer", "supermicro"], "LLY": ["eli lilly", "eli lilly and company"],
        "UNH": ["unitedhealth", "unitedhealth group"], "BRK.B": ["berkshire hathaway"], "TSM": ["taiwan semiconductor manufacturing", "tsmc"],
        "MU": ["micron", "micron technology"], "AVGO": ["broadcom"], "BA": ["boeing"], "COIN": ["coinbase", "coinbase global"]}


def warn(m): WARN.append(str(m)); print("::warning::" + str(m), flush=True)
def log(m): print(m, flush=True)
def path(*n): return os.path.join(OUT, "sent", *n)


def load(p, d=None):
    try:
        with open(p) as f: return json.load(f)
    except Exception: return d


def save(p, obj):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p + ".tmp", "w") as f: json.dump(obj, f, separators=(",", ":"), ensure_ascii=False)
    os.replace(p + ".tmp", p)


def age_h(iso):
    try: return (NOW - dt.datetime.strptime(iso, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)).total_seconds() / 3600
    except Exception: return 1e9


def http(url, data=None, headers=None, timeout=45):
    h = {"User-Agent": UA}; h.update(headers or {})
    with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=h), timeout=timeout) as r:
        return r.read()


# ───────────────────────────── GDELT (raw GKG files, gdeltgkg.py) ─────────────────────────────
def zday(xs, keys, i, floor=0.25):
    """News has a weekly rhythm (finance coverage drops at weekends), so a day is compared with the same kind of day
    (weekday or weekend) of its 90-day baseline: 40 weekdays or 20 weekend days needed."""
    wk = lambda d: dt.date.fromisoformat(d).weekday() >= 5
    w = wk(keys[i])
    return tp.robust_z([x if wk(keys[k]) == w else None for k, x in enumerate(xs)], i, min_n=20 if w else 40, floor=floor)


def news_from_gkg(t, days, recent, keys):
    """Daily article share (per 10,000 articles GDELT read that day), average tone, positive and negative scores, and the
    last 7 days' articles of one name, from the GKG aggregates."""
    share, tone, pos, neg, n = {}, {}, {}, {}, {}
    for d in keys:
        day = days.get(d)
        if not day or day.get("_f", 0) < 4 or not day.get("_n"): continue
        a = day.get(t) or [0, 0, 0, 0, 0, 0]
        share[d] = a[0] / day["_n"] * 1e4; n[d] = a[0]
        if a[0]: tone[d] = a[1] / a[0]; pos[d] = a[2] / a[0]; neg[d] = a[3] / a[0]
    return share, tone, pos, neg, n, recent.get(t) or []


# ───────────────────────────── Bluesky ─────────────────────────────
BSKY_SESSION = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "sandy-bsky-session.json")   # never published


class Bsky:
    def __init__(self):
        self.handle = os.environ.get("BSKY_HANDLE", "").strip().lstrip("@")
        if self.handle and "." not in self.handle and "@" not in self.handle: self.handle += ".bsky.social"   # "name" → "name.bsky.social"
        self.pw = os.environ.get("BSKY_APP_PASSWORD", "").strip()
        self.pds = "https://bsky.social"
        self.jwt = None; self.mode = "public"; self.calls = 0; self.dead = ""
        if self.handle and self.pw: self.login()

    def login(self, refresh=True):
        s = load(BSKY_SESSION) or {}
        try:
            if refresh and s.get("refreshJwt") and age_h(s.get("at", "")) < 24 * 30:
                if age_h(s.get("at", "")) < 1.5: self.jwt = s["accessJwt"]; self.mode = "app password"; return
                self.pds = s.get("pds") or self.pds
                r = json.loads(http(self.pds + "/xrpc/com.atproto.server.refreshSession", data=b"",
                                    headers={"Authorization": "Bearer " + s["refreshJwt"]}))
            else:
                self.pds = self.find_pds()
                r = json.loads(http(self.pds + "/xrpc/com.atproto.server.createSession",
                                    data=json.dumps({"identifier": self.handle, "password": self.pw}).encode(),
                                    headers={"Content-Type": "application/json"}))
            self.jwt = r["accessJwt"]; self.mode = "app password"
            save(BSKY_SESSION, {"accessJwt": r["accessJwt"], "refreshJwt": r["refreshJwt"], "at": STAMP, "pds": self.pds})
        except Exception as e:
            if refresh and s: return self.login(refresh=False)
            warn("Bluesky login failed (%s): trying anonymous search" % str(e)[:80]); self.jwt = None; self.mode = "public"

    def find_pds(self):
        """The account's own server (accounts on a self-hosted or non-bsky.social PDS must log in there)."""
        if "@" in self.handle: return "https://bsky.social"          # an email: bsky.social accounts only
        try:
            did = json.loads(http("https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle?handle=" + urllib.parse.quote(self.handle)))["did"]
            doc = json.loads(http(("https://plc.directory/" + did) if did.startswith("did:plc:") else "https://%s/.well-known/did.json" % did.split(":", 2)[2]))
            for sv in doc.get("service", []):
                if sv.get("type") == "AtprotoPersonalDataServer": return sv["serviceEndpoint"].rstrip("/")
        except Exception as e:
            warn("Bluesky: could not resolve the handle %s (%s)" % ("(set)" if self.handle else "(empty)", str(e)[:80]))
        return "https://bsky.social"

    def search(self, q, since, pages=5):
        """Latest English posts matching q since `since`. Returns (posts, complete): complete when the window was exhausted."""
        posts, cursor = [], None
        for _ in range(pages):
            prm = {"q": q, "sort": "latest", "lang": "en", "limit": 100, "since": since}
            if cursor: prm["cursor"] = cursor
            base = (self.pds + "/xrpc/") if self.jwt else "https://public.api.bsky.app/xrpc/"
            u = base + "app.bsky.feed.searchPosts?" + urllib.parse.urlencode(prm)
            try:
                self.calls += 1
                r = json.loads(http(u, headers={"Authorization": "Bearer " + self.jwt} if self.jwt else {}))
            except urllib.error.HTTPError as e:
                if e.code in (400, 401) and self.jwt: self.login(); continue
                raise RuntimeError("Bluesky HTTP %d%s" % (e.code, " (anonymous search closed: set BSKY_HANDLE and BSKY_APP_PASSWORD)" if e.code == 403 and not self.jwt else ""))
            posts += r.get("posts", [])
            cursor = r.get("cursor")
            if not cursor or not r.get("posts"): return posts, True
            time.sleep(0.3)
        return posts, False


def post_item(p, query):
    a, rec = p.get("author") or {}, p.get("record") or {}
    rkey = p.get("uri", "").rsplit("/", 1)[-1]
    return {"text": rec.get("text") or "", "created": rec.get("createdAt") or p.get("indexedAt"),
            "author": a.get("did"), "handle": a.get("handle"), "author_created": a.get("createdAt"),
            "lang": (rec.get("langs") or ["en"])[0], "labels": [l.get("val") for l in (p.get("labels") or []) + (a.get("labels") or [])],
            "likes": p.get("likeCount") or 0, "reposts": p.get("repostCount") or 0, "replies": p.get("replyCount") or 0,
            "url": "https://bsky.app/profile/%s/post/%s" % (a.get("handle") or a.get("did"), rkey), "q": query}


# ───────────────────────────── universe ─────────────────────────────
def clean_name(title):
    n = re.sub(r"\s*\(.*?\)", "", (title or "").replace("_", " ")).strip()
    n = re.sub(r",?\s+(Inc\.?|Corporation|Corp\.?|Company|Co\.|Holdings|Group|plc|PLC|Ltd\.?|N\.V\.|S\.A\.|Incorporated)$", "", n)
    return re.sub(r"^The\s+", "", n).strip()


def universe():
    att = load(os.path.join(OUT, "alt", "attention.json")) or {}
    rows = {r[0]: r for r in att.get("rows", [])}
    sym = {}
    for s, n, ty in (load(os.path.join(OUT, "symbols.json")) or {}).get("rows", []):
        sym[s.split(":", 1)[1]] = (s.split(":", 1)[0], n)
    movers = [r[0] for r in att.get("rows", []) if (r[5] or 0) >= 2.5 and not r[10]][:8]
    prev = load(path("index.json")) or {}
    keep = [e["id"] for e in prev.get("entities", []) if e.get("kind") == "stock" and e.get("mover_until", "") >= TODAY]
    ents = {}
    for k, v in TOPICS.items():
        ents[k] = dict(v, id=k, kind="topic")
    for t in CORE + movers + keep:
        if t in ents: continue
        title = rows[t][1] if t in rows else None
        names = ALIASES.get(t) or ([clean_name(title)] if title else [clean_name(sym.get(t, ("", ""))[1])])
        names = [n for n in names if n]
        if not names: continue
        orgs = ORGS.get(t) or [n.lower() for n in names if len(n) >= 3]
        # In titles, the name as written (case-sensitive, whole word); one-word names under 4 letters are too ambiguous
        tnames = TITLE_NAMES.get(t) or [n for n in names if len(n) >= 4 or " " in n]
        ents[t] = {"id": t, "kind": "stock", "label": t, "names": names, "wiki": title, "orgs": orgs, "title_names": tnames,
                   "bsky": ["$" + t, names[0] + " stock"], "ex": sym.get(t, ("", ""))[0],
                   "mover_until": (NOW.date() + dt.timedelta(days=7)).isoformat() if t in movers else (prev_mover(prev, t))}
    return ents


def prev_mover(prev, t):
    for e in prev.get("entities", []):
        if e["id"] == t: return e.get("mover_until", "")
    return ""


# ───────────────────────────── one name ─────────────────────────────
def series(d, keys):
    return [d.get(k) for k in keys]


def day_keys(n=120):
    return [(NOW.date() - dt.timedelta(days=n - 1 - i)).isoformat() for i in range(n)]


def wiki_attention(t):
    w = load(os.path.join(OUT, "alt", "wiki", "%s.json" % t))
    if not w: return None
    xs = [None if v is None else math.log1p(v) for v in w["all"]]
    i = len(xs) - 1
    d0 = dt.date.fromisoformat(w["d0"])
    z = tp.robust_z(xs, i); z3 = max([tp.robust_z(xs, k) or -9 for k in (i - 1, i - 2, i - 3)])
    return {"z": None if z is None else round(z, 2), "z_prev3_max": None if z3 == -9 else round(z3, 2), "views": w["all"][i],
            "asof": (d0 + dt.timedelta(days=i)).isoformat(), "title": w["title"],
            "spark": w["all"][-90:]}


def cycle(att, prev3, soc, nws):
    """Cycle label from attention, one-sidedness and emotion; every label comes with the reasons it was given."""
    why = []
    if att is None: return "UNKNOWN", ["no attention measure available"]
    s = soc if soc and soc.get("n", 0) >= 20 else None
    src = "posts" if s else "headlines"
    a = s or (nws if nws and nws.get("n", 0) >= 20 else None)
    bf = (a["bull"] / (a["bull"] + a["bear"])) if a and a["bull"] + a["bear"] >= 10 else None
    emo = (s or {}).get("emotion") or (nws or {}).get("emotion")
    why.append("attention z %+.1f vs 90-day baseline" % att)
    if att < 1:
        if prev3 is not None and prev3 >= 2: return "FADING", why + ["attention was z %+.1f in the last 3 days and is back near normal" % prev3]
        return "QUIET", why + ["attention near its normal level"]
    if att >= 2 and bf is not None:
        if bf >= 0.7 and (a["disagreement"] or 1) < 0.8 and emo != "fear":
            return "CROWDED", why + ["%d%% of directional %s are bullish (disagreement %.2f)" % (round(bf * 100), src, a["disagreement"])] + (["dominant emotion: " + emo] if emo else [])
        if (bf <= 0.3 or a["neg_share"] >= 0.45) and emo in ("fear", "capitulation", "anger"):
            return "CAPITULATION", why + ["%d%% of directional %s are bearish, negative share %d%%" % (round((1 - bf) * 100), src, round(a["neg_share"] * 100)), "dominant emotion: " + emo]
    if prev3 is None or att > prev3:
        return "EMERGING", why + ["attention rising, crowd not yet one-sided" + ("" if bf is not None else " (too few directional posts to judge)")]
    return "ACTIVE", why + ["attention high but past its peak and mixed"]


def one(ent, bs, scorer, sources):
    t = ent["id"]; old = load(path("e", t + ".json")) or {}
    hist = load(path("hist", t + ".json")) or {"days": {}}
    out = {"id": t, "kind": ent["kind"], "label": ent.get("label", t), "names": ent.get("names"), "fetched_at": STAMP, "warnings": []}
    keys = day_keys()

    # News (GDELT GKG aggregates, updated every round by gdeltgkg.update)
    nws = None
    share, tone, pos, neg, nday, arts = news_from_gkg(t, GKG["days"], GKG["recent"], keys)
    if share:
        # log(share + 0.5) and a 0.25 floor: a name with almost no coverage can't post a huge z on two articles.
        # A day's tone needs 5 articles.
        sh = [None if share.get(d) is None else math.log(share[d] + 0.5) for d in keys]
        tn = [tone.get(d) if nday.get(d, 0) >= 5 else None for d in keys]
        i = len(keys) - 1
        z = zday(sh, keys, i); zt = zday(tn, keys, i, floor=0.1)
        z3 = [zday(sh, keys, k) for k in (i - 1, i - 2, i - 3)]
        for d in keys[-3:]:
            if d in share: hist["days"].setdefault(d, {}).update({"news_n": nday[d], "news_share": round(share[d], 3), "news_tone": None if tone.get(d) is None else round(tone[d], 3)})
        cut2 = (NOW - dt.timedelta(days=2)).strftime("%Y%m%d%H%M"); cut3 = (NOW - dt.timedelta(days=3)).strftime("%Y%m%d%H%M")
        # Headlines that name the company in the title say something about it; one that names it in passing (the
        # article is about something else) would only add noise to tone, stance and narratives. Fall back to all
        # when fewer than 20 titles name it (and for the market, matched by theme).
        named = [r for r in arts if r[2] and len(r) > 6 and r[6]]
        hsrc = named if len(named) >= 20 or (named and ent["kind"] == "stock" and len(named) >= len(arts) / 3) else [r for r in arts if r[2]]
        heads = [{"text": r[2], "created": r[0], "url": r[1], "gtone": r[3]} for r in hsrc]
        heads, dd = tp.dedupe(heads)
        scorer.score(heads, social=False)
        recent = [h for h in heads if h["created"] >= cut2]
        older = [h for h in heads if h["created"] < cut2]
        agg, agg_prev = tp.aggregate(recent), tp.aggregate(older)
        a3 = [r for r in arts if r[0] >= cut3]
        bins = {}
        for r in a3: b_ = max(-10, min(10, int(round(r[3])))); bins[b_] = bins.get(b_, 0) + 1
        tot = len(a3)
        mean3 = sum(r[3] for r in a3) / tot if tot else None
        def ex(rev):
            pool = [r for r in a3 if r[2] and len(r) > 6 and r[6]] or [r for r in a3 if r[2]]
            xs = sorted(pool, key=lambda r: r[3], reverse=rev)
            seen, outx = set(), []
            for r in xs:
                k = tp.norm(r[2])
                if k in seen: continue
                seen.add(k); outx.append({"title": r[2], "url": r[1], "bin": round(r[3], 1)})
                if len(outx) == 3: break
            return outx
        nws = agg if agg.get("n") else None
        out["news"] = {
            "source": "GDELT GKG", "z": None if z is None else round(z, 2),
            "z_prev3_max": max([round(x, 2) for x in z3 if x is not None], default=None),
            "baseline_days": sum(1 for x in sh[-97:-7] if x is not None),
            "share_today": None if share.get(TODAY) is None else round(share[TODAY], 2), "articles_today": nday.get(TODAY, 0),
            "tone_today": None if tone.get(TODAY) is None else round(tone[TODAY], 2), "tone_z": None if zt is None else round(zt, 2),
            "pos_score_today": None if pos.get(TODAY) is None else round(pos[TODAY], 2), "neg_score_today": None if neg.get(TODAY) is None else round(neg[TODAY], 2),
            "spark_share": [None if share.get(d) is None else round(share[d], 2) for d in keys[-90:]],
            "spark_tone": [None if tone.get(d) is None else round(tone[d], 2) for d in keys[-90:]],
            "tonechart": [{"bin": k, "n": bins.get(k, 0)} for k in range(-10, 11)], "tonechart_n": tot,
            "tone_mean_3d": None if mean3 is None else round(mean3, 2),
            "tone_pos_share": round(sum(1 for r in a3 if r[3] >= 2) / tot, 3) if tot else None,
            "tone_neg_share": round(sum(1 for r in a3 if r[3] <= -2) / tot, 3) if tot else None,
            "tone_sd": round((sum((r[3] - mean3) ** 2 for r in a3) / tot) ** 0.5, 2) if tot else None,
            "headlines": {"n": len(recent), "dedupe": dd, "named_in_title": hsrc is named, "prev_n": len(older), **{k: agg.get(k) for k in ("pos_share", "neg_share", "bull", "bear", "bull_bear", "disagreement", "emotion", "emotions")}},
            "narratives": {k: {"now": v[1], "n": v[0], "prev": (agg_prev.get("narratives", {}).get(k) or [0, 0])[1]} for k, v in list(agg.get("narratives", {}).items())[:8]},
            "terms": tp.terms([h["text"] for h in recent], exclude=sum((n.lower().split() for n in ent.get("names") or []), [])),
            "examples_pos": ex(True), "examples_neg": ex(False),
            "query": ent.get("news") or ("GDELT articles naming the organization " + " / ".join('"%s"' % o for o in ent.get("orgs") or []))}
        out["news_at"] = GKG["fetched_at"]
    else:
        out["warnings"].append("news: no GDELT articles read yet")

    # Social (Bluesky), when due
    soc = None; fresh_soc = False
    social_due = age_h(old.get("social_at") or "") >= REFRESH_H
    if not social_due or bs is None or bs.dead:
        if old.get("social"):
            out["social"] = dict(old["social"]); out["social"].pop("stale_since", None)
            if age_h(old.get("social_at") or "") > 2 * REFRESH_H: out["social"]["stale_since"] = old.get("social_at")
            soc = out["social"]
        if social_due and bs is not None and bs.dead: out["warnings"].append("social: " + bs.dead)
    else:
        try:
            since = (NOW - dt.timedelta(days=3)).strftime("%Y-%m-%dT%H:%M:%SZ")
            raw, complete = [], True
            for q in ent["bsky"]:
                ps, c = bs.search(q, since)
                raw += [post_item(p, q) for p in ps]; complete = complete and c
            sources["bluesky"]["ok"] += 1
            # Daily counts of unique posts (attention). Only a fully read window counts toward the baseline.
            uniq = {}
            for p in raw: uniq.setdefault(p["url"], p)
            cnt = {}
            for p in uniq.values():
                d = (p["created"] or "")[:10]; cnt[d] = cnt.get(d, 0) + 1
            for d in keys[-3:-1]:                                  # whole days only (today is still running)
                hist["days"].setdefault(d, {}).update({"bsky_n": cnt.get(d, 0), "bsky_complete": complete})
            kept, dd = tp.dedupe(list(uniq.values()))
            kept, drop = tp.quality(kept, now=NOW.timestamp())
            scorer.score(kept, social=True)
            agg = tp.aggregate(kept)
            soc = agg
            bn = [(hist["days"].get(d) or {}).get("bsky_n") if (hist["days"].get(d) or {}).get("bsky_complete") else None for d in keys]
            bl = [None if x is None else math.log1p(x) for x in bn]
            zi = len(keys) - 2
            zs = tp.robust_z(bl, zi, min_n=30)
            nb = sum(1 for x in bn[-92:-8] if x is not None)
            def pick(st, k=3):
                xs = sorted([p for p in kept if p["stance"] == st], key=lambda p: -(p["likes"] + 2 * p["reposts"] + p["replies"]))[:k]
                return [{"text": p["text"][:280], "handle": p["handle"], "url": p["url"], "created": p["created"], "likes": p["likes"],
                         "reposts": p["reposts"], "tone": p["tone"], "pos": p["pos"], "neg": p["neg"], "emo": p["emo"]} for p in xs]
            out["social"] = {"source": "Bluesky", "auth": bs.mode, "window_h": 72, "raw": len(raw), "unique": len(uniq), "complete": complete,
                             "dedupe": dd, "filtered": drop, "n": agg.get("n", 0),
                             "per_day": [[d, cnt.get(d, 0)] for d in keys[-4:]],
                             "z": None if zs is None else round(zs, 2), "baseline_days": nb,
                             **{k: agg.get(k) for k in ("pos_share", "neg_share", "pos_mean", "neg_mean", "bull", "bear", "bull_bear",
                                                        "disagreement", "emotion", "emotions", "emotion_hits")},
                             "narratives": {k: {"now": v[1], "n": v[0]} for k, v in list(agg.get("narratives", {}).items())[:8]},
                             "terms": tp.terms([p["text"] for p in kept], exclude=sum((n.lower().split() for n in ent.get("names") or []), [t.lower()])),
                             "examples_bull": pick(1), "examples_bear": pick(-1), "queries": ent["bsky"]}
            fresh_soc = True
            if agg.get("n", 0):
                hist["days"].setdefault(TODAY, {}).update({"pos": agg["pos_share"], "neg": agg["neg_share"], "bull": agg["bull"], "bear": agg["bear"], "n": agg["n"]})
        except Exception as e:
            sources["bluesky"]["fail"] += 1
            if "HTTP 403" in str(e) or "HTTP 401" in str(e): bs.dead = str(e)[:160]   # closed to us: don't ask again this round
            out["warnings"].append("social: " + str(e)[:160])
            if old.get("social"):
                out["social"] = dict(old["social"]); soc = out["social"]
                if age_h(old.get("social_at") or "") > 2 * REFRESH_H: out["social"]["stale_since"] = old.get("social_at")
    out["social_at"] = STAMP if fresh_soc else old.get("social_at")

    # /biz/ (4chan's read-only API) and newsletters (RSS): scores only, see forums.py
    bz = None
    if FORUMS["biz"]:
        items, bshare, bex = forums.biz_for(FORUMS["biz"], t, keys)
        agg = tp.aggregate(items)
        bl = [None if bshare.get(d) is None else math.log(bshare[d] + 0.5) for d in keys]
        zb = tp.robust_z(bl, len(keys) - 2, min_n=30, floor=0.25)
        out["biz"] = {"source": "4chan /biz/", "window_h": 72, "n": agg.get("n", 0), "z": None if zb is None else round(zb, 2),
                      "baseline_days": sum(1 for x in bl[-92:-8] if x is not None),
                      "per_day": [[d, (FORUMS["biz"]["days"].get(d) or {}).get(t, 0)] for d in keys[-4:]],
                      **{k: agg.get(k) for k in ("pos_share", "neg_share", "pos_mean", "neg_mean", "bull", "bear", "bull_bear", "disagreement", "emotion", "emotions", "emotion_hits")},
                      "narratives": {k: {"now": v[1], "n": v[0]} for k, v in list(agg.get("narratives", {}).items())[:8]},
                      "examples": bex, "fetched_at": FORUMS["biz"].get("fetched_at")}
        if agg.get("n"): bz = agg
    if FORUMS["subs"]:
        its = forums.subs_for(FORUMS["subs"], t)
        n7 = [x for x in its if x["time"] >= (NOW - dt.timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")]
        dirn = [x for x in its if x["stance"]]
        bull = sum(1 for x in dirn if x["stance"] > 0); bear = len(dirn) - bull
        a_ = (bull - bear) / (bull + bear) if dirn else 0
        out["subs"] = {"source": "Newsletters (RSS)", "window_d": 14, "n": len(its), "n7": len(n7),
                       "feeds": len({x["feed"] for x in its}),
                       "pos_share": round(sum(1 for x in its if x["tone"] > 0.25) / len(its), 3) if its else None,
                       "neg_share": round(sum(1 for x in its if x["tone"] < -0.25) / len(its), 3) if its else None,
                       "bull": bull, "bear": bear, "bull_bear": round((bull + 1) / (bear + 1), 2) if its else None,
                       "disagreement": round(math.sqrt(max(0, 1 - a_ * a_)), 3) if dirn else None,
                       "items": its[:8], "fetched_at": FORUMS["subs"].get("fetched_at")}

    # Wikipedia
    wk = wiki_attention(t) if ent["kind"] == "stock" else None
    if wk: out["wiki"] = wk

    # Attention composite (median of the available z-scores) and cycle
    zs = [x for x in [(wk or {}).get("z"), (out.get("news") or {}).get("z"), (out.get("social") or {}).get("z")] if x is not None]
    p3 = [x for x in [(wk or {}).get("z_prev3_max"), (out.get("news") or {}).get("z_prev3_max")] if x is not None]
    att = sorted(zs)[len(zs) // 2] if len(zs) % 2 else (sum(sorted(zs)[len(zs) // 2 - 1: len(zs) // 2 + 1]) / 2 if zs else None)
    out["attention"] = {"z": None if att is None else round(att, 2), "parts": len(zs), "prev3_max": max(p3) if p3 else None}
    # The crowd's side of the cycle: Bluesky when it has 20 posts, else /biz/, else headlines
    lab, why = cycle(att, out["attention"]["prev3_max"], soc if soc and soc.get("n", 0) >= 20 else (bz if bz and bz.get("n", 0) >= 20 else soc), nws)
    out["cycle"] = {"label": lab, "why": why}
    hist["days"] = {d: v for d, v in sorted(hist["days"].items())[-400:]}
    save(path("hist", t + ".json"), hist)
    save(path("e", t + ".json"), out)
    return out


def main():
    os.makedirs(path("e"), exist_ok=True)
    idx = load(path("index.json")) or {}
    ents = universe()
    prev = {e["id"]: e for e in idx.get("entities", [])}
    # GDELT raw files: every round (cheap: a few 3 MB files), the 90-day baseline filled in by backfill
    try: GKG["status"] = gdeltgkg.update(OUT, list(ents.values()), UA, now=NOW, budget_s=GKG_BUDGET_S, log=log)
    except Exception as e: warn("GDELT GKG update failed: %s: %s" % (type(e).__name__, e)); GKG["status"] = {"error": str(e)[:120]}
    GKG["days"] = load(path("gkg", "days.json")) or {}; GKG["recent"] = load(path("gkg", "recent.json")) or {}
    GKG["fetched_at"] = (load(path("gkg", "state.json")) or {}).get("fetched_at")
    # /biz/ every 20 minutes, newsletters every 3 hours (forums.py); each keeps its last state when it fails
    fscorer = None
    for k, fn in (("biz", forums.biz), ("subs", forums.subs)):
        try:
            due_f = age_h((load(path(k, "state.json")) or {}).get("fetched_at") or "") >= (forums.BIZ_EVERY_MIN / 60 if k == "biz" else forums.SUBS_EVERY_H)
            if due_f and fscorer is None: fscorer = tp.Scorer(tp.ensure_finbert(MODEL_DIR), cache_path=path("finbert-cache.json"))
            st_, err = fn(OUT, list(ents.values()), UA, fscorer, tp, NOW, log=log) if due_f else (load(path(k, "state.json")), None)
            FORUMS[k] = st_
            if err: warn("%s: %s" % (k, err))
        except Exception as e:
            warn("%s failed: %s: %s" % (k, type(e).__name__, e)); FORUMS[k] = load(path(k, "state.json"))
    if fscorer: fscorer.save_cache()
    # A card is rebuilt when its news side is older than NEWS_H or its social side older than REFRESH_H; oldest first
    oldest = lambda i: min((prev.get(i) or {}).get("updated") or "", (prev.get(i) or {}).get("social_at") or "")
    due = sorted([e for e in ents.values() if age_h((prev.get(e["id"]) or {}).get("updated") or "") >= NEWS_H
                  or age_h((prev.get(e["id"]) or {}).get("social_at") or "") >= REFRESH_H], key=lambda e: oldest(e["id"]))
    sources = {"gdelt": GKG["status"], "bluesky": {"ok": 0, "fail": 0},
               "biz": (FORUMS["biz"] or {}).get("last_run"), "newsletters": (FORUMS["subs"] or {}).get("last_run")}
    if not due:
        log("Sentiment: nothing due (%d names)" % len(ents)); return
    model = tp.ensure_finbert(MODEL_DIR)
    scorer = tp.Scorer(model, cache_path=path("finbert-cache.json"))
    try: bs = Bsky()
    except Exception as e: bs = None; warn("Bluesky unavailable: %s" % e)
    t0, done = time.time(), []
    rows = {e["id"]: e for e in idx.get("entities", []) if e["id"] in ents}
    for ent in due:
        if time.time() - t0 > BUDGET_S: break
        try:
            o = one(ent, bs, scorer, sources)
        except Exception as e:
            warn("sentiment %s crashed: %s: %s" % (ent["id"], type(e).__name__, e)); continue
        done.append(ent["id"])
        s, n = o.get("social") or {}, o.get("news") or {}
        rows[ent["id"]] = {"id": ent["id"], "kind": ent["kind"], "label": o["label"], "names": ent.get("names"),
                           "updated": STAMP, "news_at": o.get("news_at"), "social_at": o.get("social_at"), "mover_until": ent.get("mover_until", ""),
                           "cycle": o["cycle"]["label"], "att_z": o["attention"]["z"], "news_z": n.get("z"), "wiki_z": (o.get("wiki") or {}).get("z"),
                           "social_z": s.get("z"), "posts": s.get("n"), "headlines": (n.get("headlines") or {}).get("n"),
                           "pos": s.get("pos_share"), "neg": s.get("neg_share"), "bull_bear": s.get("bull_bear"),
                           "disagreement": s.get("disagreement"), "emotion": s.get("emotion") or (n.get("headlines") or {}).get("emotion"),
                           "tone_today": n.get("tone_today"), "biz": (o.get("biz") or {}).get("n"), "subs": (o.get("subs") or {}).get("n7"),
                           "warnings": len(o["warnings"])}
        for w in o["warnings"]: warn("%s %s" % (ent["id"], w))
    scorer.save_cache()
    order = {"_MARKET": -1}
    ent_rows = sorted(rows.values(), key=lambda r: (order.get(r["id"], 0), -(r.get("att_z") or -9)))
    save(path("index.json"), {
        "fetched_at": STAMP, "engine": scorer.engine, "refresh_h": REFRESH_H,
        "bluesky_auth": bs.mode if bs else "unavailable",
        "sources": {"news": "GDELT Global Knowledge Graph 2.1 raw files (data.gdeltproject.org), English-language sources",
                    "social": "Bluesky public posts (app.bsky.feed.searchPosts)",
                    "attention": "Wikimedia page views (alt/wiki), GDELT article share, Bluesky post counts",
                    "biz": "4chan /biz/ through 4chan's read-only JSON API (boards.4chan.org/biz/)",
                    "newsletters": "Finance newsletters' public RSS feeds: " + ", ".join(forums.FEEDS)},
        "round": {"done": done, "due": len(due), "seconds": round(time.time() - t0), "status": sources, "scored_now": scorer.scored_now},
        "entities": ent_rows, "warnings": WARN[:30]})
    log("Sentiment ok: %d of %d due names in %.0fs (%s), engine %s, FinBERT scored %d new texts"
        % (len(done), len(due), time.time() - t0, sources, scorer.engine, scorer.scored_now))


if __name__ == "__main__":
    main()
