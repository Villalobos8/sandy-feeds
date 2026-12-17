#!/usr/bin/env python3
"""Two more crowd voices for Crowd Psychology, through official read-only channels only:

  /biz/      4chan's business and finance board, read through 4chan's read-only JSON API (a.4cdn.org), following its
             rules: at most one request a second, a thread re-read only when it changed (If-Modified-Since), the source
             named and linked wherever its numbers show. Its terms forbid re-hosting the board, so the job keeps no
             post text: each post that names a covered company is scored when read and only the scores are kept, plus
             a few short excerpts with links as examples. Retail, anonymous, crypto-heavy and rough: read it as the
             loudest end of the retail crowd.
  Newsletters  finance and markets newsletters on Substack (and the same platform on custom domains), read through
             their public RSS feeds every 3 hours. Analysts and writers rather than the crowd: the "expert" voice.
             Kept: title, link, date and the scores of the sentences that name each company, never the article text.

Both run their texts through textpipe (dedupe, quality filter, FinBERT + lexicons).

  sent/biz/state.json    threads seen, scored posts of the last 72 hours (no text), daily mention counts, examples
  sent/subs/state.json   feeds and their status, items of the last 14 days (title, link, scores; no text)
"""
import datetime as dt, email.utils, html, json, os, re, time, urllib.error, urllib.request
import xml.etree.ElementTree as ET

BIZ = "https://a.4cdn.org/biz/"
BIZ_LINK = "https://boards.4chan.org/biz/thread/%d#p%d"
BIZ_THREADS_PER_RUN = int(os.environ.get("BIZ_THREADS", "60"))
BIZ_EVERY_MIN = 20
SUBS_EVERY_H = 3
# Finance and markets newsletters on Substack with their own domains. Feeds on *.substack.com answer 403 to GitHub
# runners, so only custom-domain feeds are listed (checked 2026-12-06). A feed that fails is
# reported in sent/subs/state.json and skipped; nothing else depends on any one of them.
FEEDS = {
    "Net Interest": "https://www.netinterest.co/feed",
    "Apricitas Economics": "https://www.apricitas.io/feed",
    "The Diff": "https://www.thediff.co/feed",
    "Citrini Research": "https://www.citriniresearch.com/feed",
    "Noahpinion": "https://www.noahpinion.blog/feed",
    "TKer": "https://www.tker.co/feed",
    "Exponential View": "https://www.exponentialview.co/feed",
    "Campbell Ramble": "https://www.campbellramble.ai/feed",
}
# Example excerpts are shown on the card: posts with slurs never are (they are still counted and scored)
SLURS = re.compile(r"n[i1!]gg|f[a@4]g|k[i1]ke|tr[a@4]nn|r[e3]t[a@4]rd|ch[i1]nk|\bsp[i1]c\b|wetback|\bjeet|p[a@]jeet|\bcoon\b|\bgoy", re.I)
MARKET_RE = re.compile(r"\b(stocks?|stock market|equities|S&P|SPY|SPX|Nasdaq|QQQ|Dow Jones|Wall Street|the market)\b", re.I)
COMMON = {"COIN", "ALL", "ARE", "NOW", "FOR", "ONE", "CEO", "USA", "IMO", "ATH", "ETF", "IPO", "SEC", "FED", "CPI", "GDP", "BTC", "ETH", "SOL"}


def _load(p, d):
    try:
        with open(p) as f: return json.load(f)
    except Exception: return d


def _save(p, obj):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p + ".tmp", "w") as f: json.dump(obj, f, separators=(",", ":"), ensure_ascii=False)
    os.replace(p + ".tmp", p)


def _iso(ts): return dt.datetime.fromtimestamp(ts, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Mentions:
    """Text → covered IDs: a cashtag ($NVDA), the bare ticker in capitals when it is 3+ letters and not a common word,
    or the company's name as written (case-sensitive, whole word). The market: stock-market words."""
    def __init__(self, ents):
        self.map, self.cashmap = {}, {}
        for e in ents:
            if e["kind"] != "stock": continue
            t = e["id"]; self.cashmap[t] = t
            for n in ([t] if len(t) >= 3 and t not in COMMON else []) + list(e.get("title_names") or []): self.map[n] = t
        names = sorted(self.map, key=len, reverse=True)
        self.re = re.compile(r"(?<![\w$])(%s)(?![\w])" % "|".join(re.escape(n) for n in names)) if names else None
        self.cash = re.compile(r"\$([A-Za-z]{1,5}(?:\.[A-Za-z])?)\b")
        self.has_market = any(e["id"] == "_MARKET" for e in ents)

    def ids(self, text):
        out = set()
        if self.re:
            for m in self.re.findall(text): out.add(self.map[m])
        for m in self.cash.findall(text):
            if m.upper() in self.cashmap: out.add(m.upper())
        if self.has_market and MARKET_RE.search(text): out.add("_MARKET")
        return out


def _get(url, ua, since=None, timeout=30):
    h = {"User-Agent": ua}
    if since: h["If-Modified-Since"] = since
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as r:
            return r.status, r.read(), r.headers.get("Last-Modified")
    except urllib.error.HTTPError as e:
        return e.code, b"", None


def clean_4chan(com):
    t = re.sub(r"<br\s*/?>", "\n", com or "")
    t = re.sub(r"<a [^>]*class=\"quotelink\"[^>]*>.*?</a>", " ", t)
    t = html.unescape(re.sub(r"<[^>]+>", "", t))
    return re.sub(r">>\d+", " ", t).strip()


# ───────────────────────────── /biz/ ─────────────────────────────
def biz(out_dir, ents, ua, scorer, tp, now, log=print, budget_s=90):
    p = os.path.join(out_dir, "sent", "biz", "state.json")
    st = _load(p, {"threads": {}, "posts": [], "days": {}, "examples": {}, "seen": []})
    if (now - dt.datetime.fromisoformat(st.get("fetched_at", "2000-01-01T00:00:00+00:00").replace("Z", "+00:00"))).total_seconds() < BIZ_EVERY_MIN * 60:
        return st, None
    men = Mentions(ents)
    t0 = time.time(); last = [0.0]
    def get(path, since=None):
        w = last[0] + 1.1 - time.time()
        if w > 0: time.sleep(w)
        r = _get(BIZ + path, ua, since); last[0] = time.time(); return r
    code, body, _ = get("threads.json")
    if code != 200: return st, "threads.json HTTP %d" % code
    threads = {t["no"]: t["last_modified"] for pg in json.loads(body) for t in pg.get("threads", [])}
    seen = set(st.get("seen", []))
    todo = sorted([n for n, lm in threads.items() if lm > st["threads"].get(str(n), {}).get("lm", 0)], key=lambda n: -threads[n])
    new_posts, read = [], 0
    for n in todo[:BIZ_THREADS_PER_RUN]:
        if time.time() - t0 > budget_s: break
        prev = st["threads"].get(str(n), {})
        code, body, lmh = get("thread/%d.json" % n, prev.get("lmh"))
        if code == 304: st["threads"][str(n)] = dict(prev, lm=threads[n]); continue
        if code != 200: continue
        read += 1
        for po in json.loads(body).get("posts", []):
            if po["no"] in seen: continue
            seen.add(po["no"])
            txt = clean_4chan(po.get("com", ""))
            if po.get("sub"): txt = html.unescape(po["sub"]) + "\n" + txt
            day = _iso(po["time"])[:10]
            d = st["days"].setdefault(day, {"_n": 0}); d["_n"] += 1
            if not txt: continue
            ids = men.ids(txt)
            if not ids: continue
            for i in ids: d[i] = d.get(i, 0) + 1
            new_posts.append({"text": txt[:1000], "no": po["no"], "thread": n, "time": po["time"], "ids": sorted(ids),
                              "author": po.get("id")})        # per-thread poster ID where the board shows one
        st["threads"][str(n)] = {"lm": threads[n], "lmh": lmh}
    kept, dd = tp.dedupe(new_posts)
    kept, drop = tp.quality(kept, now=now.timestamp(), per_author=5)
    scorer.score(kept, social=True)
    cut = now.timestamp() - 72 * 3600
    for x in kept:
        st["posts"].append([x["no"], x["thread"], x["time"], x["ids"], x["pos"], x["neg"], x["tone"], x["stance"], x["emo"], x["nar"]])
        if x["stance"] and not SLURS.search(x["text"]):
            for i in x["ids"]:
                ex = st["examples"].setdefault(i, [])
                ex.append({"text": re.sub(r"\s+", " ", x["text"])[:220], "url": BIZ_LINK % (x["thread"], x["no"]), "time": _iso(x["time"]),
                           "tone": x["tone"], "stance": x["stance"]})
    st["posts"] = [r for r in st["posts"] if r[2] >= cut]
    for i in list(st["examples"]):
        ex = [e for e in st["examples"][i] if e["time"] >= _iso(cut)]
        ex.sort(key=lambda e: -abs(e["tone"]))
        st["examples"][i] = [e for e in ex if e["stance"] > 0][:3] + [e for e in ex if e["stance"] < 0][:3]
        if not st["examples"][i]: st["examples"].pop(i)
    alive = {str(n) for n in threads}
    st["threads"] = {k: v for k, v in st["threads"].items() if k in alive}
    st["seen"] = sorted(seen)[-60000:]
    dcut = (now - dt.timedelta(days=100)).strftime("%Y-%m-%d")
    st["days"] = {k: v for k, v in st["days"].items() if k >= dcut}
    st["fetched_at"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    st["last_run"] = {"threads_listed": len(threads), "changed": len(todo), "read": read, "new_matched": len(new_posts),
                      "dedupe": dd, "filtered": drop, "scored": len(kept), "seconds": round(time.time() - t0)}
    _save(p, st)
    log("/biz/: %d threads listed, %d changed, %d read, %d new posts naming a covered name, %d scored, %ds"
        % (len(threads), len(todo), read, len(new_posts), len(kept), time.time() - t0))
    return st, None


def biz_for(st, i, keys):
    """One name's /biz/ numbers: aggregates of the last 72 h, daily mention share, examples."""
    rows = [r for r in (st or {}).get("posts", []) if i in r[3]]
    days = (st or {}).get("days", {})
    share = {d: (days[d].get(i, 0) / days[d]["_n"] * 1e3 if days[d].get("_n") else None) for d in keys if d in days}
    items = [{"pos": r[4], "neg": r[5], "tone": r[6], "stance": r[7], "emo": r[8], "nar": r[9]} for r in rows]
    return items, share, (st or {}).get("examples", {}).get(i, [])


# ───────────────────────────── Newsletters ─────────────────────────────
NS = {"content": "http://purl.org/rss/1.0/modules/content/", "dc": "http://purl.org/dc/elements/1.1/"}
SENT_SPLIT = re.compile(r"(?<=[.!?])\s+(?=[A-Z\"'(])")


def _strip(h): return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", h or ""))).strip()


def subs(out_dir, ents, ua, scorer, tp, now, log=print, budget_s=60):
    p = os.path.join(out_dir, "sent", "subs", "state.json")
    st = _load(p, {"items": [], "feeds": {}})
    if (now - dt.datetime.fromisoformat(st.get("fetched_at", "2000-01-01T00:00:00+00:00").replace("Z", "+00:00"))).total_seconds() < SUBS_EVERY_H * 3600:
        return st, None
    men = Mentions(ents); t0 = time.time()
    have = {it["url"] for it in st["items"]}
    added = 0
    for name, url in FEEDS.items():
        if time.time() - t0 > budget_s: break
        f = st["feeds"].setdefault(name, {"url": url})
        try:
            code, body, lmh = _get(url, ua, f.get("lmh"))
            if code == 304: f.update(status="ok", checked=now.strftime("%Y-%m-%dT%H:%M:%SZ")); continue
            if code != 200: f.update(status="HTTP %d" % code); continue
            root = ET.fromstring(body)
        except Exception as e:
            f.update(status=str(e)[:80]); continue
        f.update(status="ok", lmh=lmh, checked=now.strftime("%Y-%m-%dT%H:%M:%SZ"), title=(root.findtext("channel/title") or name)[:80])
        for it in root.iter("item"):
            link = (it.findtext("link") or "").strip()
            if not link or link in have: continue
            try: ts = email.utils.parsedate_to_datetime(it.findtext("pubDate")).astimezone(dt.timezone.utc)
            except Exception: continue
            if ts < now - dt.timedelta(days=14): continue
            title = _strip(it.findtext("title")); sub = _strip(it.findtext("description"))
            body_ = _strip(it.findtext("content:encoded", namespaces=NS))[:20000]
            full = " ".join([title, sub, body_])
            ids = men.ids(full) | {"_MARKET"}                 # every post of these newsletters speaks to the market
            # Score what the post says about each name: its title and subtitle, and the sentences that name it
            sents = SENT_SPLIT.split(body_)
            per = {}
            texts = [{"text": (title + ". " + sub)[:600]}]
            for i in sorted(ids - {"_MARKET"}):
                ss = [s for s in sents if men.ids(s) & {i}][:6]
                for s in ss: texts.append({"text": s[:600], "_id": i})
            scorer.score(texts, social=False)
            head = texts[0]
            for i in ids:
                xs = [t for t in texts[1:] if t.get("_id") == i] or [head]
                n = len(xs)
                per[i] = [round(sum(x["pos"] for x in xs) / n, 3), round(sum(x["neg"] for x in xs) / n, 3),
                          round(sum(x["tone"] for x in xs) / n, 3), 1 if sum(x["stance"] for x in xs) > 0 else -1 if sum(x["stance"] for x in xs) < 0 else 0, n]
            st["items"].append({"url": link, "title": title[:200], "feed": name, "time": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                                "per": per, "nar": head["nar"], "emo": head["emo"]})
            have.add(link); added += 1
        time.sleep(0.5)
    cut = (now - dt.timedelta(days=14)).strftime("%Y-%m-%dT%H:%M:%SZ")
    st["items"] = sorted([it for it in st["items"] if it["time"] >= cut], key=lambda it: it["time"], reverse=True)
    st["fetched_at"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    ok = sum(1 for f in st["feeds"].values() if f.get("status") == "ok")
    st["last_run"] = {"feeds_ok": ok, "feeds": len(FEEDS), "added": added, "seconds": round(time.time() - t0)}
    _save(p, st)
    log("Newsletters: %d of %d feeds ok, %d new posts, %d kept (14 days), %ds" % (ok, len(FEEDS), added, len(st["items"]), time.time() - t0))
    return st, None


def subs_for(st, i):
    """One name's newsletter posts of the last 14 days, newest first: [{title, url, feed, time, pos, neg, tone, stance, n}]."""
    out = []
    for it in (st or {}).get("items", []):
        v = it["per"].get(i)
        if v: out.append({"title": it["title"], "url": it["url"], "feed": it["feed"], "time": it["time"], "pos": v[0], "neg": v[1],
                          "tone": v[2], "stance": v[3], "n": v[4], "nar": it.get("nar", []), "emo": it.get("emo", [])})
    return out
