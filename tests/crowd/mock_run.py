import os as _os, sys as _sys; _sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__)) + '/..'); from paths import *  # repo-relative paths (tests/paths.py)
"""Offline run of sentiment.py with GDELT and Bluesky answers faked (shapes as their documented JSON)."""
import sys, json, random, datetime as dt, urllib.parse, os
sys.argv = ["sentiment.py", sys.argv[1]]
sys.path.insert(0, REPO + "/.github/scripts")
os.environ["SENT_BUDGET_S"] = "1000"
import sentiment as S
random.seed(1)
S.time.sleep = lambda s: None
NOW = S.NOW
TEXTS = ["{n} to the moon 🚀 loading up, can't lose", "Bought puts on {n}, this is a bubble, crash incoming",
         "{n} earnings beat estimates, raises guidance for the quarter", "I give up on {n}, sold everything, never again",
         "{n} looks overvalued here, taking profits", "Holding {n} long term, AI data center demand is real",
         "Join my discord for free signals on {n}", "{n} antitrust probe by the DOJ is worrying", "wow {n}"]
calls = []


def fake(url, data=None, headers=None, timeout=45):
    calls.append(url)
    u = urllib.parse.urlparse(url); q = dict(urllib.parse.parse_qsl(u.query))
    if "gdeltproject" in url:
        m = q["mode"]
        if m.startswith("timeline"):
            data_ = []
            for k in range(90 * 4):
                t = NOW - dt.timedelta(hours=6 * k)
                spike = 4 if k < 4 else 1
                data_.append({"date": t.strftime("%Y%m%dT%H%M%SZ"), "value": (random.randint(5, 15) * spike) if m == "timelinevolraw" else random.uniform(-2, 1),
                              "norm": 20000})
            return json.dumps({"timeline": [{"series": "x", "data": data_[::-1]}]}).encode()
        if m == "tonechart":
            return json.dumps({"tonechart": [{"bin": b, "count": random.randint(0, 30), "toparts": [{"url": "https://ex.com/%d" % b, "title": "Headline tone %d" % b}]} for b in range(-8, 9)]}).encode()
        if m == "artlist":
            return json.dumps({"articles": [{"url": "https://ex.com/a%d" % i, "title": random.choice(["Nvidia shares jump on AI demand", "Nvidia faces antitrust probe in China", "Analysts raise Nvidia price target", "Nvidia stock falls amid tariff fears", "Nvidia earnings beat estimates"]) + " %d" % (i % 7),
                                             "seendate": (NOW - dt.timedelta(hours=i)).strftime("%Y%m%dT%H%M%SZ"), "domain": "ex.com"} for i in range(150)]}).encode()
    if "createSession" in url:
        return json.dumps({"accessJwt": "A", "refreshJwt": "R"}).encode()
    if "searchPosts" in url:
        page = int(q.get("cursor", "0"))
        posts = []
        for i in range(100 if page < 2 else 40):
            k = page * 100 + i
            posts.append({"uri": "at://did:plc:x%d/app.bsky.feed.post/r%d%s" % (k % 37, k, q["q"][:3]), "author": {"did": "did:plc:x%d" % (k % 37), "handle": "user%d.bsky.social" % (k % 37), "createdAt": "2024-01-01T00:00:00Z"},
                          "record": {"text": random.choice(TEXTS).format(n=q["q"]) + " #%d" % (k % 50), "createdAt": (NOW - dt.timedelta(minutes=30 * k)).isoformat().replace("+00:00", "Z"), "langs": ["en"]},
                          "likeCount": k % 13, "repostCount": k % 3, "replyCount": 1, "indexedAt": NOW.isoformat()})
        r = {"posts": posts}
        if page < 2: r["cursor"] = str(page + 1)
        return json.dumps(r).encode()
    raise S.urllib.error.HTTPError(url, 404, "nf", {}, None)


S.http = fake
import io, zipfile
GK = {"n": 0}
def fake_get(url, ua, timeout=90):
    GK["n"] += 1
    if url.endswith("lastupdate.txt"):
        t = NOW.replace(minute=(NOW.minute // 15) * 15, second=0, microsecond=0)
        return ("1 x http://data.gdeltproject.org/gdeltv2/%s.gkg.csv.zip\n" % t.strftime("%Y%m%d%H%M%S")).encode()
    stamp = url.rsplit("/", 1)[1][:14]
    rows = []
    for i in range(400):
        f = [""] * 27
        f[0] = "%s-%d" % (stamp, i); f[1] = stamp; f[3] = "ex.com"; f[4] = "https://ex.com/%s/%d" % (stamp, i)
        org = random.choice(["nvidia corp", "apple inc", "tesla", "ball state university", "microsoft", "", "", "", "", ""])
        f[13] = org; f[14] = (org + ",12") if org else ""
        f[7] = "ECON_STOCKMARKET;" if i % 7 == 0 else "TAX_FNCACT;"
        tone = random.uniform(-6, 5) + (2 if "nvidia" in org and stamp[:8] == NOW.strftime("%Y%m%d") else 0)
        f[15] = "%.2f,%.2f,%.2f,1,20,1,500" % (tone, max(tone, 0) + 2, max(-tone, 0) + 2)
        f[26] = "<PAGE_TITLE>%s</PAGE_TITLE>" % random.choice(["Nvidia shares jump on AI demand", "Nvidia faces antitrust probe in China", "Apple unveils new iPhone", "Tesla stock falls amid tariff fears", "Stock market rallies as Fed signals rate cut", "Microsoft earnings beat estimates"])
        rows.append("\t".join(f))
    if "nvidia" in "x" : pass
    b = io.BytesIO(); z = zipfile.ZipFile(b, "w"); z.writestr(stamp + ".gkg.csv", "\n".join(rows)); z.close()
    return b.getvalue()
S.gdeltgkg._get = fake_get
def fake_fget(url, ua, since=None, timeout=30):
    import time as _t
    if url.endswith("threads.json"):
        return 200, json.dumps([{"page": 1, "threads": [{"no": 1000 + k, "last_modified": int(_t.time()) - k} for k in range(5)]}]).encode(), None
    if "/thread/" in url:
        n = int(url.rsplit("/", 1)[1].split(".")[0])
        posts = [{"no": n * 100 + j, "time": int(_t.time()) - j * 600, "com": random.choice(["$NVDA calls printing, to the moon lol", "NVDA is a bubble, buying puts<br>crash incoming", "stocks are dumping, I give up", "Tesla going bankrupt soon, shorting it", "bitcoin to 200k", "you are a retard nvda bagholder"]) + " %d" % j} for j in range(40)]
        return 200, json.dumps({"posts": posts}).encode(), "Mon, 01 Jan 2026 00:00:00 GMT"
    if url.endswith("/feed"):
        items = "".join("<item><title>Nvidia and the AI capex cycle %d</title><link>%s/p/%d</link><pubDate>%s</pubDate><description>Why the market is wrong</description><content:encoded><![CDATA[<p>Nvidia beat estimates and raised guidance. We think Nvidia is undervalued. Tesla faces a guidance cut.</p>]]></content:encoded></item>" % (k, url, k, email.utils.format_datetime(NOW - dt.timedelta(days=k))) for k in range(3))
        return 200, ('<?xml version="1.0"?><rss xmlns:content="http://purl.org/rss/1.0/modules/content/"><channel><title>X</title>' + items + "</channel></rss>").encode(), None
    return 404, b"", None
import email.utils
S.forums._get = fake_fget
S.gdeltgkg.BACKFILL_PER_ROUND = int(os.environ.get("BF", "200"))
S.tp.ensure_finbert = lambda d: None
os.environ["BSKY_HANDLE"] = "x"; os.environ["BSKY_APP_PASSWORD"] = "y"
S.main()
print("calls", len(calls), "gkg", GK["n"])
