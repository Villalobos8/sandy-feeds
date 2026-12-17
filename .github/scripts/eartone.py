#!/usr/bin/env python3
"""Sandy data job, earnings tone (official, free source only: SEC EDGAR filings).

Run from .github/workflows/data-feeds.yml after events.py:  python .github/scripts/eartone.py out
For every company Sandy covers (edgar/index.json), reads what it files with each earnings release (8-K, Item 2.02): the
press release (EX-99.1) and, when the company files them, the prepared remarks, CFO commentary, shareholder letter or the
call transcript (other EX-99 exhibits). Each management sentence is scored positive, negative or neutral and the release is
set against the company's own previous ones.

  earn/tone.json      one row per company (latest release: tone, change vs the prior quarter, vs its 4-quarter average,
                      outlook tone, guidance raised / lowered / reaffirmed, call or remarks tone when filed), the releases of
                      the last 45 days, and a weekly average of every release's tone (the earnings-season read)
  earn/d/<T>.json     one company: its last 12 releases with the most positive and negative sentences, outlook sentences,
                      guidance sentences, and the exhibits read
  earn/state.json     accessions already read (and why one was skipped), so each filing is read once

Why filings and not the call itself: full call transcripts and webcast replays sit on sites whose terms don't allow
automated reads. Companies' own SEC filings are public and EDGAR allows automated access with a declared User-Agent
(feeds.py's SEC client, SEC_CONTACT secret, well under 10 requests a second). Many large companies file their prepared
remarks or CFO commentary, and some file the transcript: those are scored as "call" separately from the press release.

Release list: erhist.json (events.py, every 2.02 8-K with its accession, weekly per company) for the backfill, and
filings.json (feeds.py, EDGAR's latest filings every ~10 minutes) so a new release is scored within a round of filing.
Scoring: FinBERT (ProsusAI, int8 ONNX, textpipe.py) on each sentence, label = the most likely class when it is over 50%,
blended with Loughran-McDonald words when FinBERT is missing. Index of a text = 100 × (positive − negative) / sentences.
Safe-harbour, non-GAAP definitions, conference-call logistics, "about the company" and contacts are left out, and so are
tables: they're boilerplate, the same every quarter.
"""
import datetime as dt, html as htmlmod, json, os, re, sys, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import feeds as F        # noqa: E402  (OUT, the SEC client, load/save, warn/log)
import textpipe as tp    # noqa: E402

NOW, STAMP = F.NOW, F.STAMP
BUDGET_S = float(os.environ.get("ET_BUDGET_S", "90"))     # per round; the backfill carries on next round
MAX_N = int(os.environ.get("ET_MAX", "60"))                # releases per round at most
SINCE = os.environ.get("ET_SINCE") or (NOW.date() - dt.timedelta(days=400)).isoformat()   # about five quarters back
MODEL_DIR = os.environ.get("FINBERT_DIR", os.path.expanduser("~/.cache/sandy-finbert"))
KEEP = 12
T0 = time.time()
WARN = []


def warn(m): WARN.append(str(m)); F.warn("eartone: %s" % m)
def log(m): F.log("eartone: %s" % m)


# ───────────────────────────── exhibits ─────────────────────────────
def index_docs(cik, acc):
    """The filing's documents from its EDGAR index page: [(type, description, url)]."""
    url = "https://www.sec.gov/Archives/edgar/data/%d/%s/%s-index.htm" % (cik, acc.replace("-", ""), acc)
    s = F.sec_get(url).decode("utf8", "replace")
    out = []
    for row in re.findall(r"<tr[^>]*>(.*?)</tr>", s, re.S | re.I):
        cells = re.findall(r"<td[^>]*>(.*?)</td>", row, re.S | re.I)
        if len(cells) < 4: continue
        m = re.search(r'href="([^"]+)"', cells[2])
        if not m: continue
        href = re.sub(r"^/ix\?doc=", "", m.group(1))
        typ = re.sub(r"<[^>]+>", "", cells[3]).strip().upper()
        desc = htmlmod.unescape(re.sub(r"<[^>]+>", "", cells[1])).strip()
        out.append((typ, desc, "https://www.sec.gov" + href if href.startswith("/") else href))
    return out, url


def doc_text(b):
    """Prose of an exhibit: tables, scripts and styles dropped, one line per paragraph."""
    s = b.decode("utf8", "replace")
    if not re.search(r"<(html|body|p|div)\b", s[:5000], re.I):        # a plain-text exhibit
        s = re.sub(r"<[^>]+>", " ", s)
        paras = re.split(r"\n\s*\n", s)
        return "\n".join(re.sub(r"\s+", " ", p).strip() for p in paras if p.strip())
    s = re.sub(r"(?is)<(script|style|table|head)\b.*?</\1>", "\n", s)
    s = re.sub(r"(?is)<sup\b.*?</sup>", "", s)
    s = re.sub(r"(?i)<br\s*/?>|</p>|</h\d>|</li>|</div>|<p\b[^>]*>|<div\b[^>]*>", "\n", s)
    s = htmlmod.unescape(re.sub(r"<[^>]+>", " ", s)).replace("\xa0", " ")
    return "\n".join(l for l in (re.sub(r"\s+", " ", x).strip() for x in s.split("\n")) if l)


TRANSCRIPT = re.compile(r"transcript|\bOperator\b\s*[:\-]?|question[- ]and[- ]answer", re.I)
REMARKS = re.compile(r"prepared remarks|(cfo|management|financial) commentary|letter to (our )?(shareholders|stockholders|investors)|"
                     r"(shareholder|stockholder|investor) letter|quarterly (update )?letter|earnings (call )?script|remarks", re.I)
SKIP = re.compile(r"presentation|slides?\b|supplement|financial (data|information|tables|highlights package)|statistical|fact ?sheet|"
                  r"investor data|reconciliation|historical|trust|indenture|underwriting|dividend|press release announcing (the )?(date|conference)", re.I)


def kind_of(typ, desc, txt):
    head = desc + " " + txt[:1500]
    if len(re.findall(r"\bOperator\b", txt[:60000])) >= 2 or re.search(r"(earnings|conference) call transcript|\btranscript\b", head, re.I): return "call"
    if REMARKS.search(head): return "call"
    if SKIP.search(desc) and not re.search(r"results|reports", desc, re.I): return None
    return "release"


# ───────────────────────────── sentences ─────────────────────────────
SENT_SPLIT = re.compile(r"(?<=[.!?])[\"”’)]?\s+(?=[A-Z\"“(])")
ABBR = re.compile(r"(\b[A-Z]|\b(Mr|Ms|Mrs|Dr|Jr|Sr|St|U\.S|No|vs|e\.g|i\.e|Inc|Co|Corp|Ltd|approx|Jan|Feb|Mar|Apr|Aug|Sept?|Oct|Nov|Dec))\.$")
# headings that start boilerplate (skipped until the next heading) and sentences that are boilerplate wherever they are
BOIL_HEAD = re.compile(r"^(forward[- ]looking (statements?|information)|safe harbou?r|cautionary (note|statement|language)|about [A-Z]|"
                       r"(use of |about |reconciliation of )?non[- ]gaap|conference call|webcast|earnings call|(investor|media|press) (contacts?|relations|inquiries)|"
                       r"contacts?\b|source:|additional information|important (information|notice)|definitions?\b|basis of presentation|"
                       r"supplemental (information|schedules?)|(condensed )?consolidated (statements?|balance sheets?)|notes?:?$)", re.I)
BOIL = re.compile(r"forward[- ]looking|safe harbou?r|undue reliance|risks? and uncertainties|actual results (could|may|might) differ|"
                  r"securities and exchange commission|form 10-[kq]|conference call|webcast|dial[- ]in|replay|www\.|https?://|"
                  r"non[- ]gaap (financial )?measures? (is|are|should|has|have|exclude|provide|used)|reconciliation|not been audited|"
                  r"press release|investor relations|(nyse|nasdaq)\s*:|\bpr newswire\b|business wire|globe ?newswire|all rights reserved|"
                  r"trademarks?|for more information", re.I)
OUTLOOK = re.compile(r"\b(outlook|guidance|expects?|expected to|expectations?|anticipat\w*|forecast\w*|we project|projected|targets?|"
                     r"next (quarter|year)|coming (quarter|year|months)|going forward|looking ahead|on track|positioned to|we see|"
                     r"will continue|plan to|intends? to|confident)\b", re.I)
G_UP = re.compile(r"\b(rais\w*|increas\w*|lift\w*|boost\w*|improv\w*|upgrad\w*)\b[^.]{0,60}\b(guidance|outlook|forecast|expectations?)\b|"
                  r"\b(guidance|outlook|forecast)\b[^.]{0,40}\b(raised|increased|improved)\b", re.I)
G_DN = re.compile(r"\b(lower\w*|reduc\w*|cut\w*|trim\w*|downgrad\w*|revis\w* down\w*)\b[^.]{0,60}\b(guidance|outlook|forecast|expectations?)\b|"
                  r"\b(guidance|outlook|forecast)\b[^.]{0,40}\b(lowered|reduced|cut|trimmed)\b", re.I)
G_SAME = re.compile(r"\b(reaffirm\w*|reiterat\w*|maintain\w*|confirm\w*)\b[^.]{0,60}\b(guidance|outlook|forecast)\b", re.I)
G_OFF = re.compile(r"\b(withdr\w*|suspend\w*)\b[^.]{0,60}\b(guidance|outlook|forecast)\b|\bno longer (provid\w*|expects?)\b", re.I)
G_NOT = re.compile(r"dividend|share repurchase|buyback|interest rate", re.I)


def split_para(p):
    out = []
    for s in SENT_SPLIT.split(p):
        if out and ABBR.search(out[-1]): out[-1] += " " + s
        else: out.append(s)
    return out


def sentences(text, cap=600):
    """Management prose: boilerplate sections and sentences dropped, numbers-only fragments dropped, repeats counted once."""
    out, skip, seen = [], False, set()
    for para in text.split("\n"):
        w = para.split()
        if len(w) <= 12 and not para.rstrip().endswith((".", "?", "!")) or len(w) <= 6 and para.rstrip().endswith(":"):
            skip = bool(BOIL_HEAD.match(para.strip(" *•-–—:")))        # a heading: boilerplate starts or ends here
            continue
        if BOIL_HEAD.match(para) and len(w) <= 25: skip = True; continue
        if skip: continue
        for s in split_para(para):
            s = s.strip(" •*-–—")
            ws = s.split()
            if len(ws) < 6 or BOIL.search(s) or s.endswith((";", ":")) or s[0].islower(): continue     # list items of risk factors
            if sum(1 for x in ws if re.search(r"[A-Za-z]{3,}", x)) < 0.5 * len(ws): continue      # mostly figures
            k = tp.norm(s)
            if k in seen: continue
            seen.add(k); out.append(" ".join(ws[:120]))
            if len(out) >= cap: return out
    return out


def guidance(ss):
    act, ev = [], []
    for s in ss:
        if G_NOT.search(s) and not re.search(r"guidance|outlook", s, re.I): continue
        for name, r in (("withdrawn", G_OFF), ("lowered", G_DN), ("raised", G_UP), ("reaffirmed", G_SAME)):
            if r.search(s):
                act.append(name); ev.append([s, name]); break
    if not act: return None, []
    up, dn = act.count("raised"), act.count("lowered")
    g = "withdrawn" if "withdrawn" in act else "mixed" if up and dn else "raised" if up else "lowered" if dn else "reaffirmed"
    return g, ev[:4]


# ───────────────────────────── scoring ─────────────────────────────
def lab(it): return 1 if it["pos"] >= 0.5 and it["pos"] > it["neg"] else -1 if it["neg"] >= 0.5 else 0


def idx(L): return round(100 * (L.count(1) - L.count(-1)) / len(L), 1) if L else None


def score_text(ss, scorer):
    """Index, mean net probability, Loughran-McDonald tone and uncertainty, outlook index, top sentences."""
    if not ss: return None, {}
    items = scorer.score([{"text": s} for s in ss], social=False)
    L = [lab(it) for it in items]
    o = [i for i, s in enumerate(ss) if OUTLOOK.search(s)]
    lx = [scorer.lexicon(s) for s in ss]
    lp, ln, un, nw = (sum(x[k] for x in lx) for k in ("lm_pos", "lm_neg", "lm_unc", "n_words"))
    summ = {"score": idx(L), "net": round(100 * sum(it["pos"] - it["neg"] for it in items) / len(items), 1),
            "lm": round(100 * (lp - ln) / (lp + ln), 1) if lp + ln else None, "unc": round(100 * un / nw, 2) if nw else None,
            "out": idx([L[i] for i in o]) if len(o) >= 3 else None, "no": len(o), "n": len(ss), "p": L.count(1), "m": L.count(-1)}
    rows = list(zip(ss, L, items))
    det = {"pos": [[s, round(it["pos"], 2)] for s, l, it in sorted(rows, key=lambda r: -r[2]["pos"]) if l == 1][:5],
           "neg": [[s, round(it["neg"], 2)] for s, l, it in sorted(rows, key=lambda r: -r[2]["neg"]) if l == -1][:5],
           "out": [[ss[i], L[i]] for i in o][:6]}
    return summ, det


def qa_part(txt):
    """The Q&A half of a transcript, analysts' questions left out (management's answers only)."""
    m = re.search(r"question[- ]and[- ]answer|q\s*&\s*a session|(our|the) first question", txt, re.I)
    if not m or m.start() < 0.2 * len(txt): return None
    keep = []
    for p in txt[m.end():].split("\n"):
        keep += [s for s in split_para(p) if not s.rstrip().endswith("?")]
    return "\n".join(keep)


def read_release(t, cik, acc, scorer):
    docs, iurl = index_docs(cik, acc)
    ex = [(ty, de, u) for ty, de, u in docs if ty.startswith("EX-99") and re.search(r"\.(htm|html|txt)$", u, re.I)]
    if not ex: return None, "no EX-99 exhibit in htm or txt"
    rel, call, used = [], [], []
    for ty, de, u in ex[:4]:
        try: txt = doc_text(F.sec_get(u, timeout=90))
        except Exception as e: warn("%s %s %s: %s" % (t, acc, ty, e)); continue
        k = kind_of(ty, de, txt)
        if not k: continue
        (call if k == "call" else rel).append(txt); used.append({"k": k, "ty": ty, "d": de[:80], "u": u})
    if not rel and not call: return None, "no press release or remarks among the exhibits"
    out = {"acc": acc, "url": iurl, "docs": used}
    det = {"acc": acc}
    if rel:
        ss = sentences("\n".join(rel))
        r, d = score_text(ss, scorer)
        if r and r["n"] >= 8:          # fewer: not a results release (e.g. a quarterly deliveries report filed under 2.02)
            out["rel"] = r; det["rel"] = d
            g, gs = guidance(ss)
            if g: out["guid"] = g; det["guid"] = gs
    if call:
        whole = "\n".join(call)
        ss = sentences(whole, cap=900)
        r, d = score_text(ss, scorer)
        if r and r["n"] >= 10:
            qa = qa_part(whole)
            if qa:
                q, _ = score_text(sentences(qa, cap=500), scorer)
                if q and q["n"] >= 10: r["qa"] = q["score"]
            out["call"] = r; det["call"] = d
            if "guid" not in out:
                g, gs = guidance(ss)
                if g: out["guid"] = g; det["guid"] = gs
    if "rel" not in out and "call" not in out: return None, "too little management prose (not a results release?)"
    return (out, det), None


# ───────────────────────────── index ─────────────────────────────
def mean(xs): return round(sum(xs) / len(xs), 1) if xs else None


def company_rows(rels):
    """rels newest first. Adds change vs the prior release and the gap to the mean of the four before."""
    for part in ("rel", "call"):
        xs = [r for r in rels if r.get(part) and r[part].get("score") is not None]
        for i, r in enumerate(xs):
            prev = [x[part]["score"] for x in xs[i + 1:i + 5]]
            r[part]["chg"] = round(r[part]["score"] - prev[0], 1) if prev else None
            r[part]["dev4"] = round(r[part]["score"] - sum(prev) / len(prev), 1) if len(prev) >= 2 else None
    return rels


def build(cos, names):
    rows, recent, weeks = [], [], {}
    cut45 = (NOW.date() - dt.timedelta(days=45)).isoformat()
    for t, rels in cos.items():
        rels = [r for r in rels if r.get("rel") or r.get("call")]
        if not rels: continue
        a = rels[0]; R = a.get("rel") or {}; C = a.get("call") or {}
        row = {"t": t, "n": names.get(t), "date": a["date"], "et": a.get("et"), "acc": a["acc"], "score": R.get("score"), "chg": R.get("chg"),
               "dev4": R.get("dev4"), "out": R.get("out"), "unc": R.get("unc"), "lm": R.get("lm"), "guid": a.get("guid"),
               "call": C.get("score"), "cchg": C.get("chg"), "qa": C.get("qa"), "nq": len(rels),
               "hist": [[r["date"], (r.get("rel") or {}).get("score"), (r.get("call") or {}).get("score")] for r in rels[:8]]}
        rows.append(row)
        if a["date"] >= cut45: recent.append(t)
        for r in rels:
            s = (r.get("rel") or {}).get("score")
            if s is None: continue
            d = dt.date.fromisoformat(r["date"]); wk = (d - dt.timedelta(days=d.weekday())).isoformat()
            weeks.setdefault(wk, []).append(s)
    rows.sort(key=lambda r: (r["date"], r.get("et") or ""), reverse=True)
    rc = [r for r in rows if r["t"] in recent]
    g = {}
    for r in rc:
        if r.get("guid"): g[r["guid"]] = g.get(r["guid"], 0) + 1
    season = {"n": len(rc), "mean": mean([r["score"] for r in rc if r["score"] is not None]),
              "chg": mean([r["chg"] for r in rc if r.get("chg") is not None]), "nchg": len([r for r in rc if r.get("chg") is not None]),
              "up": len([r for r in rc if (r.get("chg") or 0) >= 5]), "down": len([r for r in rc if (r.get("chg") or 0) <= -5]),
              "guid": g, "calls": len([r for r in rc if r.get("call") is not None])}
    return {"cos": rows, "season": season, "weekly": [[k, mean(v), len(v)] for k, v in sorted(weeks.items())]}


def main():
    if not F.SEC_CONTACT:
        warn("SEC_CONTACT secret is not set: earnings tone skipped"); return
    os.makedirs(F.path("earn/d"), exist_ok=True)
    state = F.load("earn/state.json") or {}
    done = state.setdefault("done", {})
    tone = F.load("earn/tone.json") or {}
    idx_ = F.load("edgar/index.json") or {}
    comp = idx_.get("companies") or {}
    cov = set(idx_.get("covered") or [])
    names = dict(state.get("names") or {})
    # releases: every 2.02 8-K with its accession (erhist.json), plus the latest filings stream for ones filed this round
    rel = {}
    for t, rows in ((F.load("erhist.json") or {}).get("er") or {}).items():
        if t not in cov: continue
        for r in rows:
            if len(r) >= 3 and r[2] and r[0] >= SINCE: rel[r[2]] = (t, r[0], r[1])
    fresh = set()
    for acc, t, form, at, items, role in (F.load("filings.json") or {}).get("f") or []:
        if t in cov and form in ("8-K", "8-K/A") and "2.02" in (items or "") and role == "I" and at[:10] >= SINCE:
            rel.setdefault(acc, (t, at[:10], at[11:16])); fresh.add(acc)
    todo = [(acc, v) for acc, v in rel.items() if acc not in done and (comp.get(v[0]) or {}).get("cik")]
    # fresh filings first, then every company's latest release, then each one's one before, and so on
    rank, per = {}, {}
    for acc, (t, d, _) in sorted(todo, key=lambda x: x[1][1], reverse=True):
        per[t] = per.get(t, 0) + 1; rank[acc] = per[t]
    todo.sort(key=lambda x: x[1][1], reverse=True)
    todo.sort(key=lambda x: (x[0] not in fresh, rank[x[0]]))       # stable: newest first within each rank
    scorer = tp.Scorer(tp.ensure_finbert(MODEL_DIR)) if todo else None
    cos = {}
    for t in {v[0] for v in rel.values()} | {r["t"] for r in tone.get("cos") or []}:
        d = F.load("earn/d/%s.json" % t)
        if d: cos[t] = d.get("rels") or []
    n_ok = n_skip = 0
    for acc, (t, date, et) in todo[:MAX_N]:
        if time.time() - T0 > BUDGET_S: break
        cik = int(comp[t]["cik"])
        try:
            r, why = read_release(t, cik, acc, scorer)
        except Exception as e:
            code = getattr(e, "code", None)
            if code == 404: done[acc] = "not found"; continue
            warn("%s %s: %s" % (t, acc, e))
            if code == 403: break
            continue
        if not r:
            done[acc] = why; n_skip += 1; continue
        summ, det = r
        summ.update({"date": date, "et": et}); det.update({"date": date})
        if t not in names:
            e = F.load("edgar/%s.json" % t) or {}
            if e.get("name"): names[t] = e["name"]
        rels = [x for x in cos.get(t, []) if x["acc"] != acc] + [dict(summ, d=det)]
        rels.sort(key=lambda x: (x["date"], x.get("et") or ""), reverse=True)
        cos[t] = company_rows(rels[:KEEP])
        F.save("earn/d/%s.json" % t, {"t": t, "n": names.get(t), "fetched_at": STAMP, "rels": cos[t]})
        done[acc] = "ok"; n_ok += 1
        log("%s %s %s: scored, %s release sentences" % (date, t, acc, (summ.get("rel") or {}).get("n")))   # no scores: Actions logs are public
    # what's left: accessions not read yet within the window
    left = len([a for a, _ in todo if a not in done])
    out = {"fetched_at": STAMP, "since": SINCE, "engine": scorer.engine if scorer else tone.get("engine") or "FinBERT (ProsusAI, int8 ONNX) + Loughran-McDonald",
           "backlog": left, "warnings": WARN[-10:]}
    out.update(build({t: [{k: v for k, v in r.items() if k != "d"} for r in rels] for t, rels in cos.items()}, names))
    F.save("earn/tone.json", out)
    state["names"] = names
    state["done"] = dict(list(done.items())[-20000:])
    F.save("earn/state.json", state)
    log("%d releases scored, %d skipped, %d waiting, %.0fs" % (n_ok, n_skip, left, time.time() - T0))


if __name__ == "__main__":
    try: main()
    except Exception as e: warn("crashed: %s: %s" % (type(e).__name__, e)); raise
