#!/usr/bin/env python3
"""Sandy data job, Fed speech tone (official, free sources only: federalreserve.gov RSS feeds and pages).

Run from .github/workflows/data-feeds.yml once per round:  python .github/scripts/fedtone.py out
Reads FOMC statements, minutes, the Chair's press-conference answers and Board members' speeches and testimony, scores
each policy-relevant sentence hawkish, dovish or neutral, and measures each text against the one before it.

  fed/fed.json        latest statement / minutes / press conference with score and change vs the prior one, the statement's
                      added and removed sentences, dissents, the Fed-speak index (speeches, last 30 days vs the 30 before),
                      each official's recent tone, and every scored text (timeline)
  fed/d/<ID>.json     one text: its most hawkish and most dovish sentences (all sentences for statements, for the diff)
  fed/state.json      when the feeds and the FOMC calendar were last read, texts waiting for publication (transcripts)
  fed/model-cache.json model labels by sentence hash, so a sentence is scored once

Sources (federalreserve.gov, US government work, public domain; robots.txt allows these paths):
  feeds/speeches_and_testimony.xml, the per-official speech feeds listed on /feeds (Board members only: regional Fed
  presidents publish on their own banks' sites, not covered yet), feeds/press_monetary.xml (statements, minutes),
  monetarypolicy/fomccalendars.htm (statements, minutes, press conferences since FED_SINCE), press-conference transcripts
  (PDF, read with pypdf).
Scoring: FOMC-RoBERTa (Shah, Paturi and Chava, "Trillion Dollar Words", ACL 2023; gtfintechlab/FOMC-RoBERTa, CC BY-NC 4.0:
  Sandy is personal and non-commercial), exported once to int8 ONNX by fomc_model.py and run on CPU, batched. Always also a
  transparent rule-based score (policy-stance phrases, and inflation / growth / labour words with their direction), which
  is the only score when the model is missing. Shared text tools (normalising, Loughran-McDonald uncertainty words): textpipe.py.
Index of a text = 100 × (hawkish − dovish) / policy sentences: +100 all hawkish, −100 all dovish.
"""
import datetime as dt, difflib, email.utils, hashlib, html, io, json, os, re, sys, time, urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import textpipe as tp

OUT = sys.argv[1] if len(sys.argv) > 1 else "out"
REPO = os.environ.get("GITHUB_REPOSITORY", "Villalobos8/sandy-feeds")
UA = "SandyTerminal/1.0 (https://github.com/%s; personal non-commercial research)" % REPO
BASE = "https://www.federalreserve.gov"
NOW = dt.datetime.now(dt.timezone.utc)
STAMP = NOW.strftime("%Y-%m-%dT%H:%M:%SZ")
FEEDS_MIN = float(os.environ.get("FED_FEEDS_MIN", "20"))      # speech and monetary-policy feeds
CAL_H = float(os.environ.get("FED_CAL_H", "2"))               # FOMC calendar and the per-official feeds
BUDGET_S = float(os.environ.get("FED_BUDGET_S", "150"))        # per round; a long backfill carries on next round
SINCE = os.environ.get("FED_SINCE", "2024-01-01")
MODEL_DIR = os.environ.get("FOMC_MODEL_DIR", os.path.expanduser("~/.cache/sandy-fomc"))
MIN_POLICY = 8          # a speech with fewer policy sentences is not about monetary policy (e.g. bank supervision)
WARN = []
T0 = time.time()


def warn(m): WARN.append(str(m)); print("::warning::fedtone: " + str(m), flush=True)
def log(m): print("fedtone: " + str(m), flush=True)
def path(*n): return os.path.join(OUT, "fed", *n)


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


_last = [0.0]
def http(url, timeout=60):
    """One request at a time with a short pause: a few dozen requests a round at most, well inside polite use."""
    wait = 0.6 - (time.time() - _last[0])
    if wait > 0: time.sleep(wait)
    try:
        req = urllib.request.Request(url if url.startswith("http") else BASE + url, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=timeout) as r: return r.read()
    finally: _last[0] = time.time()


# ───────────────────────────── discovery ─────────────────────────────
def _tag(s, t):
    m = re.search(r"<%s[^>]*>(.*?)</%s>" % (t, t), s, re.S)
    if not m: return ""
    v = m.group(1).strip()
    v = re.sub(r"^<!\[CDATA\[(.*)\]\]>$", r"\1", v, flags=re.S).strip()
    return html.unescape(v)


def rss(url):
    s = http(url).decode("utf-8", "replace")
    out = []
    for it in re.findall(r"<item>(.*?)</item>", s, re.S):
        try: d = email.utils.parsedate_to_datetime(_tag(it, "pubDate")).astimezone(dt.timezone.utc)
        except Exception: d = None
        out.append({"title": _tag(it, "title"), "link": _tag(it, "link"), "desc": _tag(it, "description"),
                    "cat": _tag(it, "category"), "date": d.strftime("%Y-%m-%d") if d else None})
    return out


def ymd(s): return "%s-%s-%s" % (s[:4], s[4:6], s[6:8])


def speech_doc(it):
    m = re.search(r"/newsevents/(speech|testimony)/([a-z]+\d{8}[a-z]?)\.htm", it["link"])
    if not m: return None
    speaker = it["title"].split(",")[0].strip()
    title = it["title"][len(speaker) + 1:].strip() if "," in it["title"] else it["title"]
    return {"id": m.group(2), "kind": m.group(1), "speaker": speaker, "title": title, "venue": re.sub(r"\s+", " ", it["desc"]).strip()[:200],
            "date": it["date"] or ymd(re.search(r"\d{8}", m.group(2)).group(0)), "url": BASE + m.group(0)}


def fomc_docs(meeting, kinds=("st", "mn", "pc")):
    """The three texts of one FOMC meeting (decision day YYYYMMDD). Minutes come out three weeks after the meeting."""
    d = ymd(meeting)
    out = []
    if "st" in kinds: out.append({"id": "st-" + meeting, "kind": "statement", "speaker": "FOMC", "title": "FOMC statement", "date": d,
                                  "meeting": d, "url": BASE + "/newsevents/pressreleases/monetary%sa.htm" % meeting})
    if "mn" in kinds:
        rel = (dt.date.fromisoformat(d) + dt.timedelta(days=21)).isoformat()
        out.append({"id": "mn-" + meeting, "kind": "minutes", "speaker": "FOMC", "title": "FOMC minutes", "date": rel, "meeting": d,
                    "url": BASE + "/monetarypolicy/fomcminutes%s.htm" % meeting})
    if "pc" in kinds: out.append({"id": "pc-" + meeting, "kind": "presconf", "speaker": "Chair", "title": "Press conference (Chair's remarks and answers)",
                                  "date": d, "meeting": d, "url": BASE + "/monetarypolicy/fomcpresconf%s.htm" % meeting})
    return out


def discover(state, docs):
    """Candidate texts not yet scored, newest first. Feeds every FEEDS_MIN minutes; calendar and per-official feeds every CAL_H."""
    cand = {}
    def add(d):
        if d and d["id"] not in docs and d["date"] >= SINCE and d["date"] <= NOW.date().isoformat(): cand.setdefault(d["id"], d)
    if age_h(state.get("feeds_at")) * 60 >= FEEDS_MIN:
        try:
            for it in rss("/feeds/speeches_and_testimony.xml"): add(speech_doc(it))
            for it in rss("/feeds/press_monetary.xml"):
                m = re.search(r"monetary(\d{8})a\.htm", it["link"])
                if not m: continue
                if re.search(r"issues FOMC statement", it["title"], re.I): [add(x) for x in fomc_docs(m.group(1), ("st",))]
                elif re.match(r"Minutes of the Federal Open Market Committee", it["title"]):
                    # the press release links the minutes page, named after the meeting's last day
                    pg = http(it["link"]).decode("utf-8", "replace")
                    mm = re.search(r"fomcminutes(\d{8})\.htm", pg)
                    if mm:
                        for x in fomc_docs(mm.group(1), ("mn",)): x["date"] = it["date"] or x["date"]; add(x)
            state["feeds_at"] = STAMP
        except Exception as e: warn("feeds: %s" % e)
    if age_h(state.get("cal_at")) >= CAL_H:
        try:
            pg = http("/feeds/default.htm").decode("utf-8", "replace")
            people = sorted(set(re.findall(r'/feeds/((?:s_t|m_w)_[A-Za-z_]+\.xml)', pg)))
            for f in people:
                try:
                    for it in rss("/feeds/" + f): add(speech_doc(it))
                except Exception as e: warn("feed %s: %s" % (f, e))
            cal = http("/monetarypolicy/fomccalendars.htm").decode("utf-8", "replace")
            meet = set(re.findall(r"fomcminutes(\d{8})\.htm", cal)) | set(re.findall(r"fomcpres+conf(\d{8})\.htm", cal))
            stmts = set(m for m in re.findall(r"Statement:.{0,600}?pressreleases/monetary(\d{8})a\.htm", cal, re.S))
            pcs = set(re.findall(r"fomcpres+conf(\d{8})\.htm", cal))
            mins = set(re.findall(r"fomcminutes(\d{8})\.htm", cal))
            for m in sorted(meet | stmts):
                if ymd(m) < SINCE: continue
                kinds = (("st",) if m in stmts or m in meet else ()) + (("mn",) if m in mins else ()) + (("pc",) if m in pcs else ())
                for x in fomc_docs(m, kinds):
                    if x["kind"] == "presconf":
                        x["url"] = BASE + "/monetarypolicy/" + re.search(r"fomcpres+conf%s\.htm" % m, cal).group(0)
                    add(x)
            state["cal_at"] = STAMP; state["people_feeds"] = people
            log("calendar: %d meetings since %s, %d official feeds" % (len([m for m in meet | stmts if ymd(m) >= SINCE]), SINCE, len(people)))
        except Exception as e: warn("calendar: %s" % e)
    # texts that weren't ready last time (a transcript posted hours after the press conference)
    for k, d in list(state.get("pending", {}).items()):
        if k in docs: state["pending"].pop(k); continue
        if age_h(d.get("tried")) >= 0.5: cand.setdefault(k, d)
    return sorted(cand.values(), key=lambda d: (d["date"], d["id"]), reverse=True)


# ───────────────────────────── text ─────────────────────────────
def html_text(b):
    s = b.decode("utf-8", "replace")
    i = s.find('id="article"')
    if i > 0: s = s[s.find(">", i) + 1:]
    ends = [s.find(k) for k in ('id="lastUpdate"', 'class="lastUpdate"', 'name="fn1"', 'id="fn1"', 'class="footnotes"', ">References<", ">Footnotes<",
                                 "Last Update:")]
    ends = [e for e in ends if e > 200]
    if ends: s = s[:min(ends)]
    s = re.sub(r"(?is)<(script|style|noscript|table)\b.*?</\1>", " ", s)
    s = re.sub(r"(?is)<sup\b.*?</sup>", "", s)
    s = re.sub(r"(?i)<br\s*/?>|</p>|</h\d>|</li>|</div>|<p\b[^>]*>", "\n", s)
    s = html.unescape(re.sub(r"<[^>]+>", " ", s))
    return "\n".join(l for l in (re.sub(r"\s+", " ", x).strip() for x in s.split("\n")) if l)


def presconf_text(pdf_bytes):
    """The Chair's opening statement and answers from the transcript (reporters' questions left out)."""
    from pypdf import PdfReader
    pages = [p.extract_text() or "" for p in PdfReader(io.BytesIO(pdf_bytes)).pages]
    lines = []
    for p in pages:
        for l in p.split("\n"):
            l = l.strip()
            if not l or re.match(r"^Page \d+ of \d+$", l) or re.search(r"Press Conference\s+(FINAL|PRELIMINARY)", l, re.I) or re.match(r"^[A-Z][a-z]+ \d{1,2}, \d{4}\s+Chair", l): continue
            lines.append(l)
    t = " ".join(lines)
    parts = re.split(r"\b([A-Z][A-Z.'\-]+(?: [A-Z][A-Z.'\-]+){0,3})\.\s", t)
    chair, keep, name = None, [], None
    for i in range(1, len(parts) - 1, 2):
        who, said = parts[i], parts[i + 1]
        if who.startswith("CHAIR"):
            name = name or who.split()[-1].title()
            keep.append(said)
    return "\n".join(keep), name


SENT_SPLIT = re.compile(r"(?<=[.!?])[\"”’)]?\s+(?=[A-Z\"“(])")
DROP = re.compile(r"^(Voting (for|against)|For media inquiries|For release at|Implementation Note|Attachment|Note:|Return to text|"
                  r"PRESENT|Last Update)", re.I)


ABBR = re.compile(r"(\b[A-Z]|\b(Mr|Ms|Mrs|Dr|Jr|Sr|St|U\.S|No|vs|e\.g|i\.e|Inc|Co|Gov|Sen|Rep|Jan|Feb|Mar|Apr|Aug|Sept?|Oct|Nov|Dec))\.$")


def split_para(para):
    out = []
    for s in SENT_SPLIT.split(para):          # don't split after an initial or an abbreviation ("Stephen I. Miran", "U.S.")
        if out and ABBR.search(out[-1]): out[-1] += " " + s
        else: out.append(s)
    return out


def sentences(text):
    out = []
    for para in text.split("\n"):
        for s in split_para(para):
            s = s.strip()
            if len(s.split()) < 6 or DROP.match(s): continue
            out.append(" ".join(s.split()[:120]))
    seen, uniq = set(), []
    for s in out:          # a repeated sentence counts once (textpipe's normalised form)
        k = tp.norm(s)
        if k not in seen: seen.add(k); uniq.append(s)
    return uniq


POLICY = re.compile(r"inflation|\bprices?\b|\bwages?\b|labou?r market|employment|\bjobs?\b|payroll|economic activity|\beconomy\b|"
                    r"\bgrowth\b|\bgdp\b|spending|\bdemand\b|federal funds|policy rate|target range|interest rates?|monetary policy|"
                    r"policy stance|restrictive|accommodat|tighten|\beas(e|ing)\b|balance sheet|securities holdings|asset purchases|"
                    r"financial conditions|tariff|rate cuts?|rate (hike|increase)s?", re.I)

# ── rule-based score: explicit stance phrases (weight 2), and subjects with the direction they move (weight 1) ──
HAWK = re.compile(r"rais(e|ing) the (target range|federal funds rate|policy rate)|(further|additional) (policy )?firming|"
                  r"tighten(ing)? (of )?(monetary )?policy|more restrictive|(remain|stay|keep|maintain)\w* (policy )?(sufficiently |appropriately )?restrictive|"
                  r"sufficiently restrictive|higher for longer|upside risks? to (the )?inflation|"
                  r"inflation (remains|has remained|is|stays) (somewhat |too |still )?(elevated|high|well above|above)|"
                  r"not (yet )?(confident|appropriate to (reduce|lower|cut))|premature to (cut|ease|lower|reduce)|"
                  r"(hold|keep|leave)\w* (the policy rate|rates|the target range|policy) (steady|unchanged|on hold|where)|"
                  r"patient (before|about|in) (cutting|lowering|easing|reducing)|no (urgency|rush|hurry) to (cut|lower|ease)|"
                  r"inflation expectations .{0,30}(rise|rising|rose|unanchor|drift(ed)? up)", re.I)
DOVE = re.compile(r"lower(ing)? the (target range|federal funds rate|policy rate)|cut(ting)? (the )?(federal funds rate|policy rate|rates)|"
                  r"rate cuts?|reduc(e|ing|tion in) the (target range|policy rate|federal funds rate)|(less|moderately|modestly) restrictive|"
                  r"(further|additional) (policy )?(easing|adjustments? (to|in) the target range)|accommodative|"
                  r"downside risks? to (employment|the labou?r market|growth|economic activity)|"
                  r"inflation (has|continues to|is) (eased|easing|ease|moderat\w*|declin\w*|com(e|ing) down|fallen|falling)|disinflation|"
                  r"labou?r market (has )?(softened|weakened|cooled|soften|weaken|cool)\w*|"
                  r"unemployment (rate )?(has )?(rose|risen|moved up|increased|edged up|rising)|(end|conclude|slow)\w* (the )?(balance sheet )?runoff|"
                  r"weak(er|ening) (labou?r|job|economic|hiring)|(neutral|normali[sz]\w*) (level|stance|setting)", re.I)
UP = r"((moved|edged|ticked|picked) up|ris(e|es|ing|en)|rose|increas\w*|higher|elevated|accelerat\w*|firm(ed|ing)?|sticky|persistent|picked up|strong|stronger|solid|robust|resilient|tight|expand\w*)"
DN = r"(declin\w*|lower|eas(ed|ing)|moderat\w*|slow\w*|cool\w*|fell|fall\w*|subsid\w*|come down|weak\w*|soft\w*|deteriorat\w*|contract\w*|decelerat\w*|loosen\w*)"
GAP = r"\W+(?:\w+\W+){0,5}?"
INF = r"(inflation|(?<!equity )(?<!asset )(?<!stock )(?<!home )(?<!house )(?<!housing )(?<!oil )(?<!energy )(?<!commodity )(?<!bond )(?<!share )prices|price pressures|wage growth|wages|core pce|inflation expectations)"
ACT = r"(economy|economic activity|(?<!earnings )(?<!profit )(?<!money )(?<!credit )(?<!loan )growth|spending|demand|labou?r market|job gains|employment|hiring|payrolls)"
UNE = r"(unemployment|jobless)"
PAIRS = [(re.compile(INF + GAP + UP, re.I), 1), (re.compile(UP + GAP + INF, re.I), 1),
         (re.compile(INF + GAP + DN, re.I), -1), (re.compile(DN + GAP + INF, re.I), -1),
         (re.compile(ACT + GAP + UP, re.I), 1), (re.compile(ACT + GAP + DN, re.I), -1),
         (re.compile(UNE + GAP + UP, re.I), -1), (re.compile(UNE + GAP + r"(low|declin\w*|fell|fall\w*|lower)", re.I), 1)]


def rule_label(s):
    v = 2 * (len(HAWK.findall(s)) - len(DOVE.findall(s)))
    for r, w in PAIRS:
        if r.search(s): v += w
    return 1 if v > 0 else -1 if v < 0 else 0


class Model:
    """FOMC-RoBERTa, int8 ONNX (fomc_model.py), batched on CPU. Labels by sentence hash are cached across rounds."""
    def __init__(self, d, cache_path):
        self.sess = None; self.cache_path = cache_path; self.cache = load(cache_path, {}) or {}
        try:
            import onnxruntime as ort
            from tokenizers import Tokenizer
            if not os.path.exists(os.path.join(d, "model_quantized.onnx")): raise FileNotFoundError("model not exported")
            so = ort.SessionOptions(); so.intra_op_num_threads = os.cpu_count() or 2
            self.sess = ort.InferenceSession(os.path.join(d, "model_quantized.onnx"), so, providers=["CPUExecutionProvider"])
            self.inputs = [i.name for i in self.sess.get_inputs()]
            self.tok = Tokenizer.from_file(os.path.join(d, "tokenizer.json"))
            self.tok.enable_truncation(max_length=256)
            pad = self.tok.token_to_id("<pad>"); pad = 1 if pad is None else pad
            self.tok.enable_padding(pad_id=pad, pad_token="<pad>")
            cfg = load(os.path.join(d, "config.json"), {}) or {}
            # gtfintechlab/FOMC-RoBERTa: LABEL_0 dovish, LABEL_1 hawkish, LABEL_2 neutral (model card)
            names = [str((cfg.get("id2label") or {}).get(str(i), "LABEL_%d" % i)).lower() for i in range(3)]
            self.map = [(-1 if "dov" in n else 1 if "hawk" in n else 0) if not n.startswith("label_") else (-1, 1, 0)[i] for i, n in enumerate(names)]
        except Exception as e:
            if os.path.isdir(d): warn("FOMC-RoBERTa unavailable (%s): rule-based score only" % e)
            self.sess = None

    def labels(self, sents, deadline):
        """[(label, p_hawk, p_dove)] or None for sentences not reached before the deadline."""
        import numpy as np
        out = [None] * len(sents); todo = []
        for i, s in enumerate(sents):
            k = hashlib.blake2b(s.encode(), digest_size=10).hexdigest()
            if k in self.cache: out[i] = self.cache[k]
            else: todo.append((i, k, s))
        todo.sort(key=lambda x: len(x[2]))
        for b in range(0, len(todo), 16):
            if time.time() > deadline: return out
            ch = todo[b:b + 16]
            enc = self.tok.encode_batch([c[2] for c in ch])
            feed = {"input_ids": np.array([e.ids for e in enc], dtype=np.int64), "attention_mask": np.array([e.attention_mask for e in enc], dtype=np.int64)}
            lg = self.sess.run(None, {k: v for k, v in feed.items() if k in self.inputs})[0]
            ex = np.exp(lg - lg.max(axis=1, keepdims=True)); p = ex / ex.sum(axis=1, keepdims=True)
            for (i, k, _), row in zip(ch, p):
                ph = float(sum(row[j] for j in range(3) if self.map[j] == 1)); pd = float(sum(row[j] for j in range(3) if self.map[j] == -1))
                lab = self.map[int(row.argmax())]
                out[i] = self.cache[k] = [lab, round(ph, 3), round(pd, 3)]
        return out

    def save(self, cap=60000):
        if self.cache_path: save(self.cache_path, dict(list(self.cache.items())[-cap:]))


LM = tp._lm_sets()


def score(doc, text, model, deadline):
    """Scores one text. Returns (summary, detail) or None when the model ran out of time (the text waits for next round)."""
    ss = sentences(text)
    pol = [s for s in ss if POLICY.search(s)]
    rl = [rule_label(s) for s in pol]
    ml = model.labels(pol, deadline) if model.sess else None
    if ml is not None and any(x is None for x in ml): return None
    labs = [m[0] for m in ml] if ml else rl
    n = len(pol); h = labs.count(1); d = labs.count(-1)
    idx = lambda L: round(100 * (L.count(1) - L.count(-1)) / len(L), 1) if L else None
    w = [x for s in ss for x in tp.words(s)]
    unc = round(100 * sum(1 for x in w if LM and x in LM["unc"]) / len(w), 2) if w and LM else None
    summ = {k: doc.get(k) for k in ("id", "kind", "speaker", "title", "venue", "date", "meeting", "url") if doc.get(k)}
    summ.update({"score": idx(labs), "rule": idx(rl), "h": h, "d": d, "n": n, "sents": len(ss), "unc": unc,
                 "engine": "model" if ml else "rules"})
    if doc["kind"] == "speech" or doc["kind"] == "testimony":
        if n < MIN_POLICY: summ["off"] = True        # not about monetary policy: listed, left out of the averages
    rows = []
    for i, s in enumerate(pol):
        ph, pd = (ml[i][1], ml[i][2]) if ml else (1.0 if rl[i] > 0 else 0.0, 1.0 if rl[i] < 0 else 0.0)
        rows.append((s, labs[i], ph, pd))
    det = {"id": doc["id"], "hawk": [[s, ph] for s, l, ph, pd in sorted(rows, key=lambda r: -r[2]) if l == 1][:6],
           "dove": [[s, pd] for s, l, ph, pd in sorted(rows, key=lambda r: -r[3]) if l == -1][:6]}
    if doc["kind"] == "statement":
        lab = {s: l for s, l, _, _ in rows}
        det["all"] = [[s, lab.get(s, 0)] for s in ss]
        det["dissent"] = [s for p in text.split("\n") for s in split_para(p) if re.match(r"Voting against", s)][:3]
    return summ, det


def fetch_text(doc):
    if doc["kind"] == "presconf":
        pg = http(doc["url"]).decode("utf-8", "replace")
        m = re.search(r'href="([^"]*FOMCpres+conf\d{8}\.pdf)"', pg, re.I)
        if not m: return None, None
        txt, chair = presconf_text(http(m.group(1)))
        return txt, chair
    return html_text(http(doc["url"])), None


# ───────────────────────────── index ─────────────────────────────
def build(docs):
    L = sorted(docs.values(), key=lambda d: (d["date"], d["id"]), reverse=True)
    def by(kind): return [d for d in L if d["kind"] == kind and d.get("score") is not None]
    def chg(a, b): return round(a - b, 1) if a is not None and b is not None else None
    for kind in ("statement", "minutes", "presconf"):
        xs = by(kind)
        for i, d in enumerate(xs): d["chg"] = chg(d["score"], xs[i + 1]["score"]) if i + 1 < len(xs) else None
    sp = [d for d in L if d["kind"] in ("speech", "testimony") and not d.get("off") and d.get("score") is not None]
    who = {}
    for d in sp: who.setdefault(d["speaker"], []).append(d)
    for xs in who.values():
        for i, d in enumerate(xs): d["chg"] = chg(d["score"], xs[i + 1]["score"]) if i + 1 < len(xs) else None
    def mean(xs): return round(sum(xs) / len(xs), 1) if xs else None
    def window(a, b):
        lo, hi = (NOW.date() - dt.timedelta(days=a)).isoformat(), (NOW.date() - dt.timedelta(days=b)).isoformat()
        xs = [d["score"] for d in sp if lo < d["date"] <= hi]
        return {"mean": mean(xs), "n": len(xs)}
    latest = {}
    for kind in ("statement", "minutes", "presconf"):
        xs = by(kind)
        if xs:
            latest[kind] = dict(xs[0]); latest[kind]["prior"] = {k: xs[1][k] for k in ("id", "date", "score")} if len(xs) > 1 else None
    st = by("statement")
    if st:   # what changed in the statement's wording, sentence by sentence (the classic Fed-watcher read)
        a = load(path("d", st[0]["id"] + ".json"), {}) or {}
        b = load(path("d", st[1]["id"] + ".json"), {}) if len(st) > 1 else {}
        A, B = [s for s, _ in a.get("all", [])], [s for s, _ in (b or {}).get("all", [])]
        labA, labB = dict((s, l) for s, l in a.get("all", [])), dict((s, l) for s, l in (b or {}).get("all", []))
        added, removed = [], []
        for op, i1, i2, j1, j2 in difflib.SequenceMatcher(None, B, A, autojunk=False).get_opcodes():
            if op in ("replace", "delete"): removed += [[s, labB.get(s, 0)] for s in B[i1:i2]]
            if op in ("replace", "insert"): added += [[s, labA.get(s, 0)] for s in A[j1:j2]]
        latest["statement"].update({"added": added[:12], "removed": removed[:12], "dissent": a.get("dissent", [])})
    people = []
    for name, xs in who.items():
        s3 = [d["score"] for d in xs[:3]]; p3 = [d["score"] for d in xs[3:6]]
        people.append({"name": name, "n": len(xs), "last": {k: xs[0].get(k) for k in ("id", "date", "title", "url", "score", "kind")},
                       "avg3": mean(s3), "prev3": mean(p3), "chg": chg(mean(s3), mean(p3))})
    people.sort(key=lambda p: p["last"]["date"], reverse=True)
    return {"latest": latest, "fedspeak": {"d30": window(30, 0), "prev30": window(60, 30), "d7": window(7, 0), "d90": window(90, 0)},
            "speakers": people, "docs": L[:500]}


def main():
    os.makedirs(path("d"), exist_ok=True)
    state = load(path("state.json"), {}) or {}
    state.setdefault("pending", {})
    docs = {d["id"]: d for d in (load(path("fed.json"), {}) or {}).get("docs", [])}
    cand = discover(state, docs)
    model = Model(MODEL_DIR, path("model-cache.json")) if cand else None
    deadline = T0 + BUDGET_S
    done = 0
    for doc in cand:
        if time.time() > deadline: break
        try:
            txt, chair = fetch_text(doc)
        except Exception as e:
            code = getattr(e, "code", None)
            if code == 404 and doc["kind"] in ("minutes", "presconf") and doc["date"] < (NOW.date() - dt.timedelta(days=60)).isoformat():
                docs[doc["id"]] = dict(doc, missing=True); state["pending"].pop(doc["id"], None); continue     # an old meeting without minutes or a press conference
            doc["tried"] = STAMP; state["pending"][doc["id"]] = doc
            if code != 404: warn("%s: %s" % (doc["id"], e))
            continue
        if not txt or len(txt) < 300:
            if doc["date"] < (NOW.date() - dt.timedelta(days=21)).isoformat():
                docs[doc["id"]] = dict(doc, missing=True); state["pending"].pop(doc["id"], None); continue   # no transcript was posted
            doc["tried"] = STAMP; state["pending"][doc["id"]] = doc     # transcript not posted yet: try again in 30 minutes
            continue
        if chair: doc["speaker"] = chair
        r = score(doc, txt, model, deadline)
        if r is None: break          # model out of time: this text and the rest wait for the next round
        summ, det = r
        save(path("d", doc["id"] + ".json"), det)
        docs[doc["id"]] = summ; state["pending"].pop(doc["id"], None); done += 1
        log("%s %s %s: scored, %d/%d policy sentences" % (doc["date"], doc["kind"], doc.get("speaker"), summ["n"], summ["sents"]))   # no scores: Actions logs are public
    if model and model.sess: model.save()
    left = len([c for c in cand if c["id"] not in docs])
    if True:
        idx = build({k: v for k, v in docs.items() if not v.get("missing")})
        idx["docs"] += [v for v in docs.values() if v.get("missing")]
        engine = "FOMC-RoBERTa (int8 ONNX) + rule-based check" if (model and model.sess) or any(d.get("engine") == "model" for d in docs.values()) else "rule-based (FOMC-RoBERTa not available)"
        out = {"fetched_at": STAMP, "engine": engine, "since": SINCE, "backlog": left, "warnings": WARN[-10:]}
        out.update(idx)
        save(path("fed.json"), out)
    save(path("state.json"), state)
    log("%d new texts scored, %d waiting, %.0fs" % (done, left, time.time() - T0))


if __name__ == "__main__":
    main()
