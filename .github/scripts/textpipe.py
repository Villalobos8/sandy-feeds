#!/usr/bin/env python3
"""Sandy shared text pipeline: clean, dedupe, filter and score short texts (posts, headlines, later speeches and releases).

Used by .github/scripts/sentiment.py (Crowd Psychology). Built to be reused by any later text feed, so it knows nothing
about where the texts come from: callers pass dicts with at least "text" (and optionally "author", "created",
"author_created", "lang", "labels") and get the same dicts back, cleaned and scored.

  dedupe(items)        exact duplicates (normalised text) and near duplicates (64-bit SimHash, banded so it stays
                       fast on tens of thousands of texts); copy-paste campaigns and reposted headlines count once
  quality(items)       drops bot-like and low-quality posts and says why: too short, cashtag spam, promotion,
                       account under 14 days old, one author flooding the sample, spam labels, not English
  Scorer.score(items)  FinBERT (ProsusAI/finbert, int8-quantised ONNX, batched on CPU) for positive / negative /
                       neutral probabilities, plus lexicons: Loughran-McDonald (finance words, also uncertainty and
                       litigation), VADER (social-media valence, emoji) extended with a finance-slang list. Each text
                       gets a tone, a bull / bear / neutral stance, emotions and narrative themes.
  aggregate(scored)    sample-level measures: positive and negative shares (kept apart, never only net), bull/bear
                       ratio, disagreement (Antweiler and Frank, 2004), emotion shares, narrative shares

FinBERT scores are cached by text hash (cache file passed by the caller), so a text is scored once however many rounds
see it. Without the model (offline, or download failed) the scorer falls back to the lexicons and says so in .engine.
"""
import hashlib, json, math, os, re, time, unicodedata, urllib.request

URL_RE = re.compile(r"https?://\S+|www\.\S+")
MENTION_RE = re.compile(r"@[\w.\-]+")
CASHTAG_RE = re.compile(r"\$[A-Za-z]{1,6}(?:\.[A-Za-z])?\b")
WORD_RE = re.compile(r"[a-z][a-z'\-]*[a-z]|[a-z]")
EMOJI_ROCKET = "\U0001F680"


def norm(text):
    """Lower case, Unicode-normalised, links and @mentions removed, whitespace collapsed: the form used for dedupe."""
    t = unicodedata.normalize("NFKC", text or "").lower()
    t = URL_RE.sub(" ", t); t = MENTION_RE.sub(" ", t)
    t = re.sub(r"[^\w$#\s]", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def words(text): return WORD_RE.findall(norm(text))


def _h64(s): return int.from_bytes(hashlib.blake2b(s.encode(), digest_size=8).digest(), "big")


def simhash(text):
    w = words(text)
    feats = [" ".join(w[i:i + 3]) for i in range(max(1, len(w) - 2))] if w else [""]
    v = [0] * 64
    for f in feats:
        h = _h64(f)
        for b in range(64): v[b] += 1 if h >> b & 1 else -1
    return sum(1 << b for b in range(64) if v[b] > 0)


def dedupe(items, max_dist=3):
    """Keep the first of each group of identical or near-identical texts. Near duplicate: SimHash within max_dist bits.
    Banding (4 × 16 bits) means only texts sharing a band are compared, so cost grows ~linearly with the sample."""
    seen, bands, kept = set(), {}, []
    stats = {"in": len(items), "exact": 0, "near": 0}
    for it in items:
        n = norm(it.get("text"))
        k = hashlib.blake2b(n.encode(), digest_size=12).hexdigest()
        if k in seen: stats["exact"] += 1; continue
        seen.add(k)
        h = simhash(n) if len(n.split()) >= 4 else None       # too short to fingerprint reliably: exact match only
        if h is not None:
            cand = set()
            for b in range(4): cand.update(bands.get((b, h >> (16 * b) & 0xFFFF), ()))
            if any(bin(h ^ c).count("1") <= max_dist for c in cand): stats["near"] += 1; continue
            for b in range(4): bands.setdefault((b, h >> (16 * b) & 0xFFFF), []).append(h)
        it["_key"] = k
        kept.append(it)
    stats["out"] = len(kept)
    return kept, stats


PROMO_RE = re.compile(r"\b(join (my|our|the)|discord|telegram|whatsapp|free (signals?|trial|alerts?)|dm (me|for)|link in (bio|profile)|"
                      r"giveaway|airdrop|promo code|use code|sign ?up|subscribe|100x|1000x|guaranteed (profit|returns?)|"
                      r"signals? group|vip group|copy (my )?trades|onlyfans)\b", re.I)


def quality(items, now=None, min_age_days=14, per_author=3):
    """Drop bot-like and low-quality posts. Returns (kept, {reason: count}). Rules are deliberately simple and visible."""
    now = now or time.time()
    drop, kept, by_author = {}, [], {}
    def no(r): drop[r] = drop.get(r, 0) + 1
    for it in items:
        t = it.get("text") or ""
        w = words(t)
        if it.get("lang") and not str(it["lang"]).startswith("en"): no("not English"); continue
        if any("spam" in str(l).lower() or l in ("!hide", "!warn") for l in it.get("labels") or []): no("labelled spam"); continue
        if len(w) < 4 or len(norm(t)) < 20: no("too short"); continue
        if len(set(m.upper() for m in CASHTAG_RE.findall(t))) > 5: no("cashtag spam"); continue
        if PROMO_RE.search(t): no("promotion"); continue
        ac = it.get("author_created")
        if ac:
            try:
                age = (now - _ts(ac)) / 86400
                if age < min_age_days: no("account under %d days" % min_age_days); continue
            except Exception: pass
        a = it.get("author")
        if a:
            by_author[a] = by_author.get(a, 0) + 1
            if by_author[a] > per_author: no("same author over %d posts" % per_author); continue
        kept.append(it)
    return kept, drop


def _ts(iso):
    import datetime as dt
    s = str(iso).replace("Z", "+00:00")
    if "." in s: s = re.sub(r"\.(\d+)", lambda m: "." + m.group(1)[:6], s)
    return dt.datetime.fromisoformat(s).timestamp()


# ───────────────────────────── lexicons ─────────────────────────────
# Finance slang the general lexicons miss or misread. valence on VADER's −4…+4 scale; stance +1 bull, −1 bear, 0 none.
SLANG = {
    "moon": (2.5, 1), "mooning": (2.5, 1), "to the moon": (3.0, 1), EMOJI_ROCKET: (2.0, 1), "tendies": (2.0, 1),
    "diamond hands": (2.0, 1), "btfd": (1.5, 1), "buy the dip": (1.5, 1), "bought the dip": (1.5, 1), "loading up": (1.5, 1),
    "loaded up": (1.5, 1), "adding more": (1.2, 1), "breakout": (1.5, 1), "ripping": (2.0, 1), "squeeze": (1.0, 1),
    "short squeeze": (1.5, 1), "gamma squeeze": (1.5, 1), "undervalued": (1.8, 1), "all time high": (1.5, 1), "ath": (1.2, 1),
    "beat and raise": (2.5, 1), "bullish": (2.5, 1), "buying calls": (1.2, 1), "bought calls": (1.2, 1), "my calls": (0.8, 1),
    "going long": (1.0, 1), "stonks": (1.0, 1), "lfg": (2.0, 1),
    "printing": (1.5, 1), "green day": (1.5, 1), "parabolic": (1.5, 1), "send it": (1.5, 1), "yolo": (1.0, 1),
    "bearish": (-2.5, -1), "buying puts": (-1.2, -1), "bought puts": (-1.2, -1), "my puts": (-0.8, -1), "shorting": (-1.0, -1), "short it": (-1.2, -1), "overvalued": (-1.8, -1),
    "bubble": (-1.8, -1), "bagholder": (-2.0, -1), "bagholding": (-2.0, -1), "bag holder": (-2.0, -1), "rekt": (-2.5, -1),
    "rug pull": (-3.0, -1), "rugged": (-2.5, -1), "paper hands": (-1.0, -1), "dump": (-1.8, -1), "dumping": (-1.8, -1),
    "crash": (-2.5, -1), "crashing": (-2.5, -1), "tanking": (-2.2, -1), "red day": (-1.5, -1), "dead cat bounce": (-2.0, -1),
    "top is in": (-1.8, -1), "sell the news": (-1.2, -1), "miss and lower": (-2.5, -1), "downgrade": (-1.8, -1),
    "upgrade": (1.8, 1), "guidance cut": (-2.5, -1), "guidance raise": (2.5, 1), "bankrupt": (-3.0, -1), "dilution": (-1.8, -1),
    "beats estimates": (1.8, 1), "beat estimates": (1.8, 1), "record revenue": (1.8, 1), "raises outlook": (2.0, 1),
    "raised outlook": (2.0, 1), "raises guidance": (2.0, 1), "raised guidance": (2.0, 1), "misses estimates": (-1.8, -1),
    "missed estimates": (-1.8, -1), "cuts outlook": (-2.0, -1), "cut outlook": (-2.0, -1), "lowers guidance": (-2.0, -1),
    "taking profits": (-0.3, -1), "trimmed": (-0.3, -1), "sold everything": (-1.5, -1), "bloodbath": (-3.0, -1),
}
# Emotion markers (Crowd Psychology). Euphoria and capitulation are the classic sentiment-extreme tells.
EMOTIONS = {
    "euphoria": r"to the moon|can'?t lose|easy money|free money|fomo|\ball[- ]in\b(?! all)|lambo|life ?changing|generational|never selling|"
                r"printing|tendies|lfg|parabolic|going vertical|\U0001F680|\U0001F911|\U0001F4B0",
    "fear": r"\bscared|\bafraid|\bworried|\bworry|\bpanic|\bfear|\bterrified|\bnervous|\bcrash|\brecession|\bcollapse|"
            r"\bmeltdown|\bsell-?off|\bbloodbath|\bblood ?bath|\bscary|\bdanger|\U0001F631|\U0001F628",
    "anger": r"\bscam|\bfraud|\brigged|\bmanipulat|\bcriminal|\bdisgust|\bfurious|\bangry|\bthieves|\bcorrupt|\bhate\b|"
             r"\bridiculous|\boutrage|\U0001F621|\U0001F92C",
    "capitulation": r"i give up|giving up|never again|i'?m out\b|sold (it )?all|sold everything|wiped out|lost everything|"
                    r"cut my losses|throw(ing)? in the towel|capitulat|done with (this|it)|can'?t take",
    "surprise": r"\bunexpected|\bshock|\bstunn|\bsurpris|\bwow\b|\bout of nowhere|\bblindsid|\bdidn'?t see|\bwtf\b|\U0001F62E|\U0001F92F",
}
EMOTIONS = {k: re.compile(v, re.I) for k, v in EMOTIONS.items()}
# Narrative themes (what story is moving the crowd). Shares are of texts matching at least one theme.
NARRATIVES = {
    "AI / data centres": r"\bai\b|artificial intelligence|data ?cent|\bgpu|chatgpt|openai|\bllm|machine learning|hyperscal|capex|\bchips?\b|semiconductor",
    "Earnings / guidance": r"earnings|\beps\b|revenue|guidance|outlook|quarter|\bq[1-4]\b|results|forecast|beat|\bmiss(ed|es)?\b",
    "Rates / Fed": r"\bfed\b|federal reserve|powell|rate (cut|hike)|interest rate|inflation|\bcpi\b|treasur|yields?\b|fomc",
    "Tariffs / trade": r"tariff|trade war|export (ban|control)|import|sanction|customs|trade deal",
    "China": r"china|chinese|beijing|xi jinping|\bprc\b",
    "Regulation / legal": r"antitrust|regulat|\bsec\b|\bftc\b|\bdoj\b|lawsuit|sued|probe|investigation|fine[ds]?\b|court|ruling",
    "M&A / deals": r"acqui|merger|takeover|buyout|\bdeal\b|stake|spin-?off",
    "Layoffs / costs": r"layoff|job cuts|cutting jobs|restructur|cost cut|headcount",
    "Products / launches": r"launch|unveil|new (product|model|chip|phone|car)|release[sd]?\b|rollout",
    "Valuation / bubble": r"valuation|bubble|overvalued|undervalued|p/?e\b|multiple|price target",
    "Buybacks / dividends": r"buyback|repurchase|dividend",
    "Short squeeze / meme": r"squeeze|meme|short interest|retail traders|wallstreetbets|\bwsb\b|apes?\b",
    "Crypto": r"bitcoin|\bbtc\b|crypto|ethereum|stablecoin|blockchain",
    "Supply chain": r"supply chain|shortage|supplier|production|factory|capacity",
    "Management": r"\bceo\b|\bcfo\b|founder|resign|steps? down|appoint|succession|executive",
}
NARRATIVES = {k: re.compile(v, re.I) for k, v in NARRATIVES.items()}
STOP = set("the a an and or of to in on for with at by from is are was were be been it its this that these those as about "
           "after before over under up down out into than then but not no so if just more most very can will would could "
           "should may might has have had do does did new says said say amid why how what who when where which their his "
           "her our your my we you they he she i me us them stock stocks shares share market markets inc corp co ltd company "
           "today week year day per vs via get got one two us".split())


def _lm_sets():
    """Loughran-McDonald master dictionary word lists, read from the installed pysentiment2 package (not copied here:
    the dictionary is free for academic and non-commercial use; Sandy is a personal, non-commercial terminal)."""
    try:
        import importlib.util, csv
        spec = importlib.util.find_spec("pysentiment2")
        p = os.path.join(os.path.dirname(spec.origin), "static", "LM.csv")
        out = {"pos": set(), "neg": set(), "unc": set(), "lit": set()}
        with open(p, newline="") as f:
            for r in csv.DictReader(f):
                w = r["Word"].lower()
                if r["Positive"] != "0": out["pos"].add(w)
                if r["Negative"] != "0": out["neg"].add(w)
                if r["Uncertainty"] != "0": out["unc"].add(w)
                if r["Litigious"] != "0": out["lit"].add(w)
        return out
    except Exception:
        return None


FINBERT_REPO = "https://huggingface.co/Xenova/finbert/resolve/main/"   # ProsusAI/finbert exported to ONNX (+ int8 copy)
FINBERT_FILES = {"onnx/model_quantized.onnx": "model_quantized.onnx", "tokenizer.json": "tokenizer.json", "config.json": "config.json"}


def ensure_finbert(d):
    """Download the quantised FinBERT once into d (the workflow caches d between runs). Returns d or None."""
    try:
        os.makedirs(d, exist_ok=True)
        for src, dst in FINBERT_FILES.items():
            p = os.path.join(d, dst)
            if os.path.exists(p) and os.path.getsize(p) > 100: continue
            req = urllib.request.Request(FINBERT_REPO + src, headers={"User-Agent": "SandyTerminal/1.0"})
            with urllib.request.urlopen(req, timeout=300) as r, open(p + ".tmp", "wb") as f:
                while True:
                    b = r.read(1 << 20)
                    if not b: break
                    f.write(b)
            os.replace(p + ".tmp", p)
        return d
    except Exception as e:
        print("::warning::FinBERT download failed (%s): lexicons only" % e, flush=True)
        return None


class Scorer:
    def __init__(self, model_dir=None, cache_path=None, batch=32, max_len=128):
        self.batch, self.max_len, self.cache_path = batch, max_len, cache_path
        self.lm = _lm_sets()
        self.vader = None
        try:
            from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
            self.vader = SentimentIntensityAnalyzer()
            self.vader.lexicon.update({k: v for k, (v, _) in SLANG.items() if " " not in k})
        except Exception: pass
        self.slang_phr = sorted(((k, v, s) for k, (v, s) in SLANG.items()), key=lambda x: -len(x[0]))
        self.sess = self.tok = None
        self.labels = None
        if model_dir:
            try:
                import onnxruntime as ort
                from tokenizers import Tokenizer
                so = ort.SessionOptions(); so.intra_op_num_threads = os.cpu_count() or 2
                self.sess = ort.InferenceSession(os.path.join(model_dir, "model_quantized.onnx"), so, providers=["CPUExecutionProvider"])
                self.tok = Tokenizer.from_file(os.path.join(model_dir, "tokenizer.json"))
                self.tok.enable_truncation(max_length=max_len)
                self.tok.enable_padding(pad_id=self.tok.token_to_id("[PAD]") or 0, pad_token="[PAD]")
                cfg = json.load(open(os.path.join(model_dir, "config.json")))
                self.labels = [cfg["id2label"][str(i)].lower() for i in range(len(cfg["id2label"]))]
                self.inputs = [i.name for i in self.sess.get_inputs()]
            except Exception as e:
                print("::warning::FinBERT unavailable (%s): lexicons only" % e, flush=True)
                self.sess = None
        self.cache = {}
        if cache_path:
            try: self.cache = json.load(open(cache_path))
            except Exception: self.cache = {}
        self.scored_now = 0

    @property
    def engine(self):
        parts = ["FinBERT (ProsusAI, int8 ONNX)"] if self.sess else []
        if self.vader: parts.append("VADER + finance slang")
        if self.lm: parts.append("Loughran-McDonald")
        return " + ".join(parts) or "none"

    def save_cache(self, cap=40000):
        if not self.cache_path: return
        items = list(self.cache.items())[-cap:]
        with open(self.cache_path + ".tmp", "w") as f: json.dump(dict(items), f, separators=(",", ":"))
        os.replace(self.cache_path + ".tmp", self.cache_path)

    def _finbert(self, texts):
        """[(pos, neg, neu)] for each text, batched; cached by text hash."""
        import numpy as np
        out = [None] * len(texts); todo = []
        for i, t in enumerate(texts):
            k = hashlib.blake2b(t.encode(), digest_size=10).hexdigest()
            if k in self.cache: out[i] = self.cache[k]
            else: todo.append((i, k, t))
        # Sort by length so each batch pads little (much faster on CPU)
        todo.sort(key=lambda x: len(x[2]))
        for b in range(0, len(todo), self.batch):
            chunk = todo[b:b + self.batch]
            enc = self.tok.encode_batch([c[2] for c in chunk])
            feed = {"input_ids": np.array([e.ids for e in enc], dtype=np.int64),
                    "attention_mask": np.array([e.attention_mask for e in enc], dtype=np.int64),
                    "token_type_ids": np.array([e.type_ids for e in enc], dtype=np.int64)}
            logits = self.sess.run(None, {k: v for k, v in feed.items() if k in self.inputs})[0]
            ex = np.exp(logits - logits.max(axis=1, keepdims=True)); p = ex / ex.sum(axis=1, keepdims=True)
            for (i, k, _), row in zip(chunk, p):
                d = dict(zip(self.labels, row.tolist()))
                v = [round(d.get("positive", 0), 4), round(d.get("negative", 0), 4), round(d.get("neutral", 0), 4)]
                out[i] = self.cache[k] = v
            self.scored_now += len(chunk)
        return out

    def lexicon(self, text):
        low = " " + norm(text) + " "
        raw = text or ""
        stance, val = 0, 0.0
        for k, v, s in self.slang_phr:
            hit = (k in raw) if not k.isascii() else (" " + k + " ") in low
            if hit:
                stance += s
                if " " in k or not k.isascii(): val += v     # single words are already in VADER's lexicon
        lmp = lmn = unc = lit = 0
        w = words(text)
        if self.lm:
            for x in w:
                if x in self.lm["pos"]: lmp += 1
                if x in self.lm["neg"]: lmn += 1
                if x in self.lm["unc"]: unc += 1
                if x in self.lm["lit"]: lit += 1
        vc = self.vader.polarity_scores(text)["compound"] if self.vader else math.tanh(val / 4)
        return {"vader": vc, "lm_pos": lmp, "lm_neg": lmn, "lm_unc": unc, "lm_lit": lit, "slang": stance, "phrases": math.tanh(val / 3), "n_words": len(w)}

    def score(self, items, social=True):
        """Adds to each item: pos, neg, neu (probabilities), tone (−1…+1), stance (+1 bull, −1 bear, 0), emo [...], nar [...]."""
        if not items: return items
        texts = [URL_RE.sub("", it.get("text") or "").strip()[:1000] for it in items]
        fb = self._finbert(texts) if self.sess else None
        for i, it in enumerate(items):
            lx = self.lexicon(texts[i])
            lm_tone = (lx["lm_pos"] - lx["lm_neg"]) / (lx["lm_pos"] + lx["lm_neg"]) if lx["lm_pos"] + lx["lm_neg"] else 0.0
            if fb:
                pos, neg, neu = fb[i]
                # FinBERT reads finance prose well but not slang or emoji: blend in VADER+slang for social posts
                tone = (0.6 * (pos - neg) + 0.4 * max(-1.0, min(1.0, lx["vader"] + 0.4 * lx["phrases"]))) if social else (0.8 * (pos - neg) + 0.2 * lm_tone)
            else:
                tone = (0.7 * lx["vader"] + 0.3 * lm_tone) if social else (0.4 * lx["vader"] + 0.6 * lm_tone)
                tone = max(-1.0, min(1.0, tone + 0.4 * lx["phrases"]))
                pos, neg = max(0.0, tone), max(0.0, -tone); neu = 1 - pos - neg
            s = tone + 0.35 * max(-2, min(2, lx["slang"]))
            it.update({"pos": round(pos, 3), "neg": round(neg, 3), "neu": round(neu, 3), "tone": round(tone, 3),
                       "stance": 1 if s > 0.25 else -1 if s < -0.25 else 0, "unc": lx["lm_unc"],
                       "emo": [k for k, r in EMOTIONS.items() if r.search(texts[i])],
                       "nar": [k for k, r in NARRATIVES.items() if r.search(texts[i])]})
        return items


def aggregate(items, min_emo=3):
    """Sample-level crowd measures. Positive and negative are kept apart (loss aversion: negative tone behaves differently)."""
    n = len(items)
    if not n: return {"n": 0}
    bull = sum(1 for x in items if x["stance"] > 0); bear = sum(1 for x in items if x["stance"] < 0)
    pos_sh = sum(1 for x in items if x["pos"] >= 0.5 or x["tone"] > 0.25) / n
    neg_sh = sum(1 for x in items if x["neg"] >= 0.5 or x["tone"] < -0.25) / n
    a = (bull - bear) / (bull + bear) if bull + bear else 0.0
    emo = {}
    for x in items:
        for e in x["emo"]: emo[e] = emo.get(e, 0) + 1
    emo_sh = {k: round(v / n, 3) for k, v in sorted(emo.items(), key=lambda kv: -kv[1])}
    dom = next(iter(emo_sh), None)
    if dom and (emo[dom] < min_emo or (len(emo) > 1 and emo[dom] < 1.25 * sorted(emo.values())[-2])): dom = None
    nar, with_nar = {}, 0
    for x in items:
        if x["nar"]: with_nar += 1
        for t in x["nar"]: nar[t] = nar.get(t, 0) + 1
    return {"n": n, "pos_share": round(pos_sh, 3), "neg_share": round(neg_sh, 3),
            "pos_mean": round(sum(x["pos"] for x in items) / n, 3), "neg_mean": round(sum(x["neg"] for x in items) / n, 3),
            "bull": bull, "bear": bear, "bull_bear": round((bull + 1) / (bear + 1), 2),
            # Antweiler and Frank (2004): 0 = everyone on one side, 1 = evenly split
            "disagreement": round(math.sqrt(max(0.0, 1 - a * a)), 3) if bull + bear else None,
            "emotions": emo_sh, "emotion": dom, "emotion_hits": sum(emo.values()),
            "narratives": {k: [v, round(v / with_nar, 3)] for k, v in sorted(nar.items(), key=lambda kv: -kv[1])}, "with_narrative": with_nar}


def terms(texts, k=8, exclude=()):
    """Most frequent two-word phrases (stop words and the entity's own name removed): the crowd's own vocabulary."""
    ex = set(w.lower() for w in exclude)
    c = {}
    for t in texts:
        w = [x for x in words(t) if x not in STOP and x not in ex and len(x) > 2]
        for bg in set(zip(w, w[1:])): c[" ".join(bg)] = c.get(" ".join(bg), 0) + 1
    return [[p, n] for p, n in sorted(c.items(), key=lambda kv: (-kv[1], kv[0])) if n >= 3][:k]


def robust_z(xs, i, lo=90, hi=7, min_n=30, floor=0.05):
    """z of xs[i] against xs[i-lo … i-hi]: (x − median) / (1.4826·MAD + floor), the rule altdata.py uses for Wikipedia.
    Median and MAD so one past spike can't hide the next; skipping the last week keeps a running story out of its own
    baseline; the floor keeps a flat baseline from turning noise into huge scores. None when the baseline is too thin."""
    base = [x for x in xs[max(0, i - lo): max(0, i - hi + 1)] if x is not None]
    if len(base) < min_n or i >= len(xs) or i < 0 or xs[i] is None: return None
    b = sorted(base); m = b[len(b) // 2]
    mad = sorted(abs(x - m) for x in b)[len(b) // 2]
    return (xs[i] - m) / (1.4826 * mad + floor)
