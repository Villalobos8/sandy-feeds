"""Sandy data job, event edge (open data only, Tier A of Sandy's data-source policy).

  events.json   IPO lock-up expiries read from the IPO prospectuses themselves (form 424B4, SEC EDGAR):
                lock-up length in days, prospectus date, early-release terms, the sentence each value was read from.
  erhist.json   Earnings-release history for every company Sandy covers: 8-K filings with Item 2.02 (results of operations)
                over the last 5 years, with the SEC acceptance time (Eastern) and accession number (read by eartone.py). feeds.py's edgar/<T>.json keeps only what the
                submissions file's "recent" block holds, which for heavy filers (banks issuing structured notes daily) is
                barely a year; this reads the older submission pages too. Each company weekly, ~60 a round.

Run from .github/workflows/data-feeds.yml after feeds.py:  python .github/scripts/events.py out
Uses feeds.py's SEC client (User-Agent with the SEC_CONTACT secret, at most ~7 requests a second). Refreshed every
6 hours; each prospectus is read once and kept, so a round costs a few full-text searches plus the new prospectuses.

How a lock-up is found (and when it is dropped rather than guessed):
  1. EDGAR full-text search: 424B4 prospectuses of the last ~13 months that mention a lock-up and an initial public offering.
  2. The prospectus must say there has been no public market for the shares (an IPO, not a follow-on); blank-check
     companies (SPACs) are skipped: their founder-share lock-ups run to a business combination, not a date.
  3. The prospectus date is read from its own text ("The date of this prospectus is …", else the dealer-delivery line "Until
     <date> (25 days after the date of this prospectus)"); the lock-up length from passages that mention a lock-up and
     "N days after/following the date of this prospectus" (or the closing of the offering: then counted from the settlement
     date) or "an N-day lock-up". Lengths under 60 days are ignored (25 and 30 days are the delivery period and the
     underwriters' option). Each length said of directors, officers or holders is a release stage (stages), else the most
     frequent length alone; other lengths found (e.g. 90 days for the company itself) are listed. No date or no length →
     not published.
  4. Early-release wording (the lock-up can end sooner, often after an earnings release or above a share price) is flagged
     with its sentence, so the page can say the date shown is the latest it can be.
"""
import datetime as dt, html as htmlmod, json, os, re, sys, urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import feeds as F   # noqa: E402  (shares OUT, the SEC client, load/save, warn/log)

NUMS = {"thirty": 30, "forty-five": 45, "sixty": 60, "ninety": 90, "one hundred twenty": 120, "one hundred fifty": 150,
        "one hundred eighty": 180, "two hundred seventy": 270, "three hundred sixty-five": 365, "three hundred sixty": 360}
MONTHS = {m: i for i, m in enumerate(["january", "february", "march", "april", "may", "june", "july", "august", "september",
                                       "october", "november", "december"], 1)}


def text_of(raw):
    t = raw.decode("utf8", "replace") if isinstance(raw, bytes) else raw
    t = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", t)
    t = re.sub(r"(?s)<[^>]+>", " ", t)
    t = htmlmod.unescape(t).replace(" ", " ").replace("’", "'").replace("“", '"').replace("”", '"')
    t = t.replace("‐", "-").replace("‑", "-").replace("–", "-").replace("—", "-")
    return re.sub(r"\s+", " ", t)


def sentences(t, pat, width=420):
    """Short windows of text around each match (the 'sentence' a value was read from)."""
    out = []
    for m in re.finditer(pat, t, re.I):
        a = max(0, m.start() - width // 2)
        s = t[a:m.end() + width // 2]
        out.append(s.strip())
    return out


DATE = r"(january|february|march|april|may|june|july|august|september|october|november|december)\s+(\d{1,2})\s*,?\s*(\d{4})"


def parse_date(s):
    m = re.search(DATE, s, re.I)
    if not m: return None
    try: return dt.date(int(m.group(3)), MONTHS[m.group(1).lower()], int(m.group(2))).isoformat()
    except ValueError: return None


def prospectus_date(t):
    """The prospectus date as the prospectus states it; else from the dealer-delivery line ("Until <date> (25 days after
    the date of this prospectus)"), which every IPO prospectus carries."""
    m = re.search(r"the date of this prospectus is\s+" + DATE, t, re.I) or re.search(r"prospectus dated\s+" + DATE, t, re.I)
    if m: return parse_date(m.group(0)), "stated"
    m = re.search(r"(?:until|through and including)\s+" + DATE + r"\s*\(\s*(?:the\s+)?(\d{1,2})(?:th|st|nd|rd)?\s+days?\s+after\s+the\s+date\s+of\s+this\s+prospectus", t, re.I)
    if m:
        d = parse_date(m.group(0))
        if d: return (dt.date.fromisoformat(d) - dt.timedelta(days=int(m.group(4)))).isoformat(), "from the dealer-delivery date"
    return None, None


NUM = r"(\d{2,3}|" + "|".join(sorted(NUMS, key=len, reverse=True)) + r")(?:\s*\(\d{2,3}\))?"
# "<N> days ... after the date of this prospectus" (also "following", "from"; or after the closing/completion of the offering)
LEN = re.compile(NUM + r"[\s-]+days?\b(?=([^.;]{0,140}?)\b(?:after|following|from|of)\s+(?:the\s+)?(?:date\s+of\s+(?:the\s+)?)?(this\s+prospectus|the\s+final\s+prospectus|final\s+prospectus|closing|completion|consummation|pricing|listing|commencement\s+of\s+trading))", re.I)   # lookahead: "90 days (for us) or 180 days (…) following" gives both
# "a <N>-day lock-up period"
LEN2 = re.compile(NUM + r"[\s-]+day\s+(?:lock-?\s?up|restricted|market\s+stand-?off)", re.I)
INSIDERS = re.compile(r"officers|directors|holders|stockholders|shareholders|equityholders|security ?holders", re.I)


def said_of_insiders(t, m):
    """Does this length apply to directors, officers or holders? A parenthesis right after "N days" decides alone
    ("90 days (for us) or 180 days (for our directors…)"); otherwise the sentence up to the number."""
    pm = re.match(r"\s*\(([^)]{1,100})\)", t[m.end():m.end() + 110])
    if pm and not re.fullmatch(r"\s*\d{2,3}\s*", pm.group(1)): return bool(INSIDERS.search(pm.group(1)))
    start = max(t.rfind(". ", 0, m.start()), m.start() - 500)
    return bool(INSIDERS.search(t[start:m.end() + 40]))


def parse_prospectus(t):
    """Text of a 424B4 → (dict, None), or (None, reason) when it is not a usable IPO lock-up."""
    low = t.lower()
    if "blank check" in low and "business combination" in low: return None, "blank-check company (SPAC)"
    if not re.search(r"(prior to|before|until) (this|the) offering,? there (has|have) been no (established )?public (trading )?market", low) \
       and not re.search(r"there is (currently )?no (established )?public (trading )?market for (our|the)", low):
        return None, "not an IPO (no 'no public market' statement)"
    pdate, how = prospectus_date(t)
    if not pdate: return None, "no prospectus date"
    found, quote, insider, base = {}, {}, set(), {}
    for rx in (LEN, LEN2):
        for m in rx.finditer(t):
            # The sentence itself must be about a lock-up; Rule 144/701 waiting periods and a purchase agreement's own
            # standstill (best-efforts offerings: "from the closing date (as defined in the Securities Purchase Agreement)")
            # are not insiders' lock-ups
            sent = t[max(t.rfind(". ", 0, m.start()), m.start() - 700):m.end() + 200]
            sl = sent.lower()
            if not re.search(r"lock-?\s?up|market stand-?off|agreed with the underwriters|agreements? with the (underwriters|representatives)", sl): continue
            if re.search(r"rule (144|701)", t[max(t.rfind(". ", 0, m.start()), m.start() - 300):m.end() + 80], re.I): continue
            if re.search(r"securities purchase agreement", t[m.end():m.end() + 160], re.I): continue
            v = m.group(1).lower(); d = int(v) if v.isdigit() else NUMS.get(v)
            if not d or d < 60 or d > 730: continue      # 25-30 days: prospectus delivery and the underwriters' option, not lock-ups
            found[d] = found.get(d, 0) + 1
            quote.setdefault(d, t[max(0, m.start() - 220):m.end() + 60].strip())
            if said_of_insiders(t, m): insider.add(d)
            if rx is LEN: base.setdefault(d, "prospectus" if re.search("prospectus|pricing", m.group(3), re.I) else "closing")
    # "beginning 181 days after" (Shares eligible for future sale) is the day after a 180-day lock-up: the same stage
    for d in list(found):
        if d - 1 in found: found[d - 1] += found.pop(d); insider.discard(d)
    if not found: return None, "no lock-up length found"
    # Insiders' lock-ups are the ones that free shares: every length said of directors, officers or holders is a release
    # stage (some IPOs release in steps, e.g. 180 and 365 days); without such wording, the most frequent length alone.
    lens = sorted(insider) if insider else [max(found, key=lambda d: (found[d], d))]
    days = lens[0]
    m = re.search(r"on or about\s+" + DATE, t, re.I)
    settle = parse_date(m.group(0)) if m else None
    if settle and not 0 <= (dt.date.fromisoformat(settle) - dt.date.fromisoformat(pdate)).days <= 7: settle = None
    def end_of(d):   # counted from the closing when the prospectus says so: the settlement date "on or about <date>"
        st = dt.date.fromisoformat(settle if base.get(d) == "closing" and settle else pdate)
        return (st + dt.timedelta(days=d)).isoformat()
    stages = [{"days": d, "expiry": end_of(d), "from": base.get(d, "prospectus"), "quote": quote[d][:400]} for d in lens]
    early = None
    for s in sentences(t, r"(early release|released early|earlier of|shall terminate|will terminate|terminate early|closing price of our (common stock|class a common stock|ordinary shares|ads))", 500):
        sl = s.lower()
        if ("lock-up" in sl or "lockup" in sl or "restricted period" in sl) and ("earnings" in sl or "closing price" in sl or "trading day" in sl or "earlier of" in sl):
            early = s[:500]; break
    sym = re.search(r"under the (?:trading )?symbols? \"?([A-Z]{1,5}(?:\.[A-Z])?)\"?", t)
    return {"priced": pdate, "date_how": how, "days": days, "from": base.get(days, "prospectus"), "expiry": stages[0]["expiry"], "stages": stages,
            "others": sorted(d for d in found if d not in lens), "quote": quote[days][:400], "early": early, "sym": sym.group(1) if sym else None}, None


def debug(acc, url, why, t):
    """Test runs only: print the passages the parser looked at, to tune it on real prospectuses."""
    F.log("---- %s %s: %s" % (acc, url, why))
    pats = {"no prospectus date": r"prospectus (is )?dated|date of this prospectus", "no lock-up length found": r"lock-?up",
            "not an IPO (no 'no public market' statement)": r"public market"}
    for s in sentences(t, pats.get(why, r"lock-?up"), 300)[:4]: F.log("   | " + s)


def efts(q, forms, start, end, frm=0):
    url = "https://efts.sec.gov/LATEST/search-index?" + urllib.parse.urlencode({"q": q, "forms": forms, "dateRange": "custom", "startdt": start, "enddt": end, "from": frm})
    return json.loads(F.sec_get(url))


def lockups():
    if not F.SEC_CONTACT:
        F.warn("SEC_CONTACT secret is not set: lock-up expiries (events.json) are skipped"); return
    old = F.load("events.json") or {}
    if F.age_h(old) < 6 and not os.environ.get("EVENTS_FORCE"): return
    seen = old.get("seen") or {}          # accession → "ok" or the reason it was dropped (each prospectus read once)
    rows = {r["acc"]: r for r in (old.get("lockups") or [])}
    start = (F.NOW - dt.timedelta(days=400)).strftime("%Y-%m-%d"); end = F.NOW.strftime("%Y-%m-%d")
    hits, total = [], None
    try:
        for frm in range(0, 1000, 100):
            j = efts('"lock-up" "initial public offering"', "424B4", start, end, frm)
            hh = (j.get("hits") or {}).get("hits") or []
            total = ((j.get("hits") or {}).get("total") or {}).get("value")
            hits += hh
            if len(hh) < 100: break
    except Exception as e:
        F.warn("EDGAR full-text search failed, keeping previous lock-ups: %s" % e); return
    budget, read, kept, dropped = int(os.environ.get("EVENTS_BUDGET", "40")), 0, 0, {}
    for h in sorted(hits, key=lambda h: (h.get("_source") or {}).get("file_date", ""), reverse=True):
        src = h.get("_source") or {}
        acc = src.get("adsh") or h.get("_id", "").split(":")[0]
        fn = h.get("_id", "").split(":")[-1]
        if not acc or acc in seen or not fn: continue
        if read >= budget: break
        ciks = src.get("ciks") or []
        if not ciks: continue
        cik = int(ciks[0])
        url = "https://www.sec.gov/Archives/edgar/data/%d/%s/%s" % (cik, acc.replace("-", ""), fn)
        try:
            raw = F.sec_get(url, timeout=90); read += 1
        except Exception as e:
            F.warn("424B4 %s unreadable: %s" % (acc, e)); continue
        r, why = parse_prospectus(text_of(raw))
        if not r:
            seen[acc] = [why, url]; dropped[why] = dropped.get(why, 0) + 1
            if os.environ.get("EVENTS_DEBUG"): debug(acc, url, why, text_of(raw))
            continue
        name = (src.get("display_names") or [""])[0]
        tick = re.search(r"\(([A-Z.\-]{1,6}(?:, [A-Z.\-]{1,6})*)\)\s+\(CIK", name)
        r.update({"acc": acc, "cik": cik, "filed": src.get("file_date"), "url": url,
                  "name": re.sub(r"\s+\(.*$", "", name).strip() or None,
                  "ticker": (tick.group(1).split(",")[0] if tick else None) or r.get("sym")})
        r.pop("sym", None)
        rows[acc] = r; seen[acc] = ["ok", url]; kept += 1
    cut = (F.NOW - dt.timedelta(days=30)).strftime("%Y-%m-%d")
    out = sorted((r for r in rows.values() if max(x["expiry"] for x in r.get("stages") or [r]) >= cut), key=lambda r: r["expiry"])
    F.save("events.json", {"fetched_at": F.STAMP, "source": "SEC EDGAR: 424B4 IPO prospectuses (full-text search), lock-up terms as written in each prospectus",
                           "search_hits": total, "lockups": out, "seen": seen,
                           "method": "each stage: expiry = prospectus date (or settlement date, when the lock-up runs from the closing) + the length in days stated in the prospectus; early-release terms flagged, not applied"})
    F.log("Lock-ups: %d prospectuses read (%d kept, dropped: %s), %d published" % (read, kept, json.dumps(dropped), len(out)))


def earnings_history():
    if not F.SEC_CONTACT: return
    old = F.load("erhist.json") or {}
    er, at = old.get("er") or {}, old.get("at") or {}
    idx = F.load("edgar/index.json") or {}
    comp = idx.get("companies") or {}
    uni = [t for t in (idx.get("covered") or []) if (comp.get(t) or {}).get("cik")]
    week = (F.NOW - dt.timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    # a company whose rows predate the accession column (added for earnings tone, eartone.py) is due now
    due = sorted((t for t in uni if at.get(t, "") < week or any(len(r) < 3 for r in er.get(t) or [])), key=lambda t: at.get(t, ""))
    budget = int(os.environ.get("ERHIST_BUDGET", "60"))
    cut = (F.NOW - dt.timedelta(days=5 * 365 + 30)).strftime("%Y-%m-%d")
    done = 0
    for t in due[:budget]:
        cik = int(comp[t]["cik"])
        try:
            j = json.loads(F.sec_get("https://data.sec.gov/submissions/CIK%010d.json" % cik))
            blocks = [(j.get("filings") or {}).get("recent") or {}]
            for f in (j.get("filings") or {}).get("files") or []:     # older pages, newest first, only those reaching back 5 years
                if f.get("filingTo", "") >= cut and f.get("name"):
                    blocks.append(json.loads(F.sec_get("https://data.sec.gov/submissions/" + f["name"])))
            rows = {}
            for b in blocks:
                n = len(b.get("form") or [])
                for form, items, acc, an in zip(b.get("form") or [], b.get("items") or [""] * n, b.get("acceptanceDateTime") or [""] * n,
                                                b.get("accessionNumber") or [""] * n):
                    if form == "8-K" and "2.02" in (items or "") and acc[:10] >= cut:
                        d, hm = acc[:10], acc[11:16]
                        if d not in rows or hm < rows[d][0]: rows[d] = (hm, an)      # first 2.02 filing of the day
            er[t] = sorted(([d, hm, an] for d, (hm, an) in rows.items()), reverse=True)[:24]
            at[t] = F.STAMP; done += 1
        except Exception as e:
            F.warn("SEC submissions history %s failed: %s" % (t, e))
    F.save("erhist.json", {"fetched_at": F.STAMP, "source": "SEC EDGAR submissions: 8-K filings with Item 2.02, acceptance time (Eastern), accession number, last 5 years",
                           "cols": ["date", "accepted_et", "accession"], "er": er, "at": at})
    F.log("Earnings history: %d refreshed, %d due, %d companies" % (done, len(due), len(er)))


if __name__ == "__main__":
    os.makedirs(F.OUT, exist_ok=True)
    try:
        lockups()
    except Exception as e:
        F.warn("events.py lock-ups crashed: %s: %s" % (type(e).__name__, e))
    try:
        earnings_history()
    except Exception as e:
        F.warn("events.py earnings history crashed: %s: %s" % (type(e).__name__, e))
