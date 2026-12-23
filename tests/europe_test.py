"""European financials (europe() in feeds.py) and coverage requests, with GLEIF and filings.xbrl.org faked (no network).

    python tests/europe_test.py        prints PASS / FAIL lines, exit 1 on any failure
"""
import os as _os, sys as _sys; _sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__))); from paths import *  # tests/paths.py
import importlib.util, json, os, shutil, sys

os.environ["SEC_CONTACT"] = "test@example.com"
base = OUT + "/europe"
shutil.rmtree(base, ignore_errors=True)
work, priv = base + "/out", base + "/priv"
os.makedirs(work); os.makedirs(priv)
spec = importlib.util.spec_from_file_location("feeds", REPO + "/.github/scripts/feeds.py")
f = importlib.util.module_from_spec(spec); sys.argv = ["x", work, priv]; spec.loader.exec_module(f)
f.OUT, f.PRIV = work, priv
f.time.sleep = lambda s: None
os.chdir(base)                                   # cover.json is read from the working folder
fails = 0
def check(name, ok, info=""):
    global fails
    fails += not ok
    print(("PASS " if ok else "FAIL ") + name + ("" if ok or not info else "  " + str(info)[:300]))


# ---- one report in xBRL-JSON (the shape filings.xbrl.org serves: periods end at midnight after the last day)
def fact(con, per, val, unit="iso4217:EUR", **dims):
    return {"value": str(val), "decimals": -5, "dimensions": {"concept": con, "entity": "scheme:LEI", "period": per, "unit": unit, **dims}}

def report(year, rev, prev_rev, ni, cash, prev_cash, extra=()):
    y, p = "%d-01-01T00:00:00/%d-01-01T00:00:00" % (year, year + 1), "%d-01-01T00:00:00/%d-01-01T00:00:00" % (year - 1, year)
    fs = [fact("ifrs-full:RevenueFromContractsWithCustomers", y, rev), fact("ifrs-full:RevenueFromContractsWithCustomers", p, prev_rev),
          fact("ifrs-full:ProfitLossAttributableToOwnersOfParent", y, ni),
          fact("ifrs-full:CashAndCashEquivalents", "%d-01-01T00:00:00" % (year + 1), cash),
          fact("ifrs-full:CashAndCashEquivalents", "%d-01-01T00:00:00" % year, prev_cash),
          fact("ifrs-full:RetainedEarnings", "%d-01-01T00:00:00" % (year + 1), 3 * cash),
          fact("ifrs-full:BasicEarningsLossPerShare", y, 2.5, unit="iso4217:EUR/xbrli:shares"),
          # left out: a segment (extra dimension), a company's own tag, a half-year, another currency
          fact("ifrs-full:RevenueFromContractsWithCustomers", y, 1, **{"ifrs-full:SegmentsAxis": "x:Chips"}),
          fact("asml:NetSystemSales", y, 999),
          fact("ifrs-full:RevenueFromContractsWithCustomers", "%d-01-01T00:00:00/%d-07-01T00:00:00" % (year, year), 50),
          fact("ifrs-full:CashAndCashEquivalents", "%d-01-01T00:00:00" % (year + 1), 7, unit="iso4217:USD")]
    fs += list(extra)
    return {"documentInfo": {"documentType": "https://xbrl.org/2021/xbrl-json"}, "facts": {"f%d" % i: x for i, x in enumerate(fs)}}

def span(a, b, rev, cash):
    """A report covering a to b (last day b; xBRL-JSON writes the midnight after): revenue over the span, cash at its end."""
    nxt = (f.dt.date.fromisoformat(b) + f.dt.timedelta(days=1)).isoformat()
    return {"facts": {"r": fact("ifrs-full:RevenueFromContractsWithCustomers", "%sT00:00:00/%sT00:00:00" % (a, nxt), rev),
                      "c": fact("ifrs-full:CashAndCashEquivalents", "%sT00:00:00" % nxt, cash)}}

# ---- converting one report
lines, cur, main = f.esef_lines(report(2025, 300, 250, 40, 12, 9))
check("ESEF: reporting currency from the facts", cur == "EUR", cur)
check("ESEF: main period = the fiscal year's last day", main == "2025-12-31", main)
check("ESEF: revenue both years, segment / own tag / half-year left out", lines["Revenue"]["y"] == {"2025-12-31": 300, "2024-12-31": 250}, lines.get("Revenue"))
check("ESEF: balance sheet at the year-end day (midnight after)", lines["Cash"]["i"] == {"2025-12-31": 12, "2024-12-31": 9}, lines.get("Cash"))
check("ESEF: per-share unit kept", lines["EPSBasic"]["u"] == "EUR/shares" and lines["EPSBasic"]["y"] == {"2025-12-31": 2.5}, lines.get("EPSBasic"))
check("ESEF: retained earnings at the year end (Altman Z)", lines["RetainedEarnings"]["i"] == {"2025-12-31": 36}, lines.get("RetainedEarnings"))
check("ESEF: net income from owners of the parent", lines["NetIncome"]["y"] == {"2025-12-31": 40})

# ---- fakes: world-state with ISINs, GLEIF, filings.xbrl.org
os.makedirs(work, exist_ok=True)
json.dump({"by_fund": {"IEUR": [["EURONEXT:ASML", "ASML Holding", "EQ", "NL0010273215"], ["XETR:SIE", "Siemens AG", "EQ", "DE0007236101"],
                                ["TSX:BBD.B", "Bombardier", "EQ", "CA0977518616"],
                                ["OMXCOP:QTR", "Quarterly filer", "EQ", "DK0000000001"], ["OMXCOP:JUN", "June year end", "EQ", "DK0000000002"]]}}, open(work + "/world-state.json", "w"))
LEI = {"NL0010273215": "724500Y6DUVHQD6OXN27", "DE0007236101": "W38RGI023J3WT1HWRP32", "SE0000999999": "549300PRIVATE0000001",
       "DK0000000001": "549300QUARTERLY00001", "DK0000000002": "549300JUNEYEAREND001"}
REPS = {"724500Y6DUVHQD6OXN27": {2023: report(2023, 200, 180, 30, 7, 5), 2024: report(2024, 260, 210, 35, 9, 7),   # 2024 restates 2023
                                 2025: report(2025, 300, 260, 40, 12, 9), 2022: report(2022, 180, 150, 20, 5, 4)},
        "549300PRIVATE0000001": {2025: report(2025, 50, 40, 5, 2, 1)},
        # interim reports are listed like annual ones: a quarter and a half-year after the 2025 annual report
        "549300QUARTERLY00001": {2025: report(2025, 80, 70, 8, 3, 2), "2026-03-31": span("2026-01-01", "2026-03-31", 21, 4),
                                 "2026-06-30": span("2026-01-01", "2026-06-30", 43, 5)},
        # fiscal year July-June, with a half-year report at 31 Dec (tried first, since most years end then)
        "549300JUNEYEAREND001": {"2025-06-30": span("2024-07-01", "2025-06-30", 120, 6), "2025-12-31": span("2025-07-01", "2025-12-31", 65, 8),
                                 "2024-06-30": span("2023-07-01", "2024-06-30", 100, 5)}}
calls = []
def fake_get(url):
    calls.append(url)
    if "/lei-records?filter%5Bisin%5D=" in url:
        isin = url.rsplit("=", 1)[1]
        return json.dumps({"data": [{"id": LEI[isin], "attributes": {"entity": {"legalName": {"name": "Co " + isin}}}}] if isin in LEI else []}).encode()
    if "/api/entities/" in url:
        lei = url.split("/api/entities/")[1].split("/")[0]
        pe = lambda y: y if isinstance(y, str) else "%d-12-31" % y
        data = [{"attributes": {"period_end": pe(y), "date_added": "%s-03-01" % pe(y)[:4], "fxo_id": "%s-%s" % (lei, y),
                                "json_url": "/%s/%s.json" % (lei, y), "viewer_url": "/%s/%s/viewer.html" % (lei, y)}} for y in REPS.get(lei, {})]
        return json.dumps({"data": data}).encode()
    for lei, ys in REPS.items():
        for y, r in ys.items():
            if url.endswith("/%s/%s.json" % (lei, y)): return json.dumps(r).encode()
    raise AssertionError("unexpected URL " + url)
f.eu_get = fake_get
json.dump({"symbols": [["OMXSTO:PRIV_B", "SE0000999999"], ["NASDAQ:ZZZZ", ""], ["LSE:SHEL", "GB00BP6MXD84"], ["bad", "x"]]}, open("cover.json", "w"))

f.europe()
first = list(calls)
check("europe: at most PROBES downloads per company per visit", json.load(open(work + "/europe/index.json"))["companies"]["EURONEXT:ASML"]["at"] == ""
      and len(json.load(open(work + "/europe/index.json"))["companies"]["EURONEXT:ASML"]["reports"]) == 2)
f.europe()                                                                  # second visit: the oldest of the 3
idx = json.load(open(work + "/europe/index.json"))
asml = json.load(open(work + "/europe/EURONEXT-ASML.json"))
check("europe: public stocks covered", idx["covered"] == ["EURONEXT:ASML", "OMXCOP:JUN", "OMXCOP:QTR"], idx["covered"])
check("europe: Germany has no ESEF report: marked, not covered", idx["companies"]["XETR:SIE"].get("none") == "no ESEF report", idx["companies"].get("XETR:SIE"))
check("europe: non-European exchanges skipped", "TSX:BBD.B" not in idx["companies"])
check("europe: latest 3 reports only", sorted(json.load(open(work + "/europe/index.json"))["companies"]["EURONEXT:ASML"]["reports"]) ==
      ["724500Y6DUVHQD6OXN27-2023", "724500Y6DUVHQD6OXN27-2024", "724500Y6DUVHQD6OXN27-2025"])
check("europe: same file shape as the SEC files", asml["src"] == "esef" and asml["cur"] == "EUR" and asml["sym"] == "EURONEXT:ASML" and asml["t"] == "ASML"
      and asml["f"]["Revenue"]["u"] == "EUR" and asml["lei"] == "724500Y6DUVHQD6OXN27")
check("europe: history merged across reports, later report wins (2023 restated 200 -> 210)",
      asml["f"]["Revenue"]["y"] == [["2022-12-31", 180], ["2023-12-31", 210], ["2024-12-31", 260], ["2025-12-31", 300]], asml["f"]["Revenue"]["y"])
check("europe: each fiscal year links its own report", sorted(asml["docs"]) == ["2023-12-31", "2024-12-31", "2025-12-31"]
      and asml["docs"]["2025-12-31"][3].endswith("/2025/viewer.html"), asml["docs"])

# interim reports
qtr, jun = json.load(open(work + "/europe/OMXCOP-QTR.json")), json.load(open(work + "/europe/OMXCOP-JUN.json"))
check("interim: a quarterly filer's interim reports never downloaded", not [u for u in calls if "QUARTERLY00001/2026" in u])
check("interim: only the annual report's figures", sorted(qtr["docs"]) == ["2025-12-31"] and qtr["f"]["Cash"]["i"] == [["2024-12-31", 2], ["2025-12-31", 3]],
      (qtr["docs"], qtr["f"].get("Cash")))
cj = idx["companies"]["OMXCOP:JUN"]
check("interim: June year end found after the 31 Dec half-year", cj["fye"] == "06-30" and cj["interim"] == ["549300JUNEYEAREND001-2025-12-31"], cj)
check("interim: June years merged, no half-year figures", sorted(jun["docs"]) == ["2024-06-30", "2025-06-30"]
      and jun["f"]["Revenue"]["y"] == [["2024-06-30", 100], ["2025-06-30", 120]] and jun["f"]["Cash"]["i"] == [["2024-06-30", 5], ["2025-06-30", 6]],
      (jun["docs"], jun["f"]))
check("interim: the half-year not downloaded again", sum("JUNEYEAREND001/2025-12-31" in u for u in calls) == 1)

# requested-only (prospect) stock: covered, but in no public list
priv_state = json.load(open(priv + "/europe-private.json"))
check("requests: prospect's file written", os.path.exists(work + "/europe/OMXSTO-PRIV_B.json"))
check("requests: prospect kept out of the public index", "OMXSTO:PRIV_B" not in idx["companies"] and "OMXSTO:PRIV_B" not in idx["covered"])
check("requests: prospect's state in the private folder", "OMXSTO:PRIV_B" in priv_state["companies"])
check("requests: refused exchanges and bad rows ignored", f.REQ[1] == {"OMXSTO:PRIV_B": "SE0000999999"} and f.REQ[0] == {"ZZZZ"}, f.REQ)
check("requests: prospects first", first[0].endswith("SE0000999999"), first[:2])

# next round: nothing due (weekly), nothing fetched
n = len(calls); f.europe()
check("europe: nothing fetched again within a week", len(calls) == n, calls[n:])
check("requests: private state survives a round", "OMXSTO:PRIV_B" in json.load(open(priv + "/europe-private.json"))["companies"])

# budget: an exhausted budget stops before the first request
shutil.rmtree(work + "/europe"); os.remove(priv + "/europe-private.json")
f.EUROPE_BUDGET_S = -1; n = len(calls); f.europe()
check("europe: round budget respected", len(calls) == n and json.load(open(work + "/europe/index.json"))["covered"] == [])
f.EUROPE_BUDGET_S = 999

# a new report later: only it is downloaded, figures added
f.europe(); f.europe()
REPS["724500Y6DUVHQD6OXN27"][2026] = report(2026, 340, 300, 45, 14, 12)
c = json.load(open(work + "/europe/index.json")); c["companies"]["EURONEXT:ASML"]["at"] = "2000-01-01T00:00:00Z"
json.dump(c, open(work + "/europe/index.json", "w"))
n = len(calls); f.europe()
new = [u for u in calls[n:] if u.endswith(".json")]
asml = json.load(open(work + "/europe/EURONEXT-ASML.json"))
check("europe: only the new report downloaded", new == ["https://filings.xbrl.org/724500Y6DUVHQD6OXN27/2026.json"], new)
check("europe: new year added", asml["f"]["Revenue"]["y"][-1] == ["2026-12-31", 340], asml["f"]["Revenue"]["y"][-2:])

# a company file lost (e.g. removed by hand): fetched again at once, not after a week
os.remove(work + "/europe/EURONEXT-ASML.json"); n = len(calls); f.europe()
check("europe: a lost file is fetched again", os.path.exists(work + "/europe/EURONEXT-ASML.json") and len(calls) > n)

print("\nall passed" if not fails else "\n%d FAILED" % fails)
sys.exit(1 if fails else 0)
