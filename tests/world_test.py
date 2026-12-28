"""Index members, world listings and the SEC universe in feeds.py, with SEC and OpenFIGI faked (no network).

    python tests/world_test.py        prints PASS / FAIL lines, exit 1 on any failure
"""
import os as _os, sys as _sys; _sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__))); from paths import *  # tests/paths.py
import importlib.util, json, os, shutil, sys

os.environ["SEC_CONTACT"] = "test@example.com"
work = OUT + "/world"
shutil.rmtree(work, ignore_errors=True); os.makedirs(work)
spec = importlib.util.spec_from_file_location("feeds", REPO + "/.github/scripts/feeds.py")
f = importlib.util.module_from_spec(spec); sys.argv = ["x", work]; spec.loader.exec_module(f)
f.OUT = work
f.time.sleep = lambda s: None
fails = 0
def check(name, ok):
    global fails
    fails += not ok
    print(("PASS " if ok else "FAIL ") + name)

# ---- ticker → TradingView symbol
T = f.tv_symbol
check("Xetra", T("SIE", "GY", "SIEMENS AG-REG") == "XETR:SIE")
check("Euronext Paris / Amsterdam / Lisbon / Dublin", [T("MC", "FP"), T("ASML", "NA"), T("EDP", "PL"), T("RYA", "ID")] ==
      ["EURONEXT:MC", "EURONEXT:ASML", "EURONEXT:EDP", "EURONEXT:RYA"])
check("Nordic share class from OpenFIGI name", T("VOLVB", "SS", "VOLVO AB-B SHS", "Volvo AB") == "OMXSTO:VOLV_B")
check("Helsinki share class stays joined", T("KESKOB", "FH", "KESKO OYJ-B SHS", "Kesko Oyj") == "OMXHEX:KESKOB" and T("METSB", "FH", "METSA BOARD OYJ-B") == "OMXHEX:METSB")
check("Helsinki plain ticker", T("FORTUM", "FH", "FORTUM OYJ") == "OMXHEX:FORTUM")
check("one-off TradingView name (Nordea in Helsinki)", T("NDA", "FH", "NORDEA BANK ABP") == "OMXHEX:NDA_FI")
check("Nordic share class from fund name", T("NOVOB", "DC", "NOVO NORDISK A/S", "Novo Nordisk A/S, Class B") == "OMXCOP:NOVO_B")
check("Nordic ticker without class stays whole", T("NOKIA", "FH", "NOKIA OYJ", "Nokia Oyj") == "OMXHEX:NOKIA")
check("Nordic: a final letter that is not the class is kept", T("EQNR", "NO", "EQUINOR ASA", "Equinor ASA") == "OSL:EQNR")
check("Toronto class with dot", T("BBD/B", "CN", "BOMBARDIER INC-B", "") == "TSX:BBD.B")
check("Vienna, Warsaw, Australia, Brazil", [T("OMV", "AV"), T("PKN", "PW"), T("BHP", "AU"), T("PETR4", "BZ")] ==
      ["VIE:OMV", "GPW:PKN", "ASX:BHP", "BMFBOVESPA:PETR4"])
check("London / Tokyo / Hong Kong / Mexico left out", [T("SHEL", "LN"), T("7203", "JT"), T("700", "HK"), T("WALMEX", "MM")] == [None] * 4)
check("odd ticker refused", T("A B$C", "GY") is None and T("", "GY") is None)

# ---- fakes: SEC fund list, N-PORT filings, OpenFIGI
HOLD = {  # fund → [(isin, name, weight, country)]
    "IEUR": [("DE0007236101", "Siemens AG", 2.0, "DE"), ("SE0000115446", "Volvo AB, Class B", 0.5, "SE"),
             ("GB00BP6MXD84", "Shell PLC", 3.0, "GB"), ("FR0000121014", "LVMH", 2.5, "FR")],
    "EPOL": [("PLPKN0000018", "Orlen SA", 10.0, "PL")], "EWC": [("CA0977518616", "Bombardier Inc, Class B", 1.0, "CA")],
    "EWZ": [("BRPETRACNPR6", "Petrobras", 9.0, "BR")], "EWA": [("AU000000BHP4", "BHP Group Ltd", 11.0, "AU")],
    "IJH": [("US0000000001", "Mid Co", 0.4, "US"), ("US0000000002", "Other Mid", 0.3, "US")],
    "IJR": [("US0000000003", "Small Co", 0.2, "US")], "IWB": [("US0000000001", "Mid Co", 0.1, "US")],
    "IWM": [("US0000000004", "Tiny Co", 0.05, "US"), ("US0000000005", "Tiny Two", 0.04, "US")],
    "IVV": [("US0378331005", "Apple Inc", 7.0, "US")], "QQQ": [("US0378331005", "Apple Inc", 9.0, "US")],
    "FEZ": [("FR0000121014", "LVMH", 5.0, "FR")], "DAX": [("DE0007236101", "Siemens AG", 9.0, "DE")],
}
FIGI = {"DE0007236101": ("SIE", "GY", "SIEMENS AG-REG"), "SE0000115446": ("VOLVB", "SS", "VOLVO AB-B SHS"),
        "GB00BP6MXD84": ("SHEL", "LN", "SHELL PLC"), "FR0000121014": ("MC", "FP", "LVMH MOET HENNESSY"),
        "PLPKN0000018": ("PKN", "PW", "ORLEN SA"), "CA0977518616": ("BBD/B", "CN", "BOMBARDIER INC-B"),
        "BRPETRACNPR6": ("PETR4", "BZ", "PETROBRAS - PETROLEO BRAS-PR"), "AU000000BHP4": ("BHP", "AU", "BHP GROUP LTD"),
        "US0000000001": ("MIDC", "US", "MID CO"), "US0000000002": ("OTHM", "US", "OTHER MID"), "US0000000003": ("SMLC", "US", "SMALL CO"),
        "US0000000004": ("TINY", "US", "TINY CO"), "US0000000005": ("TWO", "US", "TINY TWO"), "US0378331005": ("AAPL", "US", "APPLE INC")}
SERIES = {}
for i, etf in enumerate(HOLD): SERIES["S%09d" % i] = etf
FUNDS = {"fields": ["cik", "seriesId", "classId", "symbol"], "data": [[1000 + i, s, "C1", etf] for s, etf in SERIES.items() for i in [0]]}
seen_series = []

def fake_sec(url, timeout=60):
    if "company_tickers_mf.json" in url: return json.dumps(FUNDS).encode()
    if "browse-edgar" in url:
        ser = url.split("CIK=")[1].split("&")[0]; seen_series.append(ser)
        return ('<feed><entry><accession-num>0000-%s</accession-num><filing-date>2026-11-28</filing-date></entry></feed>' % ser).encode()
    if "primary_doc.xml" in url:
        acc = url.split("/")[-2]
        ser = next(s for s in list(SERIES) + [ix.get("series") for ix in f.INDICES.values() if ix.get("series")] if s and s in acc)
        etf = SERIES.get(ser) or next(ix["etf"] for ix in f.INDICES.values() if ix.get("series") == ser)
        blocks = "".join('<invstOrSec><name>%s</name><pctVal>%s</pctVal><assetCat>EC</assetCat><isin value="%s"/><invCountry>%s</invCountry></invstOrSec>'
                         % (n, w, i, c) for i, n, w, c in HOLD[etf])
        return ("<x><repPdDate>2026-09-30</repPdDate>%s</x>" % blocks).encode()
    raise AssertionError("unexpected SEC url " + url)
f.sec_get = fake_sec

figi_calls = []
def fake_get(url, ua=None, data=None, headers=None, timeout=60, tries=2):
    assert "openfigi" in url, url
    ids = [x["idValue"] for x in json.loads(data)]; figi_calls.append(len(ids))
    return json.dumps([{"data": [{"ticker": FIGI[i][0], "exchCode": FIGI[i][1], "name": FIGI[i][2]}]} if i in FIGI else {"warning": "none"} for i in ids]).encode()
f.get = fake_get

# ---- members: a round whose OpenFIGI budget is used up leaves indices pending; the next round finishes them
f.FIGI_BUDGET_S = 0
f.members()
m = json.load(open(work + "/members.json"))
check("members: all 8 indices written", sorted(m["indices"]) == sorted(f.INDICES))
check("members: OpenFIGI stopped by the round budget (pending marked)", not figi_calls and all(ix.get("pending") for ix in m["indices"].values()))
check("members: cik stored for the MEMB source link", all(ix.get("cik") for ix in m["indices"].values()))
f.FIGI_BUDGET_S = 999; f.FIGI_SPENT[0] = 0
f.members()
m = json.load(open(work + "/members.json"))
check("members: next round resolves the rest", not any(ix.get("pending") for ix in m["indices"].values()))
check("members: Russell 2000 tickers", [r[0] for r in m["indices"]["RTY"]["m"]] == ["TINY", "TWO"])
calls = len(seen_series); f.members()
check("members: nothing re-read within 24 h when complete", len(seen_series) == calls)

# ---- world listings
f.world()
w = json.load(open(work + "/world.json"))
syms = [r[0] for r in w["rows"]]
check("world: charting exchanges kept", syms == sorted(["XETR:SIE", "OMXSTO:VOLV_B", "EURONEXT:MC", "GPW:PKN", "TSX:BBD.B", "BMFBOVESPA:PETR4", "ASX:BHP"]))
check("world: London left out", not any(s.startswith("LSE:") for s in syms))
check("world: rows shaped like symbols.json", all(len(r) == 3 and r[2] == "EQ" and r[1] for r in w["rows"]))
check("world: per-fund lists kept out of the published file", "by_fund" not in w and os.path.exists(work + "/world-state.json"))
calls = len(seen_series); f.world()
check("world: nothing re-read within 24 h when complete", len(seen_series) == calls)
st = json.load(open(work + "/world-state.json")); st["map"] = f.WORLD_MAP - 1; st["by_fund"] = {k: [["OLD:X", "old", "EQ"]] for k in st["by_fund"]}
json.dump(st, open(work + "/world-state.json", "w"))
figi_before = len(figi_calls); f.world()
w2 = json.load(open(work + "/world.json"))
check("world: a new mapping version re-maps every fund, from the OpenFIGI cache", [r[0] for r in w2["rows"]] == syms and len(figi_calls) == figi_before)

# ---- SEC universe: US members of the six US indices + the screens files
open("terminal.html", "w").write('x "NASDAQ:NVDA" y')
open("industries.js", "w").write('syms: [["NYSE:BRK_B", "Berkshire"], ["XETR:SIE", "Siemens"]]')
try:
    u = f.edgar_universe()
finally:
    os.remove("terminal.html"); os.remove("industries.js")
check("universe: index members from S&P 400/600 and Russell", {"MIDC", "OTHM", "SMLC", "TINY", "TWO", "AAPL"} <= u)
check("universe: screen stocks from terminal.html and industries.js", {"NVDA", "BRK.B"} <= u and "SIE" not in u)

# ---- world-state keeps each stock's ISIN (for the European annual reports; world.json stays 3 columns)
st = json.load(open(work + "/world-state.json"))
check("world: ISIN kept per stock in the state file", any(r[0] == "XETR:SIE" and r[3] == "DE0007236101" for rows in st["by_fund"].values() for r in rows))

# ---- SEC: a requested (prospect) US stock is covered, but kept out of the public index
f.PRIV = work + "-priv"; shutil.rmtree(f.PRIV, ignore_errors=True); os.makedirs(f.PRIV)
f.CIKS = {"AAPL": [320193, "Apple Inc"], "ZZZZ": [999, "Prospect Co"]}
f.edgar_universe = lambda: {"AAPL"}
f.submissions = lambda cik: ([], [])
FACTS = {"facts": {"us-gaap": {"Revenues": {"units": {"USD": [{"start": "2025-01-01", "end": "2025-12-31", "val": 10, "form": "10-K",
                                                                 "filed": "2026-02-01", "accn": "0001-26-1"}]}}}}}
f.sec_get = lambda url, timeout=60: json.dumps(FACTS).encode() if "companyfacts" in url else fake_sec(url)
open("cover.json", "w").write(json.dumps({"symbols": [["NASDAQ:ZZZZ", ""], ["NASDAQ:AAPL", ""]]})); f.REQ = None
try: f.edgar()
finally: os.remove("cover.json")
idx = json.load(open(work + "/edgar/index.json"))
check("SEC: requested stock's file written", os.path.exists(work + "/edgar/ZZZZ.json"))
check("SEC: requested-only stock not in the public index", idx["covered"] == ["AAPL"] and "ZZZZ" not in idx["companies"])
check("SEC: its state kept in the private folder", "ZZZZ" in json.load(open(f.PRIV + "/edgar-private.json"))["companies"])
check("SEC: a requested stock already public stays public", "AAPL" in idx["companies"])

# ---- SEC: a company that moved to a new filer (holding company) keeps the history of its earlier CIK
def fq(end, start, val, form, filed, accn):
    return {"start": start, "end": end, "val": val, "form": form, "filed": filed, "accn": accn}
NEW = {"entityName": "New Holdings", "facts": {"us-gaap": {"Revenues": {"units": {"USD": [
    fq("2026-09-30", "2026-07-01", 113, "10-Q", "2026-11-02", "0002-26-20")]}}}}}
OLD = {"entityName": "Old Corp", "facts": {"us-gaap": {"Revenues": {"units": {"USD": [
    fq("2025-12-31", "2025-01-01", 400, "10-K", "2026-02-20", "0001-26-5"), fq("2024-12-31", "2024-01-01", 380, "10-K", "2025-02-20", "0001-25-5"),
    fq("2026-09-30", "2026-07-01", 999, "10-Q", "2026-10-01", "0001-26-9")]}},       # same quarter, filed earlier: the new filer's wins
    "Assets": {"units": {"USD": [{"end": "2025-12-31", "val": 450, "form": "10-K", "filed": "2026-02-20", "accn": "0001-26-5"}]}}}}}
f.CIKS = {"NEWH": [2115436, "New Holdings"]}
f.edgar_universe = lambda: {"NEWH"}
subs = {2115436: ([["2026-10-30", "dmh"]], [["0002-26-20", "10-Q", "2026-11-02T08:00", "", "q.htm"]]), 34088: ([["2026-01-30", "bmo"], ["2026-10-30", "dmh"]], [])}
f.submissions = lambda cik: subs[cik]
f.sec_get = lambda url, timeout=60: json.dumps(NEW if "0002115436" in url else OLD).encode()
f.edgar()
x = json.load(open(work + "/edgar/NEWH.json"))
check("SEC predecessor: fiscal years from the earlier filer", x["f"]["Revenue"]["y"] == [["2024-12-31", 380], ["2025-12-31", 400]])
check("SEC predecessor: the new filer wins a period both reported", x["f"]["Revenue"]["q"] == [["2026-09-30", 113]])
check("SEC predecessor: balance sheet and filings kept", x["f"]["Assets"]["i"] == [["2025-12-31", 450]] and x["docs"]["2025-12-31"][0] == "0001-26-5" and x["fl"][0][0] == "0002-26-20")
check("SEC predecessor: earnings dates of both filers, no repeats", x["er"] == [["2026-10-30", "dmh"], ["2026-01-30", "bmo"]])
check("SEC predecessor: name of the current filer", x["name"] == "New Holdings")

# ---- SEC tags filed by companies without gross interest expense or cost of goods (MasTec, Baker Hughes)
fy = lambda v, tag: {tag: {"units": {"USD": [fq("2025-12-31", "2025-01-01", v, "10-K", "2026-02-20", "0003-26-1")]}}}
g = {}
for v, tag in ((-40, "InterestIncomeExpenseNet"), (25, "InterestExpenseOperating"), (700, "CostOfGoodsAndServiceExcludingDepreciationDepletionAndAmortization"),
               (900, "CostOfGoodsAndServicesSold")): g.update(fy(v, tag))
lines = f.trim_facts({"facts": {"us-gaap": g}})[0]
check("SEC tags: InterestExpenseOperating read as interest expense", lines["InterestExpense"]["y"] == [["2025-12-31", 25]])
check("SEC tags: net interest (income positive)", lines["NetInterest"]["y"] == [["2025-12-31", -40]])
check("SEC tags: cost of goods sold preferred to cost excluding D&A", lines["CostOfRevenue"]["y"] == [["2025-12-31", 900]])
g.pop("CostOfGoodsAndServicesSold")
check("SEC tags: cost excluding D&A when it is all a company files", f.trim_facts({"facts": {"us-gaap": g}})[0]["CostOfRevenue"]["y"] == [["2025-12-31", 700]])
print("%s: %d failed" % ("FAIL" if fails else "all passed", fails))
sys.exit(1 if fails else 0)
