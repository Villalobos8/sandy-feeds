"""Insider trades of the US prospects (insider() in feeds.py): Form 4 parsing, the routine / opportunistic test of
Cohen, Malloy & Pomorski (2012), the 10b5-1 box, amendments, the download budget and the private output. SEC faked.

    python tests/insider_test.py        prints PASS / FAIL lines, exit 1 on any failure
"""
import os as _os, sys as _sys; _sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__))); from paths import *  # tests/paths.py
import datetime as dt, importlib.util, json, os, shutil, sys

os.environ["SEC_CONTACT"] = "test@example.com"
base = OUT + "/insider"
shutil.rmtree(base, ignore_errors=True)
work, priv = base + "/out", base + "/priv"
os.makedirs(work); os.makedirs(priv)
spec = importlib.util.spec_from_file_location("feeds", REPO + "/.github/scripts/feeds.py")
f = importlib.util.module_from_spec(spec); sys.argv = ["x", work, priv]; spec.loader.exec_module(f)
f.OUT, f.PRIV = work, priv
f.time.sleep = lambda s: None
f.NOW = dt.datetime(2026, 12, 28, tzinfo=dt.timezone.utc); f.STAMP = "2026-12-28T12:00:00Z"
os.chdir(base)
fails = 0
def check(name, ok, info=""):
    global fails
    fails += not ok
    print(("PASS " if ok else "FAIL ") + name + ("" if ok or not info else "  " + str(info)[:300]))


# ---- a Form 4 in SEC's ownershipDocument layout (schema X0508)
def doc(owner_cik, name, trades, officer=None, director=False, ten=False, plan=False, deriv=False):
    rel = ("<isDirector>%d</isDirector><isOfficer>%d</isOfficer><isTenPercentOwner>%d</isTenPercentOwner><isOther>0</isOther>"
           % (director, officer is not None, ten)) + ("<officerTitle>%s</officerTitle>" % officer if officer else "")
    tx = "".join(
        "<nonDerivativeTransaction><securityTitle><value>Common Stock</value></securityTitle>"
        "<transactionDate><value>%s</value></transactionDate><transactionCoding><transactionFormType>4</transactionFormType>"
        "<transactionCode>%s</transactionCode><equitySwapInvolved>0</equitySwapInvolved><footnoteId id=\"F1\"/></transactionCoding>"
        "<transactionAmounts><transactionShares><value>%s</value></transactionShares><transactionPricePerShare><value>%s</value>"
        "<footnoteId id=\"F2\"/></transactionPricePerShare><transactionAcquiredDisposedCode><value>%s</value></transactionAcquiredDisposedCode>"
        "</transactionAmounts><postTransactionAmounts><sharesOwnedFollowingTransaction><value>%s</value></sharesOwnedFollowingTransaction>"
        "</postTransactionAmounts><ownershipNature><directOrIndirectOwnership><value>D</value></directOrIndirectOwnership></ownershipNature>"
        "</nonDerivativeTransaction>" % (d, c, sh, px, "A" if c in ("P", "M", "A") else "D", 5000) for d, c, sh, px in trades)
    dv = ("<derivativeTable><derivativeTransaction><securityTitle><value>Option</value></securityTitle><transactionCoding>"
          "<transactionCode>M</transactionCode></transactionCoding></derivativeTransaction></derivativeTable>") if deriv else ""
    return ("<?xml version=\"1.0\"?><ownershipDocument><schemaVersion>X0508</schemaVersion><documentType>4</documentType>"
            "<aff10b5One>%s</aff10b5One><issuer><issuerCik>0000000777</issuerCik></issuer><reportingOwner><reportingOwnerId>"
            "<rptOwnerCik>%s</rptOwnerCik><rptOwnerName>%s</rptOwnerName></reportingOwnerId><reportingOwnerRelationship>%s"
            "</reportingOwnerRelationship></reportingOwner><nonDerivativeTable>%s</nonDerivativeTable>%s</ownershipDocument>"
            % ("1" if plan else "0", owner_cik, name, rel, tx, dv))

# ---- parsing one filing
p = f.form4(doc("0001000001", "Doe Jane", [("2026-11-03", "P", "1000", "50.5"), ("2026-11-03", "M", "200", "10"),
                                          ("2026-11-04", "F", "80", "51"), ("2026-11-05", "S", "300", "52.25")],
                officer="Chief Financial Officer", director=True))
check("Form 4: owner and roles", p["o"] == "0001000001" and p["n"] == "Doe Jane" and p["r"] == "Chief Financial Officer, Director", p)
check("Form 4: open-market buys and sales only (exercise, tax withholding left out)", [r[1] for r in p["x"]] == ["P", "S"], p["x"])
check("Form 4: date, shares, price, holding after, direct", p["x"][0] == ["2026-11-03", "P", 1000.0, 50.5, 5000.0, "D"], p["x"][0])
check("Form 4: 10b5-1 box", f.form4(doc("1", "X", [], plan=True))["p"] is True and p["p"] is False)
check("Form 4: derivative-only filing has no trades", f.form4(doc("1", "X", [], director=True, deriv=True))["x"] == [])
check("Form 4: 10% owner role", f.form4(doc("1", "Fund LP", [], ten=True))["r"] == "10% owner")

# ---- routine / opportunistic (Cohen, Malloy & Pomorski 2012)
T = lambda o, d: {"o": o, "d": d}
tr = [T("A", "2023-03-10"), T("A", "2024-03-02"), T("A", "2025-03-20"), T("A", "2026-03-11"),     # same month 3 years running
      T("B", "2023-02-01"), T("B", "2024-05-01"), T("B", "2025-09-01"), T("B", "2026-06-01"),     # traded each year, months vary
      T("C", "2025-04-01"), T("C", "2026-04-01")]                                                  # too little history
c = f.insider_classify(tr, 2026)
check("classify: routine = same calendar month in each of the 3 years before", c["A"] == "routine", c)
check("classify: opportunistic = traded each year, no common month", c["B"] == "opportunistic", c)
check("classify: unclassified without 3 years of history", c["C"] == "unclassified", c)

# ---- the job: two prospects (one moved to a new filer), a budget that spreads the downloads over rounds
FORMS = {   # accession → (company CIK, filing date, xml)
    "0000000001-26-000001": (777, "2026-11-06", doc("0001000001", "Doe Jane", [("2026-11-03", "P", "1000", "50"), ("2026-11-05", "S", "300", "52")], officer="CFO")),
    "0000000001-26-000002": (777, "2026-11-20", doc("0001000001", "Doe Jane", [("2026-11-03", "P", "1000", "50")], officer="CFO")),   # 4/A repeating a trade
    "0000000001-26-000003": (777, "2026-03-15", doc("0001000002", "Roe Rob", [("2026-03-12", "S", "2000", "45")], director=True)),
    "0000000001-25-000004": (777, "2025-03-14", doc("0001000002", "Roe Rob", [("2025-03-12", "S", "2000", "40")], director=True)),
    "0000000001-24-000005": (777, "2024-03-14", doc("0001000002", "Roe Rob", [("2024-03-12", "S", "2000", "35")], director=True)),
    "0000000001-23-000006": (777, "2023-03-14", doc("0001000002", "Roe Rob", [("2023-03-12", "S", "2000", "30")], director=True)),
    "0000000001-26-000007": (777, "2026-08-02", doc("0001000003", "Poe Pat", [("2026-07-30", "S", "500", "48")], officer="CEO", plan=True)),
    "0000000001-21-000008": (777, "2021-05-01", doc("0001000003", "Poe Pat", [("2021-04-28", "S", "500", "20")], officer="CEO")),   # before the window
    "0000000001-26-000009": (777, "2026-09-01", "<html>not a form 4</html>"),
    "0000000002-26-000010": (888, "2026-10-01", doc("0001000004", "New Ned", [("2026-09-29", "P", "100", "90")], director=True)),
    "0000000003-25-000011": (889, "2025-10-01", doc("0001000004", "New Ned", [("2025-09-29", "P", "100", "80")], director=True)),  # earlier filer
    "0000000001-26-000099": (777, "2026-12-01", None),                                             # listed, but gone (404)
}
FORM = {"0000000001-26-000002": "4/A"}
def subs(cik, page=None):
    accs = [a for a, (c, d, x) in FORMS.items() if c == cik]
    recent = [a for a in accs if FORMS[a][1] >= "2025-01-01"] if page is None else []
    older = [a for a in accs if FORMS[a][1] < "2025-01-01"] if page is not None else []
    blk = lambda L: {"accessionNumber": L, "form": [FORM.get(a, "4") for a in L], "filingDate": [FORMS[a][1] for a in L],
                     "primaryDocument": ["xslF345X06/doc%s.xml" % a[-2:] for a in L]}
    if page is not None: return blk(older)
    return {"filings": {"recent": blk(recent),
                        "files": [{"name": "CIK%010d-submissions-001.json" % cik, "filingFrom": "2019-01-01", "filingTo": "2024-12-31"}]}}
urls = []
def fake_sec(url, timeout=60):
    urls.append(url)
    if url.endswith("company_tickers.json"):
        return json.dumps({"0": {"ticker": "OLDC", "cik_str": 777, "title": "Old Co"}, "1": {"ticker": "NEWC", "cik_str": 888, "title": "New Co"}}).encode()
    if "/submissions/CIK" in url and "-submissions-" not in url: return json.dumps(subs(int(url.split("CIK")[1][:10]))).encode()
    if "-submissions-" in url: return json.dumps(subs(int(url.split("CIK")[1][:10]), 1)).encode()
    if "/Archives/edgar/data/" in url:
        acc = next(a for a in FORMS if a.replace("-", "") in url)
        assert url.endswith("doc%s.xml" % acc[-2:]), url                     # the raw XML, not the xsl-rendered page
        if FORMS[acc][2] is None: raise f.urllib.error.HTTPError(url, 404, "Not Found", {}, None)
        return FORMS[acc][2].encode()
    raise AssertionError("unexpected SEC url " + url)
f.sec_get = fake_sec
f.CIKS = None
f.CIK_BEFORE = {888: 889}
open("cover.json", "w").write(json.dumps({"symbols": [["NYSE:OLDC", ""], ["NASDAQ:NEWC", ""], ["EURONEXT:ASML", "NL0010273215"]]})); f.REQ = None
f.INSIDER_BUDGET = 4
f.insider()
o = json.load(open(priv + "/insider/OLDC.json"))
check("job: budget spreads downloads over rounds", sum("/Archives/" in u for u in urls) == 4 and o["pending"] > 0, o["pending"])
check("job: written to the private folder only", not os.path.exists(work + "/insider"))
check("job: European prospects skipped (Form 4 is US only)", sorted(os.listdir(priv + "/insider")) == ["NEWC.json", "OLDC.json"])
f.INSIDER_BUDGET = 120
n0 = sum("/Archives/" in u for u in urls)
f.insider()
o, n = json.load(open(priv + "/insider/OLDC.json")), json.load(open(priv + "/insider/NEWC.json"))
check("job: next round reads only what is left (each filing once)", sum("/Archives/" in u for u in urls) == 11, sum("/Archives/" in u for u in urls))
check("job: nothing pending", o["pending"] == 0 and n["pending"] == 0)
check("job: filings older than 4 years left out", "0000000001-21-000008" not in o["forms"] and all(t[0] >= o["since"] for t in o["trades"]))
check("job: unreadable filing marked, not retried", o["forms"]["0000000001-26-000009"] == {"bad": 1})
check("job: a filing gone from SEC (404) is marked and does not stop the round", o["forms"]["0000000001-26-000099"] == {"bad": 1})
trades = {(t[2], t[0], t[1]): t for t in o["trades"]}
check("job: amendment repeating a trade counted once", sum(1 for t in o["trades"] if t[0] == "2026-11-03") == 1, o["trades"])
check("job: Roe = routine seller (March, 3 years running)", trades[("Roe Rob", "2026-03-12", "S")][8] == "routine")
check("job: Doe = unclassified (no history)", trades[("Doe Jane", "2026-11-03", "P")][8] == "unclassified")
check("job: Poe's sale under a 10b5-1 plan = planned", trades[("Poe Pat", "2026-07-30", "S")][8] == "planned" and trades[("Poe Pat", "2026-07-30", "S")][10] is True)
s = o["summary"]
check("summary: 12-month buys", s["buy"] == {"n": 1, "who": 1, "value": 50000, "by": {"unclassified": 1}}, s.get("buy"))
check("summary: 12-month sales by kind", s["sell"]["n"] == 3 and s["sell"]["who"] == 3 and s["sell"]["by"] == {"unclassified": 1, "routine": 1, "planned": 1}, s.get("sell"))
check("summary: older trades kept in the list, not in the 12 months", any(t[0] == "2025-03-12" for t in o["trades"]) and s["sell"]["value"] == 300 * 52 + 2000 * 45 + 500 * 48)
check("job: earlier filer's Form 4s listed for a company that moved", sorted(t[0] for t in n["trades"]) == ["2025-09-29", "2026-09-29"], n["trades"])
k = len(urls); f.insider()
check("job: list re-read at most every 20 h, nothing downloaded again", len(urls) == k, urls[k:])
os.remove("cover.json")

print("%s: %d failed" % ("FAIL" if fails else "all passed", fails))
sys.exit(1 if fails else 0)
