import os as _os, sys as _sys; _sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__)) + '/..'); from paths import *  # repo-relative paths (tests/paths.py)
import sys; sys.argv=["x",OUT + "/evout"]; sys.path.insert(0,REPO + "/.github/scripts")
import events as E
doc = """<html><body><p>Prior to this offering, there has been no public market for our Class A common stock.
We have applied to list our Class A common stock on the Nasdaq Global Select Market under the symbol &#8220;ACME&#8221;.</p>
<p>The date of this prospectus is October&nbsp;9, 2026.</p>
<p>We, our directors, executive officers and holders of substantially all of our securities have agreed with the underwriters, subject to certain exceptions,
not to dispose of any shares during the period ending 180&nbsp;days after the date of this prospectus (the &#8220;lock-up period&#8221;).</p>
<p>Notwithstanding the foregoing, the lock-up period shall terminate early with respect to 25% of shares if the closing price of our Class A common stock exceeds 133% of the initial public offering price for 10 of 15 trading days after our first earnings release.</p>
<p>The selling stockholder has agreed to a lock-up for a period of ninety (90) days after the date of this prospectus.</p>
</body></html>"""
r, why = E.parse_prospectus(E.text_of(doc))
print(r, why)
assert r and r["priced"] == "2026-10-09" and r["days"] == 180 and r["others"] == [90] and r["early"] and r["sym"] == "ACME"
r2, why2 = E.parse_prospectus(E.text_of(doc.replace("Prior to this offering, there has been no public market", "Our stock trades")))
assert r2 is None and "IPO" in why2, why2
r3, why3 = E.parse_prospectus(E.text_of(doc + " blank check company ... initial business combination"))
assert r3 is None and "SPAC" in why3
print("lockup parser OK")
d2 = """<p>Prior to this offering, there has been no public market for our common stock.</p><p>purchasers against payment on or about October 13, 2026. Leerink The date of this prospectus is October 8 , 2026.</p>
<p>We have granted the underwriters an option for a period of 30 days from the date of this prospectus to purchase additional shares.</p>
<p>We, our directors, our officers and Pegasus have entered into lock-up agreements under which we will not sell such securities for 90 days (for us) or 180 days (for our directors, officers and Pegasus) following the date of this prospectus.</p>"""
r, why = E.parse_prospectus(E.text_of(d2)); print(r, why)
assert r["priced"] == "2026-10-08" and r["from"] == "prospectus" and [g["days"] for g in r["stages"]] == [180] and r["others"] == [90] and r["expiry"] == "2027-04-06"
d3 = """<p>Prior to this offering, there has been no public market for our shares.</p><p>Until November 8, 2026 (the 25th day after the date of this prospectus), all dealers may be required to deliver a prospectus. Delivery on or about October 16, 2026.</p>
<p>Lock-up: All existing shareholders have entered into lock -up agreements restricting transfers of their securities for 180 days following the closing of this offering.</p>"""
r, why = E.parse_prospectus(E.text_of(d3)); print(r, why)
assert r["priced"] == "2026-10-14" and r["date_how"].startswith("from") and r["days"] == 180 and r["from"] == "closing" and r["expiry"] == "2027-04-14"
d4 = """<p>Prior to this offering, there has been no public market for our stock.</p><p>The date of this prospectus is May 1, 2026.</p><p>shares not sold in this offering will be subject to a 180-day lock-up period provided under lock-up agreements</p>"""
r, why = E.parse_prospectus(E.text_of(d4)); assert r and r["days"] == 180, (r, why)
print("lockup parser v2 OK")
d5 = """<p>Prior to this offering, there has been no public market for our stock.</p><p>The date of this prospectus is May 1, 2026.</p>
<p>All holders of Rule 701 shares are required to wait until 90 days after the date of this prospectus before selling those shares, subject to the lock-up agreements.</p>
<p>Our directors, officers and holders have entered into lock-up agreements with the underwriters under which they may not sell for a period of 180 days from the date of this prospectus.</p>
<p>Shares will be available: beginning 181 days after the date of this prospectus, subject to the terms of the lock-up agreements.</p>"""
r, why = E.parse_prospectus(E.text_of(d5)); print([g["days"] for g in r["stages"]], r["others"])
assert [g["days"] for g in r["stages"]] == [180] and r["others"] == []
print("lockup parser v3 OK")
