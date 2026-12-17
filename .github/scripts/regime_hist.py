"""Point-in-time history of the FRED series behind MACRO's regime read (REGIME panel), for RBT (panels/quant.html).

Writes out/regime-hist.json once a day:
  { fetched_at, source, start, series: { ID: { n, pit, lag, obs: [[date, value, known]...] } }, warnings: [...] }
  known = the first day the value was public (ALFRED initial release, output_type=4), so a backtest can use each value
  only from that day on. When the initial-release query fails, the current vintage is used instead (pit: false) and
  known = date + a fixed publication lag (`lag`, business days), which the page flags as an approximation.
Series whose FRED notes carry a third-party copyright are skipped (Sandy publishes open data only, docs/DATA-SOURCES.md).
Needs the FRED_API_KEY secret. Usage: python regime_hist.py OUTDIR
"""
import datetime as dt
import json
import os
import sys
import time
import urllib.parse
import urllib.request

OUT = sys.argv[1] if len(sys.argv) > 1 else "out"
KEY = os.environ.get("FRED_API_KEY", "")
NOW = dt.datetime.now(dt.timezone.utc)
STAMP = NOW.strftime("%Y-%m-%dT%H:%M:%SZ")
START = "2015-06-01"
# id: (name, publication lag in business days when initial-release data are unavailable)
SERIES = {
    "T10Y3M": ("10Y minus 3M Treasury spread", 1),
    "DFII10": ("10-year TIPS real yield", 1),
    "T5YIE": ("5-year breakeven inflation", 1),
    "DTWEXBGS": ("Trade-weighted dollar, broad", 2),
    "DCOILWTICO": ("WTI crude ($/bbl)", 2),
    "NFCI": ("Chicago Fed financial conditions (NFCI)", 5),     # week ending Friday, released the next Wednesday
    "NFCICREDIT": ("NFCI credit subindex", 5),
}


def get(params, path="series/observations", tries=3):
    q = dict(params, api_key=KEY, file_type="json")
    url = "https://api.stlouisfed.org/fred/" + path + "?" + urllib.parse.urlencode(q)
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "sandy-feeds data job"}), timeout=90) as r:
                return json.loads(r.read().decode())
        except Exception as e:
            err = str(e).replace(KEY, "***")
            if i == tries - 1:
                raise RuntimeError(err)
            time.sleep(3 * (i + 1))


def badd(d, n):
    d = dt.date.fromisoformat(d)
    while n > 0:
        d += dt.timedelta(days=1)
        if d.weekday() < 5:
            n -= 1
    return d.isoformat()


def main():
    path = os.path.join(OUT, "regime-hist.json")
    try:
        old = json.load(open(path))
    except Exception:
        old = {}
    if old.get("fetched_at"):
        age = (NOW - dt.datetime.strptime(old["fetched_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)).total_seconds() / 3600
        if age < 1 or (age < 24 and not old.get("failed")):   # a failed series is retried hourly
            return
    if not KEY:
        print("::warning::FRED_API_KEY is not set: regime-hist.json not refreshed")
        return
    out, warns, failed = {}, [], 0
    for sid, (name, lag) in SERIES.items():
        try:
            info = get({"series_id": sid}, "series")["seriess"][0]
            notes = (info.get("notes") or "").lower()
            if "copyright" in notes and "public domain" not in notes and "permission" in notes:
                warns.append("%s skipped: FRED notes a third-party copyright" % sid)
                continue
            pit, obs = True, []
            try:
                j = get({"series_id": sid, "observation_start": START, "realtime_start": "1776-07-04", "realtime_end": "9999-12-31", "output_type": 4})
                obs = [[o["date"], round(float(o["value"]), 4), o["realtime_start"]] for o in j["observations"] if o["value"] not in (".", "")]
                if not obs:
                    raise RuntimeError("no initial-release observations")
            except Exception as e:
                warns.append("%s: initial releases unavailable (%s), using the current vintage with a %d-day lag" % (sid, e, lag))
                pit = False
                j = get({"series_id": sid, "observation_start": START})
                obs = [[o["date"], round(float(o["value"]), 4), badd(o["date"], lag)] for o in j["observations"] if o["value"] not in (".", "")]
            obs.sort()
            out[sid] = {"n": name, "pit": pit, "lag": lag, "obs": obs}
            print("regime-hist %s: %d obs, point-in-time %s, first known %s" % (sid, len(obs), pit, obs[0][2] if obs else "-"))
            time.sleep(0.6)
        except Exception as e:
            warns.append("%s failed: %s" % (sid, e))
            failed += 1
            if sid in old.get("series", {}):
                out[sid] = old["series"][sid]
    for w in warns:
        print("::warning::" + w)
    if out:
        json.dump({"fetched_at": STAMP, "source": "FRED / ALFRED, Federal Reserve Bank of St. Louis (initial releases)", "start": START,
                   "series": out, "warnings": warns, "failed": failed}, open(path, "w"), separators=(",", ":"))


if __name__ == "__main__":
    main()
