import os as _os, sys as _sys; _sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__)) + '/..'); from paths import *  # repo-relative paths (tests/paths.py)
import sys, importlib.util, json, os
os.environ["FRED_API_KEY"]="k"
os.makedirs(OUT + "/rh", exist_ok=True)   # the job always has its out/ folder; the test makes its own
spec=importlib.util.spec_from_file_location("rh",REPO + "/.github/scripts/regime_hist.py"); rh=importlib.util.module_from_spec(spec); sys.argv=["x",OUT + "/rh"]; spec.loader.exec_module(rh)
rh.OUT=OUT + "/rh"; rh.time.sleep=lambda s:None
def fake(params, path="series/observations", tries=3):
    if path=="series": return {"seriess":[{"notes":"Copyright, Foo. Reprinted with permission." if params["series_id"]=="DFII10" else "public"}]}
    if params.get("output_type")==4 and params["series_id"]=="NFCI": raise RuntimeError("HTTP 400")
    return {"observations":[{"date":"2016-01-01","value":"1.5","realtime_start":"2016-01-05"},{"date":"2016-01-04","value":".","realtime_start":"2016-01-06"},{"date":"2016-01-08","value":"1.7","realtime_start":"2016-01-13"}]}
rh.get=fake; rh.main()
j=json.load(open(OUT + "/rh/regime-hist.json")); print(sorted(j["series"]), j["series"]["NFCI"], j["series"]["T10Y3M"]["obs"], j["warnings"])
