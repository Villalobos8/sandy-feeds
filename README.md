# Sandy feeds

The scheduled data jobs behind Sandy, a market terminal. They read free, open sources and copy the results to a
Cloudflare R2 bucket, from which the Sandy site serves them. Nothing is published on GitHub itself.

## Jobs (`.github/workflows/`)
| Workflow | When | Writes (bucket prefix) |
|---|---|---|
| `data-feeds.yml` | every 10 minutes, around the clock (one ~5h20 run hands over to the next) | `data/`: market lists (US listings, and `world.json`: stocks on the other exchanges Sandy can chart), macro, index members (S&P 500, Nasdaq-100, S&P 400 and 600, Russell 1000 and 2000, Euro Stoxx 50, DAX), SEC company facts and filings for the US index members and screen stocks, European annual reports (`europe/`, ESEF via filings.xbrl.org) for the European stocks in `world.json`, events, alternative data, crowd, Fed and earnings tone. `private/` (never served): the state of the stocks the site asked to cover, and their insiders' open-market trades (SEC Form 4) |
| `positioning-feeds.yml` | every 3 hours | `data-pos/`: short interest, fails-to-deliver, 13F holders |
| `fed-model-check.yml` | daily | nothing: checks whether access to the FOMC-RoBERTa model has been granted |

Each run starts from the bucket's last copy (`r2sync.py --pull`, every file checked by SHA-256), so a failed source keeps
its previous file. The list of each job's files is at the top of its workflow; the scripts are in `.github/scripts/`.

## Secrets and settings (Settings > Secrets and variables > Actions)
- Secrets: `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_ENDPOINT`, `R2_BUCKET` (an R2 token limited to one bucket),
  `FRED_API_KEY`, `SEC_CONTACT`, optional `BSKY_HANDLE` + `BSKY_APP_PASSWORD`, `HF_TOKEN`.
- Variable: `SANDY_SITE`, the site's address (the jobs read its terminal page for the stocks on its screens).
Secrets are masked in logs and never written to files; the R2 keys reach `r2sync.py` only.

## Supply chain
Actions are pinned to commits; Python packages to exact versions with SHA-256 hashes (`.github/requirements/`).
Dependabot proposes updates weekly, only for releases at least 7 days old.

## Tests
```
python tests/r2sync_test.py          # sync and restore against a fake bucket
python tests/world_test.py           # index members, world listings, SEC universe (SEC and OpenFIGI faked)
python tests/europe_test.py          # European annual reports and coverage requests (GLEIF and filings.xbrl.org faked)
python tests/insider_test.py         # insider trades of requested US stocks: Form 4 parsing, routine / opportunistic (SEC faked)
python tests/events/lockup_test.py   # IPO lock-up parser
python tests/quant/rh_test.py        # regime history with FRED faked
python tests/crowd/mock_run.py tests/.out/sent   # crowd pipeline with its sources faked
```
