# GoDaddy Data Bridge

Helper repo for the DomainFlipper app. `tools/fetch.py` downloads the public
GoDaddy Auctions inventory files and builds a compact seed dataset.

Source (no auth required): https://inventory.auctions.godaddy.com/
- all_expiring_auctions.json.zip
- closeout_listings.json.zip

## Run manually

```bash
python tools/fetch.py   # writes seed/meta.json + seed/shard-NNN.json
```

## Optional: auto-update daily via GitHub Actions

Create `.github/workflows/fetch.yml` with the workflow below (needs the
`workflow` scope, so it has to be added via the GitHub web UI or a token that
has it). It runs daily at 15:40 UTC, right after GoDaddy refreshes the files
(~7-8am US Pacific), and commits fresh data into `seed/`.

```yaml
name: fetch-godaddy-inventory
on:
  workflow_dispatch:
  schedule:
    - cron: '40 15 * * *'
permissions:
  contents: write
jobs:
  fetch:
    runs-on: ubuntu-latest
    timeout-minutes: 25
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: '3.12'
      - run: python tools/fetch.py
      - name: Commit seed data
        run: |
          git config user.email "bridge-bot@users.noreply.github.com"
          git config user.name "bridge-bot"
          git add seed/
          git diff --cached --quiet || (git commit -m "seed: $(date -u +'%F %H:%M UTC')" && git push)
```
