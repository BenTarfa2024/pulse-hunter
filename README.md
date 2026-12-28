# pulse-hunter

Cloud-only (GitHub Actions) crypto security radar. Zero local compute.

## Workflows

- `.github/workflows/pulse.yml`
  - `pools` job — matrix over 7 networks (eth, base, arbitrum, optimism, polygon_pos, bsc, avax):
    GeckoTerminal `/new_pools` -> pools with `reserve_in_usd >= 50,000` printed to the job summary.
  - `protocols` job — DefiLlama `/protocols`: protocols listed in the last 5 days with TVL >= $200k.
  - Runs every 10 minutes (`*/10 * * * *`) + `workflow_dispatch`.
  - Optional Telegram alert via repository secrets `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`.

## Files

- `pulse_job.py` — the worker script (pure stdlib, no pip install needed).
  - `python pulse_job.py --network eth --min-reserve 50000`
  - `python pulse_job.py --protocols --min-tvl 200000 --days 5`

## Scaling

To add more "bots" (more networks, more directions, more chains), just add rows to the
matrix in `.github/workflows/pulse.yml`. Jobs run on GitHub-hosted runners; nothing
runs on the local machine.

## Safety

Read-only HTTP GETs to public APIs. No keys, no transactions, no wallet access.
