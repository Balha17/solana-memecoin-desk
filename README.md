# Solana Memecoin Desk

![Python](https://img.shields.io/badge/Python-3.x-3776AB?style=flat-square&logo=python&logoColor=white)
![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=flat-square)
![Solana](https://img.shields.io/badge/Solana-memecoins-9945FF?style=flat-square&logo=solana&logoColor=white)
![Live Tracking](https://img.shields.io/badge/Live%20Tracking-24%2F7-14F195?style=flat-square)

A trading desk for Solana memecoins that only enters when every verification gate passes — and logs every entry, exit, miss and save so the gates keep improving from evidence.

Built and run by [Balha17](https://github.com/Balha17). This code never holds a wallet and never sees a private key: verification and tracking only, every decision logged and audited.

---

## Features

- **Verification gate stack** — a candidate must pass *every* gate to enter:
  - **Market band:** $50K–$200K market cap (the $150–200K slice is a trial: entries there only when 100% of gates pass clean, reviewed after 10 such entries), minimum liquidity and 1h volume, minimum holder count, average-trade-size floor (dust filter).
  - **Concentration:** ex-pool Top20 and Top10 holder-share caps, cross-checked across multiple sources with on-chain arbitration; Bubblemaps cluster cap, unindexed = skip.
  - **Insiders & snipers:** insider-held supply cap; sniper and bundler shares computed DIY from on-chain signatures.
  - **Dev history:** dev-held supply cap plus a hard cap on the dev's prior mint count (**devMints rule**) — serial launchers are blocked and their outcomes tracked.
  - **Liquidity safety:** main-pool LP burned or locked, no mint/freeze authority, no danger flags.
  - **Tape & age rules:** holders and liquidity rising together, dump/rollover guards, and an **age focus of 1–30 minutes**, enforced script-side in the cheap filter: tokens under 5 minutes are deferred while the holder book forms, and known age ≥30 minutes never enters. In our data the under-30-minute window produced 27 of 30 wins; 30–60 minutes produced 0 wins in 12 entries, and over-60-minute entries returned only about $0.54 each.
  - **Dispersion-chain recheck:** a Top20-only fail gets a recheck, and if the second check is still Top20-only but the fresh on-chain votes are both ≤31.5% and falling while holders, market cap and liquidity rise together, one third recheck runs about 2 minutes later. The Top20 cap itself stays ≤30% — accuracy, not loosening. Reviewed after 10 chain cases.
- **Cheap script-side discovery, fast feeds** — script pollers check Jupiter keyless (trending/organic boards and recent pools), DexScreener (boosts/profiles) and GeckoTerminal (trending/new pools) every 60 seconds, apply the cheap filter, and only wake the verifier on a plausible candidate. Quota-limited feed polling (Anaxer graduations, Defined/Codex trending) was removed; those sources are now on-demand verification legs only. Dead code from retired experiments was deleted from the live desk. When sources disagree, the authoritative check decides: figures are never averaged and the friendlier number is never picked.
- **Portfolio rules** — max two concurrent positions, second slot only for a candidate passing 100% of gates; sell 100% at 2x; -40% stop; early exit on dump prints or holders + liquidity falling together; no revenge trade after a rug; no same-day re-entry after a dump/stop exit.
- **Fast verification (Speed V2)** — fast data legs run in parallel, decisive fails (like devMints) short-circuit before expensive checks, and the entry re-poll is 15 seconds: target under a minute from wake to verdict on decisive fails, with no gate loosened.
- **Learning loop** — every entry, exit, miss and save is logged in a structured ledger and audited nightly. Gate-blocked candidates have their outcomes tracked and reviewed after 10 cases; tightening is proposed only for buckets with enough evidence — one measured fix at a time.
- **Exit monitoring** — price polling plus a WebSocket daemon watching the pool's SOL vault reserve, so a liquidity removal is caught on-chain even when aggregators lag.

## Results

Tracked live, aggregate, from the first day of the desk to 22 Dec 2026, scaled to $100 per entry on $1,000 capital:

| Metric | Value |
|---|---|
| Capital | $1,000 (scaled) |
| Entry size | $100 (scaled) |
| Entries | 113 |
| 2x wins | 30 (27%) |
| Rugs | 22 (19%) |
| Net PnL | **+$315.70** (scaled) |

Headline quality metric: **win% minus rug%** (the spread), tracked daily and on a rolling 3-day window. Findings that changed the gates include the 30–60 minute age dead zone (0 wins in 12 entries; entries are now focused on the 1–30 minute window) and dev wallets with more than 20 prior mints being strongly negative (now a hard gate).

## Project Structure

```
solana-memecoin-desk/
├── README.md
├── LICENSE
├── .env.example
├── .gitignore
├── .github/
│   ├── FUNDING.yml
│   └── ISSUE_TEMPLATE/
├── docs/
│   └── HOW-IT-RUNS.md        # how the live desk is wired together
└── scripts/
    ├── # Discovery watchers (cheap pre-filter, JSON out)
    ├── gmgn_watch.py         # 60s fast feeds: Jupiter keyless, DexScreener, GeckoTerminal
    ├── gmgn_hourly_snapshot.py
    ├── top20_recheck_watch.py# deferred rechecks (concentration dispersion chain)
    ├── # Verification helpers
    ├── bubblemaps.py         # holder clusters
    ├── jupiter.py            # dev history / devMints
    ├── goplus.py             # security flags
    ├── snipers_bundlers.py   # DIY sniper/bundler shares
    ├── # Positions & exits
    ├── positions_store.py    # locked, atomic positions store
    ├── position_watch.py     # open-position exit checks
    ├── rug_watch_daemon.py   # vault-reserve rug watch (WebSocket)
    ├── suppression.py        # skip/defer bookkeeping
    └── # Learning
        └── learning_report.py
```

Scripts stay in one flat `scripts/` folder on purpose: they import each other directly, with no package setup and no pip dependencies (pure Python 3 standard library).

## How It Runs

Scheduled watchers poll discovery sources, apply a cheap pre-filter, and emit JSON; a separate verification step runs the full gate stack before any entry is booked. Exit monitoring runs continuously. See [docs/HOW-IT-RUNS.md](docs/HOW-IT-RUNS.md) for the full picture.

## Installation

```bash
git clone https://github.com/Balha17/solana-memecoin-desk.git
cd solana-memecoin-desk
cp .env.example .env   # fill in your own free API keys
export $(grep -v '^#' .env | xargs)
```

Pure Python 3 standard library — nothing to `pip install`.

Free API keys used (all optional; each source degrades to "unverified", never to a pass): Helius and Alchemy for verification; Anaxer and Defined/Codex only as on-demand verification legs, not feed pollers. DexScreener, Jupiter, GeckoTerminal, Bubblemaps and GoPlus are keyless.

State (positions, suppression, tracking) is written under `~/hooks/state/` by default; override paths via the environment variables in `.env.example`.

## Usage

```bash
python3 scripts/gmgn_watch.py          # one discovery poll, JSON out
python3 scripts/position_watch.py      # open-position exit check
python3 scripts/learning_report.py     # gate/outcome analysis from your ledger
```

Wire the watchers to your own scheduler (cron, systemd timers, or an agent framework) and your own notification channel.

## Disclaimer

Not financial advice. Memecoins are extremely risky and most go to zero — 22 of our 113 tracked entries rugged despite every gate passing. This repo is published for education and transparency about the process. Never enter a private key or seed phrase anywhere.

**Never enter a wallet private key or seed phrase into any bot, including forks of this one.** Any "trading bot" that asks for your keys in a config file is a drainer. This code will never ask for them.

## License

MIT — see [LICENSE](LICENSE).

---

## Support

If this project helped you, or you just like watching a memecoin desk learn in public, you can support the work:


- EVM (ETH / USDT / any EVM chain): `0x5f6eF1E6818Bf5F73DD6384FE0A1CD8026661e62`
- Solana (SOL): `ve299nN4cfLwmxqNeRtr26T44FHtQV2gyeYvwkdj8jP`
- X: [@HammamiMedHedi](https://x.com/HammamiMedHedi)
- GitHub: [Balha17](https://github.com/Balha17)
