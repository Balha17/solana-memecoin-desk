# How the desk runs

The live desk is driven by scheduled watchers. Each watcher is a small
script in `scripts/` that polls one discovery source, applies a cheap
pre-filter, and emits JSON. A separate verification step then runs the full
gate stack (see the README) before any paper entry is booked into
`positions_store.py`.

Hook/prompt definitions from the live setup are intentionally not included:
they contain operator-specific instructions. The scripts are the reusable
part — wire them to your own scheduler (cron, systemd timers, or an agent
framework) and your own notification channel.

Exit monitoring runs continuously: `position_watch.py` polls prices and
`rug_watch_daemon.py` watches the pool's SOL vault reserve over WebSocket,
so a liquidity removal is caught on-chain even when aggregators lag.
