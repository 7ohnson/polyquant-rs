# Operations

## Install on a server

Build on the same platform as the server (`cargo build --release`), then:

```bash
sudo useradd --system --home /opt/polyquant polyquant
sudo install -d -o polyquant -g polyquant /opt/polyquant/data
sudo install -d /opt/polyquant/bin /opt/polyquant/config /etc/polyquant
sudo install -d -m 700 /etc/polyquant/secrets
sudo install -m 755 target/release/polyquant /opt/polyquant/bin/
sudo install -m 644 config/*.json /opt/polyquant/config/
sudo install -m 644 deploy/polyquant-*.service /etc/systemd/system/
sudo install -m 644 deploy/chrony-polyquant.conf /etc/chrony/conf.d/polyquant.conf
```

Put `kalshi.env` and `kalshi.pem`, or `polymarket.env`, into `/etc/polyquant/secrets`, owned by root with mode 600. systemd passes the service a private copy, so the `polyquant` user never has access to the originals.

The command line is one line in `/etc/polyquant/<venue>.args`. Start on paper:

```text
ARGS=paper --venue kalshi --config /opt/polyquant/config/kalshi.json --record /opt/polyquant/data/tape
```

The units always pass the credentials file, so paper trading under systemd uses the real settlement index. On Kalshi that means a production key with `KALSHI_ENV=prod`. To try paper without any key, run the binary by hand.

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now polyquant-kalshi
journalctl -fu polyquant-kalshi
```

Going live means changing `paper` to `live` and adding `--env prod --real-money` (Polymarket has no `--env`), then restarting the service.

A tape grows until the process stops, and the bot never deletes one. Busy sessions reach hundreds of megabytes a day, so move old tapes to another machine.

## Files

| Path | What |
|---|---|
| `data/paper-<venue>.sqlite` | Simulated account |
| `data/live-demo-kalshi.sqlite`, `data/live-prod-kalshi.sqlite` | Kalshi ledgers |
| `data/live-polymarket.sqlite` | Polymarket ledger |
| `data/tape/*.jsonl.gz` | What the strategy saw, one file per start |

A ledger belongs to one mode and one venue and cannot be opened by another. Use a separate `--ledger` for every account. Only one process can trade on a ledger at a time. Back the file up with `sqlite3 ledger.sqlite ".backup copy.sqlite"`.

## Looking at it

```bash
polyquant status --ledger data/live-prod-kalshi.sqlite
```

This shows the halt state, open exposure, unfinished orders, whatever needs a person, and the last events. It is safe beside a running bot. `--log decisions.jsonl` on the trading command writes one line per decision with the reason why it did or did not trade.

## Stopping

`systemctl stop` (or Ctrl-C) cancels any Kalshi order still working and exits. Polymarket orders never rest. Positions stay open, **without a stop-loss while the bot is down**, and are settled by the exchange. The ledger books them on the next start.

To stop all orders at once, stop-loss sales included, while the bot keeps tracking what is open:

```bash
polyquant halt --ledger data/live-prod-kalshi.sqlite --reason "checking something"
```

## After a halt

1. Run `polyquant status` and read the last events. Only the first reason is kept, so what you see is the original cause.
2. Compare open orders and positions with the exchange's website.
3. If an order is listed as unresolved, look it up there and record what you found:

   ```bash
   polyquant resolve --ledger <file> --intent <id> --shares 12 --price 0.81 --fee 0.14 --reason "order page says filled"
   ```

   Use `--shares 0` if it never matched.
4. Once the cause is understood:

   ```bash
   polyquant clear-halt --ledger <file> --reason "what happened and why it is safe now"
   ```

A `total_loss` halt comes straight back with the next buy, because the loss is still there. Set `total_loss_halt_usd` to a larger loss first, if that is really what you want.

`clear-halt` refuses while any order is unresolved, and both commands are recorded in the ledger. The daily loss limit needs none of this. It blocks new buys and ends with the UTC day.

## Upgrading

Restart between contracts and away from the last minute of one. The bot only watches a market that was already open when it started, so it buys nothing in the current one. The fair value needs five minutes of index history, and until it has that, the stop-loss cannot act on a position from before the restart. Keep the ledger: it is how the bot finds orders from before the restart.

Replay a recent tape with the old and the new binary first. If you did not mean to change a decision, the two `--log` files must be identical.
