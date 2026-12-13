<p align="center"><img src="docs/images/hero.svg" width="100%" alt="polyquant, next to a line drawing of a trading bot: one Rust engine that trades short crypto contracts on Kalshi and Polymarket, from replay to live"></p>

Kalshi and Polymarket both list contracts that ask whether Bitcoin will be higher in fifteen minutes than it is now. polyquant records those markets, replays them, trades them with simulated money and trades them for real. All four run the same loop, the same strategy code and the same ledger.

It is a Cargo workspace of ten small crates. Everything offline and everything on public market data works without an account.

## Try it

You need [Rust](https://rustup.rs) 1.85 or newer.

```bash
git clone https://github.com/7ohnson/polyquant-rs.git
cd polyquant-rs
cargo test --workspace
```

Run the whole pipeline offline, on a made-up market:

```bash
cargo run --release -- synth --out data/demo.jsonl.gz
cargo run --release -- replay --tape data/demo.jsonl.gz --config config/kalshi.json
```

Then trade simulated money on the real markets. No key, no account:

```bash
cargo run --release -- paper --venue kalshi --config config/kalshi.json --record data/tape
cargo run --release -- paper --venue polymarket --config config/polymarket.json --record data/tape
```

`--record` keeps a tape of everything the strategy saw. Pass that file to `replay` to rerun the session after you change a rule.

### What you add yourself

The repository ships without accounts, keys or money. Up to here you need none. After that:

| You add | Where it goes | Guide |
|---|---|---|
| Kalshi API key | `~/.config/polyquant/kalshi.env` and `kalshi.pem` | [Kalshi](docs/SETUP.md#kalshi) |
| Polymarket private key, wallet address and Chainlink key | `~/.config/polyquant/polymarket.env` | [Polymarket](docs/SETUP.md#polymarket) |
| Your order sizes and loss limits | a copy of the file in `config/` | [Every setting](docs/CONFIG.md) |
| A server, if it should run around the clock | | [Operations](docs/OPERATIONS.md) |

> [!CAUTION]
> Keys belong in those files outside the repository. Never commit one, and never paste one into an issue or a chat.

## How it is built

<p align="center"><img src="docs/images/architecture.svg" width="100%" alt="Layer diagram. Kalshi feeds kalshi-core and Polymarket feeds poly-core. Both emit Event to strategy, which emits OrderIntent to risk, which passes it through the Gateway trait to paper, kalshi-exec or poly-exec. All three write to the journal. The bot crate drives every layer."></p>

| Crate | Job | Must never |
|---|---|---|
| [`market`](crates/market) | The vocabulary: markets, books, events, order intents, the `Gateway` trait | depend on a venue |
| [`kalshi-core`](crates/kalshi-core) | Kalshi signing, REST, WebSocket, order books, settlement index, market discovery | place an order |
| [`poly-core`](crates/poly-core) | Polymarket order signing (EIP-712), REST, WebSocket, order books, settlement index, market discovery | place an order |
| [`strategy`](crates/strategy) | Fair value and trading rules | touch network, disk or clock |
| [`risk`](crates/risk) | The last check before money moves: size, exposure, losses, stale quotes | touch network, disk or clock |
| [`kalshi-exec`](crates/kalshi-exec) | Sends orders to Kalshi, finds out what became of them, books results | send the same order twice |
| [`poly-exec`](crates/poly-exec) | The same for Polymarket | send the same order twice |
| [`journal`](crates/journal) | SQLite ledger of orders, fills, settlements and halts | lose a write it has confirmed |
| [`bot`](crates/bot) | The `polyquant` binary: wiring, simulated exchange, tapes, reports | contain a trading rule |
| [`kalshi-collector`](crates/kalshi-collector) | Standalone recorder of raw Kalshi frames for research | share a process with trading |

The venues differ in almost everything: signing, price encoding, how an order is confirmed, how a result is published. All of that ends at two types. `Event` is what comes in, `Gateway` is what goes out. Adding a third exchange means writing one `*-core` and one `*-exec` crate, and nothing in between changes.

### Why it works this way

**The strategy is a pure function.** It receives events and a second, and returns decisions. That makes a backtest and a live session the same code, so a difference between them points at data or fills and never at a second implementation.

**Time moves in whole seconds.** Second `t` is decided before any event received after `t` is applied. A replay therefore cannot look into the future, not even by accident.

**Orders are written down before they are sent.** Most money bugs start with a request that timed out. Was the order placed or not? The ledger row is synced to disk first, carries an ID derived from the decision, and stays open until the exchange has given a definite answer.

<p align="center"><img src="docs/images/order-lifecycle.svg" width="100%" alt="An order is decided, checked, written to the ledger and sent exactly once. It is then filled, rejected, or unanswered. An unanswered order is looked up until its fate is known and never resent. After sixty seconds without a result, trading halts."></p>

**A halt survives a restart.** Hitting the total loss limit, losing track of an order or five failed orders in a row stop trading. Restarting the process does not clear that. A person has to look, and then run `polyquant clear-halt` with a reason that is kept in the ledger.

**Rust, one process per venue.** One binary to copy, no garbage collector pausing inside the last minute, and an outage on one exchange cannot reach the other.

**SQLite, not a database server.** There is one writer, and the ledger has to be there when the network is not. The file can be copied and opened anywhere.

## Measured latency

These numbers come from the private bots this project grew out of, running in Ohio against Kalshi. They are not measurements of this repository, which has not placed a real order yet.

| What | Median | 90th percentile | Measured on |
|---|---|---|---|
| Decision to the exchange's answer | 18.5 ms | 45 ms | Rust bot, 56 real orders, 27 Nov to 3 Dec 2026 |
| of which writing the order to the ledger first | 7.7 ms | 11.2 ms | same orders |
| of which the request itself, on a warm connection | 9.8 ms | 12.2 ms | same orders |
| Decision to match | 23 ms | 30 ms | earlier Python bot, 164 real orders, November 2026 |

The last row stops at a different moment, so do not subtract it from the first. The ledger write waits for the disk, so use an NVMe drive.

**Rust alone did not make it fast.** Market data reached the server in about 4.5 ms, yet in one busy close the Rust bot fell 2.66 seconds behind it. At more than 3,500 messages a second, 77% of the work was one function that rescanned a 60-second window on every message. Keeping only the values that could still matter gave identical results, and at a later close with up to 5,768 messages a second the largest delay was 22 ms. Everything else took about 15 µs per message in a replay.

## Why the servers are where they are

<p align="center"><img src="docs/images/hosting.svg" width="100%" alt="Kalshi orders took 18.5 milliseconds at the median from decision to answer, from a host in Ohio with our private Rust bot. Polymarket orders took 234 milliseconds from sending to match, from a host in Ireland with our earlier Python bot, and about 200 of those were spent inside the exchange. Research runs on a separate machine."></p>

**Kalshi: Ohio.** The trading API runs in AWS `us-east-2`. From an Ohio datacenter we measured about 7 ms round trip. Opening a new connection costs about 100 ms, so the bot keeps one warm.

**Polymarket: Ireland.** Polymarket names `eu-west-2` (London) as its primary region and `eu-west-1` (Ireland) as the closest one that is not restricted. From Ireland a warm request took about 32 ms. An order took about 234 ms from sending to match with our earlier Python bot, and about 200 ms of that passed inside the exchange. A closer machine could save perhaps 10 to 20 ms, which is not worth chasing.

**Price feeds matter less than you would think.** Coinbase trades reached Ohio in about 29 ms and Binance in about 73 ms. The rules here decide once a second, so neither is the bottleneck.

**Research lives elsewhere.** The trading hosts run the bot and nothing else. Recording, replays and backtests belong on another machine that holds no keys, because a backtest that fills the memory should not be able to take trading down with it.

**Clocks need care.** Virtual machines get their clock stepped by the host. We saw jumps of 0.3 to 0.6 s that the default `chrony` setup needed 10 to 20 minutes to notice. [`deploy/chrony-polyquant.conf`](deploy/chrony-polyquant.conf) checks every minute or faster.

These are measurements from our own hosts. Measure yours, and put the result into `paper.latency_ms` so that simulated fills use it.

> [!IMPORTANT]
> The server location is about latency and is no way around the rules. Both exchanges restrict who may trade and from where. Check [Kalshi's terms](https://kalshi.com/regulatory/rulebook) and [Polymarket's geographic restrictions](https://docs.polymarket.com/developers/CLOB/geoblock) for your own situation first.

## The strategies

These contracts do not settle on the last price. They settle on the average of sixty one-second samples of an index, taken just before the close, compared with the same average from before the open. Inside the last minute a growing part of the answer is already known.

<p align="center"><img src="docs/images/fair-value.svg" width="100%" alt="With 42 of 60 samples known and above the strike, the price has just dropped below the strike, yet the projected average is still above it and Up wins with 88 percent probability."></p>

[`index.rs`](crates/strategy/src/index.rs) turns that into a probability: it locks in the known samples, projects the rest from the current price, and lets only the open samples carry variance. Two rules trade on it.

**Flip-follow** ([code](crates/strategy/src/flip_follow.rs)) waits for the market to change its mind. When the midpoint crosses 50¢ in the last minute, the new favourite may be bought for ten seconds, if its ask is still at least 2¢ below fair value after fees. The order may climb up to 5¢ past that ask to get filled, so a thin book can use up the edge.

<p align="center"><img src="docs/images/strategy-flip-follow.svg" width="100%" alt="Fair value rises ahead of the ask. The ask crosses 50 cents, opening a ten second window in which two buys are placed three seconds apart."></p>

**Midband** ([code](crates/strategy/src/midband.rs)) buys the side the model is at least 80% sure of while its ask is still between 70¢ and 90¢. It adds once if the position holds up, and sells everything if fair value stays below 40%.

<p align="center"><img src="docs/images/strategy-midband.svg" width="100%" alt="Two buys while the ask lies between 70 and 90 cents, then a sale after fair value has fallen below 40 percent."></p>

The two rules never hold opposite sides of the same market. Kalshi nets them against each other, and one rule would silently close the position of the other.

Every threshold lives in [`config/`](config) and is explained in [`docs/CONFIG.md`](docs/CONFIG.md). Delete the `flip_follow` or `midband` block to switch that rule off. To add your own, write a module next to these two and call it from `Engine::step`.

We publish the rules and not their results. Edges in these markets are small and fade, and a setting that worked for someone else says little about tomorrow. Record your own tapes and test on those.

## Going live

Start on paper, then the Kalshi demo exchange, then small. The sample configs allow $5 per entry, $40 of open exposure, a pause after losing $25 in a day and a full halt after losing $100.

[`docs/SETUP.md`](docs/SETUP.md) walks through the accounts, the keys and the usual error messages. With the files in place, the steps are the same for both exchanges.

**Check** the credentials. This reads the balance and sends no order:

```bash
cargo run --release -- check --venue kalshi --config config/kalshi.json --env-file ~/.config/polyquant/kalshi.env
cargo run --release -- check --venue polymarket --config config/polymarket.json --env-file ~/.config/polyquant/polymarket.env
```

**Trade on Kalshi's demo exchange**, with play money. Polymarket has no demo:

```bash
cargo run --release -- live --venue kalshi --config config/kalshi.json --env-file ~/.config/polyquant/kalshi.env
```

**Trade real money** by adding `--env prod --real-money` on Kalshi, with a production key, or `--real-money` on Polymarket. Without that flag the bot refuses.

Leave the sample sizes as they are for the first session and compare the ledger with the exchange's website after the first contract has settled. If the bot finds that the two disagree, it halts.

### Keeping it running

[`docs/OPERATIONS.md`](docs/OPERATIONS.md) covers systemd, monitoring, halts, unresolved orders and upgrades.

## What to know before you trust it

- The crates are a cleaned-up version of a system that has traded on both venues. This wiring of them has been tested offline, against fake exchanges and on public market data. It has not placed a real order yet, so treat your first live sessions as a test.
- Paper fills are optimistic. They assume nobody else takes the price during your latency.
- Without credentials the bot uses Coinbase prices in place of the settlement index. That is good enough to see it work and not good enough to judge a strategy.
- Polymarket winnings have to be redeemed on the website. Until then they are missing from the balance the bot can spend.
- Nothing here is financial advice. You can lose everything you put in.

## History

The commits dated before 13 December 2026 come from the private repository this project grew out of. They cover the crates for the collector, the exchange client, the orders and the ledger, with their original dates and code changes. Internal comments, recorded data and unrelated files were left out, and the commit messages were rewritten in English, so an older commit may not build on its own. The commit of 13 December 2026 turned that code into the engine described here.

## Contributing

`cargo fmt --all`, `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace` have to pass. A change to `kalshi-exec`, `poly-exec`, `journal` or `risk` needs a test for the failure it prevents. Please report security problems privately through GitHub's security tab.

[MIT](LICENSE)
