# Every setting

[`config/kalshi.json`](../config/kalshi.json) and [`config/polymarket.json`](../config/polymarket.json) are the samples. Copy one, change it, and pass it with `--config`. A misspelt or missing name is an error, so a typo cannot silently switch something off. Changes take effect at the next start.

Prices and probabilities run from 0 to 1, so 0.85 is 85¢ or 85%.

**Set your limits first.** With the sample values, one order costs at most $10, at most $40 is at stake at a time, buying pauses after a loss of $25 in a day, and everything stops after a loss of $100 in total. Losses count when a contract settles, so a bad day can end below the limit by whatever was open at that moment.

## What to trade

| Setting | Sample | Meaning |
|---|---|---|
| `assets` | ["BTC"] | Coins to trade. Kalshi: `BTC`, `ETH`, `SOL`, `XRP`, `DOGE`. Polymarket: any coin it lists these contracts for |
| `interval_min` | 15 | Length of the contract in minutes. Kalshi: 15. Polymarket: 5 or 15 |

## `risk`

| Setting | Sample | Meaning |
|---|---|---|
| `max_order_usd` | 10.0 | **Most one order can cost**, fees included |
| `max_exposure_usd` | 40.0 | **Most money in all unsettled contracts together** |
| `max_orders_per_day` | 100 | Orders per UTC day |
| `day_loss_stop_usd` | -25.0 | Negative. **After losing this much in a UTC day** it buys nothing until the next one |
| `total_loss_halt_usd` | -100.0 | Negative. **After losing this much in total** it halts until you clear it |
| `max_unknown_orders` | 2 | No buys while this many orders have an unknown result |
| `max_feed_silence_s` | 2.0 | No orders after this many seconds without market data |
| `max_book_age_s` | 5.0 | No buys when this contract's order book is older than this |
| `max_decision_age_s` | 1.5 | Drop an order that waited longer than this |
| `min_left_s` | 5.0 | No orders at all with fewer seconds left than this |

## `strategy.flip_follow`

Buys the new favourite just after the price crosses 50¢. Delete the block to switch the rule off.

| Setting | Sample | Meaning |
|---|---|---|
| `flip_gap_s` | 2 | Both sides of the 50¢ crossing must be seen within this many seconds |
| `min_left_s` | 7 | No buys with fewer seconds left than this |
| `max_left_s` | 60 | or with more |
| `max_after_flip_s` | 10 | Seconds after the crossing in which it may buy |
| `ask_min` | 0.5 | Lowest ask it buys at |
| `ask_max` | 0.85 | and the highest |
| `min_edge` | 0.02 | Fair value minus ask minus fee has to be at least this, in dollars per contract |
| `order_usd` | 5.0 | **Size of one order in dollars** |
| `max_orders_per_market` | 2 | Orders per contract |
| `spacing_s` | 3 | Seconds between two of them |
| `walk` | 0.05 | How far above the ask the limit price goes |
| `limit_cap` | 0.99 | Highest limit price |

## `strategy.midband`

Buys the side the model is sure of while it is still cheap enough, adds once, and has a stop. Delete the block to switch the rule off.

| Setting | Sample | Meaning |
|---|---|---|
| `min_left_s` | 7 | No first buy with fewer seconds left than this |
| `max_left_s` | 57 | or with more |
| `min_fair` | 0.8 | The model must be at least this sure |
| `ask_min` | 0.7 | Lowest ask it buys at |
| `ask_max` | 0.9 | and the highest |
| `walk` | 0.06 | How far above the ask the limit price goes |
| `limit_cap` | 0.94 | Highest limit price |
| `first_usd` | 5.0 | **Size of the first buy in dollars** |
| `first_tries` | 2 | Attempts while nothing has filled |
| `second_usd` | 5.0 | **Size of the second buy in dollars** |
| `second_min_left_s` | 20 | No second buy with fewer seconds left than this |
| `second_max_left_s` | 50 | or with more |
| `second_min_fair` | 0.85 | How sure the model must be for the second buy |
| `second_gap_s` | 5.0 | Seconds between the first and the second buy |
| `market_cap_usd` | 12.0 | **Most dollars in one contract**, fees included |
| `stop_fair` | 0.4 | Sell everything once fair value stays below this |
| `stop_confirm_s` | 1 | for this many seconds |
| `stop_walk` | 0.05 | How far below the bid the sale may go |
| `stop_min_left_s` | 3 | No sale with fewer seconds left than this |

## `strategy.fair`

How a price becomes a probability. Both rules use it, so a change here changes everything.

| Setting | Sample | Meaning |
|---|---|---|
| `window_s` | 60 | One-second samples in the settlement average. A rule of the contract, not a setting to tune |
| `hold_s` | 3.0 | A price may stand in for this many following seconds that have none |
| `max_age_s` | 3.0 | No fair value if the newest price is older than this |
| `sigma_min_s` | 15 | Volatility needs at least this many seconds of prices |
| `sigma_max_s` | 60 | and looks back at most this many |
| `sigma_long_s` | 300 | Look-back of a second, slower volatility. The larger of the two counts. 0 turns it off |
| `sigma_long_mult` | 1.35 | Multiplier on the slower one |
| `sigma_floor_bp` | 0.1 | Lowest volatility per second, in hundredths of a percent of the price |
| `q_min` | 0.001 | Lowest probability the model may state |
| `q_max` | 0.999 | and the highest |

## `paper`

Used by `paper` and `replay` only.

| Setting | Sample | Meaning |
|---|---|---|
| `latency_ms` | 50 | Simulated orders fill this long after the decision. Enter what you measure on your own machine |
| `balance_usd` | 1000.0 | Simulated starting balance |

## Trying a change

Record a few days with `--record`, then replay each tape with the old and the new file:

```bash
cargo run --release -- replay --tape data/tape/<file>.jsonl.gz --config my-config.json --log data/decisions.jsonl
```

Test many variants on the same tapes and one of them will look good by luck. Choose on some days and confirm on others that you have not looked at.

## Why did it not trade?

`--log` writes one line per decision. A few seconds without a trade are normal. These are the reasons you will see most:

| Reason | Meaning |
|---|---|
| `time` | Too early or too late in the contract |
| `joined_late` | The contract was already running when the bot started |
| `no_fair` | Not enough price history yet, or the price feed is silent |
| `no_book`, `no_ask`, `no_bid` | Nothing on offer |
| `no_flip`, `flip_old`, `flipped_back` | No crossing of 50¢, too long ago, or already reversed |
| `ask_band` | The ask is outside `ask_min` to `ask_max` |
| `edge` | Too expensive compared with fair value |
| `fair_low` | The model is not sure enough |
| `size` | The order would be below the exchange's minimum, or nothing is offered within the limit |
| `other_side` | The other rule holds the opposite side |
| `halted` | Stopped, see [after a halt](OPERATIONS.md#after-a-halt) |
| `day_loss`, `exposure`, `order_size`, `day_orders`, `balance` | One of your `risk` limits, or not enough money |
| `feed_silent`, `book_stale`, `decision_age` | The data was too old to trade on |
