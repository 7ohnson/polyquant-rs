# Accounts and keys

The repository contains no account, no key and no money. Everything below is yours to add, and it all goes into two small files outside the repository. Nothing in the code needs editing.

| What you want to do | What you need |
|---|---|
| Run the tests, make a tape, replay it | Nothing |
| Trade simulated money on live prices | Nothing |
| The same with the real settlement index, on Kalshi | A Kalshi production API key |
| The same with the real settlement index, on Polymarket | A Polymarket account, its private key and a Chainlink key |
| Trade on Kalshi's demo exchange | A Kalshi demo account and its API key |
| Trade real money on Kalshi | A verified, funded Kalshi account and a production API key |
| Trade real money on Polymarket | A funded Polymarket account, its private key and a Chainlink key |

Check first that you are allowed to trade where you live. Both exchanges restrict it: see [Polymarket's list](https://docs.polymarket.com/api-reference/geoblock) and [Kalshi's rulebook](https://kalshi.com/regulatory/rulebook).

## Keeping the keys safe

- Never put a key into this repository, a config file, an issue, a chat or a screenshot. `.gitignore` covers `*.env`, `*.pem` and `*.key`, but a folder outside the repository is the safer place.
- Use a separate account that holds only what you are ready to lose. Whoever has a Polymarket private key controls the wallet behind it.
- The bot sends a key only as a signature, or in the login that the exchange asks for, and never writes one to its log. It refuses to read a file that other users of the computer can read.
- If a key may have leaked, stop the bot and delete the key on the exchange. A wallet key cannot be deleted: move the money to a new wallet.

## Kalshi

**1. Open the account.** Start with the [demo exchange](https://demo.kalshi.co), which has its own accounts, its own keys and play money. Kalshi has a [guide for the demo account](https://help.kalshi.com/en/articles/13823775-creating-and-using-a-demo-account). The real exchange is [kalshi.com](https://kalshi.com).

**2. Create an API key.** In the account's profile settings, find *API Keys* and create a new one. Both key types, Ed25519 and RSA, work here. If you are asked for permissions, the bot needs `read` and `write::trade` and nothing that can move money.

Kalshi then shows a *Key ID* and downloads the private key. It shows the private key only once.

**3. Put both in place.** Use the name of the file you downloaded:

```bash
mkdir -p ~/.config/polyquant
mv ~/Downloads/your-key-file ~/.config/polyquant/kalshi.pem
cp deploy/kalshi.env.example ~/.config/polyquant/kalshi.env
chmod 600 ~/.config/polyquant/kalshi.env ~/.config/polyquant/kalshi.pem
```

Open `~/.config/polyquant/kalshi.env` in an editor:

| Line | Value |
|---|---|
| `KALSHI_API_KEY_ID` | The Key ID, not the private key |
| `KALSHI_PRIVATE_KEY_PATH` | The file from above. A bare name means the folder of the `.env` file |
| `KALSHI_ENV` | `demo` or `prod`, matching the site the key came from |

For real money keep a second pair of files, for example `kalshi-prod.env` and `kalshi-prod.pem`.

**4. Check.** This reads your balance and sends no order. Add `--env prod` for a production key:

```bash
cargo run --release -- check --venue kalshi --config config/kalshi.json --env-file ~/.config/polyquant/kalshi.env
```

## Polymarket

**1. Open and fund an account** on [polymarket.com](https://polymarket.com), then buy and sell something small by hand. The first trade sets up the approvals that let the exchange take payment from your wallet.

**2. Get the private key.** If you signed up with your own wallet, such as MetaMask, export the key from that wallet. If you signed up by email, follow [Polymarket's instructions](https://help.polymarket.com/en/articles/13364258-how-do-i-export-my-key).

**3. Find the wallet address and its type.** Your trading balance usually sits in a smart wallet that your key controls, and not at the key's own address. Copy the address from the profile menu on the site. The type depends on how old the account is:

| `POLYMARKET_WALLET_TYPE` | When |
|---|---|
| `deposit` | The account's wallet was created on or after 4 May 2026 |
| `proxy` | Older, signed up by email or Google |
| `safe` | Older, signed up with a wallet such as MetaMask |
| `eoa` | No smart wallet: the money sits at the key's own address |

These are the rules in [Polymarket's documentation](https://docs.polymarket.com/trading/wallets-auth).

**4. Get a Chainlink key.** The contracts settle on a Chainlink price, and live trading refuses to run on another one. Sign up at [app.chain.link](https://app.chain.link), create Data Streams credentials and keep the value labelled *Username*. That is the one needed here. Chainlink sets its own terms for this data.

**5. Put everything in place.**

```bash
mkdir -p ~/.config/polyquant
cp deploy/polymarket.env.example ~/.config/polyquant/polymarket.env
chmod 600 ~/.config/polyquant/polymarket.env
```

| Line | Value |
|---|---|
| `POLYMARKET_PRIVATE_KEY` | The exported key, 64 hex digits with or without `0x` |
| `POLYMARKET_FUNDER` | The wallet address from step 3 |
| `POLYMARKET_WALLET_TYPE` | The type from step 3 |
| `POLYMARKET_API_KEY`, `_SECRET`, `_PASSPHRASE` | Leave them out. The bot gets them with the private key |
| `CHAINLINK_API_KEY` | The *Username* from step 4 |

**6. Check.** This reads your balance and sends no order:

```bash
cargo run --release -- check --venue polymarket --config config/polymarket.json --env-file ~/.config/polyquant/polymarket.env
```

It shows the balance, and says so if the approvals are missing, the account may not open positions, or the Chainlink key is absent. It does not test whether Chainlink accepts the key. Paper trading with `--env-file` does that without risking money.

## From here to real money

1. Paper trade with your credentials for a few days, with `--env-file`, `--record` and `--log`.
2. On Kalshi, run `live` without `--env prod`. That trades play money on the demo exchange and tests orders and settlement for real. Demo prices and liquidity are not realistic, so do not judge a strategy there.
3. Go through [every setting](CONFIG.md) and choose your own limits.
4. Start real trading with the smallest sizes, stay near it for the first few contracts, and compare `polyquant status` with the exchange's website.

## What you have to do yourself

- Choose the settings. The sample values show how the rules work and promise nothing.
- Redeem winnings on Polymarket's website. Kalshi pays them out by itself.
- Watch it. The bot halts when something is wrong, but it sends no message to your phone.
- Keep records for your taxes.

## When something does not work

| Message or symptom | What to do |
|---|---|
| `mode is 0644, run chmod 600 on it` | Others can read the file. Run `chmod 600` on it |
| `must set KALSHI_API_KEY_ID and KALSHI_PRIVATE_KEY_PATH` | A line in `kalshi.env` is missing or empty |
| `cannot read .../kalshi.pem` | The private key is somewhere else, or has another name |
| `cannot parse private key` | The file must start with `-----BEGIN` and be complete. Do not use the Key ID here |
| `credentials file is for KALSHI_ENV=demo, but prod was requested` | Demo and production keys are separate. Use the matching file or change `--env` |
| `401` from Kalshi | Wrong Key ID, a key from the other site, a deleted key, or a clock that is off by more than 30 seconds |
| `POLYMARKET_FUNDER must be the key's own address ...` | Address and wallet type do not fit together. See step 3 |
| `allowance MISSING` | Trade once by hand on the website |
| `CLOSED-ONLY` | Polymarket does not let this account or location open positions |
| `unknown field` | A misspelt name in the config file |
| `this trades real money: repeat the command with --real-money` | Intended. Add it once you mean it |
| It runs but does not trade | Normal. The rules act only in the last minute, not in every contract, and not in the contract that was already running at the start. [The log says why](CONFIG.md#why-did-it-not-trade) |
