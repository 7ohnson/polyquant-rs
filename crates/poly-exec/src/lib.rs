//! Polymarket order execution.
//!
//! [`PolyGateway`] implements [`market::Gateway`]. The life of an order:
//!
//! 1. [`submit`](market::Gateway::submit) signs the order, commits it to the ledger together with its hash,
//!    then sends one fill-and-kill request. The request is never repeated. The hash is the exchange's order id,
//!    so an order can be found again even if no answer ever came.
//! 2. A clear answer ends it.
//! 3. A timeout, a 5xx or an answer we cannot read leaves it `UNKNOWN`. [`tick`](market::Gateway::tick) then
//!    looks it up by its hash, and in the trade list, until its fate is proven. "Not found" is not taken as
//!    proof that it was never accepted: after a minute trading halts and an operator decides
//!    ([`journal::Ledger::resolve_order`]).
//! 4. Once the market has an official result, the fills are compared with the exchange's trade list and the
//!    profit is booked.
//!
//! The set of orders to chase is read from the ledger on every tick, so a restart, an interrupted `submit`
//! and an operator's decision all go through the same code.
//!
//! # What you have to do yourself
//!
//! **Redeem winnings.** A winning share is worth $1, but Polymarket does not pay it out by itself. The
//! gateway books the profit and leaves the shares where they are. Until you redeem them the money is missing
//! from the spendable balance, and a bot that runs for days stops with "not enough balance". Redeem under
//! Portfolio on <https://polymarket.com>, or with `redeem_positions(condition_id=...)` of the official SDK.
//! There is no deadline. Redeeming is an on-chain transaction, which this code never sends.
//!
//! **Approve the exchange once.** Before the first order the wallet has to allow the exchange contract to
//! spend its pUSD (for buys) and its outcome tokens (for sells). An account that has traded on the website has
//! done that. `submit` checks the first approval before a buy; a missing second one shows as a rejected sell.
//!
//! # Differences from a share-count order
//!
//! A buy is a dollar budget of `shares * limit`, because that is the only form the exchange takes for
//! immediate orders. Filled below the limit it returns *more* shares than asked for; it never costs more.
//! Sizes are fractional, so read the position instead of assuming the requested size.

mod answer;
mod chase;
mod gateway;

pub use gateway::{Config, PolyGateway};
