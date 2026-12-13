//! Kalshi order execution.
//!
//! [`KalshiGateway`] implements [`market::Gateway`]. The life of an order:
//!
//! 1. [`submit`](market::Gateway::submit) commits the order to the ledger, then sends one immediate-or-cancel
//!    request. The request is never repeated.
//! 2. A clear answer ends it. One second later the order is read back for the exact fee.
//! 3. A timeout, a 5xx or an answer we cannot read leaves it `UNKNOWN`. [`tick`](market::Gateway::tick) then
//!    looks it up by its client order id until the exchange shows it. "Not found" is not taken as proof that
//!    it was never accepted: after a minute trading halts and an operator decides
//!    ([`journal::Ledger::resolve_order`]).
//! 4. Once the market has a result the profit is booked.
//!
//! The set of orders to chase is read from the ledger on every tick, so a restart, an interrupted `submit`
//! and an operator's decision all go through the same code.

pub mod api;
mod chase;
pub mod clock;
mod gateway;
pub mod limiter;
pub mod parse;
pub mod reject;
pub mod req;
mod settle;

pub use clock::{Clock, SystemClock};
pub use gateway::{ExecConfig, KalshiGateway};
pub use req::client_order_id;
