//! Order amounts. The exchange derives the price from `maker_amount / taker_amount` and rejects amounts
//! with too many decimals, so the rounding has to follow its per-tick table exactly. Integer arithmetic
//! only: one float error here is a rejected order or a price one tick too high.

/// Millionths of a dollar or of a share.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Amounts {
    /// What we give: dollars for a buy, shares for a sell.
    pub maker: u64,
    /// What we get at the limit price.
    pub taker: u64,
}

/// Decimals allowed in the computed amount, by tick in ten-thousandths of a dollar.
fn amount_decimals(tick: u64) -> Option<u32> {
    Some(match tick {
        1000 => 3,
        100 => 4,
        50 | 10 => 5,
        25 | 1 => 6,
        _ => return None,
    })
}

/// Dollars to ten-thousandths, the grid every supported tick fits on.
pub fn px4(p: f64) -> u64 {
    (p * 10_000.0).round().max(0.0) as u64
}

/// Move `limit` onto the tick grid without making it worse for us: down for a buy, up for a sell.
/// `None` if the result is outside `[tick, 1 - tick]`.
fn on_grid(limit: f64, tick: u64, buy: bool) -> Option<u64> {
    let p = px4(limit);
    let p = if buy {
        p / tick * tick
    } else {
        p.div_ceil(tick) * tick
    };
    (tick..=10_000 - tick).contains(&p).then_some(p)
}

/// Amounts of a market buy that spends `cents` at `price` or better.
pub fn buy_amounts(cents: u64, price: u64, tick: u64) -> Result<Amounts, &'static str> {
    let decimals = amount_decimals(tick).ok_or("unsupported tick size")?;
    let maker = cents * 10_000;
    // shares = dollars / price, first rounded up to four extra decimals, then down to the allowed ones.
    let fine = (cents as u128 * 100 * 10u128.pow(decimals + 4)).div_ceil(price as u128);
    let taker = (fine / 10_000) as u64 * 10u64.pow(6 - decimals);
    if maker == 0 || taker == 0 {
        return Err("amount rounds to zero");
    }
    // Rounding the shares down lifts the encoded price a little above the limit. It must stay below the
    // next price on the finest grid, or the order could match an ask above the limit.
    if maker as u128 * 10_000 >= taker as u128 * (price as u128 + 1) {
        return Err("amount too small to keep the price limit");
    }
    Ok(Amounts { maker, taker })
}

pub fn sell_amounts(shares: u32, price: u64, tick: u64) -> Result<Amounts, &'static str> {
    amount_decimals(tick).ok_or("unsupported tick size")?;
    if shares == 0 {
        return Err("amount rounds to zero");
    }
    Ok(Amounts {
        maker: shares as u64 * 1_000_000,
        taker: shares as u64 * price * 100,
    })
}

/// Amounts and the effective limit price of an immediate order for `shares` whole shares.
///
/// A buy is a dollar budget, not a share count: the exchange spends up to `maker` and returns more shares
/// when the fills are cheaper than the limit. The budget may carry two decimals at most.
pub fn for_order(
    buy: bool,
    shares: u32,
    limit: f64,
    tick: f64,
    min_shares: f64,
) -> Result<(Amounts, f64), &'static str> {
    let tick = px4(tick);
    amount_decimals(tick).ok_or("unsupported tick size")?;
    let price = on_grid(limit, tick, buy).ok_or("limit outside the price grid")?;
    let min = (min_shares * 1e6).round() as u64;
    let a = if buy {
        let mut cents = shares as u64 * price / 100;
        // Flooring to a cent can leave a hair under the market minimum. One more cent restores it.
        if (cents as u128) * 100 * 1_000_000 < min as u128 * price as u128 {
            cents += 1;
        }
        buy_amounts(cents, price, tick)?
    } else {
        sell_amounts(shares, price, tick)?
    };
    let (size, dollars) = if buy {
        (a.taker, a.maker)
    } else {
        (a.maker, a.taker)
    };
    if size < min {
        return Err("below the market's minimum size");
    }
    if dollars < 1_000_000 {
        return Err("below the exchange minimum of $1");
    }
    Ok((a, price as f64 / 10_000.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn documented_example() {
        // 10 dollars at 0.52 on a one-cent tick.
        assert_eq!(
            buy_amounts(1000, 5200, 100),
            Ok(Amounts {
                maker: 10_000_000,
                taker: 19_230_700
            })
        );
    }

    #[test]
    fn buy_budget_is_floored_to_a_cent_and_keeps_the_minimum() {
        // 7 * 0.961 = 6.727 dollars
        let (a, _) = for_order(true, 7, 0.961, 0.001, 5.0).unwrap();
        assert_eq!(a.maker, 6_720_000);
        // 5 * 0.989 = 4.945: 4.94 would buy 4.995 shares, one cent more keeps five.
        let (a, _) = for_order(true, 5, 0.989, 0.001, 5.0).unwrap();
        assert_eq!(a.maker, 4_950_000);
        assert!(a.taker >= 5_000_000);
    }

    #[test]
    fn off_grid_limits_move_in_our_favour() {
        assert_eq!(for_order(true, 10, 0.557, 0.01, 5.0).unwrap().1, 0.55);
        assert_eq!(for_order(false, 10, 0.557, 0.01, 5.0).unwrap().1, 0.56);
        assert!(for_order(true, 10, 1.0, 0.01, 5.0).is_err());
        assert!(for_order(true, 1000, 0.004, 0.01, 5.0).is_err());
    }

    #[test]
    fn sell_is_exact() {
        let (a, _) = for_order(false, 12, 0.37, 0.01, 5.0).unwrap();
        assert_eq!((a.maker, a.taker), (12_000_000, 4_440_000));
    }

    #[test]
    fn exchange_minimums() {
        assert!(for_order(true, 4, 0.5, 0.01, 5.0).is_err());
        assert!(for_order(false, 4, 0.5, 0.01, 5.0).is_err());
        assert!(for_order(true, 10, 0.05, 0.01, 5.0).is_err());
        assert!(for_order(false, 10, 0.05, 0.01, 5.0).is_err());
        assert!(for_order(true, 10, 0.5, 0.02, 5.0).is_err());
    }
}
