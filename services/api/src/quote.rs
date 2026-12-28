//! Pure buy-quote pricing from a Mercado Bitcoin order book.
//!
//! Walks the asks (cheapest first) to find the volume-weighted average price
//! (VWAP) that spends `amount_brl`, then applies the platform spread to get the
//! all-in price charged to the end user. All math is exact (`BigDecimal`).

use bigdecimal::BigDecimal;

/// Decimal places kept after divisions.
const SCALE: i64 = 18;

#[derive(Debug, Clone)]
pub struct QuoteCalc {
    /// Crypto quantity the user receives (after spread).
    pub qty: BigDecimal,
    /// Order-book VWAP (effective market price, before spread).
    pub mb_price: BigDecimal,
    /// Price charged to the user = VWAP * (1 + spread).
    pub all_in_price: BigDecimal,
}

#[derive(Debug, PartialEq, Eq)]
pub enum QuoteError {
    NonPositiveAmount,
    EmptyBook,
    InsufficientLiquidity,
}

/// Compute a buy quote for spending `amount_brl` against ascending-price `asks`
/// (each `(price, amount)`), applying `spread_bps` basis points on top.
pub fn compute_buy_quote(
    asks: &[(BigDecimal, BigDecimal)],
    amount_brl: &BigDecimal,
    spread_bps: i64,
) -> Result<QuoteCalc, QuoteError> {
    let zero = BigDecimal::from(0);

    if amount_brl <= &zero {
        return Err(QuoteError::NonPositiveAmount);
    }
    if asks.is_empty() {
        return Err(QuoteError::EmptyBook);
    }

    let mut remaining = amount_brl.clone();
    let mut qty_market = zero.clone();

    for (price, amount) in asks {
        if price <= &zero || amount <= &zero {
            continue;
        }
        let level_cost = price.clone() * amount.clone();
        if level_cost <= remaining {
            qty_market += amount.clone();
            remaining -= level_cost;
        } else {
            let partial_qty = (remaining.clone() / price.clone()).with_scale(SCALE);
            qty_market += partial_qty;
            remaining = zero.clone();
            break;
        }
        if remaining <= zero {
            break;
        }
    }

    if remaining > zero || qty_market <= zero {
        return Err(QuoteError::InsufficientLiquidity);
    }

    let vwap = (amount_brl.clone() / qty_market).with_scale(SCALE);
    let factor = BigDecimal::from(10_000 + spread_bps) / BigDecimal::from(10_000);
    let all_in_price = (vwap.clone() * factor).with_scale(SCALE);
    let qty = (amount_brl.clone() / all_in_price.clone()).with_scale(SCALE);

    Ok(QuoteCalc {
        qty,
        mb_price: vwap,
        all_in_price,
    })
}

/// Synthetic levels only. An unknown pair must never use a BTC price.
pub fn demo_asks(symbol: &str) -> Option<Vec<(BigDecimal, BigDecimal)>> {
    (symbol == "BTC-BRL").then(|| {
        vec![
            (BigDecimal::from(100_000), BigDecimal::from(1)),
            (BigDecimal::from(101_000), BigDecimal::from(2)),
        ]
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bd(value: &str) -> BigDecimal {
        value.parse().expect("valid decimal")
    }

    fn asks(levels: &[(&str, &str)]) -> Vec<(BigDecimal, BigDecimal)> {
        levels.iter().map(|(p, a)| (bd(p), bd(a))).collect()
    }

    #[test]
    fn demo_quote_is_repeatable_and_pair_specific() {
        let book = demo_asks("BTC-BRL").unwrap();
        let quote = compute_buy_quote(&book, &bd("100.50"), 50).unwrap();
        assert_eq!(quote.mb_price, bd("100000"));
        assert_eq!(quote.all_in_price, bd("100500"));
        assert_eq!(quote.qty, bd("0.001"));
        assert!(demo_asks("ETH-BRL").is_none());
    }

    #[test]
    fn single_level_no_spread() {
        let calc = compute_buy_quote(&asks(&[("100", "2")]), &bd("100"), 0).expect("quote");
        assert_eq!(calc.mb_price, bd("100"));
        assert_eq!(calc.all_in_price, bd("100"));
        assert_eq!(calc.qty, bd("1"));
    }

    #[test]
    fn applies_spread_in_bps() {
        // 1% spread -> all-in is 1% above VWAP.
        let calc = compute_buy_quote(&asks(&[("100", "2")]), &bd("100"), 100).expect("quote");
        assert_eq!(calc.mb_price, bd("100"));
        assert_eq!(calc.all_in_price, bd("101"));
        // User receives 100 / 101 crypto.
        assert!(calc.qty < bd("1"));
    }

    #[test]
    fn walks_multiple_levels_for_vwap() {
        // Spend 150: take all of level 100x1 (cost 100), then 50 worth at 101.
        let calc =
            compute_buy_quote(&asks(&[("100", "1"), ("101", "5")]), &bd("150"), 0).expect("quote");
        // qty_market = 1 + 50/101; VWAP = 150 / qty_market, strictly between 100 and 101.
        assert!(calc.mb_price > bd("100") && calc.mb_price < bd("101"));
    }

    #[test]
    fn rejects_insufficient_liquidity() {
        let err = compute_buy_quote(&asks(&[("100", "0.5")]), &bd("100"), 0).unwrap_err();
        assert_eq!(err, QuoteError::InsufficientLiquidity);
    }

    #[test]
    fn rejects_non_positive_amount() {
        let err = compute_buy_quote(&asks(&[("100", "2")]), &bd("0"), 0).unwrap_err();
        assert_eq!(err, QuoteError::NonPositiveAmount);
    }

    #[test]
    fn rejects_empty_book() {
        let err = compute_buy_quote(&[], &bd("100"), 0).unwrap_err();
        assert_eq!(err, QuoteError::EmptyBook);
    }
}
