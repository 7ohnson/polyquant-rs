//! Byte-for-byte comparison with the official Polymarket Python client (`polymarket-client` 0.11.0).
//!
//! `vectors.json` was produced offline by calling that client's own functions: the typed-data builder and
//! signature wrapper for `orders` (the `body` is its complete POST /order payload), its market-order rounding for
//! `amounts`, and its L1 and L2 auth helpers. The key is `keccak("polyquant test key")`, the smart wallet is
//! the last 20 bytes of `keccak("polyquant test wallet")`. Neither has ever been used. To extend the file, call
//! the same functions with the inputs stored next to each expected value.

use market::Action;
use poly_core::amounts::{buy_amounts, sell_amounts};
use poly_core::rest::order_body;
use poly_core::sign::{
    checksum, keccak, l1_signature, l2_signature, unhex, Order, Signer, WalletType,
};
use serde_json::Value;

fn vectors() -> Value {
    serde_json::from_str(include_str!("vectors.json")).unwrap()
}

fn signer() -> Signer {
    Signer::from_bytes(&keccak(b"polyquant test key")).unwrap()
}

#[test]
fn orders_sign_like_the_official_client() {
    let v = vectors();
    let rows = v["orders"].as_array().unwrap();
    assert_eq!(rows.len(), 24);
    for row in rows {
        let o = &row["body"]["order"];
        let text = |k: &str| o[k].as_str().unwrap();
        let order = Order {
            salt: o["salt"].as_u64().unwrap(),
            maker: unhex(text("maker")).unwrap(),
            token_id: text("tokenId").into(),
            maker_amount: text("makerAmount").parse().unwrap(),
            taker_amount: text("takerAmount").parse().unwrap(),
            side: match text("side") {
                "BUY" => Action::Buy,
                _ => Action::Sell,
            },
            wallet: WalletType::parse(row["wallet"].as_str().unwrap()).unwrap(),
            timestamp_ms: text("timestamp").parse().unwrap(),
            neg_risk: row["neg_risk"].as_bool().unwrap(),
        };
        let signed = order.sign(&signer()).unwrap();
        assert_eq!(signed.id, row["id"], "order id, {}", row["wallet"]);
        // Same text, so the field order the request signature covers is the same too.
        assert_eq!(
            order_body(&order, &signed, "test-api-key"),
            row["body"].to_string(),
            "{}",
            row["wallet"]
        );
    }
}

#[test]
fn amounts_round_like_the_official_client() {
    for row in vectors()["amounts"].as_array().unwrap() {
        let n: Vec<u64> = row
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x.as_u64().unwrap())
            .collect();
        let [tick, price, cents, buy_maker, buy_taker, shares, sell_maker, sell_taker] = n[..]
        else {
            panic!("row length")
        };
        // The client refuses the same amounts, in a later step than the one recorded here.
        if let Ok(a) = buy_amounts(cents, price, tick) {
            assert_eq!((a.maker, a.taker), (buy_maker, buy_taker), "{row}");
        } else {
            assert!(
                buy_maker as u128 * 10_000 >= buy_taker as u128 * (price as u128 + 1),
                "{row}"
            );
        }
        let a = sell_amounts(shares as u32, price, tick).unwrap();
        assert_eq!((a.maker, a.taker), (sell_maker, sell_taker), "{row}");
    }
}

#[test]
fn auth_signatures_match_the_official_client() {
    let v = vectors();
    for row in v["l1"].as_array().unwrap() {
        assert_eq!(checksum(&signer().address()), row["address"]);
        assert_eq!(
            l1_signature(
                &signer(),
                row["timestamp"].as_i64().unwrap(),
                row["nonce"].as_u64().unwrap()
            ),
            row["signature"]
        );
    }
    for row in v["l2"].as_array().unwrap() {
        let text = |k: &str| row[k].as_str().unwrap();
        assert_eq!(
            l2_signature(
                text("secret"),
                row["timestamp"].as_i64().unwrap(),
                text("method"),
                text("path"),
                text("body")
            )
            .unwrap(),
            text("signature")
        );
    }
}
