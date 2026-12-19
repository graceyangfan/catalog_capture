//! Independent synthetic SDK vectors and loopback Predict protocol tests.
#![cfg(feature = "execution")]

use alloy::{
    primitives::{Address, B256, U256},
    signers::local::PrivateKeySigner,
};
use nautilus_core::string::secret::SecretString;
use nautilus_predict::{
    common::{
        credential::PredictAuthToken, enums::PredictOrderSide, environment::PredictEnvironment,
    },
    config::PredictPrivateClientConfig,
    http::{PredictPrivateHttpClient, command_models::PredictSelfTradePrevention, v2::*},
    signing::{PredictAuthSigner, PredictOrderSigner},
};
use serde_json::{Value, json};
use std::sync::Arc;

fn signer(environment: PredictEnvironment) -> Arc<PredictAuthSigner> {
    // Public development key with scalar one; used only for offline vectors and loopback.
    Arc::new(
        PredictAuthSigner::new(SecretString::from(format!("{:064x}", 1)), environment, None)
            .unwrap(),
    )
}
fn wei(n: u64) -> U256 {
    U256::from(n) * U256::from(1_000_000_000_000_000_000u64)
}
fn price() -> U256 {
    wei(4) / U256::from(10)
}
fn order(signer: &PredictAuthSigner, side: PredictOrderSide, expiration: u64) -> PredictV2Order {
    PredictV2Order::limit(
        signer.account_address(),
        U256::from(777777),
        side,
        wei(10),
        price(),
        U256::from(12345),
        expiration,
    )
    .unwrap()
}

#[test]
fn sdk_vectors_and_v2_order_wire() {
    // Independently calculated using official Python SDK 0.1.8 on synthetic orders.
    for (environment, side, hash) in [
        (
            PredictEnvironment::BnbMainnet,
            PredictOrderSide::Buy,
            "0x54d86a26031b9789338ef0e34a0375679c57c917fd74747abbc2458cb9ec4641",
        ),
        (
            PredictEnvironment::BnbMainnet,
            PredictOrderSide::Sell,
            "0x8a45dd602170cb71122baa18b9f49a4c933632e82a7218a9ffc0e66654a5103b",
        ),
        (
            PredictEnvironment::BnbTestnet,
            PredictOrderSide::Buy,
            "0x870f397134eea1f0e0de1eed57b1b33f7aecf41990546280ddd7b2dcd9b83b84",
        ),
        (
            PredictEnvironment::BnbTestnet,
            PredictOrderSide::Sell,
            "0x3cfc3324dd619e903c83f944cc9f5118d70f4e2b0d902d2f6b605b41ac5336fe",
        ),
    ] {
        let wallet = signer(environment);
        let order = order(&wallet, side, 1893456000);
        let signed = PredictOrderSigner::new(wallet)
            .sign_v2_order(&order)
            .unwrap();
        assert_eq!(signed.hash(), hash.parse::<B256>().unwrap());
        let request = PredictV2CreateOrderRequest::limit(
            &signed,
            price(),
            true,
            PredictSelfTradePrevention::CancelTaker,
        )
        .unwrap();
        let wire = serde_json::to_value(request).unwrap();
        assert_eq!(wire["timeInForce"], "GTD");
        assert_eq!(wire["selfTradePrevention"], "CANCEL_TAKER");
        assert_eq!(wire["order"]["positionId"], "777777");
        assert_eq!(wire["order"]["expiration"], 1893456000u64);
        let signature: alloy::primitives::Signature = wire["order"]["signature"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(
            signature
                .recover_address_from_prehash(&signed.hash())
                .unwrap(),
            order.maker
        );
        assert!(wire.get("data").is_none());
        for field in [
            "signer",
            "taker",
            "tokenId",
            "nonce",
            "feeRateBps",
            "signatureType",
        ] {
            assert!(wire["order"].get(field).is_none());
        }
        assert!(wire.get("slippageBps").is_none());
        for tif in [PredictV2TimeInForce::Ioc, PredictV2TimeInForce::Fok] {
            let request = PredictV2CreateOrderRequest::market(
                &signed,
                price(),
                tif,
                50,
                PredictSelfTradePrevention::CancelBoth,
            )
            .unwrap();
            let wire = serde_json::to_value(request).unwrap();
            assert_eq!(wire["slippageBps"], 50);
            assert!(wire.get("isPostOnly").is_none());
        }
    }
    let wallet = signer(PredictEnvironment::BnbMainnet);
    assert!(
        PredictV2Order::limit(
            wallet.account_address(),
            U256::from(777777u64),
            PredictOrderSide::Buy,
            wei(1) + U256::ONE,
            price(),
            U256::from(12345u64),
            1893456000
        )
        .is_err()
    );
    assert!(
        PredictV2Order::limit(
            wallet.account_address(),
            U256::from(777777u64),
            PredictOrderSide::Sell,
            wei(1) + U256::ONE,
            price(),
            U256::from(12345u64),
            1893456000
        )
        .is_ok()
    );
}

#[test]
fn predict_account_v2_signature_matches_sdk_kernel_vector() {
    // Synthetic deposit address and public development key; official SDK 0.1.8,
    // contract-less offline PredictOrderBuilder with the deployed validator constants.
    let wallet = Arc::new(
        PredictAuthSigner::new(
            SecretString::from(format!("{:064x}", 1)),
            PredictEnvironment::BnbTestnet,
            Some("0x1111111111111111111111111111111111111111"),
        )
        .unwrap(),
    );
    let order = order(&wallet, PredictOrderSide::Buy, 1893456000);
    let signed = PredictOrderSigner::new(wallet)
        .sign_v2_order(&order)
        .unwrap();
    assert_eq!(
        signed.hash(),
        "0xf2079e35c878937ebe16d97319c15a14db7b4091defca9bec3077d05f2c4e764"
            .parse::<B256>()
            .unwrap()
    );
    let body = serde_json::to_value(
        PredictV2CreateOrderRequest::limit(
            &signed,
            price(),
            false,
            PredictSelfTradePrevention::CancelTaker,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        body["order"]["signature"]
            .as_str()
            .unwrap()
            .to_ascii_lowercase(),
        "0x01845adb2c711129d4f3966735ed98a9f09fc4ce575f3610b2be2f8e53baf8962d8cc56842546054411070bd57aec643a9b03f8eae6786527f934d75dad7c52f99ebbdde304e24ac58b812774a69c99c887a7bf09e1c"
    );
}

fn market() -> PredictV2Market {
    serde_json::from_value(json!({"id":42,"categorySlug":"synthetic-v2","tradingStatus":"OPEN","decimalPrecision":2,"feeRateBps":200,"makerFeeBps":100,"feeExponent":1,"outcomes":[{"indexSet":1,"positionId":"777777"},{"indexSet":2,"positionId":"888888"}]})).unwrap()
}

fn native_instrument(market: &PredictV2Market) -> nautilus_model::instruments::BinaryOption {
    use nautilus_core::UnixNanos;
    use nautilus_model::{
        enums::AssetClass,
        identifiers::Symbol,
        instruments::BinaryOption,
        types::{Currency, Price, Quantity, fixed::FIXED_PRECISION},
    };
    let position = market
        .outcomes
        .iter()
        .find(|outcome| outcome.index_set == 1)
        .unwrap();
    BinaryOption::builder()
        .instrument_id(nautilus_predict::instrument_id_from_outcome(market.id, 1).unwrap())
        .raw_symbol(Symbol::new(position.position_id.to_string()))
        .asset_class(AssetClass::Alternative)
        .currency(Currency::USDT())
        .activation_ns(UnixNanos::default())
        .expiration_ns(UnixNanos::from(i64::MAX as u64))
        .price_precision(market.decimal_precision)
        .price_increment(
            Price::from_decimal_dp(
                rust_decimal::Decimal::new(1, u32::from(market.decimal_precision)),
                market.decimal_precision,
            )
            .unwrap(),
        )
        .size_precision(FIXED_PRECISION)
        .size_increment(
            Quantity::from_decimal_dp(
                rust_decimal::Decimal::new(1, u32::from(FIXED_PRECISION)),
                FIXED_PRECISION,
            )
            .unwrap(),
        )
        .ts_event(UnixNanos::default())
        .ts_init(UnixNanos::default())
        .build()
        .unwrap()
}

#[test]
fn native_order_preparation_uses_v2_position_and_time_in_force() {
    use nautilus_model::{
        enums::{OrderSide, OrderType, TimeInForce},
        instruments::Instrument,
        orders::builder::OrderTestBuilder,
        types::{Price, Quantity},
    };
    use nautilus_predict::{
        common::market::PredictMarketOrderAmounts,
        execution::v2::{PredictV2Preparation, prepare_native_order},
    };
    let wallet = signer(PredictEnvironment::BnbTestnet);
    let signer = PredictOrderSigner::new(wallet.clone());
    let market = market();
    let instrument = native_instrument(&market);
    for (native, tif, expected) in [
        (OrderType::Limit, TimeInForce::Gtc, "GTD"),
        (OrderType::Limit, TimeInForce::Gtd, "GTD"),
        (OrderType::Market, TimeInForce::Ioc, "IOC"),
        (OrderType::Market, TimeInForce::Fok, "FOK"),
    ] {
        let now = 1_893_456_000_000_000_000u64;
        let mut builder = OrderTestBuilder::new(native);
        builder
            .instrument_id(instrument.id())
            .side(OrderSide::Buy)
            .quantity(Quantity::from("10"))
            .time_in_force(tif);
        if native == OrderType::Limit {
            builder.price(Price::from("0.40"));
        }
        if tif == TimeInForce::Gtd {
            builder.expire_time((now + 600_000_000_000).into());
        }
        let order = builder.build();
        let market_amounts = (native == OrderType::Market).then(|| {
            PredictMarketOrderAmounts::from_price(PredictOrderSide::Buy, wei(10), price(), 50)
                .unwrap()
        });
        let prepared = prepare_native_order(
            &order,
            &instrument,
            &market,
            &signer,
            wallet.account_address(),
            PredictV2Preparation {
                salt: U256::from(12345),
                now: now.into(),
                stp: PredictSelfTradePrevention::CancelTaker,
                market_amounts,
            },
        )
        .unwrap();
        let fee_query = prepared.fee_query();
        assert_eq!(fee_query.shares, wei(10));
        let estimate: PredictV2FeeEstimate = serde_json::from_value(json!({"collateral":wei(4).to_string(),"makerFee":"1","takerFee":"2","maxFee":"2","requiredCollateral":(wei(4)+U256::from(2)).to_string(),"makerFeeBps":100,"takerFeeBps":200})).unwrap();
        assert!(
            prepared.required_quote_reserve(&estimate).unwrap()
                >= prepared.signed().order().maker_amount + U256::from(2)
        );
        let wire = serde_json::to_value(prepared.request().unwrap()).unwrap();
        assert_eq!(wire["timeInForce"], expected);
        assert_eq!(wire["order"]["positionId"], "777777");
    }
}

#[test]
fn v2_five_minute_bid_only_signs_inside_its_round() {
    use nautilus_model::{
        enums::{OrderSide, OrderType, TimeInForce},
        instruments::Instrument,
        orders::builder::OrderTestBuilder,
        types::{Price, Quantity},
    };
    use nautilus_predict::execution::v2::{PredictV2Preparation, prepare_native_order};
    let wallet = signer(PredictEnvironment::BnbTestnet);
    let signer = PredictOrderSigner::new(wallet.clone());
    let market = market();
    let mut instrument = native_instrument(&market);
    let start = 1_893_456_000_000_000_000u64;
    let end = start + 300_000_000_000;
    instrument.activation_ns = start.into();
    instrument.expiration_ns = end.into();
    let order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(instrument.id())
        .side(OrderSide::Buy)
        .quantity(Quantity::from(100))
        .price(Price::from("0.01"))
        .post_only(true)
        .time_in_force(TimeInForce::Gtd)
        .expire_time((end + 180_000_000_000).into())
        .build();
    for (now, active) in [
        (start - 1, false),
        (start, true),
        (end - 1, true),
        (end, false),
    ] {
        let result = prepare_native_order(
            &order,
            &instrument,
            &market,
            &signer,
            wallet.account_address(),
            PredictV2Preparation {
                salt: U256::from(12345),
                now: now.into(),
                stp: PredictSelfTradePrevention::CancelTaker,
                market_amounts: None,
            },
        );
        assert_eq!(result.is_ok(), active);
    }
}

#[test]
fn v2_fill_uses_gross_shares_and_monetary_commission_for_both_sides() {
    use nautilus_model::{
        enums::{LiquiditySide, OrderSide},
        identifiers::AccountId,
        types::{Currency, Money, Price, Quantity},
    };
    use nautilus_predict::execution::v2::fill_report;
    let owner: Address = "0x1111111111111111111111111111111111111111"
        .parse()
        .unwrap();
    let maker_owner = Address::repeat_byte(0x22);
    let taker = B256::repeat_byte(1);
    let maker = B256::repeat_byte(2);
    let matched:PredictV2Match=serde_json::from_value(json!({"transactionHash":B256::repeat_byte(3),"settlementId":"synthetic-match","executedAt":"2030-01-01T00:00:00Z","marketId":42,
        "taker":{"hash":taker,"signer":owner,"side":"BID","positionId":"777777","amount":wei(10).to_string(),"price":price().to_string(),"fee":(wei(1)/U256::from(10)).to_string()},
        "makers":[{"hash":maker,"signer":maker_owner,"side":"ASK","positionId":"777777","amount":wei(10).to_string(),"price":price().to_string(),"fee":(wei(1)/U256::from(20)).to_string()}]})).unwrap();
    let market = market();
    for (owner, hash, side, liquidity, fee) in [
        (
            owner,
            taker,
            OrderSide::Buy,
            LiquiditySide::Taker,
            "0.1 USDT",
        ),
        (
            maker_owner,
            maker,
            OrderSide::Sell,
            LiquiditySide::Maker,
            "0.05 USDT",
        ),
    ] {
        let report = fill_report(
            &matched,
            &market,
            owner,
            hash,
            AccountId::new("PREDICT-001"),
            None,
            1.into(),
        )
        .unwrap();
        assert_eq!(report.order_side, side);
        assert_eq!(report.liquidity_side, liquidity);
        assert_eq!(
            report.last_qty.as_decimal(),
            Quantity::from("10").as_decimal()
        );
        assert_eq!(report.last_px, Price::from("0.40"));
        assert_eq!(report.commission, Money::from(fee));
        assert_eq!(report.commission.currency, Currency::USDT());
        assert!(report.quantity_commission.is_none());
    }
    assert_eq!(
        nautilus_predict::fees::predict_v2_commission(
            Quantity::from("100"),
            Price::from("0.50"),
            200,
            1
        )
        .unwrap(),
        Money::from("0.50 USDT")
    );
    assert_eq!(
        nautilus_predict::fees::predict_v2_commission(
            Quantity::from("100"),
            Price::from("0.50"),
            200,
            2
        )
        .unwrap(),
        Money::from("0.125 USDT")
    );
}

fn json_response(value: Value) -> String {
    value.to_string()
}

#[tokio::test]
async fn loopback_v2_create_read_remove_and_fee_estimate() {
    use axum::{
        Router,
        body::Bytes,
        extract::State,
        http::StatusCode,
        routing::{get, post},
    };
    let wallet = signer(PredictEnvironment::BnbTestnet);
    let signed = PredictOrderSigner::new(wallet.clone())
        .sign_v2_order(&order(
            &wallet,
            PredictOrderSide::Buy,
            chrono::Utc::now().timestamp() as u64 + 600,
        ))
        .unwrap();
    let hash = signed.hash();
    let app=Router::new()
        .route("/v1/markets/42",get(|| async { json_response(json!({"success":true,"data":{"id":42,"categorySlug":"synthetic-v2","tradingStatus":"OPEN","decimalPrecision":2,"feeRateBps":200,"makerFeeBps":100,"feeExponent":1,"outcomes":[{"indexSet":1,"positionId":"777777"},{"indexSet":2,"positionId":"888888"}]}})) }))
        .route("/v1/categories/synthetic-v2",get(|| async { json_response(json!({"success":true,"data":{"slug":"synthetic-v2","protocol":"PREDICT"}})) }))
        .route("/v2/orders",post(|State(hash):State<B256>,body:Bytes| async move { let wire:Value=serde_json::from_slice(&body).unwrap();
            assert_eq!(wire["order"]["hash"],json!(hash)); assert_eq!(wire["price"],price().to_string()); assert!(wire.get("data").is_none());
            (StatusCode::CREATED,json_response(json!({"success":true,"data":{"orderId":"9007199254740993","orderHash":hash,"removalLockedUntil":null}})))
        }))
        .route("/v2/orders/{hash}",get(|State(hash):State<B256>| async move { json_response(json!({"success":true,"data":{"id":"9007199254740993","hash":hash,"marketId":42,"positionId":"777777","side":"BID","timeInForce":"GTD","isPostOnly":true,"price":price().to_string(),"amount":wei(10).to_string(),"amountFilled":"0","amountRemaining":wei(10).to_string(),"status":"OPEN","statusReason":null,"createdAt":"2030-01-01T00:00:00Z","updatedAt":"2030-01-01T00:00:00Z","expiresAt":"2030-01-01T00:10:00Z","removalLockedUntil":null,"matchTxHashArray":[]}})) }))
        .route("/v2/orders/fee-estimate",get(|| async {json_response(json!({"success":true,"data":{"collateral":wei(4).to_string(),"makerFee":"1","takerFee":"2","maxFee":"2","requiredCollateral":(wei(4)+U256::from(2)).to_string(),"makerFeeBps":100,"takerFeeBps":200}}))}))
        .route("/v2/orders/remove",post(|body:Bytes| async move { let wire:Value=serde_json::from_slice(&body).unwrap(); assert_eq!(wire["ids"],json!(["9007199254740993"]));json_response(json!({"success":true,"removed":[],"rejected":[],"noop":[],"pending":wire["ids"]})) }))
        .route("/v2/orders/remove-by-hash",post(|body:Bytes| async move { let wire:Value=serde_json::from_slice(&body).unwrap();json_response(json!({"success":true,"removed":wire["hashes"],"rejected":[],"noop":[],"pending":[]})) }))
        .with_state(hash);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let session = PredictPrivateHttpClient::new(PredictPrivateClientConfig {
        environment: PredictEnvironment::BnbTestnet,
        base_url_http: Some(origin),
        ..Default::default()
    })
    .unwrap()
    .authenticated(
        PredictAuthToken::new("synthetic-token".into()).unwrap(),
        wallet.account_address(),
    )
    .unwrap();
    let market = session.request_v2_market(42).await.unwrap();
    let estimate = session
        .request_v2_fee_estimate(&PredictV2FeeQuery {
            position_id: U256::from(777777u64),
            side: PredictV2Side::Bid,
            price: price(),
            shares: wei(10),
            time_in_force: PredictV2TimeInForce::Gtd,
            is_post_only: Some(true),
        })
        .await
        .unwrap();
    assert_eq!(estimate.required_collateral, wei(4) + U256::from(2));
    let request = PredictV2CreateOrderRequest::limit(
        &signed,
        price(),
        true,
        PredictSelfTradePrevention::CancelTaker,
    )
    .unwrap();
    let receipt = session
        .request_create_v2_order(&market, &request)
        .await
        .unwrap();
    let state = session.request_v2_order(hash).await.unwrap();
    assert_eq!(state.id, receipt.order_id);
    let removed = session
        .request_remove_v2_orders(&[receipt.order_id])
        .await
        .unwrap();
    assert_eq!(removed.pending, vec![receipt.order_id.to_string()]);
    assert!(removed.removed.is_empty());
    assert_eq!(
        session
            .request_remove_v2_hashes(&[hash])
            .await
            .unwrap()
            .removed,
        vec![format!("{hash:#x}")]
    );
    task.abort();
}

/// Testnet only. Creates an ephemeral unbacked wallet; no existing credentials are read.
#[tokio::test]
#[ignore = "requires public BNB testnet Predict market ID"]
async fn testnet_v2_order_and_cancellation() {
    let market_id = std::env::var("PREDICT_TESTNET_MARKET_ID")
        .unwrap()
        .parse()
        .unwrap();
    let fresh = PrivateKeySigner::random();
    let wallet = Arc::new(
        PredictAuthSigner::new(
            SecretString::from(format!("{:#x}", fresh.to_bytes())),
            PredictEnvironment::BnbTestnet,
            None,
        )
        .unwrap(),
    );
    let session = PredictPrivateHttpClient::new(PredictPrivateClientConfig {
        environment: PredictEnvironment::BnbTestnet,
        http_timeout_secs: 15,
        ..Default::default()
    })
    .unwrap()
    .authenticate(&wallet)
    .await
    .unwrap();
    let market = session.request_v2_market(market_id).await.unwrap();
    let position_id = market
        .outcomes
        .iter()
        .find(|o| o.index_set == 1)
        .unwrap()
        .position_id;
    let estimate = session
        .request_v2_fee_estimate(&PredictV2FeeQuery {
            position_id,
            side: PredictV2Side::Bid,
            price: price(),
            shares: wei(10),
            time_in_force: PredictV2TimeInForce::Gtd,
            is_post_only: Some(true),
        })
        .await
        .unwrap();
    assert!(estimate.required_collateral >= wei(4));
    use nautilus_model::{
        enums::{OrderSide, OrderType, TimeInForce},
        instruments::Instrument,
        orders::builder::OrderTestBuilder,
        types::{Price, Quantity},
    };
    use nautilus_predict::{
        common::market::PredictMarketOrderAmounts,
        execution::v2::{PredictV2Preparation, prepare_native_order},
    };
    let signer = PredictOrderSigner::new(wallet.clone());
    let instrument = native_instrument(&market);
    let cases = if std::env::var_os("PREDICT_TESTNET_POST_ONLY_ONLY").is_some() {
        2
    } else {
        6
    };
    for (index, (side, native, tif)) in [
        (OrderSide::Buy, OrderType::Limit, TimeInForce::Gtd),
        (OrderSide::Sell, OrderType::Limit, TimeInForce::Gtd),
        (OrderSide::Buy, OrderType::Market, TimeInForce::Ioc),
        (OrderSide::Sell, OrderType::Market, TimeInForce::Ioc),
        (OrderSide::Buy, OrderType::Market, TimeInForce::Fok),
        (OrderSide::Sell, OrderType::Market, TimeInForce::Fok),
    ]
    .into_iter()
    .take(cases)
    .enumerate()
    {
        let now = chrono::Utc::now().timestamp_nanos_opt().unwrap() as u64;
        let mut builder = OrderTestBuilder::new(native);
        builder
            .instrument_id(instrument.id())
            .side(side)
            .quantity(Quantity::from("10"))
            .time_in_force(tif);
        if native == OrderType::Limit {
            builder
                .price(Price::from("0.40"))
                .post_only(true)
                .expire_time(((now / 1_000_000_000 + 600) * 1_000_000_000).into());
        }
        let order = builder.build();
        let direction = if side == OrderSide::Buy {
            PredictOrderSide::Buy
        } else {
            PredictOrderSide::Sell
        };
        // Independent, exact reference amounts exercise each TIF on the unfunded testnet wallet.
        let market_amounts = (native == OrderType::Market).then(|| {
            PredictMarketOrderAmounts::from_price(direction, wei(10), price(), 0).unwrap()
        });
        let prepared = prepare_native_order(
            &order,
            &instrument,
            &market,
            &signer,
            wallet.account_address(),
            PredictV2Preparation {
                salt: U256::from(index as u64 + 1),
                now: now.into(),
                stp: PredictSelfTradePrevention::CancelTaker,
                market_amounts,
            },
        )
        .unwrap();
        let estimate = session
            .request_v2_fee_estimate(&prepared.fee_query())
            .await
            .unwrap();
        let reserved = prepared.required_quote_reserve(&estimate).unwrap();
        if side == OrderSide::Buy {
            assert!(reserved >= prepared.signed().order().maker_amount);
        }
        let request = prepared.request().unwrap();
        let hash = prepared.signed().hash();
        let result = session.request_create_v2_order(&market, &request).await;
        // Remove by hash even when creation returned an ambiguous response.
        let removal = session.request_remove_v2_hashes(&[hash]).await.unwrap();
        match result {
            Ok(receipt) => {
                use nautilus_predict::http::account_models::PredictOrderStatus;
                assert_eq!(receipt.order_hash, hash);
                let mut closed = false;
                for _ in 0..15 {
                    if session
                        .request_v2_order(hash)
                        .await
                        .is_ok_and(|state| state.status != PredictOrderStatus::Open)
                    {
                        closed = true;
                        break;
                    }
                    session.request_remove_v2_hashes(&[hash]).await.unwrap();
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
                assert!(closed, "testnet order removal was not confirmed");
                println!("Testnet {side:?} {tif:?}: terminal state verified");
            }
            Err(nautilus_predict::http::error::Error::Api { reason, status, .. }) => {
                use nautilus_predict::http::error::PredictApiErrorReason;
                assert!(
                    matches!(
                        reason,
                        PredictApiErrorReason::InsufficientBalance
                            | PredictApiErrorReason::InsufficientAllowance
                    ),
                    "unexpected testnet rejection: {reason:?} HTTP {status}"
                );
                assert!(!removal.rejected.is_empty() || !removal.noop.is_empty());
                println!(
                    "Testnet {side:?} {tif:?}: unfunded wallet rejected at collateral admission"
                );
            }
            Err(e) => panic!("testnet order request failed: {e}"),
        }
    }
    let page = session
        .request_v2_orders(&PredictV2OrdersQuery {
            first: Some(10),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        page.data.is_empty(),
        "testnet account still has open orders"
    );
    println!(
        "Testnet fee quote, cancellation response and order listing validated; open orders: {}",
        page.data.len()
    );
}

/// Testnet settled public match data streamed in memory; no fixture is written.
#[test]
#[ignore = "requires testnet public matches on stdin"]
fn testnet_v2_fills_from_stdin() {
    use nautilus_model::{identifiers::AccountId, types::Currency};
    use nautilus_predict::execution::v2::fill_report;
    use std::io::BufRead;
    let mut matches = 0;
    let mut legs = 0;
    for line in std::io::stdin().lock().lines() {
        let row: Value = serde_json::from_str(&line.unwrap()).expect("testnet match envelope");
        let matched: PredictV2Match =
            serde_json::from_value(row["match"].clone()).expect("match schema");
        let market: PredictV2Market =
            serde_json::from_value(row["market"].clone()).expect("market schema");
        for leg in std::iter::once(&matched.taker).chain(&matched.makers) {
            let report = fill_report(
                &matched,
                &market,
                leg.signer,
                leg.hash,
                AccountId::new("PREDICT-TEST"),
                None,
                1.into(),
            )
            .expect("testnet fill projection");
            assert!(report.quantity_commission.is_none());
            assert_eq!(report.commission.currency, Currency::USDT());
            assert_eq!(report.last_qty, leg.native_fill_amounts().unwrap().0);
            legs += 1;
        }
        matches += 1;
    }
    assert!(matches > 0 && legs >= matches * 2);
    println!("Testnet settled match conversion: {matches} matches, {legs} participants");
}

/// Public receipt and REST match pairs streamed in memory for ABI verification.
#[test]
#[ignore = "requires public V2 receipt/match pairs streamed on stdin"]
fn public_v2_chain_matches_from_stdin() {
    use nautilus_model::{identifiers::AccountId, types::Currency};
    use nautilus_predict::{blockchain::v2::PredictV2ChainMatch, execution::v2::fill_report};
    use std::io::BufRead;
    let mut matched = 0;
    let mut participants = 0;
    let mut multiple_makers = 0;
    for input in std::io::stdin().lock().lines() {
        let row: Value = serde_json::from_str(&input.unwrap()).expect("public V2 envelope");
        let environment = match row["chain"].as_u64().unwrap() {
            56 => PredictEnvironment::BnbMainnet,
            97 => PredictEnvironment::BnbTestnet,
            _ => panic!("invalid chain"),
        };
        let rest: PredictV2Match =
            serde_json::from_value(row["match"].clone()).expect("REST match shape");
        let market: PredictV2Market =
            serde_json::from_value(row["market"].clone()).expect("market shape");
        let mut candidates = Vec::new();
        for log in row["logs"].as_array().expect("receipt logs") {
            let chain = PredictV2ChainMatch::from_rpc_log(log.clone(), environment)
                .expect("Exchange ABI decode");
            if chain.verify_rest(&rest).is_ok() {
                candidates.push(chain);
            }
        }
        assert_eq!(
            candidates.len(),
            1,
            "no unique chain/REST match association"
        );
        let chain = candidates.pop().unwrap();
        chain
            .verify_rest(&rest)
            .expect("exact settlement cross-check");
        for leg in std::iter::once(&rest.taker).chain(&rest.makers) {
            let report = fill_report(
                &rest,
                &market,
                leg.signer,
                leg.hash,
                AccountId::new("PREDICT-TEST"),
                None,
                1.into(),
            )
            .expect("Native monetary fill projection");
            assert!(report.quantity_commission.is_none());
            assert_eq!(report.commission.currency, Currency::USDT());
            participants += 1;
        }
        matched += 1;
        multiple_makers += usize::from(chain.makers.len() > 1);
    }
    assert!(matched > 0 && participants >= 2 * matched);
    println!(
        "Public V2 ABI/REST checks: {matched} matches, {participants} participants, {multiple_makers} multi-maker matches"
    );
}

/// Testnet only: a funded disposable EOA with Exchange allowance. No mainnet credentials.
#[tokio::test]
#[ignore = "requires funded disposable testnet wallet key file and public market ID"]
async fn testnet_v2_funded_post_only_cancel() {
    use nautilus_model::{
        enums::{OrderSide, OrderType, TimeInForce},
        instruments::Instrument,
        orders::builder::OrderTestBuilder,
        types::{Price, Quantity},
    };
    use nautilus_predict::{
        execution::v2::{PredictV2Preparation, prepare_native_order},
        http::account_models::PredictOrderStatus,
    };
    use rust_decimal::{Decimal, RoundingStrategy};
    let market_id = std::env::var("PREDICT_TESTNET_MARKET_ID")
        .expect("testnet market ID")
        .parse()
        .expect("numeric market ID");
    let path =
        std::env::var("PREDICT_TESTNET_FUNDED_KEY_FILE").expect("disposable testnet key file");
    let bytes = std::fs::read(path).expect("testnet key file cannot be read");
    assert_eq!(
        bytes.len(),
        32,
        "testnet key file must contain 32 private key bytes"
    );
    let wallet = Arc::new(
        PredictAuthSigner::new(
            SecretString::from(alloy::hex::encode_prefixed(bytes)),
            PredictEnvironment::BnbTestnet,
            None,
        )
        .expect("testnet key invalid"),
    );
    let session = PredictPrivateHttpClient::new(PredictPrivateClientConfig {
        environment: PredictEnvironment::BnbTestnet,
        http_timeout_secs: 15,
        ..Default::default()
    })
    .expect("testnet HTTP config")
    .authenticate(&wallet)
    .await
    .expect("testnet authentication");
    let market = session
        .request_v2_market(market_id)
        .await
        .expect("testnet V2 market");
    let instrument = native_instrument(&market);
    let book = session
        .request_execution_orderbook(market_id)
        .await
        .expect("testnet orderbook");
    let ask = book
        .asks
        .iter()
        .map(|(price, _)| *price)
        .min()
        .expect("testnet book has no ask");
    let tick = instrument.price_increment().as_decimal();
    let price = (ask / Decimal::TWO)
        .min(Decimal::new(1, 1))
        .round_dp_with_strategy(
            u32::from(market.decimal_precision),
            RoundingStrategy::ToNegativeInfinity,
        );
    assert!(
        price >= tick && price < ask,
        "testnet market has no safe non-crossing bid"
    );
    let shares = (Decimal::ONE / price).ceil();
    assert!(
        shares * price <= Decimal::new(11, 1),
        "testnet post-only notional limit"
    );
    let now = chrono::Utc::now().timestamp_nanos_opt().expect("clock") as u64;
    let order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(instrument.id())
        .side(OrderSide::Buy)
        .quantity(Quantity::from_decimal(shares).expect("testnet quantity"))
        .price(Price::from_decimal(price).expect("testnet price"))
        .post_only(true)
        .time_in_force(TimeInForce::Gtd)
        .expire_time(((now / 1_000_000_000 + 180) * 1_000_000_000).into())
        .build();
    let signer = PredictOrderSigner::new(wallet.clone());
    let prepared = prepare_native_order(
        &order,
        &instrument,
        &market,
        &signer,
        wallet.account_address(),
        PredictV2Preparation {
            salt: U256::from(now),
            now: now.into(),
            stp: PredictSelfTradePrevention::CancelTaker,
            market_amounts: None,
        },
    )
    .expect("testnet Native order preparation");
    let estimate = session
        .request_v2_fee_estimate(&prepared.fee_query())
        .await
        .expect("testnet fee quote");
    assert!(
        prepared
            .required_quote_reserve(&estimate)
            .expect("testnet reserve")
            <= wei(2),
        "testnet collateral limit"
    );
    let hash = prepared.signed().hash();
    let result = session
        .request_create_v2_order(
            &market,
            &prepared.request().expect("testnet prepared order"),
        )
        .await;
    // Always remove the original signed hash before evaluating the acknowledgement.
    let _ = session.request_remove_v2_hashes(&[hash]).await;
    let receipt = result.expect("funded testnet creation was not accepted");
    assert_eq!(receipt.order_hash, hash);
    let mut terminal = None;
    for _ in 0..30 {
        if let Ok(state) = session.request_v2_order(hash).await
            && state.status != PredictOrderStatus::Open
        {
            terminal = Some(state);
            break;
        }
        let _ = session.request_remove_v2_hashes(&[hash]).await;
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    let state = terminal
        .expect("testnet order still unresolved; signed GTD expiration limits its lifetime");
    assert!(
        state.amount_filled.is_zero(),
        "post-only test order executed before removal"
    );
    assert!(matches!(
        state.status,
        PredictOrderStatus::Cancelled
            | PredictOrderStatus::Expired
            | PredictOrderStatus::Invalidated
    ));
    println!("Funded testnet post-only acceptance and zero-fill terminal removal: PASS");
}
