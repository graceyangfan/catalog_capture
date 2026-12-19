// -------------------------------------------------------------------------------------------------
// Copyright (C) 2026 yfclark and contributors. Licensed under LGPL-3.0-or-later.
// See https://www.gnu.org/licenses/lgpl-3.0.html for license details.
// -------------------------------------------------------------------------------------------------

//! Opt-in mainnet checks. This strategy has no order path.
use std::collections::HashMap;

use nautilus_common::actor::DataActor;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_live::node::config::LiveExecutionEngineConfig;
use nautilus_model::{data::CustomData, instruments::Instrument};
use nautilus_predict::{
    PredictDataClientConfig, PredictOrderbookSnapshot, predict_orderbook_data_type,
};
use nautilus_trading::{StrategyConfig, StrategyCore, nautilus_strategy};

use super::*;

#[derive(Debug)]
struct BookObserver {
    core: StrategyCore,
    ids: Vec<u64>,
    latest: Rc<RefCell<HashMap<u64, (u64, bool)>>>,
}
impl DataActor for BookObserver {
    fn on_start(&mut self) -> anyhow::Result<()> {
        for id in self.ids.clone() {
            self.subscribe_data(
                predict_orderbook_data_type(id),
                Some(ClientId::new("PREDICT")),
                None,
            );
        }
        Ok(())
    }

    fn on_data(&mut self, data: &CustomData) -> anyhow::Result<()> {
        if let Some(book) = data
            .data
            .as_any()
            .downcast_ref::<PredictOrderbookSnapshot>()
            && self.ids.contains(&book.market_id)
            && !book.bids.is_empty()
            && !book.asks.is_empty()
        {
            let ts = book.ts_event.as_u64();
            self.latest
                .borrow_mut()
                .entry(book.market_id)
                .and_modify(|(previous, advanced)| {
                    if ts > *previous {
                        *advanced = true;
                        *previous = ts;
                    }
                })
                .or_insert((ts, false));
        }
        Ok(())
    }
}
nautilus_strategy!(BookObserver, {});

/// Check current rolling markets through the same provider and account RPC used by LiveNode.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires a private mainnet EOA config, read-only"]
async fn mainnet_legacy_five_minute_readonly() -> anyhow::Result<()> {
    use nautilus_predict::{
        PredictCryptoUpDownSelector,
        common::contracts::PredictExchangeType,
        discover_crypto_up_down_market,
        http::{PredictHttpClient, models::PredictMarketProtocol},
        providers::PredictInstrumentProvider,
    };
    anyhow::ensure!(std::env::var_os("PREDICT_EOA_CONFIG").is_some());
    let (key, signer, mut cfg) = mainnet_session().await;
    cfg.mainnet_v2_read_only_reconciliation = true;
    anyhow::ensure!(cfg.submission_signer.is_none() && !cfg.orderbook_removal_enabled);
    let clock = get_atomic_clock_realtime();
    let chain = nautilus_predict::blockchain::PredictChainClient::new(cfg.chain.clone().unwrap())?;
    let (funds, _, _) = chain
        .request_buy_admission(
            signer.account_address(),
            PredictExchangeType::Standard,
            clock,
        )
        .await?;
    let unit = alloy::primitives::U256::from(1_000_000_000_000_000_000u64);
    anyhow::ensure!(
        funds.balance_wei >= unit
            && funds.allowances.iter().any(|(exchange, amount)| *exchange
                == PredictExchangeType::Standard
                && *amount >= unit)
    );
    println!("preflight: collateral ready");
    anyhow::ensure!(
        nautilus_predict::execution::reconciliation_market_ids(&cfg)
            .await?
            .is_empty()
    );
    println!("preflight: empty recovery scope");
    let public = PredictHttpClient::new(&key, None, 15)?;
    let mut provider = PredictInstrumentProvider::new(PredictHttpClient::new(&key, None, 15)?);
    let mut ids = Vec::new();
    for (symbol, asset) in [("BTC", "Bitcoin"), ("ETH", "Ethereum"), ("BNB", "BNB")] {
        let selected = discover_crypto_up_down_market(
            &public,
            &PredictCryptoUpDownSelector {
                price_feed_symbol: format!("{symbol}/USDT"),
                title_asset: asset.into(),
                interval_secs: 300,
            },
            clock.get_time_ns().as_u64(),
        )
        .await?;
        let id = selected.market_id;
        ids.push(id);
        let market = public.request_market(id).await?;
        anyhow::ensure!(
            selected.series_protocol == Some(PredictMarketProtocol::Legacy)
                && market.protocol == selected.series_protocol
        );
        let execution = cfg.session.request_execution_market(id).await?;
        anyhow::ensure!(
            execution.exchange() == PredictExchangeType::Standard
                && execution.trading_status == "OPEN"
        );
        let (_, instruments) = provider
            .load_market_with_definitions(id, clock.get_time_ns())
            .await?;
        anyhow::ensure!(
            instruments.len() == 2
                && execution.outcomes.len() == 2
                && instruments.iter().all(|i| {
                    i.expiration_ns()
                        .is_some_and(|t| t.as_u64() == selected.window.end_ns)
                        && execution.outcomes.iter().any(|o| {
                            nautilus_predict::common::instrument_id_from_outcome(id, o.index_set)
                                .ok()
                                == Some(i.id())
                                && o.on_chain_id.to_string() == i.raw_symbol().as_str()
                        })
                })
        );
        let book = cfg.session.request_execution_orderbook(id).await?;
        let now = clock.get_time_ns().as_u64();
        anyhow::ensure!((selected.window.start_ns..selected.window.end_ns).contains(&now));
        anyhow::ensure!(book.market_id == id && !book.bids.is_empty() && !book.asks.is_empty());
        println!("preflight: {symbol} legacy instruments and book ready");
    }
    let mut live = node::build_node_with_engine_and_stop_delay(
        trader_id(),
        PredictDataClientConfig {
            api_key: key.into(),
            market_ids: ids.clone(),
            base_url_http: None,
            base_url_ws: None,
            http_timeout_secs: 15,
            ws_timeout_secs: 15,
            dynamic_refresh_secs: 30,
            transport_backend: TransportBackend::Tungstenite,
        },
        cfg,
        LiveExecutionEngineConfig {
            reconciliation: true,
            ..Default::default()
        },
        2,
    )?;
    let latest = Rc::new(RefCell::new(HashMap::new()));
    live.add_strategy(BookObserver {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some("OBSERVER-001".into()),
            ..Default::default()
        }),
        ids,
        latest: latest.clone(),
    })?;
    let stop = live.handle();
    let cache = live.kernel().cache.clone();
    let engine = live.kernel().exec_engine.clone();
    let driver = async {
        let ready = timeout(Duration::from_secs(75), async {
            loop {
                if latest.borrow().len() == 3
                    && latest.borrow().values().all(|(_, advanced)| *advanced)
                    && cache.borrow().account(&account_id()).is_some()
                    && engine
                        .borrow()
                        .get_client(&ClientId::new("PREDICT"))
                        .is_some_and(|c| c.is_connected())
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await;
        stop.stop();
        ready
    };
    let (result, observed) = tokio::join!(live.run(), driver);
    live.dispose();
    result?;
    observed?;
    println!("preflight: live account and three advancing books");
    Ok(())
}
