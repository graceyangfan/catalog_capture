// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2026 yfclark and contributors. All rights reserved.
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Synthetic EQN protocol frames through a real LiveNode, capture actor and catalog.
use catalog_capture_core::{CaptureConfig, CapturePlan, CustomDataCaptureSpec};
use catalog_capture_runtime_adapter::{CatalogCaptureActor, CatalogCaptureActorConfig};
use futures_util::{SinkExt, StreamExt};
use nautilus_common::enums::Environment;
use nautilus_eqn::{EqnDataClientConfig, EqnDataClientFactory, EqnNewsItem, TYPE_NAME, data_type};
use nautilus_live::node::LiveNode;
use nautilus_model::{
    data::Data,
    identifiers::{ClientId, TraderId},
};
use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;
use std::time::Duration;
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

#[tokio::test(flavor = "current_thread")]
async fn records_main_feed_across_reconnect_and_seal() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let capture = CaptureConfig {
        catalog_uri: format!("file://{}", dir.path().display()),
        flush_rows: 1,
        flush_interval_ms: 20,
        ..Default::default()
    };
    let plan = CapturePlan {
        custom_data: vec![CustomDataCaptureSpec {
            data_type: data_type(),
        }],
        ..Default::default()
    };
    let mut config = CatalogCaptureActorConfig::new(capture, plan);
    config.eqn_client_id = Some(ClientId::from("eqn_wire"));
    let mut node = LiveNode::builder(TraderId::new("CAPTURE-001"), Environment::Live)
        .unwrap()
        .with_delay_post_stop_secs(1)
        .add_data_client(
            Some("eqn_wire".into()),
            Box::new(EqnDataClientFactory),
            Box::new(EqnDataClientConfig {
                ws_url: format!("ws://{addr}"),
            }),
        )
        .unwrap()
        .build()
        .unwrap();
    node.add_actor(CatalogCaptureActor::new(config).unwrap())
        .unwrap();
    let handle = node.handle();
    let partition = dir.path().join("data/custom/EqnNewsItem/EQN");
    let exercise = async {
        let result = timeout(Duration::from_secs(45), async {
            for (index, headline) in ["首条", "second"].into_iter().enumerate() {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut socket = accept_async(tcp).await.unwrap();
                while !handle.is_running() {
                    sleep(Duration::from_millis(10)).await;
                }
                if index == 0 {
                    let heartbeat = timeout(Duration::from_secs(35), socket.next())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                    assert_eq!(heartbeat, Message::Text("ping".into()));
                    socket.send(Message::Text("pong".into())).await.unwrap();
                }
                for text in ["pong", "invalid"] {
                    socket.send(Message::Text(text.into())).await.unwrap();
                }
                let frame = serde_json::json!({
                    "source_name": "EquationNews",
                    "news_title": headline,
                    "coins_included": if index == 0 { vec![] } else { vec!["BTC", "ETH"] },
                    "url": if index == 0 { None } else { Some("https://eqn.news/") },
                    "timestamp": 1792676405
                });
                for _ in 0..if index == 0 { 2 } else { 1 } {
                    socket
                        .send(Message::Text(frame.to_string().into()))
                        .await
                        .unwrap();
                }
                if index == 0 {
                    while !partition.is_dir() {
                        sleep(Duration::from_millis(10)).await;
                    }
                }
                socket.close(None).await.unwrap();
            }
            // A fresh handshake proves the reader passed the second headline and close.
            let (tcp, _) = listener.accept().await.unwrap();
            let _socket = accept_async(tcp).await.unwrap();
        })
        .await;
        handle.stop();
        result
    };
    let (wire, run) = tokio::join!(exercise, node.run());
    run.unwrap();
    wire.expect("expected delivery and reconnect before deadline");
    let mut catalog = ParquetDataCatalog::new(dir.path(), None, None, None, None);
    let rows = catalog
        .query_custom_data_dynamic(
            TYPE_NAME,
            Some(&["EQN".into()]),
            None,
            None,
            None,
            None,
            false,
        )
        .unwrap();
    assert_eq!(rows.len(), 3);
    for (index, data) in rows.iter().enumerate() {
        let Data::Custom(custom) = data else {
            panic!("expected news")
        };
        let row = custom.data.as_any().downcast_ref::<EqnNewsItem>().unwrap();
        assert_eq!(row.source_name, "EquationNews");
        assert_eq!(row.news_title, ["首条", "首条", "second"][index]);
        assert_eq!(
            row.coins_included,
            if index < 2 {
                vec![]
            } else {
                vec!["BTC", "ETH"]
            }
        );
        assert_eq!(
            row.url.as_deref(),
            [None, None, Some("https://eqn.news/")][index]
        );
        assert_eq!(row.ts_event.as_u64(), 1_792_676_405_000_000_000);
        assert!(row.ts_init > row.ts_event);
    }
}
