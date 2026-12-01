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

use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_live::SocketControl;
use nautilus_model::data::Data;
use nautilus_network::{
    RECONNECTED,
    http::create_standard_nautilus_headers,
    websocket::{MessageHandler, WebSocketClient, WebSocketConfig},
};
use std::sync::Arc;
use tokio::sync::watch;

pub(super) async fn open(
    url: &str,
    subscribed: watch::Receiver<bool>,
    sender: EventSender<DataEvent>,
    control: SocketControl,
) -> anyhow::Result<WebSocketClient> {
    let handler: MessageHandler = Arc::new(move |message| {
        let Some(text) = message.as_text() else {
            return;
        };
        if text == RECONNECTED {
            log::warn!("EQN reconnected; news during the gap cannot be replayed over WebSocket");
            return;
        }
        if text == "pong" {
            return;
        }
        let received = get_atomic_clock_realtime().get_time_ns();
        // Keep this read guard through publication: unsubscribe retires delivery before returning.
        let active = subscribed.borrow();
        if *active {
            match crate::decode(text, received) {
                Ok(row) => {
                    if let Err(error) = sender.send(DataEvent::Data(Data::Custom(row))) {
                        log::error!("Failed to publish EQN news: {error}");
                    }
                }
                Err(error) => log::warn!("Invalid EQN news frame: {error}"),
            }
        }
    });
    let client = WebSocketClient::builder()
        .config(WebSocketConfig {
            url: url.to_owned(),
            headers: create_standard_nautilus_headers(),
            heartbeat_interval_secs: Some(30),
            heartbeat_payload: Some("ping".into()),
            connect_timeout_ms: Some(10_000),
            reconnect_delay_initial_ms: Some(1_000),
            reconnect_delay_max_ms: Some(30_000),
            reconnect_backoff_factor: Some(2.0),
            reconnect_jitter_ms: Some(250),
            reconnect_max_attempts: None,
            heartbeat_timeout_secs: Some(60),
            idle_timeout_ms: None,
            writer_capacity: None,
            backend: Default::default(),
            proxy_url: None,
            max_message_size_bytes: None,
            max_frame_size_bytes: None,
        })
        .message_handler(handler)
        .state_sink(control.sink())
        .connect()
        .await?;
    let reconnect = client.reconnect_handle();
    control.register(move || reconnect.request_reconnect());
    Ok(client)
}
