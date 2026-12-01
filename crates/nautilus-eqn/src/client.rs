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

use anyhow::Context;
use nautilus_common::{
    cache::CacheView,
    clients::DataClient,
    clock::Clock,
    factories::{ClientConfig, DataClientFactory},
    live::{runner::get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{SubscribeCustomData, UnsubscribeCustomData},
    },
};
use nautilus_live::SocketControlFactory;
use nautilus_model::identifiers::{ClientId, Venue};
use nautilus_network::websocket::WebSocketClient;
use std::{any::Any, cell::RefCell, rc::Rc};
use tokio::sync::watch;

use crate::{ENDPOINT, validate_data_type, websocket};

#[derive(Debug, Clone)]
pub struct EqnDataClientConfig {
    pub ws_url: String,
}
impl Default for EqnDataClientConfig {
    fn default() -> Self {
        Self {
            ws_url: ENDPOINT.into(),
        }
    }
}
impl ClientConfig for EqnDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}
#[derive(Debug, Default)]
pub struct EqnDataClientFactory;
impl DataClientFactory for EqnDataClientFactory {
    fn name(&self) -> &'static str {
        "EQN"
    }
    fn config_type(&self) -> &'static str {
        "EqnDataClientConfig"
    }
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config
            .as_any()
            .downcast_ref::<EqnDataClientConfig>()
            .context("expected EqnDataClientConfig")?;
        crate::register_custom_data();
        Ok(Box::new(EqnClient {
            id: ClientId::from(name),
            url: config.ws_url.clone(),
            sender: get_data_event_sender(),
            socket: SocketControlFactory::new(ClientId::from(name), Some(Venue::from("EQN"))),
            subscribed: watch::channel(false).0,
            client: None,
        }))
    }
}

#[derive(Debug)]
struct EqnClient {
    id: ClientId,
    url: String,
    sender: EventSender<DataEvent>,
    socket: SocketControlFactory,
    subscribed: watch::Sender<bool>,
    client: Option<WebSocketClient>,
}
impl EqnClient {
    fn retire(&mut self, clear_intent: bool) -> Option<WebSocketClient> {
        let intended = *self.subscribed.borrow();
        self.subscribed.send_replace(false);
        // Retired handlers keep the old false receiver even if a new session subscribes.
        self.subscribed = watch::channel(!clear_intent && intended).0;
        self.client.take()
    }
}
impl Drop for EqnClient {
    fn drop(&mut self) {
        self.retire(true);
    }
}
#[async_trait::async_trait(?Send)]
impl DataClient for EqnClient {
    fn client_id(&self) -> ClientId {
        self.id
    }
    fn venue(&self) -> Option<Venue> {
        Some(Venue::from("EQN"))
    }
    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        self.retire(true);
        Ok(())
    }
    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()
    }
    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
    }
    fn is_connected(&self) -> bool {
        self.client.as_ref().is_some_and(WebSocketClient::is_active)
    }
    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }
    async fn connect(&mut self) -> anyhow::Result<()> {
        if self
            .client
            .as_ref()
            .is_some_and(|client| !client.is_disconnected())
        {
            return Ok(());
        }
        if self.client.is_some() {
            self.retire(false);
        }
        self.client = Some(
            websocket::open(
                &self.url,
                self.subscribed.subscribe(),
                self.sender.clone(),
                self.socket.control("main-feed"),
            )
            .await?,
        );
        Ok(())
    }
    async fn disconnect(&mut self) -> anyhow::Result<()> {
        if let Some(client) = self.retire(false) {
            client.disconnect().await;
            anyhow::ensure!(
                client.is_disconnected(),
                "EQN transport did not stop before deadline"
            );
        }
        Ok(())
    }
    fn subscribe(&mut self, cmd: SubscribeCustomData) -> anyhow::Result<()> {
        validate_data_type(&cmd.data_type)?;
        self.subscribed.send_replace(true);
        Ok(())
    }
    fn unsubscribe(&mut self, cmd: &UnsubscribeCustomData) -> anyhow::Result<()> {
        validate_data_type(&cmd.data_type)?;
        self.subscribed.send_replace(false);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use nautilus_common::live::runner::replace_system_event_sender;
    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_model::data::Data;
    use std::time::Duration;
    use tokio::{
        net::{TcpListener, TcpStream},
        sync::mpsc,
        time::timeout,
    };
    use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

    type Socket = WebSocketStream<TcpStream>;

    async fn connect(client: &mut EqnClient, listener: &TcpListener) -> Socket {
        let (connected, socket) = tokio::join!(client.connect(), async {
            let (tcp, _) = listener.accept().await.unwrap();
            accept_async(tcp).await.unwrap()
        });
        connected.unwrap();
        assert!(client.is_connected());
        socket
    }

    async fn send(socket: &mut Socket, title: &str) {
        let frame = serde_json::json!({"source_name":"EQN", "news_title":title,
            "coins_included":[], "url":null, "timestamp":1792676405});
        socket
            .send(Message::Text(frame.to_string().into()))
            .await
            .unwrap();
    }

    async fn received(rx: &mut mpsc::UnboundedReceiver<DataEvent>, title: &str) {
        let event = timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let DataEvent::Data(Data::Custom(row)) = event else {
            panic!("expected custom data")
        };
        assert_eq!(
            row.data
                .as_any()
                .downcast_ref::<crate::EqnNewsItem>()
                .unwrap()
                .news_title,
            title
        );
    }

    async fn muted(socket: &mut Socket, rx: &mut mpsc::UnboundedReceiver<DataEvent>) {
        send(socket, "muted").await;
        let payload = b"delivery-barrier".to_vec();
        socket
            .send(Message::Ping(payload.clone().into()))
            .await
            .unwrap();
        // The pong proves that the reader consumed the preceding news frame.
        let response = timeout(Duration::from_secs(3), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(response, Message::Pong(payload.into()));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn subscription_intent_survives_disconnect_but_stop_retires_delivery() {
        timeout(Duration::from_secs(15), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (system, _system_events) = mpsc::unbounded_channel();
            replace_system_event_sender(system);
            let (sender, mut events) = mpsc::unbounded_channel();
            let id = ClientId::from("eqn_test");
            let mut client = EqnClient {
                id,
                url: format!("ws://{}", listener.local_addr().unwrap()),
                sender: sender.into(),
                socket: SocketControlFactory::new(id, Some(Venue::from("EQN"))),
                subscribed: watch::channel(false).0,
                client: None,
            };
            let subscribe = || {
                SubscribeCustomData::new(
                    Some(id),
                    None,
                    crate::data_type(),
                    UUID4::new(),
                    UnixNanos::default(),
                    None,
                    None,
                )
            };
            client.subscribe(subscribe()).unwrap();
            let mut first = connect(&mut client, &listener).await;
            send(&mut first, "first").await;
            received(&mut events, "first").await;
            client
                .unsubscribe(&UnsubscribeCustomData::new(
                    Some(id),
                    None,
                    crate::data_type(),
                    UUID4::new(),
                    UnixNanos::default(),
                    None,
                    None,
                ))
                .unwrap();
            muted(&mut first, &mut events).await;
            client.subscribe(subscribe()).unwrap();
            send(&mut first, "resubscribed").await;
            received(&mut events, "resubscribed").await;
            let (result, _) = tokio::join!(client.disconnect(), async {
                while let Some(Ok(message)) = first.next().await {
                    if message.is_close() {
                        let _ = first.flush().await;
                        break;
                    }
                }
            });
            result.unwrap();
            assert!(client.is_disconnected());
            let mut second = connect(&mut client, &listener).await;
            send(&mut second, "reconnected").await;
            received(&mut events, "reconnected").await;
            client.stop().unwrap();
            assert!(client.is_disconnected());
            let mut third = connect(&mut client, &listener).await;
            muted(&mut third, &mut events).await;
            client.subscribe(subscribe()).unwrap();
            send(&mut third, "new session").await;
            received(&mut events, "new session").await;
            client.stop().unwrap();
            assert!(client.is_disconnected());
        })
        .await
        .expect("lifecycle completed before deadline");
    }
}
