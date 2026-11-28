// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2026 yfclark and contributors. All rights reserved.
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/LICENSE-3.0.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Current venue instrument definitions through the standard Native request/response path.

use anyhow::Context;
use nautilus_common::messages::{
    DataEvent, DataResponse,
    data::{DataRequestFailed, InstrumentResponse, RequestInstrument},
};
use nautilus_core::datetime::datetime_to_unix_nanos;
use nautilus_model::{data::Data, instruments::Instrument};

use super::client::PredictDataClient;
use crate::{common::parse_market_id, providers::instruments_from_market};

impl PredictDataClient {
    pub(super) fn request_instrument_definition(
        &self,
        request: RequestInstrument,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            request.client_id.is_none_or(|id| id == self.client_id),
            "Predict instrument request targets another client"
        );
        let instrument_id = request.single_instrument_id()?;
        let market_id = parse_market_id(&instrument_id)?;
        let publish = request.start.is_none() && request.end.is_none();
        if !publish {
            log::warn!(
                "Predict supplies current definitions only; bounded requests do not publish live updates"
            );
        }
        let http = self.provider.http_client().clone();
        let sender = self.data_sender.clone();
        let client_id = self.client_id;
        let clock = self.clock;
        let cancellation = self.tasks.cancellation_token();
        let request_id = request.request_id;
        let registry = std::sync::Arc::clone(&self.dynamic_registry);
        let generation = registry
            .read()
            .expect("Predict registry lock poisoned")
            .generation;
        self.tasks
            .spawn_named("predict-request-instrument", async move {
                let result = async {
                    let market = http.request_market(market_id).await?;
                    let (context, instruments) =
                        instruments_from_market(&market, clock.get_time_ns())?;
                    {
                        let mut registry = registry.write().expect("Predict registry lock poisoned");
                        anyhow::ensure!(
                            registry.generation == generation,
                            "Predict instrument request belongs to a retired generation"
                        );
                        if publish {
                            registry.register(generation, context, &instruments);
                        }
                    }
                    let instrument = instruments
                        .into_iter()
                        .find(|instrument| instrument.id() == instrument_id)
                        .context("Predict market lacks the requested outcome instrument")?;
                    // Match Native live definition ownership: bounded requests only respond.
                    if publish {
                        sender.send(DataEvent::Data(Data::Instrument(Box::new(instrument.clone()))))?;
                    }
                    sender.send(DataEvent::Response(DataResponse::Instrument(Box::new(
                        InstrumentResponse::new(
                            request.request_id,
                            client_id,
                            instrument_id,
                            instrument,
                            datetime_to_unix_nanos(request.start),
                            datetime_to_unix_nanos(request.end),
                            clock.get_time_ns(),
                            request.params,
                        ),
                    ))))?;
                    Ok::<_, anyhow::Error>(())
                };
                let result = tokio::select! {
                    biased;
                    () = cancellation.cancelled() => Err(anyhow::anyhow!("Predict instrument request cancelled")),
                    result = result => result,
                };
                if let Err(error) = result
                    && let Err(send_error) = sender.send(DataEvent::RequestFailed(DataRequestFailed {
                        request_id,
                        reason: format!("{error:#}"),
                        response: None,
                    }))
                {
                    log::error!("Failed to complete Predict instrument request {request_id}: {send_error}");
                }
            })?;
        Ok(())
    }
}
