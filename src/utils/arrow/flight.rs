/*
 * Parseable Server (C) 2022 - 2025 Parseable, Inc.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 */

use crate::handlers::http::query::Query as QueryJson;

use arrow_array::RecordBatch;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::{FlightData, Ticket};
use arrow_ipc::writer::IpcWriteOptions;
use futures::{TryStreamExt, stream};

use tonic::{Request, Response, Status};

pub type DoGetStream = stream::BoxStream<'static, Result<FlightData, Status>>;

pub fn get_query_from_ticket(req: &Request<Ticket>) -> Result<QueryJson, Box<Status>> {
    serde_json::from_slice::<QueryJson>(&req.get_ref().ticket)
        .map_err(|err| Box::new(Status::internal(err.to_string())))
}

/// Streaming variant of into_flight_data. Converts a DataFusion record batch
/// stream directly into Flight data without materializing all batches in memory.
pub fn into_flight_data_stream(
    stream: datafusion::execution::SendableRecordBatchStream,
) -> Result<Response<DoGetStream>, Box<Status>> {
    let record_stream = stream.map_err(|e| {
        arrow_flight::error::FlightError::Arrow(arrow_schema::ArrowError::ExternalError(Box::new(
            e,
        )))
    });

    let write_options = IpcWriteOptions::default()
        .try_with_compression(Some(arrow_ipc::CompressionType(1)))
        .map_err(|err| Status::failed_precondition(err.to_string()))?;

    let flight_data_stream = FlightDataEncoderBuilder::new()
        .with_max_flight_data_size(4 * 1024 * 1024)
        .with_options(write_options)
        .build(record_stream);

    let flight_data_stream = flight_data_stream.map_err(|err| Status::unknown(err.to_string()));

    Ok(Response::new(Box::pin(flight_data_stream) as DoGetStream))
}

pub fn into_flight_data(records: Vec<RecordBatch>) -> Result<Response<DoGetStream>, Box<Status>> {
    let input_stream = futures::stream::iter(records.into_iter().map(Ok));
    let write_options = IpcWriteOptions::default()
        .try_with_compression(Some(arrow_ipc::CompressionType(1)))
        .map_err(|err| Status::failed_precondition(err.to_string()))?;

    let flight_data_stream = FlightDataEncoderBuilder::new()
        .with_max_flight_data_size(4 * 1024 * 1024)
        .with_options(write_options)
        // .with_schema(schema.into())
        .build(input_stream);

    let flight_data_stream = flight_data_stream.map_err(|err| Status::unknown(err.to_string()));

    Ok(Response::new(Box::pin(flight_data_stream) as DoGetStream))
}
