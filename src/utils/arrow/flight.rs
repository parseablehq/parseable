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

use crate::event::Event;
use crate::handlers::http::ingest::push_logs_unchecked;
use crate::handlers::http::query::Query as QueryJson;
use crate::parseable::PARSEABLE;
use crate::query::stream_schema_provider::{extract_primary_filter, is_within_staging_window};
use crate::{handlers::http::modal::IngestorMetadata, option::Mode};

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, make_array};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::{FlightData, Ticket};
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::{ArrowError, DataType, FieldRef, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use datafusion::common::Spans;
use datafusion::logical_expr::BinaryExpr;
use datafusion::prelude::Expr;
use datafusion::scalar::ScalarValue;
use futures::{Stream, StreamExt, TryStreamExt, stream};

use tonic::{Request, Response, Status};

use arrow_flight::FlightClient;
// use http::Uri;
use tonic::transport::{Channel, Uri};

pub type DoGetStream = stream::BoxStream<'static, Result<FlightData, Status>>;

pub fn get_query_from_ticket(req: &Request<Ticket>) -> Result<QueryJson, Box<Status>> {
    serde_json::from_slice::<QueryJson>(&req.get_ref().ticket)
        .map_err(|err| Box::new(Status::internal(err.to_string())))
}

pub async fn run_do_get_rpc(
    im: IngestorMetadata,
    ticket: String,
) -> Result<Vec<RecordBatch>, Status> {
    let url = im
        .domain_name
        .rsplit_once(':')
        .ok_or(Status::failed_precondition(
            "Ingester metadata is courupted",
        ))?
        .0;
    let url = format!("{}:{}", url, im.flight_port);
    let url = url
        .parse::<Uri>()
        .map_err(|_| Status::failed_precondition("Ingester metadata is courupted"))?;
    let channel = Channel::builder(url)
        .initial_stream_window_size(16 * 1024 * 1024)
        .initial_connection_window_size(32 * 1024 * 1024)
        .http2_adaptive_window(true)
        .tcp_nodelay(true)
        .connect()
        .await
        .map_err(|err| Status::failed_precondition(err.to_string()))?;

    let client = FlightClient::new(channel);
    let inn = client
        .into_inner()
        .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX);

    let mut client = FlightClient::new_from_inner(inn);

    client.add_header("authorization", &im.token)?;

    let response = client
        .do_get(Ticket {
            ticket: ticket.into(),
        })
        .await?;

    Ok(response.try_collect().await?)
}

/// Concatenates and aligns temporary batches returned by ingestors to the
/// stream's persisted schema without mutating global stream staging.
pub fn prepare_temporary_batch(
    stream_name: &str,
    minute_result: Vec<&RecordBatch>,
) -> Result<RecordBatch, Status> {
    let schema = PARSEABLE
        .get_stream(stream_name, &None)
        .map_err(|err| Status::failed_precondition(format!("Metadata Error: {err}")))?
        .get_schema();
    concat_ingestor_batches(&schema, minute_result)
        .map_err(|err| Status::failed_precondition(format!("ArrowError: {err}")))
}

/// all the records from the ingesters are concatinated into one event and pushed to memory
pub async fn append_temporary_events(
    stream_name: &str,
    minute_result: Vec<&RecordBatch>,
) -> Result<
    //Vec<Event>
    Event,
    Status,
> {
    let schema = PARSEABLE
        .get_stream(stream_name, &None)
        .map_err(|err| Status::failed_precondition(format!("Metadata Error: {err}")))?
        .get_schema();
    let rb = concat_ingestor_batches(&schema, minute_result)
        .map_err(|err| Status::failed_precondition(format!("ArrowError: {err}")))?;

    let event = push_logs_unchecked(rb, stream_name)
        .await
        .map_err(|err| Status::internal(err.to_string()))?;
    Ok(event)
}

/// Ingestors send the SQL result schema. Temporary events must use the
/// persisted stream schema, including offset strings on streams that use
/// string views for queries. Older ingestors can still send offset strings.
fn concat_ingestor_batches(
    schema: &SchemaRef,
    batches: Vec<&RecordBatch>,
) -> Result<RecordBatch, ArrowError> {
    if batches.iter().all(|b| b.schema_ref() == schema) {
        return concat_batches(schema, batches);
    }
    let wire_schema = advertised_flight_schema(schema);
    let mut adapter = super::batch_adapter::BatchAdapter::new(wire_schema);
    let adapted = batches
        .into_iter()
        .map(|batch| {
            if batch.schema_ref() == schema {
                return Ok(batch.clone());
            }
            // Older ingestors can send views on the wire. Align by field name
            // before restoring the stream's native types (which can contain views).
            let normalized = batch_with_flight_types(
                batch.clone(),
                &materialized_flight_schema(batch.schema_ref()),
            )?;
            let aligned = adapter.adapt(&normalized)?;
            batch_with_flight_types(aligned, schema)
        })
        .collect::<Result<Vec<_>, ArrowError>>()?;
    concat_batches(schema, &adapted)
}

pub fn send_to_ingester(start: i64, end: i64) -> bool {
    needs_ingestor_hop(PARSEABLE.options.mode, start, end)
}

/// Whether a Flight query has to pull recent rows from the ingestors first.
/// Only a query or prism node keeps none of the recent rows itself. A
/// standalone node has them in its own staging, so it never takes the hop,
/// whatever ingestor metadata its store may still hold.
fn needs_ingestor_hop(mode: Mode, start: i64, end: i64) -> bool {
    if !matches!(mode, Mode::Query | Mode::Prism) {
        return false;
    }

    let filter_start = lit_timestamp_milli(
        start, //query.start.timestamp_millis()
    );
    let filter_end = lit_timestamp_milli(
        end, //query.end.timestamp_millis()
    );

    let expr_left = Expr::Column(datafusion::common::Column {
        relation: None,
        name: "p_timestamp".to_owned(),
        spans: Spans::new(),
    });

    let ex1 = BinaryExpr::new(
        Box::new(expr_left.clone()),
        datafusion::logical_expr::Operator::Gt,
        Box::new(filter_start),
    );
    let ex2 = BinaryExpr::new(
        Box::new(expr_left),
        datafusion::logical_expr::Operator::Lt,
        Box::new(filter_end),
    );
    let time_filters =
        extract_primary_filter(&[Expr::BinaryExpr(ex1), Expr::BinaryExpr(ex2)], &None);
    is_within_staging_window(&time_filters)
}

fn lit_timestamp_milli(time: i64) -> Expr {
    Expr::Literal(ScalarValue::TimestampMillisecond(Some(time), None), None)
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

    encode_flight_batches(record_stream)
}

pub fn into_flight_data(records: Vec<RecordBatch>) -> Result<Response<DoGetStream>, Box<Status>> {
    encode_flight_batches(futures::stream::iter(records.into_iter().map(Ok)))
}

fn flight_field(field: &FieldRef) -> FieldRef {
    let ty = flight_type(field.data_type());
    if &ty == field.data_type() {
        Arc::clone(field)
    } else {
        Arc::new(field.as_ref().clone().with_data_type(ty))
    }
}

fn flight_type(ty: &DataType) -> DataType {
    use DataType::*;
    match ty {
        Utf8View => Utf8,
        BinaryView => Binary,
        Struct(fields) => Struct(fields.iter().map(flight_field).collect()),
        List(f) => List(flight_field(f)),
        LargeList(f) => LargeList(flight_field(f)),
        FixedSizeList(f, size) => FixedSizeList(flight_field(f), *size),
        ListView(f) => ListView(flight_field(f)),
        LargeListView(f) => LargeListView(flight_field(f)),
        Map(f, sorted) => Map(flight_field(f), *sorted),
        Dictionary(keys, values) => Dictionary(keys.clone(), Box::new(flight_type(values))),
        RunEndEncoded(ends, values) => RunEndEncoded(ends.clone(), flight_field(values)),
        Union(fields, mode) => Union(
            fields.iter().map(|(id, f)| (id, flight_field(f))).collect(),
            *mode,
        ),
        other => other.clone(),
    }
}

fn materialized_flight_schema(schema: &SchemaRef) -> SchemaRef {
    let fields: arrow_schema::Fields = schema.fields().iter().map(flight_field).collect();
    if &fields == schema.fields() {
        Arc::clone(schema)
    } else {
        Arc::new(Schema::new_with_metadata(fields, schema.metadata.clone()))
    }
}

/// Advertise exactly the types the Flight encoder emits, including its normal
/// dictionary hydration after byte views have been materialized.
pub(crate) fn advertised_flight_schema(schema: &SchemaRef) -> SchemaRef {
    FlightDataEncoderBuilder::new()
        .with_schema(materialized_flight_schema(schema))
        .build(stream::empty())
        .known_schema()
        .expect("an encoder constructed with a schema has a known schema")
}

// IPC writes every backing buffer attached to a byte-view array, including
// bytes outside a filtered or sliced result. Copy only the referenced values
// before Flight measures and splits the batch. All container buffers continue
// to address the same child rows, including dictionary keys and union type IDs.
fn flight_column(column: &ArrayRef, target: &DataType) -> Result<ArrayRef, ArrowError> {
    if column.data_type() == target {
        return Ok(Arc::clone(column));
    }
    // Arrow's cast handles byte layouts, dictionary hydration and list
    // offset widths. It does not implement Union-to-Union casts, including
    // for a union nested inside another container.
    if arrow::compute::can_cast_types(column.data_type(), target) {
        return arrow::compute::cast(column, target);
    }
    use DataType::*;
    let data = column.to_data();
    if data.child_data().is_empty()
        || std::mem::discriminant(column.data_type()) != std::mem::discriminant(target)
    {
        return Err(ArrowError::CastError(format!(
            "Cannot materialize {} as {target}",
            column.data_type()
        )));
    }
    let children = data
        .child_data()
        .iter()
        .enumerate()
        .map(|(i, child)| {
            let target_child = match target {
                Struct(fields) => fields[i].data_type(),
                Union(fields, _) => fields.get(i).unwrap().1.data_type(),
                Dictionary(_, values) => values,
                List(f)
                | LargeList(f)
                | FixedSizeList(f, _)
                | Map(f, _)
                | ListView(f)
                | LargeListView(f) => f.data_type(),
                RunEndEncoded(ends, values) => {
                    if i == 0 {
                        ends.data_type()
                    } else {
                        values.data_type()
                    }
                }
                _ => {
                    return Err(ArrowError::CastError(format!(
                        "Cannot materialize {} as {target}",
                        column.data_type()
                    )));
                }
            };
            flight_column(&make_array(child.clone()), target_child).map(|arr| arr.to_data())
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(make_array(
        data.into_builder()
            .data_type(target.clone())
            .child_data(children)
            .build()?,
    ))
}

fn batch_with_flight_types(
    batch: RecordBatch,
    target: &SchemaRef,
) -> Result<RecordBatch, ArrowError> {
    if batch.schema_ref() == target {
        return Ok(batch);
    }
    let columns = batch
        .columns()
        .iter()
        .zip(target.fields())
        .map(|(col, field)| flight_column(col, field.data_type()))
        .collect::<Result<_, _>>()?;
    RecordBatch::try_new_with_options(
        Arc::clone(target),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
}

fn encode_flight_batches(
    input: impl Stream<Item = Result<RecordBatch, arrow_flight::error::FlightError>> + Send + 'static,
) -> Result<Response<DoGetStream>, Box<Status>> {
    let write_options = IpcWriteOptions::default()
        .try_with_compression(Some(arrow_ipc::CompressionType(1)))
        .map_err(|err| Status::failed_precondition(err.to_string()))?;
    let mut schemas: Option<(SchemaRef, SchemaRef)> = None;
    let stream = input.map(move |result| {
        let batch = result?;
        let source = batch.schema_ref();
        if schemas
            .as_ref()
            .is_none_or(|(previous, _)| previous != source)
        {
            schemas = Some((Arc::clone(source), materialized_flight_schema(source)));
        }
        Ok(batch_with_flight_types(
            batch,
            &schemas.as_ref().unwrap().1,
        )?)
    });
    let encoded = FlightDataEncoderBuilder::new()
        .with_max_flight_data_size(4 * 1024 * 1024)
        .with_options(write_options)
        .build(stream)
        .map_err(|err| Status::unknown(err.to_string()));
    Ok(Response::new(Box::pin(encoded)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn both_flight_encoders_send_only_visible_string_and_binary_values() {
        use arrow_array::{BinaryViewArray, StringViewArray, StructArray};
        use arrow_flight::decode::FlightRecordBatchStream;
        use arrow_schema::Field;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let sliced = |hidden: &str| {
            let text: ArrayRef = Arc::new(StringViewArray::from(vec![
                Some(hidden),
                Some("the selected long string"),
                None,
            ]));
            let bytes: ArrayRef = Arc::new(BinaryViewArray::from_iter([
                Some(hidden.as_bytes()),
                Some(b"the selected long bytes".as_slice()),
                None,
            ]));
            let nested: ArrayRef = Arc::new(StructArray::from(vec![(
                Arc::new(Field::new("bytes", DataType::BinaryView, true)),
                bytes,
            )]));
            RecordBatch::try_from_iter([("text", text), ("nested", nested)])
                .unwrap()
                .slice(1, 2)
        };
        let selected = sliced("unselected backing data A");
        let wire = batch_with_flight_types(
            selected.clone(),
            &materialized_flight_schema(selected.schema_ref()),
        )
        .unwrap();
        assert_eq!(wire.schema().field(0).data_type(), &DataType::Utf8);
        assert_eq!(
            wire.schema().field(1).data_type(),
            &DataType::Struct(vec![Field::new("bytes", DataType::Binary, true)].into())
        );
        let messages = |batch: RecordBatch, streaming| async move {
            let response = if streaming {
                let input =
                    RecordBatchStreamAdapter::new(batch.schema(), stream::iter([Ok(batch)]));
                into_flight_data_stream(Box::pin(input))
            } else {
                into_flight_data(vec![batch])
            }
            .unwrap();
            response.into_inner().try_collect::<Vec<_>>().await.unwrap()
        };
        let expected = messages(wire.clone(), false).await;
        for streaming in [false, true] {
            // Compare the complete compressed messages. Different discarded bytes
            // and a larger backing buffer must produce exactly the same wire data.
            assert_eq!(messages(selected.clone(), streaming).await, expected);
            assert_eq!(
                messages(sliced(&"discard this payload ".repeat(2048)), streaming).await,
                expected
            );
        }
        let decoded = FlightRecordBatchStream::new_from_flight_data(stream::iter(
            expected.into_iter().map(Ok),
        ))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
        assert_eq!(
            decoded[0].schema(),
            advertised_flight_schema(selected.schema_ref())
        );
        assert_eq!(
            decoded[0].schema(),
            advertised_flight_schema(wire.schema_ref())
        );
        assert_eq!(
            concat_ingestor_batches(selected.schema_ref(), vec![&decoded[0]]).unwrap(),
            selected
        );
        assert_eq!(decoded, [wire]);
    }

    #[test]
    fn mixed_ingestor_versions_deliver_the_persisted_event_schema() {
        use arrow_array::{StringArray, StringViewArray};
        let offsets = RecordBatch::try_from_iter([(
            "message",
            Arc::new(StringArray::from(vec![Some("old"), None])) as ArrayRef,
        )])
        .unwrap();
        let views = RecordBatch::try_from_iter([(
            "message",
            Arc::new(StringViewArray::from(vec![
                Some("new ingestor message"),
                None,
            ])) as ArrayRef,
        )])
        .unwrap();
        let combined = concat_ingestor_batches(&offsets.schema(), vec![&views, &offsets]).unwrap();
        assert_eq!(combined.schema(), offsets.schema());
        assert_eq!(
            combined
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            [Some("new ingestor message"), None, Some("old"), None]
        );
    }

    #[test]
    fn nested_flight_views_preserve_container_types_and_field_metadata() {
        use arrow_schema::Field;
        let schema = |string, binary| {
            let text = Arc::new(Field::new("item", string, true).with_metadata(
                std::collections::HashMap::from([("unit".into(), "name".into())]),
            ));
            let pair = Arc::new(Field::new_struct(
                "entries",
                vec![
                    Field::new("key", binary, false),
                    Field::new_list("values", text.clone(), true),
                ],
                false,
            ));
            Arc::new(Schema::new(vec![
                Field::new("lists", DataType::LargeList(text.clone()), true),
                Field::new("pairs", DataType::FixedSizeList(text, 2), true),
                Field::new("map", DataType::Map(pair, false), false),
            ]))
        };
        let original = RecordBatch::new_empty(schema(DataType::Utf8View, DataType::BinaryView));
        let expected = RecordBatch::new_empty(schema(DataType::Utf8, DataType::Binary));
        assert_eq!(
            batch_with_flight_types(
                original.clone(),
                &materialized_flight_schema(original.schema_ref())
            )
            .unwrap(),
            expected
        );
    }

    #[test]
    fn only_query_and_prism_nodes_ask_ingestors_for_recent_rows() {
        let now = chrono::Utc::now().timestamp_millis();
        let recent = (now - 60_000, now);
        for mode in [Mode::Query, Mode::Prism] {
            assert!(needs_ingestor_hop(mode, recent.0, recent.1), "{mode:?}");
        }
        for mode in [Mode::All, Mode::Ingest, Mode::Index] {
            assert!(!needs_ingestor_hop(mode, recent.0, recent.1), "{mode:?}");
        }

        // Rows older than the staging window are in object storage already.
        let day = 24 * 60 * 60 * 1000;
        assert!(!needs_ingestor_hop(Mode::Query, now - 2 * day, now - day));
    }
}
