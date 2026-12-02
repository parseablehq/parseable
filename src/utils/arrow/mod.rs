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
 *
 */

use std::{collections::HashMap, sync::Arc};

use arrow::compute::{CastOptions, cast_with_options, take};
use arrow_array::{
    Array, ArrayRef, RecordBatch, RecordBatchOptions, StringArray, TimestampMillisecondArray,
    UInt32Array, UInt64Array, builder::StringBuilder,
};
use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, Utc};
use rayon::iter::{IntoParallelRefIterator, ParallelIterator};

pub mod batch_adapter;
pub mod flight;

use anyhow::Result;
pub use batch_adapter::{adapt_batch, try_adapt_batch, widens_losslessly};
use serde_json::{Map, Value};

use crate::event::DEFAULT_TIMESTAMP_KEY;

/// Converts a slice of record batches to JSON.
///
/// # Arguments
///
/// * `records` - The record batches to convert.
///
/// # Returns
/// * Result<Vec<Map<String, Value>>>
///
/// A vector of JSON objects representing the record batches.
pub fn record_batches_to_json(records: &[RecordBatch]) -> Result<Vec<Map<String, Value>>> {
    let buf = vec![];
    let mut writer = arrow_json::ArrayWriter::new(buf);
    for record in records {
        writer.write(record)?;
    }
    writer.finish()?;

    let buf = writer.into_inner();

    let json_rows: Vec<Map<String, Value>> =
        serde_json::from_reader(buf.as_slice()).unwrap_or_default();

    Ok(json_rows)
}

/// Retrieves a field from a slice of fields by name.
///
/// # Arguments
///
/// * `fields` - The slice of fields to search.
/// * `name` - The name of the field to retrieve.
///
/// # Returns
///
/// An optional reference to the field if found, or `None` if not found.
pub fn get_field<'a>(
    fields: &'a [impl AsRef<arrow_schema::Field>],
    name: &str,
) -> Option<&'a arrow_schema::Field> {
    fields
        .iter()
        .map(|x| x.as_ref())
        .find(|field| field.name() == name)
}

/// Constructs an array of the current timestamp.
///
/// # Arguments
///
/// * `size` - The number of rows for which timestamp values are to be added.
///
/// # Returns
///
/// A column in arrow, containing the current timestamp in millis.
pub fn get_timestamp_array(p_timestamp: DateTime<Utc>, size: usize) -> TimestampMillisecondArray {
    TimestampMillisecondArray::from_value(p_timestamp.timestamp_millis(), size)
}

/// Adds the ingestion timestamp and the custom fields of a request (the
/// `x-p-<name>` headers and the generated `p_` fields) to an event's batch.
///
/// A custom field is a text column, and is skipped when the body already has
/// a field of that name. `stream_schema` is the stream's schema: where it
/// already has a field of that name with a type text does not merge into
/// (`level: Float64` and a header `x-p-level`), the batch must not carry the
/// name as text. A staged column that contradicts the stream's schema cannot
/// be converted with the rest of the stream's data. So the value is stored in
/// the stream's type when it can be represented in it (`x-p-level: 30`), and
/// otherwise the custom field is left out of this event (the caller counts
/// it with `count_custom_fields_not_applied`). The body's data is unaffected
/// either way, and the request is not rejected.
pub fn add_parseable_fields(
    rb: RecordBatch,
    p_timestamp: DateTime<Utc>,
    p_custom_fields: &HashMap<String, String>,
    stream_schema: &HashMap<String, Arc<Field>>,
) -> Result<RecordBatch, ArrowError> {
    // Return Result for proper error handling

    // Add custom fields in sorted order
    let mut sorted_keys: Vec<&String> = p_custom_fields.keys().collect();
    sorted_keys.sort();

    let schema = rb.schema();
    let row_count = rb.num_rows();

    let mut fields = Vec::with_capacity(1 + schema.fields().len() + sorted_keys.len());
    fields.push(Arc::new(Field::new(
        DEFAULT_TIMESTAMP_KEY,
        DataType::Timestamp(TimeUnit::Millisecond, None),
        true,
    )));
    fields.extend(schema.fields().iter().cloned());
    let mut columns = Vec::with_capacity(1 + rb.num_columns() + sorted_keys.len());
    columns.push(Arc::new(get_timestamp_array(p_timestamp, row_count)) as ArrayRef);
    columns.extend(rb.columns().iter().cloned());

    //ignore the duplicate fields, no need to add them again
    for key in sorted_keys {
        if key == DEFAULT_TIMESTAMP_KEY || schema.fields().find(key).is_some() {
            continue;
        }
        let value = p_custom_fields.get(key).unwrap();

        let typed = stream_schema.get(key).filter(|existing| {
            existing.data_type() != &DataType::Utf8
                && (existing.data_type() != &DataType::Null
                    || Field::new(key, DataType::Utf8, true)
                        .try_merge(existing)
                        .is_err())
        });
        let (field, column) = match typed {
            // The usual case: the stream has no such field, or has it as text.
            None => (
                Field::new(key, DataType::Utf8, true),
                Arc::new(repeated_utf8(value, row_count)?) as ArrayRef,
            ),
            Some(existing) => match custom_field_value_as(value, existing.data_type(), row_count) {
                Some(column) => (Field::new(key, existing.data_type().clone(), true), column),
                // Counted by `count_custom_fields_not_applied`, where the
                // stream is known.
                None => continue,
            },
        };
        fields.push(Arc::new(field));
        columns.push(column);
    }

    // Create the new schema and batch
    let new_schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(new_schema, columns)
}

/// A text column of `rows` copies of `value`, none of them null.
///
/// Both buffers are allocated once, at their final size. Collecting an
/// iterator of the repeated value instead starts the value buffer empty and
/// doubles it as it fills, which moves the bytes written so far at every
/// growth and can leave up to twice the bytes the column holds allocated.
/// Every request with a custom field builds one such column per field.
fn repeated_utf8(value: &str, rows: usize) -> Result<StringArray, ArrowError> {
    // The offsets of a `Utf8` column are 32 bits wide; guard both the data
    // buffer length and the `(rows + 1) * 4` offsets buffer allocation.
    rows.checked_add(1)
        .and_then(|n| n.checked_mul(std::mem::size_of::<i32>()))
        .ok_or_else(|| ArrowError::OffsetOverflowError(rows))?;
    let bytes = rows
        .checked_mul(value.len())
        .filter(|bytes| i32::try_from(*bytes).is_ok())
        .ok_or_else(|| ArrowError::OffsetOverflowError(rows.saturating_mul(value.len())))?;
    let mut builder = StringBuilder::with_capacity(rows, bytes);
    builder.append_value_n(value, rows);
    Ok(builder.finish())
}

/// Counts, per stream, the custom fields `add_parseable_fields` left out of
/// `rb`: those of `p_custom_fields` the batch has no column for. A custom
/// field is otherwise always a column, its own or the body's of that name.
pub fn count_custom_fields_not_applied(
    rb: &RecordBatch,
    p_custom_fields: &HashMap<String, String>,
    stream_name: &str,
    tenant_id: &Option<String>,
) {
    let schema = rb.schema_ref();
    let not_applied = p_custom_fields
        .keys()
        .filter(|key| schema.fields().find(key).is_none())
        .count();
    if not_applied > 0 {
        crate::metrics::HEADER_FIELDS_NOT_APPLIED
            .with_label_values(&[
                stream_name,
                tenant_id
                    .as_deref()
                    .unwrap_or(crate::parseable::DEFAULT_TENANT),
            ])
            .inc_by(not_applied as u64);
    }
}

/// A column of `rows` copies of a custom field's text `value` in `data_type`,
/// when the value can be represented in that type: a number for a numeric
/// field, `true` or `false` for a boolean one, a timestamp or date for those.
/// `None` when it cannot, or for a type a header's text does not stand for.
fn custom_field_value_as(value: &str, data_type: &DataType, rows: usize) -> Option<ArrayRef> {
    if !(data_type.is_numeric()
        || matches!(
            data_type,
            DataType::Boolean
                | DataType::LargeUtf8
                | DataType::Timestamp(_, _)
                | DataType::Date32
                | DataType::Date64
        ))
    {
        return None;
    }
    let text = StringArray::from(vec![value]);
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let one = cast_with_options(&text, data_type, &options).ok()?;
    if one.null_count() > 0 {
        return None;
    }
    take(&one, &UInt32Array::from(vec![0_u32; rows]), None).ok()
}

/// Fewest columns for which `reverse` takes the columns in parallel.
const PARALLEL_REVERSE_MIN_COLUMNS: usize = 4;
/// Fewest rows for which `reverse` takes the columns in parallel. Below this
/// a column is reversed faster than a task for it is scheduled.
const PARALLEL_REVERSE_MIN_ROWS: usize = 256;

/// Returns `rb` with its rows in the opposite order.
///
/// The columns of a batch with enough columns and rows are reversed in
/// parallel, but only on a thread that already belongs to a Rayon pool, and
/// then on that pool. A caller outside any pool gets a sequential reversal:
/// this function never moves work onto the global Rayon pool.
pub fn reverse(rb: &RecordBatch) -> RecordBatch {
    reverse_with(rb, |column, indices| take(column, indices, None))
}

/// `reverse`, with the kernel applied to each column given by the caller.
fn reverse_with(
    rb: &RecordBatch,
    take_column: impl Fn(&ArrayRef, &dyn Array) -> Result<ArrayRef, ArrowError> + Sync,
) -> RecordBatch {
    let rows = rb.num_rows();
    // Nothing to reorder; the columns are shared, not copied.
    if rows <= 1 || rb.num_columns() == 0 {
        return rb.clone();
    }
    // Arrow's take kernels are fastest with 32-bit indices; a batch too long
    // for them is not expected, and uses 64-bit ones.
    let indices: ArrayRef = match u32::try_from(rows) {
        Ok(rows) => Arc::new(UInt32Array::from_iter_values((0..rows).rev())),
        Err(_) => Arc::new(UInt64Array::from_iter_values((0..rows as u64).rev())),
    };
    let parallel = rb.num_columns() >= PARALLEL_REVERSE_MIN_COLUMNS
        && rows >= PARALLEL_REVERSE_MIN_ROWS
        && rayon::current_thread_index().is_some();
    let columns: Result<Vec<ArrayRef>, ArrowError> = if parallel {
        rb.columns()
            .par_iter()
            .map(|column| take_column(column, indices.as_ref()))
            .collect()
    } else {
        rb.columns()
            .iter()
            .map(|column| take_column(column, indices.as_ref()))
            .collect()
    };
    RecordBatch::try_new_with_options(
        rb.schema(),
        columns.unwrap(),
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .unwrap()
}

/// Returns the rows of `rb` at the positions `rows`, in the order given.
///
/// Every position must be a row of `rb`. A batch without columns keeps one
/// row for each position.
pub fn take_rows(rb: &RecordBatch, rows: &[usize]) -> Result<RecordBatch, ArrowError> {
    // 32-bit indices where the batch allows them, as in `reverse`.
    let indices: ArrayRef = if u32::try_from(rb.num_rows()).is_ok() {
        Arc::new(UInt32Array::from_iter_values(
            rows.iter().map(|row| *row as u32),
        ))
    } else {
        Arc::new(UInt64Array::from_iter_values(
            rows.iter().map(|row| *row as u64),
        ))
    };
    let columns = rb
        .columns()
        .iter()
        .map(|column| take(column, indices.as_ref(), None))
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new_with_options(
        rb.schema(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows.len())),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::RecordBatch;
    use arrow_schema::Schema;

    use super::*;

    #[test]
    fn body_field_wins_custom_collision_and_keeps_its_arc() {
        let field = Arc::new(Field::new("source", DataType::Int64, false));
        let rb = RecordBatch::new_empty(Arc::new(Schema::new(vec![field.clone()])));
        let custom = HashMap::from([("source".into(), "text".into())]);
        let rb = add_parseable_fields(rb, Utc::now(), &custom, &HashMap::new()).unwrap();
        assert_eq!(rb.num_columns(), 2);
        assert!(Arc::ptr_eq(&rb.schema().fields()[1], &field));
    }

    /// The column of a custom field is the one collecting the repeated value
    /// built, in buffers of exactly the size it holds, allocated once.
    #[test]
    fn repeated_header_column_is_allocated_once_at_its_exact_size() {
        const OFFSET: usize = std::mem::size_of::<i32>();
        for (value, rows) in [
            ("production-eu-west-1", 20_000),
            ("x", 4096),
            ("ünïcödé", 1000),
            ("", 1000),
            ("only", 1),
            ("none", 0),
        ] {
            let collected = StringArray::from_iter_values(std::iter::repeat_n(value, rows));
            let (column, allocated) =
                crate::test_alloc::measure(|| repeated_utf8(value, rows).unwrap());

            // The same `Utf8` column: type, offsets, bytes, and no validity.
            assert_eq!(column, collected, "{value:?} x {rows}");
            assert_eq!(column.data_type(), &DataType::Utf8);
            assert_eq!(column.len(), rows);
            assert_eq!(column.value_offsets(), collected.value_offsets());
            assert_eq!(column.value_data(), collected.value_data());
            assert!(column.nulls().is_none());
            assert_eq!(column.null_count(), 0);

            // Neither buffer has room it does not use.
            let bytes = rows * value.len();
            assert_eq!(column.values().len(), bytes);
            assert_eq!(column.values().capacity(), bytes, "{value:?} x {rows}");
            assert_eq!(
                column.offsets().inner().inner().capacity(),
                (rows + 1) * OFFSET
            );
            // And nothing was allocated on the way but those two buffers and
            // the array around them: no buffer grew.
            let exact = bytes + (rows + 1) * OFFSET;
            assert!(
                allocated.peak <= exact + 1024,
                "{value:?} x {rows}: {allocated:?}"
            );
            assert!(allocated.retained >= exact as isize);
        }

        // Growing the value buffer by doubling holds the old and the new
        // buffer at once, and ends with room the column does not use.
        let (value, rows) = ("production-eu-west-1", 20_000);
        let (collected, grown) = crate::test_alloc::measure(|| {
            StringArray::from_iter_values(std::iter::repeat_n(value, rows))
        });
        assert!(collected.values().capacity() > rows * value.len());
        assert!(grown.peak > rows * value.len() + (rows + 1) * OFFSET + 1024);
    }

    #[test]
    fn repeated_header_column_too_long_for_its_offsets_is_an_error() {
        let value = "0123456789abcdef";
        let rows = i32::MAX as usize / value.len() + 1;
        assert!(matches!(
            repeated_utf8(value, rows),
            Err(ArrowError::OffsetOverflowError(_))
        ));
        assert!(matches!(
            repeated_utf8(value, usize::MAX),
            Err(ArrowError::OffsetOverflowError(_))
        ));
    }

    #[test]
    fn custom_field_column_repeats_its_value_for_every_row() {
        let rows = 300;
        let rb = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![Arc::new(arrow_array::Int64Array::from_iter_values(
                0..rows as i64,
            ))],
        )
        .unwrap();
        let custom = HashMap::from([
            ("p_src_ip".to_string(), "10.0.0.7".to_string()),
            ("environment".to_string(), "production".to_string()),
        ]);
        let rb = add_parseable_fields(rb, Utc::now(), &custom, &HashMap::new()).unwrap();
        assert_eq!(rb.num_rows(), rows);
        // The timestamp, the body, then the custom fields in name order.
        let names = rb
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            [DEFAULT_TIMESTAMP_KEY, "id", "environment", "p_src_ip"]
        );
        for (index, value) in [(2, "production"), (3, "10.0.0.7")] {
            let field = rb.schema().field(index).clone();
            assert_eq!(field.data_type(), &DataType::Utf8);
            assert!(field.is_nullable());
            let column = rb
                .column(index)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(column.null_count(), 0);
            assert!(column.iter().all(|row| row == Some(value)));
            assert_eq!(column.values().capacity(), rows * value.len());
        }
    }

    #[test]
    fn check_empty_json_to_record_batches() {
        let r = RecordBatch::new_empty(Arc::new(Schema::empty()));
        let rb = vec![r];
        let batches = record_batches_to_json(&rb).unwrap();
        assert_eq!(batches, vec![]);
    }

    #[test]
    fn test_timestamp_array_has_correct_size_and_value() {
        let size = 5;
        let now = Utc::now();

        let array = get_timestamp_array(now, size);

        assert_eq!(array.len(), size);
        for i in 0..size {
            assert!(array.value(i) >= now.timestamp_millis());
        }
    }

    #[test]
    fn test_timestamp_array_with_zero_size() {
        let array = get_timestamp_array(Utc::now(), 0);

        assert_eq!(array.len(), 0);
        assert!(array.is_empty());
    }

    fn reverse_fixture(rows: usize, columns: usize) -> RecordBatch {
        let fields = (0..columns)
            .map(|column| match column % 3 {
                0 => Field::new(format!("c{column}"), DataType::Int64, true),
                1 => Field::new(format!("c{column}"), DataType::Utf8, true),
                _ => Field::new(
                    format!("c{column}"),
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    false,
                ),
            })
            .collect::<Vec<_>>();
        let arrays = (0..columns)
            .map(|column| match column % 3 {
                0 => {
                    Arc::new(arrow_array::Int64Array::from_iter((0..rows).map(|row| {
                        (row % 7 != 0).then_some((row * (column + 1)) as i64)
                    }))) as ArrayRef
                }
                1 => {
                    Arc::new(StringArray::from_iter((0..rows).map(|row| {
                        (row % 5 != 0).then(|| format!("value-{column}-{row}"))
                    }))) as ArrayRef
                }
                _ => Arc::new(TimestampMillisecondArray::from_iter_values(
                    (0..rows).map(|row| (row + column) as i64),
                )) as ArrayRef,
            })
            .collect::<Vec<_>>();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    /// The former implementation, kept as the reference result.
    fn reverse_reference(rb: &RecordBatch) -> RecordBatch {
        let indices = UInt64Array::from_iter_values((0..rb.num_rows()).rev().map(|x| x as u64));
        arrow::compute::take_record_batch(rb, &indices).unwrap()
    }

    #[test]
    fn reverse_matches_reference_for_every_shape() {
        for (rows, columns) in [
            (0, 3),
            (1, 3),
            (2, 1),
            (255, 8),
            (256, 3),
            (256, 4),
            (1000, 12),
        ] {
            let batch = reverse_fixture(rows, columns);
            let reversed = reverse(&batch);
            assert_eq!(reversed, reverse_reference(&batch), "{rows}x{columns}");
            assert_eq!(reversed.schema(), batch.schema());
            // Reversing twice is the identity.
            assert_eq!(reverse(&reversed), batch, "{rows}x{columns}");
        }
        // A slice is reversed within its own bounds.
        let sliced = reverse_fixture(1000, 6).slice(100, 300);
        assert_eq!(reverse(&sliced), reverse_reference(&sliced));
    }

    #[test]
    fn take_rows_returns_the_rows_in_the_order_given() {
        let batch = reverse_fixture(1000, 6);
        // Descending and sparse, as a newest-first scan of matching rows asks.
        let rows = [999, 998, 700, 12, 3, 0];
        let taken = take_rows(&batch, &rows).unwrap();
        assert_eq!(taken.schema(), batch.schema());
        assert_eq!(taken.num_rows(), rows.len());
        for (position, row) in rows.iter().enumerate() {
            assert_eq!(taken.slice(position, 1), batch.slice(*row, 1), "{row}");
        }
        // Every row, last first, is the reversed batch.
        let all = (0..batch.num_rows()).rev().collect::<Vec<_>>();
        assert_eq!(take_rows(&batch, &all).unwrap(), reverse(&batch));
        // Positions are those of the slice, not of the batch it is cut from.
        let sliced = batch.slice(100, 50);
        assert_eq!(
            take_rows(&sliced, &[49, 0]).unwrap(),
            take_rows(&batch, &[149, 100]).unwrap()
        );
        assert_eq!(take_rows(&batch, &[]).unwrap().num_rows(), 0);

        let no_columns = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(5)),
        )
        .unwrap();
        assert_eq!(take_rows(&no_columns, &[4, 1]).unwrap().num_rows(), 2);
    }

    #[test]
    fn reverse_keeps_row_count_without_columns() {
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(5)),
        )
        .unwrap();
        assert_eq!(reverse(&batch).num_rows(), 5);
    }

    #[test]
    fn reverse_stays_on_the_pool_of_its_caller() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .thread_name(|index| format!("reverse-test-{index}"))
            .build()
            .unwrap();
        let threads = std::sync::Mutex::new(Vec::new());
        let recording_take = |column: &ArrayRef, indices: &dyn Array| {
            threads.lock().unwrap().push((
                std::thread::current().id(),
                std::thread::current().name().unwrap_or_default().to_owned(),
            ));
            // Long enough for the other workers to pick columns up.
            std::thread::sleep(std::time::Duration::from_millis(2));
            take(column, indices, None)
        };
        let batch = reverse_fixture(4096, 16);
        let expected = reverse_reference(&batch);

        // Outside any pool every column is reversed on the caller's thread.
        assert!(rayon::current_thread_index().is_none());
        assert_eq!(reverse_with(&batch, recording_take), expected);
        let sequential = std::mem::take(&mut *threads.lock().unwrap());
        assert_eq!(sequential.len(), 16);
        assert!(
            sequential
                .iter()
                .all(|(id, _)| *id == std::thread::current().id())
        );

        // Inside a pool the columns are spread over that pool's threads only.
        assert_eq!(
            pool.install(|| reverse_with(&batch, recording_take)),
            expected
        );
        let parallel = std::mem::take(&mut *threads.lock().unwrap());
        assert_eq!(parallel.len(), 16);
        assert!(
            parallel
                .iter()
                .all(|(_, name)| name.starts_with("reverse-test-")),
            "{parallel:?}"
        );
        let distinct = parallel
            .iter()
            .map(|(id, _)| *id)
            .collect::<std::collections::HashSet<_>>();
        assert!(distinct.len() > 1, "{parallel:?}");

        // A batch below either threshold is reversed by the calling worker
        // alone, even inside a pool.
        for small in [reverse_fixture(4096, 3), reverse_fixture(255, 16)] {
            let expected = reverse_reference(&small);
            let (reversed, caller) = pool.install(|| {
                (
                    reverse_with(&small, recording_take),
                    std::thread::current().id(),
                )
            });
            assert_eq!(reversed, expected);
            let threads = std::mem::take(&mut *threads.lock().unwrap());
            assert_eq!(threads.len(), small.num_columns());
            assert!(threads.iter().all(|(id, _)| *id == caller), "{threads:?}");
        }
    }
}
