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

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, GenericListArray, OffsetSizeTrait, StructArray, new_null_array,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::record_batch::RecordBatch;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Reuses name resolution for adjacent batches with the same source layout.
/// The target schema is fixed for this adapter's capture (or bounded push).
/// Only the last layout is retained, independently of the number of batches.
pub(crate) struct BatchAdapter {
    table_schema: Arc<Schema>,
    last_plan: Option<AdaptationPlan>,
    #[cfg(test)]
    plan_builds: usize,
}

struct AdaptationPlan {
    // Retain the Fields allocation whose identity we compare. A naked pointer
    // could otherwise alias a later layout after its allocation was freed.
    source_schema: Arc<Schema>,
    columns: ColumnMapping,
}

enum ColumnMapping {
    Identity,
    Indices {
        sources: Vec<ColumnSource>,
        nulls: NullColumns,
    },
}

/// Where the column of one table field comes from.
#[derive(Clone, Copy)]
enum ColumnSource {
    /// This column of the batch.
    Batch(usize),
    /// Same string values, stored with offsets in one schema and views in the other.
    CastString(usize),
    /// The batch has no column of that name: this entry of `NullColumns`.
    Null(usize),
}

/// The all-null columns standing for the table fields a source layout lacks.
///
/// A wide table read through a narrow layout lacks most fields, and a query
/// usually projects the columns it asked for and drops the rest right after.
/// One array per distinct type therefore stands for every missing field of
/// that type, and is kept for the next batch when that has the same row
/// count, as consecutive staged batches do. A batch then costs one buffer per
/// missing type instead of one per missing field, and a run of equally long
/// batches costs that once. The arrays are immutable, so sharing them changes
/// no value, and each column reports the size it would have had alone.
struct NullColumns {
    /// The distinct types of the missing fields, in the order first seen.
    types: Vec<DataType>,
    /// One array per type, of `rows` rows; empty until a batch needs them.
    arrays: Vec<ArrayRef>,
    rows: usize,
}

impl NullColumns {
    fn new(types: Vec<DataType>) -> Self {
        Self {
            types,
            arrays: Vec::new(),
            rows: 0,
        }
    }

    /// Makes `arrays` hold `rows` rows for every type.
    fn resize(&mut self, rows: usize) {
        if self.arrays.len() != self.types.len() || self.rows != rows {
            self.arrays = self
                .types
                .iter()
                .map(|data_type| new_null_array(data_type, rows))
                .collect();
            self.rows = rows;
        }
    }
}

impl BatchAdapter {
    pub(crate) fn new(table_schema: Arc<Schema>) -> Self {
        Self {
            table_schema,
            last_plan: None,
            #[cfg(test)]
            plan_builds: 0,
        }
    }

    pub(crate) fn schema(&self) -> &Arc<Schema> {
        &self.table_schema
    }

    #[cfg(test)]
    pub(crate) fn plan_builds(&self) -> usize {
        self.plan_builds
    }

    /// Presents `batch` under the table schema, by column name.
    ///
    /// Fails, naming the field, when a column of the batch cannot stand for
    /// the table's column of that name, such as rows staged with another type
    /// for a field than the stream now has. A query that captures such rows
    /// from staging memory gets this error instead of a panic.
    pub(crate) fn adapt(&mut self, batch: &RecordBatch) -> Result<RecordBatch, ArrowError> {
        let source_schema = batch.schema_ref();
        let same_layout = self.last_plan.as_ref().is_some_and(|plan| {
            // Arrow Fields is an immutable Arc<[FieldRef]>. Schema clones share
            // it directly, and projected IPC batches clone the exact same
            // FieldRef Arcs into a freshly allocated Fields slice.
            let previous = plan.source_schema.fields();
            let current = source_schema.fields();
            previous.len() == current.len()
                && (previous.as_ptr() == current.as_ptr()
                    || previous
                        .iter()
                        .zip(current.iter())
                        .all(|(a, b)| Arc::ptr_eq(a, b)))
        });
        if !same_layout {
            #[cfg(test)]
            {
                self.plan_builds += 1;
            }
            let mut first_index = HashMap::with_capacity(source_schema.fields().len());
            for (index, field) in source_schema.fields().iter().enumerate() {
                first_index.entry(field.name().as_str()).or_insert(index);
            }
            let mut null_types = Vec::new();
            let mut null_index = HashMap::new();
            let sources: Vec<_> = self
                .table_schema
                .fields()
                .iter()
                .map(|field| match first_index.get(field.name().as_str()) {
                    Some(&index)
                        if string_layout_differs(
                            source_schema.field(index).data_type(),
                            field.data_type(),
                        ) =>
                    {
                        ColumnSource::CastString(index)
                    }
                    Some(index) => ColumnSource::Batch(*index),
                    None => ColumnSource::Null(
                        *null_index.entry(field.data_type()).or_insert_with(|| {
                            null_types.push(field.data_type().clone());
                            null_types.len() - 1
                        }),
                    ),
                })
                .collect();
            // Prove positional equivalence from first-occurrence resolution.
            // Schema pointer/value equality alone is insufficient for duplicates.
            let identity = sources.len() == source_schema.fields().len()
                && sources
                    .iter()
                    .enumerate()
                    .all(|(i, source)| matches!(source, ColumnSource::Batch(index) if *index == i));
            self.last_plan = Some(AdaptationPlan {
                source_schema: Arc::clone(source_schema),
                columns: if identity {
                    ColumnMapping::Identity
                } else {
                    ColumnMapping::Indices {
                        sources,
                        nulls: NullColumns::new(null_types),
                    }
                },
            });
        }

        let table_schema = &self.table_schema;
        let plan = self.last_plan.as_mut().unwrap();
        // Cache only the mapping: every batch still validates its actual arrays
        // and receives typed null arrays sized for its own row count.
        if let ColumnMapping::Indices { nulls, .. } = &mut plan.columns {
            nulls.resize(batch.num_rows());
        }
        let mapping = &plan.columns;
        let select = || match mapping {
            ColumnMapping::Identity => Ok(batch.columns().to_vec()),
            ColumnMapping::Indices { sources, nulls } => sources
                .iter()
                .zip(table_schema.fields())
                .map(|(source, field)| match source {
                    ColumnSource::Batch(index) => Ok(Arc::clone(batch.column(*index))),
                    ColumnSource::CastString(index) => {
                        cast(batch.column(*index), field.data_type())
                    }
                    ColumnSource::Null(index) => Ok(Arc::clone(&nulls.arrays[*index])),
                })
                .collect(),
        };
        present(table_schema, select, batch)
    }
}

fn string_layout_differs(from: &DataType, to: &DataType) -> bool {
    matches!(
        (from, to),
        (DataType::Utf8, DataType::Utf8View) | (DataType::Utf8View, DataType::Utf8)
    )
}

/// Builds the batch the columns `select` yields form under `table_schema`.
/// When Arrow refuses it, columns whose type differs from the table's only by
/// a string layout or nested widening (see `widens_losslessly`) are adapted
/// before retrying. What still does not fit is reported with the field that stands
/// in the way. `select` is called again only for that retry, so a batch that
/// fits costs what it did before. `source` is the batch the columns come from.
fn present(
    table_schema: &Arc<Schema>,
    select: impl Fn() -> Result<Vec<ArrayRef>, ArrowError>,
    source: &RecordBatch,
) -> Result<RecordBatch, ArrowError> {
    let error = match RecordBatch::try_new(Arc::clone(table_schema), select()?) {
        Ok(batch) => return Ok(batch),
        Err(error) => error,
    };
    let columns = select()?;
    let widens = |column: &ArrayRef, field: &Arc<Field>| {
        column.data_type() != field.data_type()
            && (string_layout_differs(column.data_type(), field.data_type())
                || widens_losslessly(column.data_type(), field.data_type()))
    };
    if columns.len() != table_schema.fields().len()
        || !columns
            .iter()
            .zip(table_schema.fields())
            .any(|(column, field)| widens(column, field))
    {
        return Err(mismatch_error(table_schema, source, error));
    }
    let columns = columns
        .into_iter()
        .zip(table_schema.fields())
        .map(|(column, field)| {
            if widens(&column, field) {
                // What `relabel` does not present is left to `cast`, as all
                // of it was before, with the error `cast` reports.
                match relabel(&column, field.data_type()) {
                    Some(relabelled) => Ok(relabelled),
                    None => cast(&column, field.data_type()),
                }
            } else {
                Ok(column)
            }
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| mismatch_error(table_schema, source, error))?;
    RecordBatch::try_new(Arc::clone(table_schema), columns)
        .map_err(|error| mismatch_error(table_schema, source, error))
}

/// Presents `column` under the type `to` that its own type widens into
/// (`widens_losslessly`) without copying a buffer or converting a value.
///
/// Such a column already holds the values a column of type `to` would: the
/// types differ only in what a list or struct says about its nested fields.
/// So the offsets, validity and leaf values are shared as they are, and only
/// the list and struct arrays whose nested fields differ are rebuilt around
/// them, through the constructors that check a nested field against its
/// values. `None` when the array is not of the shape `to` describes, or one of
/// those checks refuses it.
fn relabel(column: &ArrayRef, to: &DataType) -> Option<ArrayRef> {
    if column.data_type() == to {
        return Some(Arc::clone(column));
    }
    match to {
        DataType::List(item) => relabel_list::<i32>(column, item),
        DataType::LargeList(item) => relabel_list::<i64>(column, item),
        DataType::Struct(fields) => {
            let strukt = column.as_struct_opt()?;
            // Children are paired by position, which stands for the same
            // child only when the names agree in order.
            let same_names = strukt.fields().len() == fields.len()
                && strukt
                    .fields()
                    .iter()
                    .zip(fields.iter())
                    .all(|(own, field)| own.name() == field.name());
            if !same_names {
                return None;
            }
            let children = strukt
                .columns()
                .iter()
                .zip(fields.iter())
                .map(|(child, field)| relabel(child, field.data_type()))
                .collect::<Option<Vec<_>>>()?;
            StructArray::try_new_with_length(
                fields.clone(),
                children,
                strukt.nulls().cloned(),
                strukt.len(),
            )
            .ok()
            .map(|strukt| Arc::new(strukt) as ArrayRef)
        }
        _ => None,
    }
}

fn relabel_list<O: OffsetSizeTrait>(column: &ArrayRef, item: &FieldRef) -> Option<ArrayRef> {
    let list = column.as_list_opt::<O>()?;
    let values = relabel(list.values(), item.data_type())?;
    GenericListArray::<O>::try_new(
        Arc::clone(item),
        list.offsets().clone(),
        values,
        list.nulls().cloned(),
    )
    .ok()
    .map(|list| Arc::new(list) as ArrayRef)
}

/// Whether an array of type `from` holds exactly the values a column of type
/// `to` would, so that it can be relabelled without changing or losing data.
///
/// That is the case when the types are equal, or are the same list or struct
/// shape and differ only in what Arrow widens when it merges two schemas: a
/// nested field allowed to be null where the other is not, or a list item
/// under another name. A struct with other, more or fewer children, and any
/// change of a leaf type, is not.
pub fn widens_losslessly(from: &DataType, to: &DataType) -> bool {
    fn child(from: &Field, to: &Field) -> bool {
        (to.is_nullable() || !from.is_nullable())
            && widens_losslessly(from.data_type(), to.data_type())
    }
    if from == to {
        return true;
    }
    match (from, to) {
        (DataType::List(from), DataType::List(to))
        | (DataType::LargeList(from), DataType::LargeList(to)) => child(from, to),
        (DataType::Struct(from), DataType::Struct(to)) => {
            from.len() == to.len()
                && from
                    .iter()
                    .zip(to.iter())
                    .all(|(from, to)| from.name() == to.name() && child(from, to))
        }
        _ => false,
    }
}

/// Says which field keeps `batch` from being presented under `table_schema`,
/// for an error Arrow reports by column position only. Falls back to Arrow's
/// own error when no field explains it.
fn mismatch_error(table_schema: &Schema, batch: &RecordBatch, error: ArrowError) -> ArrowError {
    let source = batch.schema_ref();
    for field in table_schema.fields() {
        // The first column of that name, as the adapters resolve it.
        let Some((index, _)) = source.fields().find(field.name()) else {
            if !field.is_nullable() && batch.num_rows() > 0 {
                return ArrowError::SchemaError(format!(
                    "field {} is not nullable and the rows have no such column",
                    field.name()
                ));
            }
            continue;
        };
        let column = batch.column(index);
        if column.data_type() != field.data_type() {
            return ArrowError::SchemaError(format!(
                "field {}: the rows have type {}, the schema has {}",
                field.name(),
                column.data_type(),
                field.data_type()
            ));
        }
        if !field.is_nullable() && column.null_count() > 0 {
            return ArrowError::SchemaError(format!(
                "field {} is not nullable and the rows hold nulls",
                field.name()
            ));
        }
    }
    error
}

// This function takes a new event's record batch and the
// current schema of the log stream. It returns a new record
// with nulls added to the fields that don't exist
// in the record batch (i.e. the event) but are present in the
// log stream schema.
// This is necessary because all the record batches in a log
// stream need to have all the fields.
pub fn adapt_batch(table_schema: Arc<Schema>, batch: &RecordBatch) -> RecordBatch {
    try_adapt_batch(table_schema, batch).unwrap()
}

/// `adapt_batch` that reports a batch it cannot present under `table_schema`
/// (a column of another type than the table's, or nulls for a field that does
/// not allow them) as an error naming the field, instead of panicking. Staging
/// conversion uses this: the batches come from files, not from this process.
///
/// A column whose type differs from the table's only by a nested widening is
/// not such a batch: it is relabelled (`widens_losslessly`).
pub fn try_adapt_batch(
    table_schema: Arc<Schema>,
    batch: &RecordBatch,
) -> Result<RecordBatch, ArrowError> {
    let batch_schema = &*batch.schema();

    // When the batch already has the table's field names in the same order,
    // and those names are unique, the name lookup below would pick column `i`
    // for field `i` and never build a null array. Hand the same columns to the
    // same `try_new` directly, which skips the O(fields²) lookup.
    if has_same_unique_field_names(&table_schema, batch_schema) {
        return present(&table_schema, || Ok(batch.columns().to_vec()), batch);
    }

    // Arrow permits duplicate names. Match column_with_name's first occurrence
    // while resolving the source layout once, rather than scanning it for each
    // target field (quadratic work for reordered/wider query schemas).
    let mut first_index = HashMap::with_capacity(batch_schema.fields().len());
    for (index, field) in batch_schema.fields().iter().enumerate() {
        first_index.entry(field.name().as_str()).or_insert(index);
    }

    let select = || {
        // One all-null array stands for every missing field of its type (see
        // `NullColumns`). Nothing is allocated for a batch that lacks none.
        let mut nulls: HashMap<&DataType, ArrayRef> = HashMap::new();
        Ok(table_schema
            .fields()
            .iter()
            .map(
                |table_field| match first_index.get(table_field.name().as_str()) {
                    Some(&batch_idx) => Arc::clone(batch.column(batch_idx)),
                    None => Arc::clone(nulls.entry(table_field.data_type()).or_insert_with(|| {
                        new_null_array(table_field.data_type(), batch.num_rows())
                    })),
                },
            )
            .collect::<Vec<ArrayRef>>())
    };
    present(&table_schema, select, batch)
}

// True when both schemas list the same field names in the same order and no
// name repeats. Types, nullability and metadata are not compared here; the
// caller's `try_new` checks the columns against the table schema exactly as the
// name-lookup path would.
fn has_same_unique_field_names(table_schema: &Schema, batch_schema: &Schema) -> bool {
    let table_fields = table_schema.fields();
    let batch_fields = batch_schema.fields();
    if table_fields.len() != batch_fields.len() {
        return false;
    }
    let same_names = table_fields
        .iter()
        .zip(batch_fields.iter())
        .all(|(t, b)| Arc::ptr_eq(t, b) || t.name() == b.name());
    if !same_names {
        return false;
    }
    // A repeated name makes the lookup path resolve every copy to its first
    // column, so leave that case to it.
    let mut seen = HashSet::with_capacity(table_fields.len());
    table_fields.iter().all(|f| seen.insert(f.name().as_str()))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use datafusion::arrow::array::{
        Array, Int32Array, Int64Array, StringArray, TimestampMillisecondArray,
    };
    use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
    use datafusion::arrow::record_batch::RecordBatchOptions;

    use super::*;

    #[test]
    fn top_level_string_views_reuse_long_values_and_preserve_slice_nulls() {
        use arrow_array::StringViewArray;
        let array = StringArray::from(vec![
            Some("discarded string"),
            None,
            Some("a string longer than twelve bytes"),
        ]);
        let values = array.value_data().as_ptr();
        let input = RecordBatch::try_from_iter([("s", Arc::new(array) as ArrayRef)])
            .unwrap()
            .slice(1, 2);
        let target = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, true)]));
        let batch = BatchAdapter::new(target).adapt(&input).unwrap();
        let views = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(views.data_buffers()[0].as_ptr(), values);
        assert_eq!(
            views.iter().collect::<Vec<_>>(),
            [None, Some("a string longer than twelve bytes")]
        );
        assert_eq!(
            BatchAdapter::new(input.schema()).adapt(&batch).unwrap(),
            input
        );
    }

    // Verbatim copy of adapt_batch before the fast path, used as the oracle.
    fn legacy_adapt_batch(table_schema: Arc<Schema>, batch: &RecordBatch) -> RecordBatch {
        let batch_schema = &*batch.schema();
        let batch_cols = batch.columns().to_vec();

        let mut cols: Vec<ArrayRef> = Vec::with_capacity(table_schema.fields().len());
        for table_field in table_schema.fields() {
            if let Some((batch_idx, _)) = batch_schema.column_with_name(table_field.name().as_str())
            {
                cols.push(Arc::clone(&batch_cols[batch_idx]));
            } else {
                cols.push(new_null_array(table_field.data_type(), batch.num_rows()))
            }
        }

        RecordBatch::try_new(table_schema, cols).unwrap()
    }

    fn run(
        f: fn(Arc<Schema>, &RecordBatch) -> RecordBatch,
        schema: &Arc<Schema>,
        batch: &RecordBatch,
    ) -> Option<RecordBatch> {
        catch_unwind(AssertUnwindSafe(|| f(schema.clone(), batch))).ok()
    }

    // Both versions must panic together, or return the same Arc'd schema, the
    // same row count, and columns that are the same allocation exactly where
    // the legacy output reused an input column (equal by value otherwise).
    fn assert_matches_legacy(schema: &Arc<Schema>, batch: &RecordBatch) -> Option<RecordBatch> {
        let new = run(adapt_batch, schema, batch);
        assert_output_matches_legacy(new, schema, batch)
    }

    fn assert_plan_matches_legacy(
        adapter: &mut BatchAdapter,
        batch: &RecordBatch,
    ) -> Option<RecordBatch> {
        // Where the legacy function panics, the adapter returns an error.
        let new = catch_unwind(AssertUnwindSafe(|| adapter.adapt(batch)))
            .expect("the adapter reports a mismatch as an error")
            .ok();
        assert_output_matches_legacy(new, adapter.schema(), batch)
    }

    fn assert_output_matches_legacy(
        new: Option<RecordBatch>,
        schema: &Arc<Schema>,
        batch: &RecordBatch,
    ) -> Option<RecordBatch> {
        let old = run(legacy_adapt_batch, schema, batch);
        let (new, old) = match (new, old) {
            (None, None) => return None,
            (Some(new), Some(old)) => (new, old),
            (new, old) => panic!(
                "panic mismatch: new ok={} legacy ok={}",
                new.is_some(),
                old.is_some()
            ),
        };
        assert!(Arc::ptr_eq(&new.schema(), schema));
        assert!(Arc::ptr_eq(&old.schema(), schema));
        assert_eq!(new.num_rows(), old.num_rows());
        assert_eq!(new.num_columns(), old.num_columns());
        for (n, o) in new.columns().iter().zip(old.columns()) {
            let old_reused = batch.columns().iter().any(|c| Arc::ptr_eq(c, o));
            if old_reused {
                assert!(
                    Arc::ptr_eq(n, o),
                    "legacy reused a column the new path did not"
                );
            } else {
                assert_eq!(n.as_ref(), o.as_ref());
                assert_eq!(n.null_count(), n.len());
            }
        }
        Some(new)
    }

    fn int_field(name: &str, nullable: bool) -> Field {
        Field::new(name, DataType::Int32, nullable)
    }

    fn int_col(values: &[Option<i32>]) -> ArrayRef {
        Arc::new(Int32Array::from(values.to_vec()))
    }

    fn batch_of(fields: Vec<Field>, cols: Vec<ArrayRef>) -> RecordBatch {
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
    }

    #[test]
    fn same_schema_arc_reuses_columns_and_schema() {
        let schema = Arc::new(Schema::new(vec![
            int_field("a", true),
            int_field("b", true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![int_col(&[Some(1), None]), int_col(&[Some(3), Some(4)])],
        )
        .unwrap();

        let out = assert_matches_legacy(&schema, &batch).unwrap();
        for (o, i) in out.columns().iter().zip(batch.columns()) {
            assert!(Arc::ptr_eq(o, i));
            assert_eq!(
                o.to_data().buffers()[0].as_ptr(),
                i.to_data().buffers()[0].as_ptr()
            );
        }
        assert_eq!(out, batch);
    }

    #[test]
    fn equal_schema_value_returns_table_schema_arc() {
        let fields = vec![int_field("a", true), int_field("b", false)];
        let table = Arc::new(Schema::new(fields.clone()));
        let batch = batch_of(fields, vec![int_col(&[Some(1)]), int_col(&[Some(2)])]);
        assert!(!Arc::ptr_eq(&batch.schema(), &table));

        let out = assert_matches_legacy(&table, &batch).unwrap();
        assert!(Arc::ptr_eq(&out.schema(), &table));
        assert!(Arc::ptr_eq(out.column(0), batch.column(0)));
        assert!(Arc::ptr_eq(out.column(1), batch.column(1)));
    }

    #[test]
    fn metadata_and_nullability_differences_take_table_schema() {
        let mut field_meta = HashMap::new();
        field_meta.insert("k".to_string(), "v".to_string());
        let mut schema_meta = HashMap::new();
        schema_meta.insert("s".to_string(), "t".to_string());
        let table = Arc::new(Schema::new_with_metadata(
            vec![
                int_field("a", true).with_metadata(field_meta),
                int_field("b", true),
            ],
            schema_meta,
        ));
        // Same names, different field metadata, schema metadata and nullability.
        let batch = batch_of(
            vec![int_field("a", false), int_field("b", true)],
            vec![int_col(&[Some(1)]), int_col(&[None])],
        );
        assert_ne!(*batch.schema(), *table);

        let out = assert_matches_legacy(&table, &batch).unwrap();
        assert_eq!(out.schema().metadata(), table.metadata());
        assert_eq!(out.schema().field(0).metadata(), table.field(0).metadata());
    }

    /// Rows staged with another type for a field than the table has reach the
    /// adapter when a query captures staging memory. That is an error for the
    /// query, not a panic, and the adapter stays usable.
    #[test]
    fn plan_adapter_reports_a_type_mismatch_as_an_error() {
        let table = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let mismatched = batch_of(vec![int_field("a", true)], vec![int_col(&[Some(1)])]);
        let fitting = batch_of(
            vec![Field::new("a", DataType::Int64, true)],
            vec![Arc::new(Int64Array::from(vec![2]))],
        );
        let mut adapter = BatchAdapter::new(table.clone());
        let error = adapter.adapt(&mismatched).unwrap_err().to_string();
        assert!(
            error.contains("field a") && error.contains("Int32") && error.contains("Int64"),
            "{error}"
        );
        assert_eq!(adapter.adapt(&fitting).unwrap().num_rows(), 1);
        assert!(adapter.adapt(&mismatched).is_err());

        // The conversion adapter reports the same instead of panicking, where
        // `adapt_batch` keeps its panic for callers that own both sides.
        let error = try_adapt_batch(table.clone(), &mismatched)
            .unwrap_err()
            .to_string();
        assert!(error.contains("field a"), "{error}");
        assert!(try_adapt_batch(table, &fitting).is_ok());
    }

    /// A column that differs from the table's only by a nested widening is
    /// relabelled, not refused: a list whose items may not be null under a
    /// table field whose items may, and the same inside a struct. A struct
    /// with other children, or another leaf type, is still refused.
    #[test]
    fn nested_widening_is_relabelled_and_other_nested_differences_are_refused() {
        use datafusion::arrow::array::{ListArray, StructArray};
        use datafusion::arrow::datatypes::Int32Type;

        let list_type = |item_nullable: bool, item: DataType| {
            DataType::List(Arc::new(Field::new("item", item, item_nullable)))
        };
        let list = |item_nullable: bool| -> ArrayRef {
            let list =
                ListArray::from_iter_primitive::<Int32Type, _, _>([Some([Some(1), Some(2)])]);
            let (_, offsets, values, nulls) = list.into_parts();
            Arc::new(ListArray::new(
                Arc::new(Field::new("item", DataType::Int32, item_nullable)),
                offsets,
                values,
                nulls,
            ))
        };
        let narrow = list_type(false, DataType::Int32);
        let wide = list_type(true, DataType::Int32);
        assert!(widens_losslessly(&narrow, &wide));
        assert!(!widens_losslessly(&wide, &narrow));
        assert!(!widens_losslessly(
            &narrow,
            &list_type(true, DataType::Int64)
        ));
        let child = |name: &str, nullable: bool| Field::new(name, DataType::Int32, nullable);
        let one = DataType::Struct(vec![child("a", false)].into());
        assert!(widens_losslessly(
            &one,
            &DataType::Struct(vec![child("a", true)].into())
        ));
        assert!(!widens_losslessly(
            &one,
            &DataType::Struct(vec![child("a", true), child("b", true)].into())
        ));
        assert!(!widens_losslessly(
            &one,
            &DataType::Struct(vec![child("b", true)].into())
        ));

        let table = Arc::new(Schema::new(vec![Field::new("tags", wide.clone(), true)]));
        let batch = batch_of(vec![Field::new("tags", narrow, true)], vec![list(false)]);
        for adapted in [
            try_adapt_batch(table.clone(), &batch).unwrap(),
            BatchAdapter::new(table.clone()).adapt(&batch).unwrap(),
        ] {
            assert_eq!(adapted.schema(), table);
            assert_eq!(adapted.column(0).data_type(), &wide);
            assert_eq!(adapted.column(0).as_ref(), list(true).as_ref());
        }

        let strukt: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(child("a", true)),
            int_col(&[Some(1)]),
        )]));
        let wider = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(vec![child("a", true), child("b", true)].into()),
            true,
        )]));
        let batch = batch_of(
            vec![Field::new("s", strukt.data_type().clone(), true)],
            vec![strukt],
        );
        let error = try_adapt_batch(wider, &batch).unwrap_err().to_string();
        assert!(error.contains("field s"), "{error}");
    }

    /// A column that only widens into the table's type is presented without
    /// copying a buffer: the result's offsets, validity and leaf values are
    /// those of the staged column, at every level of nesting, and the values
    /// are the ones Arrow's own cast yields.
    #[test]
    fn nested_widening_relabel_shares_every_buffer() {
        use datafusion::arrow::array::{LargeListArray, ListArray};
        use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
        use datafusion::arrow::datatypes::Fields;

        const ROWS: usize = 4096;
        const ITEMS: usize = 16;
        let item = |name: &str, nullable| Arc::new(Field::new(name, DataType::Utf8, nullable));
        let strings: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..ROWS * ITEMS).map(|i| format!("tag-{i}")),
        ));
        // `tags`: lists of strings that may not be null; every seventh list is.
        let tags: ArrayRef = Arc::new(ListArray::new(
            item("item", false),
            OffsetBuffer::<i32>::from_lengths(std::iter::repeat_n(ITEMS, ROWS)),
            strings.clone(),
            Some(NullBuffer::from_iter((0..ROWS).map(|row| row % 7 != 0))),
        ));
        // `event`: a struct of a count and the same strings as large lists.
        let counts: ArrayRef = Arc::new(Int64Array::from_iter_values(0..ROWS as i64));
        let large_tags: ArrayRef = Arc::new(LargeListArray::new(
            item("item", false),
            OffsetBuffer::<i64>::from_lengths(std::iter::repeat_n(ITEMS, ROWS)),
            strings.clone(),
            None,
        ));
        let event_fields = |item_name: &str, nullable: bool| {
            Fields::from(vec![
                Field::new("count", DataType::Int64, nullable),
                Field::new(
                    "tags",
                    DataType::LargeList(item(item_name, nullable)),
                    nullable,
                ),
            ])
        };
        let event: ArrayRef = Arc::new(StructArray::new(
            event_fields("item", false),
            vec![counts.clone(), large_tags.clone()],
            None,
        ));

        // The table allows nulls at every level and names list items otherwise.
        let wide_tags = DataType::List(item("element", true));
        let wide_event = DataType::Struct(event_fields("element", true));
        let table = Arc::new(Schema::new(vec![
            Field::new("tags", wide_tags.clone(), true),
            Field::new("event", wide_event.clone(), true),
        ]));
        let batch = batch_of(
            vec![
                Field::new("tags", tags.data_type().clone(), true),
                Field::new("event", event.data_type().clone(), true),
            ],
            vec![tags.clone(), event.clone()],
        );
        assert!(widens_losslessly(tags.data_type(), &wide_tags));
        assert!(widens_losslessly(event.data_type(), &wide_event));

        let assert_shared = |adapted: &RecordBatch, source: &RecordBatch| {
            assert_eq!(adapted.schema(), table);
            for (index, wide) in [&wide_tags, &wide_event].into_iter().enumerate() {
                assert_eq!(
                    adapted.column(index).as_ref(),
                    cast(source.column(index), wide).unwrap().as_ref()
                );
            }
            let list = adapted.column(0).as_list::<i32>();
            let own = source.column(0).as_list::<i32>();
            assert!(list.offsets().ptr_eq(own.offsets()));
            assert!(
                list.nulls()
                    .unwrap()
                    .buffer()
                    .ptr_eq(own.nulls().unwrap().buffer())
            );
            assert!(Arc::ptr_eq(list.values(), &strings));

            let strukt = adapted.column(1).as_struct();
            let own = source.column(1).as_struct();
            assert!(Arc::ptr_eq(strukt.column(0), own.column(0)));
            let list = strukt.column(1).as_list::<i64>();
            assert!(
                list.offsets()
                    .ptr_eq(own.column(1).as_list::<i64>().offsets())
            );
            assert!(Arc::ptr_eq(list.values(), &strings));
        };
        for adapted in [
            try_adapt_batch(table.clone(), &batch).unwrap(),
            BatchAdapter::new(table.clone()).adapt(&batch).unwrap(),
        ] {
            assert_shared(&adapted, &batch);
            assert!(Arc::ptr_eq(
                adapted.column(1).as_struct().column(0),
                &counts
            ));
        }
        // A slice is relabelled within its own bounds.
        let sliced = batch.slice(5, 100);
        let adapted = try_adapt_batch(table.clone(), &sliced).unwrap();
        assert_eq!(adapted.num_rows(), 100);
        assert_shared(&adapted, &sliced);

        // Relabelling allocates the few list and struct arrays it rebuilds,
        // never a buffer: the strings alone are hundreds of kilobytes.
        assert!(strings.get_array_memory_size() > 256 * 1024);
        for (column, wide) in [(&tags, &wide_tags), (&event, &wide_event)] {
            let (relabelled, allocated) = crate::test_alloc::measure(|| relabel(column, wide));
            assert_eq!(relabelled.unwrap().data_type(), wide);
            assert!(allocated.peak < 4096, "{allocated:?}");
        }
    }

    /// What is not a relabelling is left to the caller: another leaf type,
    /// another container, other children, and a nested field that may not be
    /// null over values that are.
    #[test]
    fn relabel_refuses_what_only_a_conversion_presents() {
        use datafusion::arrow::array::ListArray;
        use datafusion::arrow::datatypes::Int32Type;

        let list_of = |item: DataType, nullable: bool| {
            DataType::List(Arc::new(Field::new("item", item, nullable)))
        };
        let ints = int_col(&[Some(1), None]);
        assert!(Arc::ptr_eq(
            &relabel(&ints, &DataType::Int32).unwrap(),
            &ints
        ));
        assert!(relabel(&ints, &DataType::Int64).is_none());

        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([Some([
            Some(1),
            None,
        ])]));
        assert_eq!(list.data_type(), &list_of(DataType::Int32, true));
        assert!(relabel(&list, &list_of(DataType::Int64, true)).is_none());
        assert!(relabel(&list, &list_of(DataType::Int32, false)).is_none());
        assert!(
            relabel(
                &list,
                &DataType::LargeList(Arc::new(Field::new("item", DataType::Int32, true)))
            )
            .is_none()
        );
        assert!(relabel(&ints, &list_of(DataType::Int32, true)).is_none());

        let child = |name: &str, nullable: bool| Field::new(name, DataType::Int32, nullable);
        let strukt: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(child("a", true)),
            int_col(&[Some(1), None]),
        )]));
        let relabelled = relabel(
            &strukt,
            &DataType::Struct(
                vec![
                    child("a", true)
                        .with_metadata(HashMap::from([("k".to_string(), "v".to_string())])),
                ]
                .into(),
            ),
        )
        .unwrap();
        assert!(Arc::ptr_eq(
            relabelled.as_struct().column(0),
            strukt.as_struct().column(0)
        ));
        for other in [
            vec![child("b", true)],
            vec![child("a", false)],
            vec![child("a", true), child("b", true)],
            vec![Field::new("a", DataType::Int64, true)],
        ] {
            assert!(relabel(&strukt, &DataType::Struct(other.into())).is_none());
        }
    }

    /// The fields a batch lacks are all null whatever array stands for them,
    /// so one array stands for every missing field of a type, and for the
    /// next batch as long as it has as many rows. A wide table read through a
    /// narrow layout then costs a buffer per missing type, not per field.
    #[test]
    fn missing_fields_share_one_null_array_per_type_and_row_count() {
        const TEXT_FIELDS: usize = 200;
        const NUMBER_FIELDS: usize = 100;
        let mut fields = vec![int_field("a", true)];
        fields
            .extend((0..TEXT_FIELDS).map(|i| Field::new(format!("text{i}"), DataType::Utf8, true)));
        fields.extend(
            (0..NUMBER_FIELDS).map(|i| Field::new(format!("number{i}"), DataType::Int64, true)),
        );
        let table = Arc::new(Schema::new(fields));
        let source = Arc::new(Schema::new(vec![int_field("a", true)]));
        let rows = |count: i32| {
            RecordBatch::try_new(
                source.clone(),
                vec![Arc::new(Int32Array::from_iter_values(0..count))],
            )
            .unwrap()
        };
        let batch = rows(4096);
        let (text, number) = (1, 1 + TEXT_FIELDS);

        let assert_adapted = |adapted: &RecordBatch, batch: &RecordBatch| {
            assert!(Arc::ptr_eq(&adapted.schema(), &table));
            assert!(Arc::ptr_eq(adapted.column(0), batch.column(0)));
            for (column, field) in adapted.columns().iter().zip(table.fields()).skip(1) {
                assert_eq!(column.data_type(), field.data_type());
                assert_eq!(column.len(), batch.num_rows());
                assert_eq!(column.null_count(), batch.num_rows());
            }
            // One array per type, and never one for two types.
            for column in &adapted.columns()[text..number] {
                assert!(Arc::ptr_eq(column, adapted.column(text)));
            }
            for column in &adapted.columns()[number..] {
                assert!(Arc::ptr_eq(column, adapted.column(number)));
            }
            assert!(!Arc::ptr_eq(adapted.column(text), adapted.column(number)));
        };

        let (legacy, separate) =
            crate::test_alloc::measure(|| legacy_adapt_batch(table.clone(), &batch));
        let mut adapter = BatchAdapter::new(table.clone());
        let (first, shared) = crate::test_alloc::measure(|| adapter.adapt(&batch).unwrap());
        assert_adapted(&first, &batch);
        // The same batch as before, and each column reports the size it had.
        assert_eq!(first, legacy);
        assert_eq!(
            first.get_array_memory_size(),
            legacy.get_array_memory_size()
        );
        assert!(shared.peak * 20 < separate.peak, "{shared:?} {separate:?}");

        // As many rows again: the arrays of the batch before stand for these.
        let (second, reused) = crate::test_alloc::measure(|| adapter.adapt(&batch).unwrap());
        assert_adapted(&second, &batch);
        assert!(Arc::ptr_eq(second.column(text), first.column(text)));
        assert!(Arc::ptr_eq(second.column(number), first.column(number)));
        assert!(reused.peak * 4 < shared.peak, "{reused:?} {shared:?}");

        // Another row count gets arrays of its own length.
        let shorter = rows(100);
        let third = adapter.adapt(&shorter).unwrap();
        assert_adapted(&third, &shorter);
        assert!(!Arc::ptr_eq(third.column(text), first.column(text)));
        assert_eq!(third, legacy_adapt_batch(table.clone(), &shorter));
        assert_eq!(adapter.plan_builds(), 1);

        // The adapter of a single batch shares within that batch.
        let (single, once) =
            crate::test_alloc::measure(|| try_adapt_batch(table.clone(), &batch).unwrap());
        assert_adapted(&single, &batch);
        assert_eq!(single, legacy);
        assert!(once.peak * 20 < separate.peak, "{once:?} {separate:?}");
    }

    #[test]
    fn non_nullable_table_field_with_nulls_still_panics() {
        let table = Arc::new(Schema::new(vec![int_field("a", false)]));
        let batch = batch_of(vec![int_field("a", true)], vec![int_col(&[None])]);
        assert!(assert_matches_legacy(&table, &batch).is_none());
    }

    #[test]
    fn type_mismatch_with_same_names_still_panics() {
        let table = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let batch = batch_of(vec![int_field("a", true)], vec![int_col(&[Some(1)])]);
        assert!(assert_matches_legacy(&table, &batch).is_none());
    }

    #[test]
    fn zero_columns_still_panics() {
        let schema = Arc::new(Schema::empty());
        let batch = RecordBatch::try_new_with_options(
            schema.clone(),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(3)),
        )
        .unwrap();
        assert!(assert_matches_legacy(&schema, &batch).is_none());
    }

    #[test]
    fn zero_rows_same_schema() {
        let schema = Arc::new(Schema::new(vec![int_field("a", true)]));
        let batch = RecordBatch::new_empty(schema.clone());
        let out = assert_matches_legacy(&schema, &batch).unwrap();
        assert_eq!(out.num_rows(), 0);
        assert!(Arc::ptr_eq(out.column(0), batch.column(0)));
    }

    #[test]
    fn reordered_and_missing_fields_fall_back() {
        let table = Arc::new(Schema::new(vec![
            int_field("a", true),
            Field::new("s", DataType::Utf8, true),
            int_field("b", true),
        ]));
        let reordered = batch_of(
            vec![
                int_field("b", true),
                Field::new("s", DataType::Utf8, true),
                int_field("a", true),
            ],
            vec![
                int_col(&[Some(2)]),
                Arc::new(StringArray::from(vec!["x"])),
                int_col(&[Some(1)]),
            ],
        );
        let out = assert_matches_legacy(&table, &reordered).unwrap();
        assert!(Arc::ptr_eq(out.column(0), reordered.column(2)));
        assert!(Arc::ptr_eq(out.column(2), reordered.column(0)));

        let missing = batch_of(vec![int_field("b", true)], vec![int_col(&[Some(2), None])]);
        let out = assert_matches_legacy(&table, &missing).unwrap();
        assert_eq!(out.column(0).null_count(), 2);
        assert_eq!(out.column(1).null_count(), 2);
        assert!(Arc::ptr_eq(out.column(2), missing.column(0)));
    }

    #[test]
    fn duplicate_names_use_first_column_like_legacy() {
        let fields = vec![int_field("a", true), int_field("a", true)];
        let table = Arc::new(Schema::new(fields.clone()));
        let batch = batch_of(fields, vec![int_col(&[Some(1)]), int_col(&[Some(2)])]);

        let out = assert_matches_legacy(&table, &batch).unwrap();
        assert!(Arc::ptr_eq(out.column(0), batch.column(0)));
        assert!(Arc::ptr_eq(out.column(1), batch.column(0)));
    }

    #[test]
    fn duplicate_names_with_different_types_still_panic() {
        let table = Arc::new(Schema::new(vec![
            int_field("a", true),
            Field::new("a", DataType::Int64, true),
        ]));
        let batch = batch_of(
            vec![int_field("a", true), Field::new("a", DataType::Int64, true)],
            vec![int_col(&[Some(1)]), Arc::new(Int64Array::from(vec![2]))],
        );
        assert!(assert_matches_legacy(&table, &batch).is_none());
    }

    #[test]
    fn reordered_duplicates_and_missing_typed_nulls_match_legacy() {
        // A later duplicate has a different type and must never win the index.
        let batch = batch_of(
            vec![
                int_field("b", true),
                int_field("a", true),
                Field::new("a", DataType::Int64, true),
            ],
            vec![
                int_col(&[Some(20), Some(21)]),
                int_col(&[Some(10), None]),
                Arc::new(Int64Array::from(vec![30, 31])),
            ],
        );
        let table = Arc::new(Schema::new(vec![
            int_field("a", true),
            Field::new(
                "missing",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            int_field("b", true),
            int_field("a", true),
        ]));
        assert!(!has_same_unique_field_names(&table, &batch.schema()));
        let out = assert_matches_legacy(&table, &batch).unwrap();
        assert!(Arc::ptr_eq(out.column(0), batch.column(1)));
        assert!(Arc::ptr_eq(out.column(3), batch.column(1)));
        assert_eq!(out.column(1).data_type(), table.field(1).data_type());
        assert_eq!(out.column(1).null_count(), 2);

        let empty = batch.slice(0, 0);
        assert_eq!(assert_matches_legacy(&table, &empty).unwrap().num_rows(), 0);
        let non_nullable = Arc::new(Schema::new(vec![Field::new(
            "missing",
            DataType::Int64,
            false,
        )]));
        assert!(assert_matches_legacy(&non_nullable, &batch).is_none());
    }

    #[test]
    fn planned_layout_reuses_schema_clones_with_fresh_nulls_for_each_rowcount() {
        let source = Arc::new(Schema::new(vec![
            int_field("b", true),
            int_field("a", true),
            Field::new("a", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            source.clone(),
            vec![
                int_col(&[Some(20), Some(21), Some(22)]),
                int_col(&[Some(10), None, Some(12)]),
                Arc::new(Int64Array::from(vec![30, 31, 32])),
            ],
        )
        .unwrap();
        let mut table = Schema::new(vec![
            int_field("a", true),
            Field::new(
                "missing",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            int_field("b", true),
            int_field("a", true),
        ]);
        table.metadata.insert("target".into(), "kept".into());
        let mut adapter = BatchAdapter::new(Arc::new(table));
        let mut outputs = Vec::new();
        for rows in [3, 0, 1, 2, 3] {
            // Distinct Schema Arc, identical Fields backing allocation. Schema
            // metadata may change without changing the immutable source layout.
            let mut cloned = source.as_ref().clone();
            cloned.metadata.insert("rows".into(), rows.to_string());
            let cloned = Arc::new(cloned);
            assert!(!Arc::ptr_eq(&source, &cloned));
            assert_eq!(source.fields().as_ptr(), cloned.fields().as_ptr());
            let slice = batch.slice(0, rows);
            let input = RecordBatch::try_new(cloned, slice.columns().to_vec()).unwrap();
            let out = assert_plan_matches_legacy(&mut adapter, &input).unwrap();
            for previous in &outputs {
                assert!(!Arc::ptr_eq(out.column(1), previous));
            }
            outputs.push(out.column(1).clone());
            assert_eq!(adapter.plan_builds(), 1);
        }

        // Keeping the last source alive prevents freed-pointer reuse. Replacing
        // it releases that owner, so the cache retains only one source layout.
        let retained = Arc::downgrade(&adapter.last_plan.as_ref().unwrap().source_schema);
        drop(batch);
        drop(source);
        assert_eq!(retained.strong_count(), 1);
        let evolved = batch_of(
            vec![int_field("a", true), int_field("b", true)],
            vec![int_col(&[Some(41)]), int_col(&[Some(42)])],
        );
        assert_plan_matches_legacy(&mut adapter, &evolved).unwrap();
        assert_eq!(adapter.plan_builds(), 2);
        assert!(retained.upgrade().is_none());
    }

    #[test]
    fn planned_layout_changes_and_per_batch_validation_match_legacy() {
        let table = Arc::new(Schema::new(vec![
            int_field("a", true),
            int_field("b", false),
        ]));
        let mut adapter = BatchAdapter::new(table);
        let source = Arc::new(Schema::new(vec![
            int_field("b", true),
            int_field("a", true),
        ]));
        let valid = RecordBatch::try_new(
            source.clone(),
            vec![int_col(&[Some(2)]), int_col(&[Some(1)])],
        )
        .unwrap();
        assert_plan_matches_legacy(&mut adapter, &valid).unwrap();
        let invalid =
            RecordBatch::try_new(source, vec![int_col(&[None]), int_col(&[Some(1)])]).unwrap();
        assert!(assert_plan_matches_legacy(&mut adapter, &invalid).is_none());
        assert_eq!(adapter.plan_builds(), 1);

        // Equal names with a changed type are not a cache identity. Their
        // arrays must reach try_new and panic just as the legacy adapter does.
        let wrong_type = batch_of(
            vec![Field::new("b", DataType::Int64, true), int_field("a", true)],
            vec![Arc::new(Int64Array::from(vec![2])), int_col(&[Some(1)])],
        );
        assert!(assert_plan_matches_legacy(&mut adapter, &wrong_type).is_none());
        assert_eq!(adapter.plan_builds(), 2);
        assert_plan_matches_legacy(&mut adapter, &valid).unwrap();
        assert_eq!(adapter.plan_builds(), 3);

        let reordered = batch_of(
            vec![int_field("a", true), int_field("b", true)],
            vec![int_col(&[Some(11)]), int_col(&[Some(12)])],
        );
        assert_plan_matches_legacy(&mut adapter, &reordered).unwrap();
        assert_eq!(adapter.plan_builds(), 4);
        // Structurally equal schemas with separately allocated Fields safely
        // miss the identity cache; there is no names-only or global cache.
        let separate = batch_of(
            vec![int_field("a", true), int_field("b", true)],
            vec![int_col(&[Some(21)]), int_col(&[Some(22)])],
        );
        assert_plan_matches_legacy(&mut adapter, &separate).unwrap();
        assert_eq!(adapter.plan_builds(), 5);
    }

    #[test]
    fn planned_equal_duplicate_schemas_and_zero_columns_match_legacy() {
        for second_type in [DataType::Int32, DataType::Int64] {
            let schema = Arc::new(Schema::new(vec![
                int_field("a", true),
                Field::new("a", second_type.clone(), true),
            ]));
            let second: ArrayRef = match second_type {
                DataType::Int32 => int_col(&[Some(2)]),
                _ => Arc::new(Int64Array::from(vec![2])),
            };
            let batch =
                RecordBatch::try_new(schema.clone(), vec![int_col(&[Some(1)]), second]).unwrap();
            let mut adapter = BatchAdapter::new(schema);
            for _ in 0..2 {
                assert_plan_matches_legacy(&mut adapter, &batch);
            }
            assert_eq!(adapter.plan_builds(), 1);
        }

        let schema = Arc::new(Schema::empty());
        let mut adapter = BatchAdapter::new(schema.clone());
        for rows in [0, 3, 1] {
            let batch = RecordBatch::try_new_with_options(
                schema.clone(),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )
            .unwrap();
            assert!(assert_plan_matches_legacy(&mut adapter, &batch).is_none());
        }
        assert_eq!(adapter.plan_builds(), 1);
    }

    #[test]
    fn wide_sorted_and_permuted_targets_match_legacy() {
        for width in [128, 512] {
            let mut fields = vec![Field::new(
                "p_timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            )];
            fields.extend((0..width - 1).map(|i| int_field(&format!("f{i:03}"), true)));
            let mut cols: Vec<ArrayRef> = vec![Arc::new(TimestampMillisecondArray::from(vec![
                Some(1_700_000_000_123),
                None,
                Some(1_700_000_000_125),
            ]))];
            cols.extend((0..width - 1).map(|i| int_col(&[Some(i), None, Some(i + 1)])));
            let batch = batch_of(fields.clone(), cols);
            fields.sort_by(|a, b| a.name().cmp(b.name()));
            // Exercise production sorted order and full permutations, rather
            // than only swapping one pair in an otherwise aligned schema.
            for shift in [0, 1, width as usize / 2, width as usize - 1] {
                let mut target = fields.clone();
                target.rotate_left(shift);
                if shift % 2 == 1 {
                    target.reverse();
                }
                let table = Arc::new(Schema::new(target));
                assert!(!has_same_unique_field_names(&table, &batch.schema()));
                assert_matches_legacy(&table, &batch).unwrap();
                let mut adapter = BatchAdapter::new(table);
                for rows in [3, 0, 1, 3] {
                    assert_plan_matches_legacy(&mut adapter, &batch.slice(0, rows)).unwrap();
                }
                assert_eq!(adapter.plan_builds(), 1);
            }
        }
    }

    // Random table/batch schema pairs: subsets, reorders, extra fields,
    // duplicate names, type and nullability changes, and metadata.
    #[test]
    fn random_schemas_match_legacy() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % n
        };
        let names = ["a", "b", "c", "d", "e"];
        let field = |name: &str, kind: u64, nullable: bool, meta: bool| {
            let dt = if kind == 0 {
                DataType::Int32
            } else {
                DataType::Int64
            };
            let f = Field::new(name, dt, nullable);
            if meta {
                f.with_metadata(HashMap::from([("m".to_string(), "1".to_string())]))
            } else {
                f
            }
        };

        let mut fast = 0;
        for _ in 0..5000 {
            let rows = next(4) as usize;
            let width = 1 + next(5) as usize;
            let mut table_fields = Vec::new();
            for _ in 0..width {
                let name = names[next(names.len() as u64) as usize];
                table_fields.push(field(name, next(5) / 4, next(4) != 0, next(3) == 0));
            }
            let table = Arc::new(Schema::new(table_fields.clone()));

            let mut batch_fields = match next(3) {
                // Same field list, maybe with a perturbed field.
                0 | 1 => table_fields.clone(),
                // Unrelated field list.
                _ => (0..1 + next(5))
                    .map(|_| {
                        let name = names[next(names.len() as u64) as usize];
                        field(name, next(5) / 4, true, false)
                    })
                    .collect(),
            };
            if next(3) == 0 {
                let i = next(batch_fields.len() as u64) as usize;
                let f = &batch_fields[i];
                batch_fields[i] = match next(4) {
                    0 => field(f.name(), next(2), f.is_nullable(), false),
                    1 => f.clone().with_nullable(!f.is_nullable()),
                    2 => field(names[next(5) as usize], 0, true, false),
                    _ => f.clone().with_metadata(HashMap::new()),
                };
            }
            if next(4) == 0 {
                let i = next(batch_fields.len() as u64) as usize;
                let j = next(batch_fields.len() as u64) as usize;
                batch_fields.swap(i, j);
            }

            let cols: Vec<ArrayRef> = batch_fields
                .iter()
                .map(|f| -> ArrayRef {
                    let with_nulls = f.is_nullable() && next(2) == 0;
                    let v = |i: usize| (!with_nulls || i.is_multiple_of(2)).then_some(i as i32);
                    match f.data_type() {
                        DataType::Int32 => Arc::new(Int32Array::from_iter((0..rows).map(v))),
                        _ => Arc::new(Int64Array::from_iter(
                            (0..rows).map(|i| v(i).map(i64::from)),
                        )),
                    }
                })
                .collect();
            let batch = batch_of(batch_fields, cols);

            if has_same_unique_field_names(&table, &batch.schema()) {
                fast += 1;
            }
            assert_matches_legacy(&table, &batch);
            let mut adapter = BatchAdapter::new(table);
            assert_plan_matches_legacy(&mut adapter, &batch);
            assert_plan_matches_legacy(&mut adapter, &batch.slice(0, 0));
            assert_plan_matches_legacy(&mut adapter, &batch);
            assert_eq!(adapter.plan_builds(), 1);
        }
        assert!(fast > 500, "fast path exercised only {fast} times");
    }
}
