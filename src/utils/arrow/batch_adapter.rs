/*
 * Parseable Server (C) 2022 - 2026 Parseable, Inc.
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

use arrow_schema::ArrowError;
use datafusion::arrow::array::Array;
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::array::ListArray;
use datafusion::arrow::array::StructArray;
use datafusion::arrow::array::new_null_array;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::datatypes::FieldRef;
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::record_batch::RecordBatch;

use std::sync::Arc;

/// Removes fields that contain a zero-child struct, which Arrow can represent but Parquet cannot.
/// Parent structs and lists are retained when they still have at least one representable child.
///
/// For example, `Struct(empty: Struct(), value: Utf8)` becomes
/// `Struct(value: Utf8)`, while a top-level `empty: Struct()` field is removed.
pub fn schema_without_empty_structs(schema: &Schema) -> Schema {
    Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .filter_map(field_without_empty_structs)
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    )
}

/// Returns a copy of `field` with unsupported empty structs removed from its
/// data type, or `None` when removing them leaves no representable field.
fn field_without_empty_structs(field: &FieldRef) -> Option<FieldRef> {
    data_type_without_empty_structs(field.data_type())
        .map(|data_type| Arc::new(field.as_ref().clone().with_data_type(data_type)))
}

/// Recursively removes empty structs from a data type while preserving valid
/// children inside structs, lists, fixed-size lists, and maps.
fn data_type_without_empty_structs(data_type: &DataType) -> Option<DataType> {
    match data_type {
        DataType::Struct(fields) => {
            let fields = fields
                .iter()
                .filter_map(field_without_empty_structs)
                .collect::<Vec<_>>();
            (!fields.is_empty()).then(|| DataType::Struct(fields.into()))
        }
        DataType::List(item) => field_without_empty_structs(item).map(DataType::List),
        DataType::LargeList(item) => field_without_empty_structs(item).map(DataType::LargeList),
        DataType::FixedSizeList(item, size) => {
            field_without_empty_structs(item).map(|item| DataType::FixedSizeList(item, *size))
        }
        DataType::Map(entries, sorted) => {
            field_without_empty_structs(entries).map(|entries| DataType::Map(entries, *sorted))
        }
        _ => Some(data_type.clone()),
    }
}

// This function takes a new event's record batch and the
// current schema of the log stream. It returns a new record
// with nulls added to the fields that don't exist
// in the record batch (i.e. the event) but are present in the
// log stream schema.
// This is necessary because all the record batches in a log
// stream need to have all the fields.
pub fn adapt_batch(table_schema: Arc<Schema>, batch: &RecordBatch) -> RecordBatch {
    adapt_batch_fallible(table_schema, batch).unwrap()
}

pub fn adapt_batch_fallible(
    table_schema: Arc<Schema>,
    batch: &RecordBatch,
) -> Result<RecordBatch, ArrowError> {
    let batch_schema = &*batch.schema();
    let batch_cols = batch.columns().to_vec();

    let mut cols: Vec<ArrayRef> = Vec::with_capacity(table_schema.fields().len());
    for table_field in table_schema.fields() {
        if let Some((batch_idx, _)) = batch_schema.column_with_name(table_field.name().as_str()) {
            cols.push(adapt_array(table_field, &batch_cols[batch_idx])?);
        } else {
            cols.push(new_null_array(table_field.data_type(), batch.num_rows()))
        }
    }

    RecordBatch::try_new(table_schema, cols)
}

/// Recursively aligns nested arrays with the current stream schema. A schema
/// may gain struct children between two batches in the same staging flush, so
/// missing children are materialized as null arrays.
///
/// For example, a batch containing `request: Struct(method: Utf8)` is adapted
/// to `request: Struct(method: Utf8, route: Utf8)` by adding a null `route`
/// child. The same alignment is applied inside `List<Struct<...>>` values.
fn adapt_array(table_field: &FieldRef, batch_array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    if table_field.data_type() == batch_array.data_type() {
        return Ok(Arc::clone(batch_array));
    }

    match (table_field.data_type(), batch_array.data_type()) {
        (_, DataType::Null) => Ok(new_null_array(table_field.data_type(), batch_array.len())),
        (DataType::Struct(table_fields), DataType::Struct(_)) => {
            let batch_struct = batch_array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| nested_type_error(table_field, batch_array))?;
            let columns = table_fields
                .iter()
                .map(|field| {
                    batch_struct.column_by_name(field.name()).map_or_else(
                        || Ok(new_null_array(field.data_type(), batch_struct.len())),
                        |column| adapt_array(field, column),
                    )
                })
                .collect::<Result<Vec<_>, ArrowError>>()?;
            let array =
                StructArray::try_new(table_fields.clone(), columns, batch_struct.nulls().cloned())?;
            Ok(Arc::new(array))
        }
        (DataType::List(table_item), DataType::List(_)) => {
            let batch_list = batch_array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| nested_type_error(table_field, batch_array))?;
            let values = adapt_array(table_item, batch_list.values())?;
            let array = ListArray::try_new(
                table_item.clone(),
                batch_list.offsets().clone(),
                values,
                batch_list.nulls().cloned(),
            )?;
            Ok(Arc::new(array))
        }
        _ => Err(nested_type_error(table_field, batch_array)),
    }
}

/// Builds a consistent Arrow error for nested values that cannot be converted
/// to the data type required by the stream schema.
fn nested_type_error(table_field: &FieldRef, batch_array: &ArrayRef) -> ArrowError {
    ArrowError::InvalidArgumentError(format!(
        "column '{}' cannot be adapted from {:?} to {:?}",
        table_field.name(),
        batch_array.data_type(),
        table_field.data_type()
    ))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Float64Array, StringArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{Field, Fields};

    use super::*;

    #[test]
    fn removes_empty_structs_recursively() {
        // Input:
        //   custom_properties: Struct()
        //   parent: Struct(empty: Struct(), value: Utf8)
        //   items: List<Struct(empty: Struct(), value: Utf8)>
        // Output:
        //   parent: Struct(value: Utf8)
        //   items: List<Struct(value: Utf8)>
        let empty = DataType::Struct(Fields::empty());
        let nested = DataType::Struct(
            vec![
                Field::new("empty", empty.clone(), true),
                Field::new("value", DataType::Utf8, true),
            ]
            .into(),
        );
        let schema = Schema::new(vec![
            Field::new("custom_properties", empty, true),
            Field::new("parent", nested.clone(), true),
            Field::new_list("items", Arc::new(Field::new("item", nested, true)), true),
        ]);

        let sanitized = schema_without_empty_structs(&schema);
        assert!(sanitized.field_with_name("custom_properties").is_err());
        let DataType::Struct(parent_fields) =
            sanitized.field_with_name("parent").unwrap().data_type()
        else {
            panic!("parent should remain a struct");
        };
        assert_eq!(parent_fields.len(), 1);
        assert_eq!(parent_fields[0].name(), "value");
        let DataType::List(item) = sanitized.field_with_name("items").unwrap().data_type() else {
            panic!("items should remain a list");
        };
        let DataType::Struct(item_fields) = item.data_type() else {
            panic!("list item should remain a struct");
        };
        assert_eq!(item_fields.len(), 1);
        assert_eq!(item_fields[0].name(), "value");
    }

    #[test]
    fn adds_missing_fields_inside_list_of_structs() {
        // Stream schema:
        //   exemplars: List<Struct(
        //     filtered_attributes: Struct(server.address: Utf8),
        //     exemplar_value: Float64,
        //   )>
        // Incoming batch:
        //   exemplars: List<Struct(
        //     filtered_attributes: Struct(),
        //     exemplar_value: Float64,
        //   )>
        // The adapter adds a null server.address child inside every list item.
        let empty_attributes = StructArray::new_empty_fields(1, None);
        let batch_exemplar_fields = Fields::from(vec![
            Field::new(
                "filtered_attributes",
                empty_attributes.data_type().clone(),
                true,
            ),
            Field::new("exemplar_value", DataType::Float64, true),
        ]);
        let batch_exemplars = StructArray::new(
            batch_exemplar_fields,
            vec![
                Arc::new(empty_attributes),
                Arc::new(Float64Array::from(vec![1.5])),
            ],
            None,
        );
        let batch_list = ListArray::new(
            Arc::new(Field::new(
                "item",
                batch_exemplars.data_type().clone(),
                true,
            )),
            OffsetBuffer::new(vec![0, 1].into()),
            Arc::new(batch_exemplars),
            None,
        );
        let batch =
            RecordBatch::try_from_iter(vec![("exemplars", Arc::new(batch_list) as ArrayRef)])
                .unwrap();

        let attributes_fields =
            Fields::from(vec![Field::new("server.address", DataType::Utf8, true)]);
        let table_exemplar_fields = Fields::from(vec![
            Field::new(
                "filtered_attributes",
                DataType::Struct(attributes_fields),
                true,
            ),
            Field::new("exemplar_value", DataType::Float64, true),
        ]);
        let table_schema = Arc::new(Schema::new(vec![Field::new(
            "exemplars",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(table_exemplar_fields),
                true,
            ))),
            true,
        )]));

        let adapted = adapt_batch_fallible(table_schema, &batch).unwrap();
        let exemplars = adapted
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let exemplar_values = exemplars
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let attributes = exemplar_values
            .column_by_name("filtered_attributes")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let server_address = attributes
            .column_by_name("server.address")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        assert!(server_address.is_null(0));
    }

    #[test]
    fn adapts_null_nested_field_to_expected_type() {
        // Stream schema: repository: Struct(title: Utf8)
        // Incoming batch: repository: Struct(title: Null)
        // Output: repository.title remains Utf8 and contains only null values.
        let batch_fields = Fields::from(vec![Field::new("title", DataType::Null, true)]);
        let batch_repository =
            StructArray::new(batch_fields, vec![new_null_array(&DataType::Null, 2)], None);
        let batch = RecordBatch::try_from_iter(vec![(
            "repository",
            Arc::new(batch_repository) as ArrayRef,
        )])
        .unwrap();

        let table_fields = Fields::from(vec![Field::new("title", DataType::Utf8, true)]);
        let table_schema = Arc::new(Schema::new(vec![Field::new(
            "repository",
            DataType::Struct(table_fields),
            true,
        )]));

        let adapted = adapt_batch_fallible(table_schema, &batch).unwrap();
        let repository = adapted
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let title = repository.column_by_name("title").unwrap();

        assert_eq!(title.data_type(), &DataType::Utf8);
        assert_eq!(title.null_count(), 2);
    }
}
