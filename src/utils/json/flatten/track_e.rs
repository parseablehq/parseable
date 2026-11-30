use super::super::{has_more_than_levels, json_compact_len};
use super::*;
use proptest::{collection, prelude::*};

fn scalar() -> impl Strategy<Value = Value> {
    prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        any::<u64>().prop_map(Value::from),
        any::<f64>().prop_map(Value::from),
        any::<String>().prop_map(|value| Value::String(format!("{value}雪🧪\n\"\\\0"))),
    ]
}

fn nested() -> impl Strategy<Value = Value> {
    scalar().prop_recursive(4, 48, 5, |child| {
        prop_oneof![
            collection::vec(child.clone(), 0..5).prop_map(Value::Array),
            collection::btree_map(prop_oneof!["[@a-z]{1,5}", any::<String>()], child, 0..5)
                .prop_map(|entries| Value::Object(entries.into_iter().collect())),
        ]
    })
}

proptest! {
    #[test]
    fn compact_size_matches_serialization(value in nested()) {
        prop_assert_eq!(json_compact_len(&value), serde_json::to_vec(&value).unwrap().len() as u64);
    }

    #[test]
    fn expansion_charges_exact_boundaries(
        left in collection::vec(scalar(), 1..6),
        right in collection::vec(scalar(), 1..6),
        repetitions in 2usize..5,
        label in any::<String>(),
    ) {
        // Duplicate JSON members are resolved by serde before preflight. Charge
        // the surviving value, including its UTF-8 bytes and escaped characters.
        let event: Value = serde_json::from_str(&format!(
            r#"{{"label":0,"label":{},"left":{},"right":{}}}"#,
            serde_json::to_string(&format!("{label}🧪\n\"\\\0")).unwrap(),
            serde_json::to_string(&left).unwrap(),
            serde_json::to_string(&right).unwrap(),
        )).unwrap();
        let request = Value::Array(vec![Value::Array(vec![event.clone(); repetitions])]);
        let row_count = left.len() * right.len();
        let single = generic_flattening_with_limits(&event, GENEROUS_LIMITS).unwrap();
        prop_assert_eq!(single.len(), row_count);
        let bytes = rows_cost(&single).bytes * repetitions;
        let rows = row_count * repetitions;
        let output = generic_flattening_with_limits(&request, limits(row_count, rows, bytes)).unwrap();
        prop_assert_eq!(rows_cost(&output), FlattenCost { rows, bytes });
        prop_assert!(matches!(
            generic_flattening_with_limits(&request, limits(row_count - 1, rows, bytes)),
            Err(JsonFlattenError::RowsPerEventLimitExceeded(limit)) if limit == row_count - 1
        ));
        prop_assert!(matches!(
            generic_flattening_with_limits(&request, limits(row_count, rows - 1, bytes)),
            Err(JsonFlattenError::RowsPerRequestLimitExceeded(limit)) if limit == rows - 1
        ));
        prop_assert!(matches!(
            generic_flattening_with_limits(&request, limits(row_count, rows, bytes - 1)),
            Err(JsonFlattenError::BytesPerRequestLimitExceeded(limit)) if limit == bytes - 1
        ));
    }
}

#[test]
fn cartesian_expansion_is_rejected_during_preflight() {
    let input = Value::Object(
        (0..32)
            .map(|key| (format!("k{key}"), json!([1, 2, 3])))
            .collect(),
    );
    assert!(generic_flattening_cost(&input, &FlattenLimits::DEFAULT).is_err());
}

#[test]
fn depth_boundary_counts_arrays_and_objects() {
    let mut input = Value::Null;
    for level in 1..=20 {
        input = json!([{"雪": input}]);
        assert!(!has_more_than_levels(&input, 0, level));
        assert!(has_more_than_levels(&input, 0, level - 1));
    }
}

#[test]
fn wide_object_obeys_exact_byte_budget() {
    let event = Value::Object(
        (0..4_096)
            .map(|index| (format!("雪_{index}"), Value::Null))
            .collect(),
    );
    let bytes = serde_json::to_vec(&event).unwrap().len();
    assert_eq!(
        generic_flattening_with_limits(&event, limits(1, 1, bytes)).unwrap(),
        vec![event.clone()]
    );
    assert!(generic_flattening_with_limits(&event, limits(1, 1, bytes - 1)).is_err());
}

proptest! {
    #[test]
    fn structural_budget_charges_repeated_utf8_parent_names(
        suffix in any::<String>(),
        width in 8usize..32,
        rows in 2usize..8,
    ) {
        let parent = format!("{}雪\n{suffix}", "🧪".repeat(32));
        let fields = (0..width).map(|i| (format!("f{i}"), json!(i))).collect::<Map<_, _>>();
        let event = json!({(parent): fields, "row": (0..rows).collect::<Vec<_>>()});
        let expanded = generic_flattening_with_limits(&event, GENEROUS_LIMITS).unwrap();
        let (bytes, fields) = structural_cost(&expanded);
        prop_assert_eq!(fields, (width + 1) * rows);
        prop_assert!(rows_cost(&expanded).bytes < bytes);
        let mut budget = FlattenBudget::new(limits(rows, rows, bytes));
        prop_assert_eq!(pipeline_flattening(&event, &mut budget).unwrap(), expanded);
        prop_assert_eq!(budget.used(), FlattenCost { rows, bytes });
        let mut restricted = FlattenBudget::new(limits(rows, rows, bytes - 1));
        prop_assert!(pipeline_flattening(&event, &mut restricted).is_err());
        prop_assert_eq!(restricted.used(), FlattenCost::default());
    }
}
