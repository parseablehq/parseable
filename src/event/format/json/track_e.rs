use super::*;
use proptest::{collection, prelude::*};

proptest! {
    #[test]
    fn known_scalar_batches_match_full_path(
        records in collection::vec((any::<String>(), any::<i64>(), any::<bool>(), any::<u8>()), 1..10),
        static_schema in any::<bool>(),
    ) {
        let mut values = vec![json!({"a": "雪\n\"\\\0", "n": -1, "b": true, "s": null})];
        for (text, number, boolean, mask) in records {
            let mut row = serde_json::Map::new();
            if mask & 1 != 0 {
                row.insert("a".into(), json!(text));
            }
            if mask & 2 != 0 {
                row.insert("n".into(), json!(number));
            }
            if mask & 4 != 0 {
                row.insert("b".into(), json!(boolean));
            }
            values.push(Value::Object(row));
        }
        for version in ALL_SCHEMA_VERSIONS {
            prop_assert!(assert_matches_full_path(
                &Value::Array(values.clone()), &stream_schema(), options(version, static_schema)
            ));
        }
    }

    #[test]
    fn schema_transitions_match_full_path(
        values in collection::vec(prop_oneof![
            Just(Value::Null),
            any::<i64>().prop_map(Value::from),
            (i64::MAX as u64 + 1..=u64::MAX).prop_map(Value::from),
            any::<f64>().prop_map(Value::from),
            any::<bool>().prop_map(Value::from),
            any::<String>().prop_map(Value::from),
        ], 1..8),
        static_schema in any::<bool>(),
        prefixed_key in any::<bool>(),
    ) {
        let rows = Value::Array(values.into_iter().enumerate().map(|(index, value)| {
            if prefixed_key && index % 2 == 0 {
                json!({"n": value, "@alias": "雪"})
            } else {
                json!({"n": value, "s": null})
            }
        }).collect());
        for version in ALL_SCHEMA_VERSIONS {
            assert_matches_full_path(&rows, &stream_schema(), options(version, static_schema));
        }
    }

    #[test]
    fn custom_fields_preserve_existing_columns(
        name in any::<String>(),
        text in any::<String>(),
        rows in 1usize..10,
    ) {
        let batch = RecordBatch::try_from_iter([
            ("user", Arc::new(arrow_array::Int64Array::from_iter_values(0..rows as i64)) as _),
        ]).unwrap();
        let header_name = format!("header_{name}");
        let fields = HashMap::from([
            ("user".to_owned(), text.clone()),
            ("p_timestamp".to_owned(), text.clone()),
            (header_name.clone(), text.clone()),
        ]);
        let timestamp = Utc.timestamp_millis_opt(123).unwrap();
        let result = crate::utils::arrow::add_parseable_fields(
            batch.clone(), timestamp, &fields, &HashMap::new(),
        ).unwrap();
        prop_assert_eq!(result.num_columns(), 3);
        prop_assert_eq!(result.column_by_name("user"), Some(batch.column(0)));
        let timestamps = result.column_by_name("p_timestamp").unwrap()
            .as_any().downcast_ref::<arrow_array::TimestampMillisecondArray>().unwrap();
        prop_assert!(timestamps.values().iter().all(|&value| value == 123));
        let header = result.column_by_name(&header_name).unwrap()
            .as_any().downcast_ref::<arrow_array::StringArray>().unwrap();
        for index in 0..rows {
            prop_assert_eq!(header.value(index), text.as_str());
        }
    }
}

proptest! {
    #[test]
    fn http_headers_cannot_supply_internal_columns(text in "[ -~]{1,180}") {
        use actix_web::test::TestRequest;
        use crate::handlers::http::modal::utils::ingest_utils::get_custom_fields_from_header;

        let request = TestRequest::default()
            .insert_header(("x-p-p_timestamp", text.as_str()))
            .insert_header(("x-p-p_src_ip", text.as_str()))
            .insert_header(("x-p-p_user_agent", text.as_str()))
            .insert_header(("user-agent", "trusted-agent"))
            .insert_header(("x-p-extra", text.as_str()))
            .to_http_request();
        let fields = get_custom_fields_from_header(&request);
        prop_assert!(!fields.contains_key(crate::event::DEFAULT_TIMESTAMP_KEY));
        prop_assert_eq!(fields["p_src_ip"].as_str(), "unknown");
        prop_assert_eq!(fields["p_user_agent"].as_str(), "trusted-agent");
        prop_assert_eq!(fields["extra"].as_str(), &text[..text.len().min(100)]);
    }
}
