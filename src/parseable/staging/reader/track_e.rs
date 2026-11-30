use super::*;
use arrow_array::{ArrayRef, TimestampMillisecondArray};
use proptest::{collection, prelude::*};

proptest! {
    #[test]
    fn ipc_truncation_preserves_exact_complete_batches(
        row_counts in collection::vec(1usize..20, 1..8),
        cut in any::<prop::sample::Index>(),
        exact_boundary in any::<bool>(),
    ) {
        let batches: Vec<_> = row_counts.into_iter().map(rb).collect();
        let mut writer = StreamWriter::try_new(Vec::new(), &batches[0].schema()).unwrap();
        let mut ends = Vec::new();
        for batch in &batches {
            writer.write(batch).unwrap();
            ends.push(writer.get_ref().len());
        }
        let bytes = writer.into_inner().unwrap();
        let cut = if exact_boundary { ends[cut.index(ends.len())] } else { cut.index(bytes.len() + 1) };
        let complete = ends.partition_point(|end| *end <= cut);
        let dir = TempDir::new().unwrap();
        let part = dir.path().join("prefix.arrows.part");
        std::fs::write(&part, &bytes[..cut]).unwrap();
        let forward = get_forward_reader(std::fs::File::open(&part).unwrap());
        let reverse = get_reverse_reader(std::fs::File::open(&part).unwrap());
        if complete == 0 {
            prop_assert!(forward.is_err());
            prop_assert!(reverse.is_err());
        } else {
            let forward = forward.unwrap().collect::<Result<Vec<_>, _>>().unwrap();
            let reverse = reverse.unwrap().collect::<Result<Vec<_>, _>>().unwrap();
            prop_assert_eq!(&forward[..], &batches[..complete]);
            prop_assert_eq!(reverse, batches[..complete].iter().rev().cloned().collect::<Vec<_>>());
        }
    }

    #[test]
    fn invalid_continuation_after_complete_batch_fails_closed(
        rows in 1usize..20, tail in collection::vec(any::<u8>(), 0..64),
    ) {
        let batch = rb(rows);
        let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        let mut bytes = writer.get_ref().clone();
        bytes.extend_from_slice(&[0; 4]); // Invalid continuation marker.
        bytes.extend(tail);
        prop_assert!(get_forward_reader(Cursor::new(&bytes)).is_err());
        prop_assert!(get_reverse_reader(Cursor::new(&bytes)).is_err());
    }

    #[test]
    fn merged_reverse_reader_orders_and_adapts_multiple_schemas(
        lengths in collection::vec(collection::vec(1usize..5, 1..6), 2..6),
    ) {
        use crate::event::DEFAULT_TIMESTAMP_KEY;
        let dir = TempDir::new().unwrap();
        let mut paths = Vec::new();
        let mut expected = Vec::new();
        let file_count = lengths.len();
        for (file, length) in lengths.into_iter().enumerate() {
            let column = format!("field_{file}");
            let batches: Vec<_> = length.into_iter().enumerate().map(|(batch, rows)| {
                // Each batch occupies its own timestamp interval.
                let start = ((batch * file_count + file) * 4) as i64;
                let times = (start..start + rows as i64).collect::<Vec<_>>();
                expected.extend(times.iter().map(|&time| (time, file)));
                RecordBatch::try_from_iter_with_nullable([
                    (DEFAULT_TIMESTAMP_KEY, Arc::new(TimestampMillisecondArray::from(times.clone())) as ArrayRef, false),
                    (column.as_str(), Arc::new(Int64Array::from(times)) as ArrayRef, true),
                ]).unwrap()
            }).collect();
            let path = dir.path().join(format!("{file}.arrows"));
            std::fs::write(&path, write_mem(&batches)).unwrap();
            paths.push(path);
        }
        let reader = MergedReverseRecordReader::try_new(&paths);
        let schema = Arc::new(reader.merged_schema().unwrap());
        expected.sort_unstable_by_key(|&(time, _)| std::cmp::Reverse(time));
        let actual = reader.merged_iter(schema.clone(), None).collect::<Result<Vec<_>, _>>().unwrap();
        let mut observed = Vec::new();
        for batch in actual {
            prop_assert_eq!(batch.schema(), schema.clone());
            let times = batch.column_by_name(DEFAULT_TIMESTAMP_KEY).unwrap()
                .as_primitive::<arrow_array::types::TimestampMillisecondType>();
            let columns = (0..file_count).map(|column| {
                batch.column_by_name(&format!("field_{column}")).unwrap().as_primitive::<Int64Type>()
            }).collect::<Vec<_>>();
            for (row, &time) in times.values().iter().enumerate() {
                let file = (time as usize / 4) % file_count;
                for (column, values) in columns.iter().enumerate() {
                    let value = (!values.is_null(row)).then(|| values.value(row));
                    prop_assert_eq!(value, (column == file).then_some(time));
                }
                observed.push((time, file));
            }
        }
        prop_assert_eq!(observed, expected);
    }
}
