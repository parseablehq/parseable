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

use std::{
    fs,
    net::TcpListener,
    process::{Child, Command, Stdio},
    sync::Arc,
    time::Duration,
};

use arrow_array::{Int32Array, RecordBatch, TimestampMillisecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, Utc};
use parquet::{
    arrow::ArrowWriter,
    file::{metadata::SortingColumn, properties::WriterProperties},
};
use parseable::{
    catalog::{
        manifest::{Manifest, create_from_parquet_file, encode_manifest},
        snapshot::ManifestItem,
    },
    storage::{
        ObjectStoreFormat, SCHEMA_FILE_NAME, STREAM_METADATA_FILE_NAME, STREAM_ROOT_DIRECTORY,
    },
};
use serde_json::{Value, json};

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn filtered_limits_keep_later_matching_rows() {
    const START: i64 = 1_577_836_800_000;
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().join("data");
    let stream = data.join("limitedlogs");
    let metadata_dir = stream.join(STREAM_ROOT_DIRECTORY);
    let directory = stream.join("date=2020-01-01/hour=00/minute=00");
    fs::create_dir_all(&metadata_dir).unwrap();
    fs::create_dir_all(&directory).unwrap();
    let timestamp = DataType::Timestamp(TimeUnit::Millisecond, None);
    let schema = Arc::new(Schema::new(vec![
        Field::new("p_timestamp", timestamp.clone(), false),
        Field::new("event_time", timestamp, false),
        Field::new("id", DataType::Int32, false),
    ]));
    fs::write(
        metadata_dir.join(SCHEMA_FILE_NAME),
        serde_json::to_vec(&schema).unwrap(),
    )
    .unwrap();
    let mut files = Vec::new();
    for (name, ids) in [("first.parquet", vec![1, 0]), ("second.parquet", vec![2])] {
        let timestamps = TimestampMillisecondArray::from(
            ids.iter()
                .map(|id| START + i64::from(*id))
                .collect::<Vec<_>>(),
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(timestamps.clone()),
                Arc::new(timestamps),
                Arc::new(Int32Array::from(ids)),
            ],
        )
        .unwrap();
        let path = directory.join(name);
        let properties = WriterProperties::builder()
            .set_sorting_columns(Some(vec![SortingColumn {
                column_idx: 1,
                descending: true,
                nulls_first: false,
            }]))
            .build();
        let mut writer = ArrowWriter::try_new(
            fs::File::create(&path).unwrap(),
            schema.clone(),
            Some(properties),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        files.push(create_from_parquet_file(path.to_string_lossy().into_owned(), &path).unwrap());
    }
    // The collector reverses manifest entries, so the partly matching file is first.
    files.reverse();
    let manifest_path = stream.join("date=2020-01-01/manifest.json");
    fs::write(
        &manifest_path,
        encode_manifest(&Manifest {
            files,
            ..Default::default()
        })
        .unwrap(),
    )
    .unwrap();
    let start = DateTime::<Utc>::from_timestamp_millis(START).unwrap();
    let end = start + chrono::Duration::days(1) - chrono::Duration::milliseconds(1);
    let mut metadata = ObjectStoreFormat {
        time_partition: Some("event_time".to_owned()),
        ..Default::default()
    };
    metadata.snapshot.manifest_list.push(ManifestItem {
        manifest_path: manifest_path.to_string_lossy().into_owned(),
        time_lower_bound: start,
        time_upper_bound: end,
        events_ingested: 3,
        ingestion_size: 0,
        storage_size: 0,
    });
    fs::write(
        metadata_dir.join(STREAM_METADATA_FILE_NAME),
        serde_json::to_vec(&metadata).unwrap(),
    )
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let log = fs::File::create(temp.path().join("server.log")).unwrap();
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_parseable"))
            .arg("local-store")
            .current_dir(temp.path())
            .env("P_FS_DIR", &data)
            .env("P_STAGING_DIR", temp.path().join("staging"))
            .env("P_ADDR", address.to_string())
            .env("P_USERNAME", "admin")
            .env("P_PASSWORD", "admin")
            .env("P_CHECK_UPDATE", "false")
            .env("P_SEND_ANONYMOUS_USAGE_DATA", "false")
            .env("P_GRPC_PORT", "0")
            .env("P_FLIGHT_PORT", "0")
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let url = format!("http://{address}/api/v1");
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            assert!(
                server.0.try_wait().unwrap().is_none(),
                "server exited: {}",
                fs::read_to_string(temp.path().join("server.log")).unwrap()
            );
            if client
                .get(format!("{url}/liveness"))
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("HTTP server should become ready");

    let query = |sql: String| {
        client
            .post(format!("{url}/query"))
            .basic_auth("admin", Some("admin"))
            .json(&json!({
                "query": sql,
                "startTime": start.to_rfc3339(),
                "endTime": (start + chrono::Duration::minutes(1)).to_rfc3339(),
            }))
    };
    for suffix in ["", " LIMIT 2"] {
        // A subquery leaves LIMIT eligible for pushdown, without an implicit outer timestamp sort.
        let sql = format!(
            "SELECT * FROM (SELECT id FROM limitedlogs WHERE p_timestamp > to_timestamp_millis({START}){suffix}) AS limited"
        );
        let rows: Vec<Value> = query(sql)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let mut ids: Vec<_> = rows.iter().map(|row| row["id"].as_i64().unwrap()).collect();
        ids.sort_unstable();
        assert_eq!(ids, [1, 2], "matching rows must survive {suffix:?}");
    }
    // Whole-minute bounds on the stored time partition prove that the first file is enough.
    let rows: Vec<Value> =
        query("EXPLAIN SELECT * FROM (SELECT id FROM limitedlogs LIMIT 1) AS limited".to_owned())
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
    let physical = rows
        .iter()
        .find(|row| row["plan_type"] == "physical_plan")
        .unwrap()["plan"]
        .as_str()
        .unwrap();
    assert!(physical.contains("first.parquet"), "{physical}");
    assert!(!physical.contains("second.parquet"), "{physical}");
}
