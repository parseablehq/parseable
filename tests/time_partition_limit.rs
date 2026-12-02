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

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, Utc};
use parseable::{
    catalog::{
        column::{Column, Int64Type, TypedStatistics},
        manifest::{File, Manifest, encode_manifest},
        snapshot::ManifestItem,
    },
    storage::{
        ObjectStoreFormat, SCHEMA_FILE_NAME, STREAM_METADATA_FILE_NAME, STREAM_ROOT_DIRECTORY,
    },
};
use serde_json::{Value, json};
use std::{
    fs,
    net::TcpListener,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn time_partition_limit_keeps_only_needed_files() {
    const START: i64 = 1_577_836_800_000;
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().join("data");
    let stream = data.join("limitedlogs");
    let metadata_dir = stream.join(STREAM_ROOT_DIRECTORY);
    fs::create_dir_all(&metadata_dir).unwrap();
    let schema = Schema::new(vec![
        Field::new(
            "p_timestamp",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
    ]);
    fs::write(
        metadata_dir.join(SCHEMA_FILE_NAME),
        serde_json::to_vec(&schema).unwrap(),
    )
    .unwrap();
    let start = DateTime::<Utc>::from_timestamp_millis(START).unwrap();
    let end = start + chrono::Duration::days(1) - chrono::Duration::milliseconds(1);
    let manifest_path = stream.join("date=2020-01-01/manifest.json");
    fs::create_dir_all(manifest_path.parent().unwrap()).unwrap();
    // EXPLAIN needs file metadata, not Parquet payloads. The collector reads
    // manifest entries in reverse order, so first.parquet will be selected first.
    let files = ["second.parquet", "first.parquet"]
        .into_iter()
        .map(|name| File {
            file_path: stream
                .join("date=2020-01-01/hour=00/minute=00")
                .join(name)
                .to_string_lossy()
                .into_owned(),
            num_rows: 2,
            file_size: 10,
            columns: vec![Column {
                name: "event_time".to_owned(),
                stats: Some(TypedStatistics::Int(Int64Type {
                    min: START,
                    max: START + 1,
                })),
                null_count: Some(0),
                compressed_size: 0,
                uncompressed_size: 0,
            }],
            ..Default::default()
        })
        .collect();
    fs::write(
        &manifest_path,
        encode_manifest(&Manifest {
            files,
            ..Default::default()
        })
        .unwrap(),
    )
    .unwrap();
    let mut metadata = ObjectStoreFormat {
        time_partition: Some("event_time".to_owned()),
        ..Default::default()
    };
    metadata.snapshot.manifest_list.push(ManifestItem {
        manifest_path: manifest_path.to_string_lossy().into_owned(),
        time_lower_bound: start,
        time_upper_bound: end,
        events_ingested: 4,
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
            .env("P_QUERY_GRPC_PORT", "0")
            .env("RUST_LOG", "warn")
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
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if client
            .get(format!("{url}/liveness"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            break;
        }
        assert!(
            server.0.try_wait().unwrap().is_none() && Instant::now() < deadline,
            "server startup failed: {}",
            fs::read_to_string(temp.path().join("server.log")).unwrap()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for (suffix, keep_second) in [("", true), (" LIMIT 2", false)] {
        let response = client
            .post(format!("{url}/query"))
            .basic_auth("admin", Some("admin"))
            .json(&json!({
                "query": format!("EXPLAIN SELECT event_time FROM limitedlogs{suffix}"),
                "startTime": start.to_rfc3339(),
                "endTime": (start + chrono::Duration::minutes(1)).to_rfc3339(),
            }))
            .send()
            .await
            .unwrap();
        let status = response.status();
        let body = response.text().await.unwrap();
        assert!(status.is_success(), "{body}");
        let result: Value = serde_json::from_str(&body).unwrap();
        let physical = result
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["plan_type"] == "physical_plan")
            .unwrap()["plan"]
            .as_str()
            .unwrap();
        assert_eq!(
            physical.contains("second.parquet"),
            keep_second,
            "{physical}"
        );
        assert!(physical.contains("first.parquet"), "{physical}");
    }
}
