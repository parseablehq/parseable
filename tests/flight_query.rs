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

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use arrow_array::Int64Array;
use arrow_flight::{FlightClient, Ticket};
use base64::Engine;
use futures::TryStreamExt;
use parseable::{
    rbac::{GLOBAL_QUERIER_ROLE, user::User},
    storage::store_metadata::CURRENT_STORAGE_METADATA_VERSION,
};
use reqwest::Client;
use serde_json::json;

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn flight_query_returns_batches_and_records_execution_time() {
    let data = temp_dir::TempDir::new().unwrap();
    let store = data.path().join("store");
    let staging = data.path().join("staging");
    let (mut user, password) = User::new_basic(
        "flight-user".to_string(),
        Some("flight-tenant".to_string()),
        false,
    );
    user.roles.insert(GLOBAL_QUERIER_ROLE.to_string());
    // Load the named user's credentials through normal startup metadata.
    std::fs::create_dir_all(store.join(".parseable")).unwrap();
    std::fs::write(
        store.join(".parseable/.parseable.json"),
        serde_json::to_vec(&json!({
            "version": CURRENT_STORAGE_METADATA_VERSION,
            "mode": "drive",
            "staging": staging,
            "storage": store,
            "users": [user],
            "user_groups": [],
            "streams": [],
            "server_mode": parseable::option::Mode::All
        }))
        .unwrap(),
    )
    .unwrap();
    let ports: Vec<_> = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let http_port = ports[0].local_addr().unwrap().port();
    let flight_port = ports[1].local_addr().unwrap().port();
    let grpc_port = ports[2].local_addr().unwrap().port();
    drop(ports);
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_parseable"))
            .arg("local-store")
            .env("P_FS_DIR", store)
            .env("P_STAGING_DIR", staging)
            .env("P_ADDR", format!("127.0.0.1:{http_port}"))
            .env("P_FLIGHT_PORT", flight_port.to_string())
            .env("P_GRPC_PORT", grpc_port.to_string())
            .env("P_USERNAME", "admin")
            .env("P_PASSWORD", "admin")
            .env("P_CHECK_UPDATE", "false")
            .env("P_SEND_ANONYMOUS_USAGE_DATA", "false")
            .stdout(Stdio::null())
            .spawn()
            .expect("server should start"),
    );
    let http = Client::new();
    let base = format!("http://127.0.0.1:{http_port}");
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            assert!(server.0.try_wait().unwrap().is_none(), "server exited");
            if http
                .get(format!("{base}/api/v1/liveness"))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("HTTP server should become ready");

    http.put(format!("{base}/api/v1/logstream/fltest"))
        .basic_auth("admin", Some("admin"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    http.post(format!("{base}/api/v1/logstream/fltest"))
        .basic_auth("admin", Some("admin"))
        .json(&json!([{"message": "first"}, {"message": "second"}]))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let endpoint =
        tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{flight_port}")).unwrap();
    let channel = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            assert!(server.0.try_wait().unwrap().is_none(), "server exited");
            if let Ok(channel) = endpoint.connect().await {
                break channel;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("Flight server should accept connections");
    let ticket = json!({
        "query": "select count(*) as c from fltest",
        "startTime": "2000-01-01T00:00:00Z",
        "endTime": "2100-01-01T00:00:00Z"
    });
    for (username, password) in [("admin", "admin"), ("flight-user", password.as_str())] {
        let mut flight = FlightClient::new(channel.clone());
        let credentials =
            base64::engine::general_purpose::STANDARD.encode(format!("{username}:{password}"));
        flight
            .add_header("authorization", &format!("Basic {credentials}"))
            .unwrap();
        for _ in 0..2 {
            let response = flight.do_get(Ticket::new(ticket.to_string())).await;
            assert!(
                response.is_ok(),
                "Flight query failed before returning results: {:?}",
                response.err()
            );
            let batches: Vec<_> = response.unwrap().try_collect().await.unwrap();
            let count = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(count.value(0), 2);
        }
    }
    let metrics = http
        .get(format!("{base}/api/v1/metrics"))
        .basic_auth("admin", Some("admin"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    for tenant in ["flight-tenant", "DEFAULT_TENANT"] {
        assert!(
            metrics.lines().any(
                |line| line.starts_with("parseable_query_execute_time_count{")
                    && line.contains("stream=\"flight-query-fltest\"")
                    && line.contains(&format!("tenant_id=\"{tenant}\""))
                    && line.ends_with(" 2")
            ),
            "Flight execution time should be recorded for tenant {tenant}"
        );
    }
}
