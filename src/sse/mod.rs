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

use std::{collections::HashMap, sync::Arc, time::Duration};

use actix_web::{HttpRequest, rt::time::interval};
use actix_web_lab::{
    sse::{self, Sse},
    util::InfallibleStream,
};
use futures_util::future;

use itertools::Itertools;
use once_cell::sync::OnceCell;
use serde::{Deserialize, Serialize};
use tokio::sync::{RwLock, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use ulid::Ulid;

use crate::{
    alerts::AlertState,
    parseable::DEFAULT_TENANT,
    rbac::map::SessionKey,
    utils::{actix::extract_session_key_from_req, get_tenant_id_from_request},
};

pub static SSE_HANDLER: OnceCell<Arc<Broadcaster>> = OnceCell::new();

pub struct Broadcaster {
    inner: RwLock<BroadcasterInner>,
}

#[derive(Debug, Clone, Default)]
struct BroadcasterInner {
    // hashmap to map sse session to prism ui session
    clients: HashMap<String, HashMap<Ulid, Vec<mpsc::Sender<sse::Event>>>>,
}

impl Broadcaster {
    /// Constructs new broadcaster and spawns ping loop.
    pub fn create() -> Arc<Self> {
        let this = Arc::new(Broadcaster {
            inner: RwLock::new(BroadcasterInner::default()),
        });

        Broadcaster::spawn_ping(Arc::clone(&this));

        this
    }

    /// Pings clients every 10 seconds to see if they are alive and remove them from the broadcast
    /// list if not.
    fn spawn_ping(this: Arc<Self>) {
        actix_web::rt::spawn(async move {
            let mut interval = interval(Duration::from_secs(10));

            loop {
                interval.tick().await;
                this.remove_stale_clients().await;
            }
        });
    }

    /// Removes all non-responsive clients from broadcast list.
    async fn remove_stale_clients(&self) {
        let sse_inner = self.inner.read().await.clients.clone();

        for (tenant, tenant_clients) in sse_inner.iter() {
            let mut ok_sessions = HashMap::new();

            for (session, clients) in tenant_clients {
                let mut ok_clients = Vec::new();
                for client in clients {
                    if client
                        .send(sse::Event::Comment("ping".into()))
                        .await
                        .is_ok()
                    {
                        ok_clients.push(client.clone())
                    }
                }
                ok_sessions.insert(*session, ok_clients);
            }

            if let Some(sessions) = self.inner.write().await.clients.get_mut(tenant) {
                *sessions = ok_sessions;
            }
        }
    }

    /// Registers client with broadcaster, returning an SSE response body.
    pub async fn new_client(
        &self,
        session: &Ulid,
        tenant_id: &Option<String>,
    ) -> Sse<InfallibleStream<ReceiverStream<sse::Event>>> {
        let (tx, rx) = mpsc::channel(10);
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let _ = tx.send(sse::Data::new("connected").into()).await;

        self.inner
            .write()
            .await
            .clients
            .entry(tenant.to_owned())
            .or_default()
            .entry(*session)
            .or_default()
            .push(tx);

        Sse::from_infallible_receiver(rx)
    }

    pub async fn fetch_sessions(&self, tenant_id: &Option<String>) -> Vec<Ulid> {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        self.inner
            .read()
            .await
            .clients
            .get(tenant)
            .map_or(vec![], |v| v.keys().cloned().collect_vec())
    }

    /// Broadcasts `msg`
    ///
    /// If sessions is None, then broadcast to all
    pub async fn broadcast(
        &self,
        msg: &str,
        sessions: Option<&[Ulid]>,
        tenant_id: &Option<String>,
    ) {
        let tenant = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        let tenant_clients =
            if let Some(tenant_clients) = self.inner.read().await.clients.get(tenant) {
                tenant_clients.clone()
            } else {
                return;
            };

        let send_futures = if let Some(sessions) = sessions {
            let mut futures = vec![];
            for (session, clients) in tenant_clients.iter() {
                if sessions.contains(session) {
                    clients
                        .iter()
                        .for_each(|client| futures.push(client.send(sse::Data::new(msg).into())));
                }
            }
            futures
        } else {
            // broadcast
            let mut futures = vec![];
            for clients in tenant_clients.values() {
                clients
                    .iter()
                    .for_each(|client| futures.push(client.send(sse::Data::new(msg).into())));
            }
            futures
        };

        // try to send to all clients, ignoring failures
        // disconnected clients will get swept up by `remove_stale_clients`
        let _ = future::join_all(send_futures).await;
    }
}

pub async fn register_sse_client(
    req: HttpRequest,
) -> Result<Sse<InfallibleStream<ReceiverStream<sse::Event>>>, actix_web::Error> {
    let tenant_id = get_tenant_id_from_request(&req)?;
    let session = extract_session_key_from_req(&req)?;
    let sessionid = match session {
        SessionKey::SessionId(ulid) => ulid,
        SessionKey::Ephemeral(session) => session.id,
        _ => {
            return Err(actix_web::error::ErrorBadRequest(
                "SSE requires session-based authentication, not BasicAuth",
            ));
        }
    };
    Ok(SSE_HANDLER
        .get_or_init(Broadcaster::create)
        .new_client(&sessionid, &tenant_id)
        .await)
}

/// Struct to define the messages being sent using SSE
#[derive(Serialize, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SSEEvent {
    pub criticality: Criticality,
    pub message: Message,
    pub tenant_id: Option<String>,
}

#[derive(Serialize, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Message {
    AlertEvent(SSEAlertInfo),
    ControlPlaneEvent(ControlPlaneEvent),
    Consent(Consent),
}

#[derive(Serialize, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Criticality {
    Info,
    Warn,
    Error,
}

#[derive(Serialize, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SSEAlertInfo {
    pub id: Ulid,
    pub state: AlertState,
    pub name: String,
}

#[derive(Serialize, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlPlaneEvent {
    pub message: String,
}

#[derive(Serialize, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Consent {
    pub given: bool,
}

#[cfg(test)]
mod tests {
    use super::register_sse_client;
    use actix_web::{http::StatusCode, test::TestRequest};

    #[tokio::test]
    async fn register_sse_client_returns_unauthorized_without_credentials() {
        let req = TestRequest::default().to_http_request();
        let err = match register_sse_client(req).await {
            Ok(_) => panic!("missing auth must not register an SSE client"),
            Err(err) => err,
        };
        assert_eq!(
            err.as_response_error().status_code(),
            StatusCode::UNAUTHORIZED
        );
    }
}
