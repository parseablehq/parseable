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

use actix_web::{
    HttpRequest, Responder,
    web::{self, Json, Path},
};
use futures::stream::FuturesUnordered;
use serde_json::json;
use tracing::error;
use ulid::Ulid;

use crate::{
    alerts::{
        AlertError,
        target::{TARGETS, Target},
    },
    utils::get_tenant_id_from_request,
};

// POST /targets
pub async fn post(
    req: HttpRequest,
    Json(target): Json<Target>,
) -> Result<impl Responder, AlertError> {
    let tenant_id = get_tenant_id_from_request(&req)?;
    Ok(web::Json(post_internal(target, &tenant_id).await?))
}

/// Shared target-creation implementation for HTTP handlers and in-process callers.
pub async fn post_internal(
    mut target: Target,
    tenant_id: &Option<String>,
) -> Result<serde_json::Value, AlertError> {
    target.tenant.clone_from(tenant_id);
    target.validate_outbound_policy().await?;
    // A create never replaces a target: an ID or a name the tenant already
    // uses is a conflict.
    TARGETS.create(target.clone()).await?;

    Ok(serde_json::to_value(target.mask())?)
}

// GET /targets
pub async fn list(req: HttpRequest) -> Result<impl Responder, AlertError> {
    let tenant_id = get_tenant_id_from_request(&req)?;
    Ok(web::Json(list_internal(&tenant_id).await?))
}

/// Shared target-list implementation for HTTP handlers and in-process callers.
pub async fn list_internal(
    tenant_id: &Option<String>,
) -> Result<Vec<serde_json::Value>, AlertError> {
    let handles = FuturesUnordered::new();
    // add to the map
    let mut list = vec![];
    for target in TARGETS.list(tenant_id).await? {
        handles.push(tokio::spawn(async move {
            if let Err(err) = target.validate_outbound_policy().await {
                error!(error = %err, "Alert target rejected during outbound policy validation");
                let message = match &err {
                    AlertError::OutboundPolicy(policy_error) => policy_error.sanitized_message(),
                    _ => "Target validation failed",
                };
                json!({
                    "target": &target.mask(),
                    "enabled": false,
                    "error": message
                })
            } else {
                json!({
                    "target": &target.mask(),
                    "enabled": true
                })
            }
        }));
    }
    for res in handles {
        list.push(
            res.await
                .map_err(|e| AlertError::CustomError(e.to_string()))?,
        );
    }

    Ok(list)
}

// GET /targets/{target_id}
pub async fn get(req: HttpRequest, target_id: Path<Ulid>) -> Result<impl Responder, AlertError> {
    let target_id = target_id.into_inner();
    let tenant_id = get_tenant_id_from_request(&req)?;
    Ok(web::Json(get_internal(target_id, &tenant_id).await?))
}

/// Shared target lookup implementation for HTTP handlers and in-process callers.
pub async fn get_internal(
    target_id: Ulid,
    tenant_id: &Option<String>,
) -> Result<serde_json::Value, AlertError> {
    let target = TARGETS.get_target_by_id(&target_id, tenant_id).await?;
    let res = if let Err(e) = target.validate_outbound_policy().await {
        let message = match &e {
            AlertError::OutboundPolicy(policy_error) => policy_error.sanitized_message(),
            _ => "Target validation failed",
        };
        json!({
            "target": &target.mask(),
            "enabled": false,
            "error": message
        })
    } else {
        json!({
            "target": &target.mask(),
            "enabled": true
        })
    };
    Ok(res)
}

// PUT /targets/{target_id}
pub async fn update(
    req: HttpRequest,
    target_id: Path<Ulid>,
    Json(mut target): Json<Target>,
) -> Result<impl Responder, AlertError> {
    let target_id = target_id.into_inner();
    let tenant_id = get_tenant_id_from_request(&req)?;
    // if target_id does not exist, error
    let old_target = TARGETS.get_target_by_id(&target_id, &tenant_id).await?;

    // do not allow modifying name
    if old_target.name != target.name {
        return Err(AlertError::InvalidTargetModification(
            "Can't modify target name".to_string(),
        ));
    }

    // esnure that the supplied target id is assigned to the target config
    target.id = target_id;
    target.tenant = tenant_id;
    target.validate_outbound_policy().await?;
    // should check for duplicacy and liveness (??)
    // add to the map
    TARGETS.update(target.clone()).await?;

    Ok(web::Json(target.mask()))
}

// DELETE /targets/{target_id}
pub async fn delete(req: HttpRequest, target_id: Path<Ulid>) -> Result<impl Responder, AlertError> {
    let target_id = target_id.into_inner();
    let tenant_id = get_tenant_id_from_request(&req)?;
    let target = TARGETS.delete(&target_id, &tenant_id).await?;

    Ok(web::Json(target.mask()))
}

#[cfg(test)]
mod tests {
    use actix_web::{App, test};
    use serde_json::{Value, json};

    use super::*;
    use crate::alerts::{
        outbound_http_policy::{ALERT_TARGET_POLICY, AlertTargetPolicyConfig},
        target::Target,
    };

    #[actix_web::test]
    async fn list_hides_outbound_policy_error_details() {
        let tenant = format!("targets-handler-test-{}", Ulid::new());
        let denied_domain = "sensitive.internal.example";
        let target: Target = serde_json::from_value(json!({
            "name": "sensitive-target",
            "type": "webhook",
            "endpoint": format!("https://{denied_domain}/hook"),
            "tenantId": tenant
        }))
        .unwrap();

        TARGETS
            .target_configs
            .write()
            .await
            .entry(tenant.clone())
            .or_default()
            .insert(target.id, target);
        ALERT_TARGET_POLICY.write().await.insert(
            tenant.clone(),
            AlertTargetPolicyConfig {
                denied_domains: vec![denied_domain.to_string()],
                ..Default::default()
            },
        );

        let app = test::init_service(App::new().route("/targets", web::get().to(list))).await;
        let request = test::TestRequest::get()
            .uri("/targets")
            .insert_header(("x-p-tenant", tenant.clone()))
            .to_request();
        let response: Value = test::call_and_read_body_json(&app, request).await;

        TARGETS.target_configs.write().await.remove(&tenant);
        ALERT_TARGET_POLICY.write().await.remove(&tenant);

        assert_eq!(
            response[0]["error"],
            "Target domain is denied by outbound policy"
        );
        assert!(!response.to_string().contains(denied_domain));
    }

    #[actix_web::test]
    async fn post_rejects_a_target_id_or_name_the_tenant_already_has() {
        crate::parseable::install_default_test_parseable();
        let (tenant, other_tenant) = (
            format!("targets-handler-test-{}", Ulid::new()),
            format!("targets-handler-test-{}", Ulid::new()),
        );
        // Loopback is only reachable where an operator allows it
        for tenant in [&tenant, &other_tenant] {
            ALERT_TARGET_POLICY.write().await.insert(
                tenant.clone(),
                AlertTargetPolicyConfig {
                    allow_private: true,
                    allowed_cidrs: vec!["127.0.0.1/32".into()],
                    ..Default::default()
                },
            );
        }
        let app = test::init_service(App::new().route("/targets", web::post().to(post))).await;
        let id = Ulid::new();
        let body = |name: &str, id: Option<Ulid>, path: &str| {
            let mut body = json!({
                "name": name,
                "type": "webhook",
                "endpoint": format!("http://127.0.0.1:9/{path}"),
            });
            if let Some(id) = id {
                body["id"] = json!(id);
            }
            body
        };

        let mut statuses = Vec::new();
        for (tenant, body) in [
            // The first target with this ID and name
            (&tenant, body("pager", Some(id), "first")),
            // The same ID under another name, and the same name under another
            // ID or a generated one, must not replace it
            (&tenant, body("other-name", Some(id), "same-id")),
            (&tenant, body("pager", Some(Ulid::new()), "same-name")),
            (&tenant, body("pager", None, "same-name-generated-id")),
            // Another tenant may use both
            (&other_tenant, body("pager", Some(id), "other-tenant")),
            // And a new ID and name are accepted
            (&tenant, body("email", None, "second")),
        ] {
            let request = test::TestRequest::post()
                .uri("/targets")
                .insert_header(("x-p-tenant", tenant.clone()))
                .set_json(&body)
                .to_request();
            statuses.push(test::call_service(&app, request).await.status().as_u16());
        }

        let stored = TARGETS.list(&Some(tenant.clone())).await.unwrap();
        let other_stored = TARGETS.list(&Some(other_tenant.clone())).await.unwrap();
        for tenant in [&tenant, &other_tenant] {
            for target in TARGETS.list(&Some(tenant.clone())).await.unwrap() {
                let _ = TARGETS.delete(&target.id, &target.tenant).await;
            }
            TARGETS.target_configs.write().await.remove(tenant);
            ALERT_TARGET_POLICY.write().await.remove(tenant);
        }

        assert_eq!(statuses, [200, 409, 409, 409, 200, 200]);
        let first = stored.iter().find(|target| target.id == id).unwrap();
        assert_eq!(first.name, "pager");
        assert!(
            serde_json::to_string(first).unwrap().contains("/first"),
            "the first target was replaced"
        );
        let mut names: Vec<_> = stored.iter().map(|target| target.name.as_str()).collect();
        names.sort();
        assert_eq!(names, ["email", "pager"]);
        assert_eq!(other_stored.len(), 1);
        assert_eq!(other_stored[0].id, id);
    }

    #[actix_web::test]
    async fn post_rejects_malformed_targets_without_echoing_values() {
        let app = test::init_service(App::new().route("/targets", web::post().to(post))).await;
        for body in [
            json!({"name":"t","type":"webhook","endpoint":"SECRET-ENDPOINT https://u:p@h/x"}),
            json!({"name":"t","type":"webhook","endpoint":"https://h.example","headers":{"X-Api-Key":31337}}),
            json!({"name":"t","type":"alertManager","endpoint":"https://h.example","username":"SECRET-AUTH-USER","password":"SECRET-AUTH-PASSWORD","notificationConfig":{"interval":"SECRET-AUTH-INTERVAL"}}),
        ] {
            let request = test::TestRequest::post()
                .uri("/targets")
                .insert_header((
                    "x-p-tenant",
                    format!("targets-handler-test-{}", Ulid::new()),
                ))
                .set_json(&body)
                .to_request();
            let response = test::call_service(&app, request).await;
            assert_eq!(response.status(), actix_web::http::StatusCode::BAD_REQUEST);
            let body = String::from_utf8(test::read_body(response).await.to_vec()).unwrap();
            assert!(
                body.contains("invalid alert target configuration"),
                "{body}"
            );
            for secret in [
                "SECRET-ENDPOINT",
                "u:p@h",
                "31337",
                "SECRET-AUTH-USER",
                "SECRET-AUTH-PASSWORD",
                "SECRET-AUTH-INTERVAL",
            ] {
                assert!(!body.contains(secret), "{secret} leaked in: {body}");
            }
        }
    }

    #[actix_web::test]
    async fn post_policy_rejection_hides_target_host() {
        let tenant = format!("targets-handler-test-{}", Ulid::new());
        let denied_domain = "secret-denied.internal.example";
        ALERT_TARGET_POLICY.write().await.insert(
            tenant.clone(),
            AlertTargetPolicyConfig {
                denied_domains: vec![denied_domain.to_string()],
                ..Default::default()
            },
        );

        let app = test::init_service(App::new().route("/targets", web::post().to(post))).await;
        let request = test::TestRequest::post()
            .uri("/targets")
            .insert_header(("x-p-tenant", tenant.clone()))
            .set_json(json!({
                "name": "denied",
                "type": "webhook",
                "endpoint": format!("https://{denied_domain}/hook/SECRET-PATH?token=SECRET-TOKEN"),
                "headers": {"X-Api-Key": "SECRET-HEADER"}
            }))
            .to_request();
        let response = test::call_service(&app, request).await;
        let status = response.status();
        let body: Value = test::read_body_json(response).await;

        ALERT_TARGET_POLICY.write().await.remove(&tenant);

        assert_eq!(status, actix_web::http::StatusCode::BAD_REQUEST);
        assert_eq!(
            body["message"],
            "Alert target outbound policy rejected request: Target domain is denied by outbound policy"
        );
        let text = body.to_string();
        for secret in [
            denied_domain,
            "SECRET-PATH",
            "SECRET-TOKEN",
            "SECRET-HEADER",
        ] {
            assert!(!text.contains(secret), "{secret} leaked in: {text}");
        }
        assert!(TARGETS.list(&Some(tenant)).await.unwrap().is_empty());
    }

    #[actix_web::test]
    async fn get_masks_alertmanager_username_and_password() {
        let tenant = format!("targets-handler-test-{}", Ulid::new());
        let target: Target = serde_json::from_value(json!({
            "name": "am",
            "type": "alertManager",
            "endpoint": "https://203.0.113.10/api/SECRET-PATH",
            "username": "SECRET-USER",
            "password": "SECRET-PASSWORD",
            "tenantId": tenant
        }))
        .unwrap();
        let id = target.id;
        TARGETS
            .target_configs
            .write()
            .await
            .entry(tenant.clone())
            .or_default()
            .insert(id, target);

        // An IP literal avoids DNS; the public, non-allowlisted address blocks credentials.
        let response = get_internal(id, &Some(tenant.clone())).await.unwrap();
        TARGETS.target_configs.write().await.remove(&tenant);

        assert_eq!(response["target"]["username"], "********");
        assert_eq!(response["target"]["password"], "********");
        assert_eq!(response["target"]["endpoint"], "https://********");
        assert_eq!(response["target"]["type"], "webhook");
        assert_eq!(response["enabled"], false);
        assert_eq!(response["error"], "Target contains a denied header");
        let text = response.to_string();
        for secret in [
            "SECRET-USER",
            "SECRET-PASSWORD",
            "SECRET-PATH",
            "203.0.113.10",
        ] {
            assert!(!text.contains(secret), "{secret} leaked in: {text}");
        }
    }
}
