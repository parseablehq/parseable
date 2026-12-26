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

//! Native Model Context Protocol endpoint.
//!
//! Serves MCP over Streamable HTTP at `/mcp`, statelessly: every request is a
//! single JSON-RPC message answered with a single JSON response. There is no
//! `Mcp-Session-Id` and no server-to-client stream, so any node can answer any
//! request. Tools and their execution come from a [`McpToolProvider`]: OSS
//! mounts the endpoint with [`OssTools`], and Enterprise can mount the same
//! endpoint with its own catalog.

use actix_web::{HttpRequest, HttpResponse, Resource, http::header, web};
use serde_json::{Map, Value, json};

use crate::{
    handlers::http::{PARSEABLE_CDN_ORIGIN, cors_allowed_origins, middleware::RouteExt},
    parseable::PARSEABLE,
    rbac::{Users, role::Action},
    tool_catalog::{ToolCallResult, oss_tool_registry_json, oss_tool_specs},
    tool_executor::execute_oss_tool,
    utils::{actix::extract_session_key_from_req, get_tenant_id_from_request},
};

/// MCP protocol versions this endpoint can speak, newest first.
pub const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18"];

const PROTOCOL_VERSION_HEADER: &str = "mcp-protocol-version";
const TOOL_PROFILE_HEADER: &str = "x-parseable-tool-profile";
const CORE_TOOL_NAMES: [&str; 3] = ["list_datasets", "get_dataset_schema", "query_sql"];

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;

const INSTRUCTIONS: &str = "Parseable stores logs, metrics and traces in datasets. \
Start with list_datasets or discover_datasets, check fields with get_dataset_schema, \
and keep queries bounded with an explicit time range and a LIMIT. Action tools change \
alerts, alert targets and dashboards, and evaluate_alert can send real notifications: \
confirm with the user before calling them.";

/// A failure that stops a tool call before it runs.
#[derive(Debug)]
pub enum McpCallError {
    /// The caller is not authenticated. Answered with HTTP 401.
    Unauthorized(String),
}

/// Supplies the tools an MCP endpoint exposes and runs them.
#[allow(async_fn_in_trait)]
pub trait McpToolProvider {
    /// Tools as MCP `Tool` objects with `name`, `title`, `description`,
    /// `inputSchema` and `annotations`.
    fn tools() -> Vec<Value>;

    /// Runs one tool for the authenticated caller of `request`. Tool failures
    /// are returned as a result with `isError: true`, not as an `Err`.
    async fn call(
        request: &HttpRequest,
        name: &str,
        arguments: Value,
    ) -> Result<ToolCallResult, McpCallError>;
}

/// The OSS tool catalog, executed with the caller's RBAC permissions.
pub struct OssTools;

struct McpHttpConfig {
    trusted_origins: Vec<String>,
}

impl McpToolProvider for OssTools {
    fn tools() -> Vec<Value> {
        oss_tool_registry_json()
    }

    async fn call(
        request: &HttpRequest,
        name: &str,
        arguments: Value,
    ) -> Result<ToolCallResult, McpCallError> {
        let session_key = extract_session_key_from_req(request)
            .map_err(|error| McpCallError::Unauthorized(error.to_string()))?;
        if !Users.session_exists(&session_key) {
            return Err(McpCallError::Unauthorized(
                "Your session has expired or is no longer valid. Please re-authenticate to access this resource."
                    .to_owned(),
            ));
        }
        let Some(spec) = oss_tool_specs().into_iter().find(|tool| tool.name == name) else {
            return Ok(ToolCallResult::error(format!("unknown tool: {name}")));
        };
        if let Err(error) = spec.validate_arguments(&arguments) {
            return Ok(ToolCallResult::error(error));
        }
        let tenant_id = get_tenant_id_from_request(request);
        Ok(
            match execute_oss_tool(
                spec.name,
                &arguments,
                &session_key,
                &tenant_id,
                request.headers(),
            )
            .await
            {
                Ok(result) => ToolCallResult::success(result),
                Err(message) => ToolCallResult::error(message),
            },
        )
    }
}

/// The `/mcp` resource for a tool provider. POST requires the same `Query`
/// permission as the tool REST API; each tool call is then checked against
/// the caller's RBAC permissions for that tool.
pub fn resource<P: McpToolProvider + 'static>() -> Resource {
    let mut trusted_origins = cors_allowed_origins();
    if let Some(domain) = &PARSEABLE.options.domain_address {
        let configured = domain.origin().ascii_serialization();
        if configured != "null" {
            trusted_origins.push(configured);
        }
    }
    resource_with_origins::<P>(trusted_origins)
}

fn resource_with_origins<P: McpToolProvider + 'static>(trusted_origins: Vec<String>) -> Resource {
    web::resource("/mcp")
        .app_data(web::Data::new(McpHttpConfig { trusted_origins }))
        .route(web::post().to(post::<P>).authorize(Action::Query))
        .route(web::get().to(method_not_allowed))
        .route(web::delete().to(method_not_allowed))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ToolProfile {
    Core,
    Full,
}

impl ToolProfile {
    fn from_request(request: &HttpRequest) -> Result<Self, String> {
        match header_str(request, TOOL_PROFILE_HEADER).map(str::trim) {
            None | Some("") => Ok(Self::Full),
            Some(value) if value.eq_ignore_ascii_case("full") => Ok(Self::Full),
            Some(value) if value.eq_ignore_ascii_case("core") => Ok(Self::Core),
            Some(value) => Err(format!(
                "Invalid X-Parseable-Tool-Profile value \"{value}\". Expected \"core\" or \"full\"."
            )),
        }
    }

    fn allows(self, name: &str) -> bool {
        self == Self::Full || CORE_TOOL_NAMES.contains(&name)
    }
}

/// Handles one JSON-RPC message posted to `/mcp`.
pub async fn post<P: McpToolProvider>(request: HttpRequest, body: web::Bytes) -> HttpResponse {
    if !origin_allowed(&request) {
        return HttpResponse::Forbidden().json(error_body(
            Value::Null,
            INVALID_REQUEST,
            "Origin is not allowed for this MCP endpoint",
        ));
    }
    if let Some(version) = header_str(&request, PROTOCOL_VERSION_HEADER)
        && !SUPPORTED_PROTOCOL_VERSIONS.contains(&version)
    {
        return HttpResponse::BadRequest().json(error_body(
            Value::Null,
            INVALID_REQUEST,
            &format!("Unsupported MCP-Protocol-Version: {version}"),
        ));
    }
    let profile = match ToolProfile::from_request(&request) {
        Ok(profile) => profile,
        Err(message) => {
            return HttpResponse::BadRequest().json(error_body(
                Value::Null,
                INVALID_REQUEST,
                &message,
            ));
        }
    };
    let message = match serde_json::from_slice::<Value>(&body) {
        Ok(Value::Object(message)) => message,
        Ok(_) => {
            return HttpResponse::BadRequest().json(error_body(
                Value::Null,
                INVALID_REQUEST,
                "Expected one JSON-RPC message object; batches are not supported",
            ));
        }
        Err(error) => {
            return HttpResponse::BadRequest().json(error_body(
                Value::Null,
                PARSE_ERROR,
                &format!("Parse error: {error}"),
            ));
        }
    };

    if message.get("jsonrpc") != Some(&Value::String("2.0".to_owned())) {
        return invalid_request("Expected JSON-RPC version \"2.0\"");
    }
    let method = match message.get("method") {
        Some(Value::String(method)) => method.as_str(),
        Some(_) => return invalid_request("JSON-RPC method must be a string"),
        None if valid_response(&message) => return HttpResponse::Accepted().finish(),
        None => return invalid_request("Expected a JSON-RPC request, notification, or response"),
    };
    let id = message.get("id").cloned();
    if id.as_ref().is_some_and(|id| !valid_request_id(id)) {
        return invalid_request("JSON-RPC request id must be a string or integer");
    }
    let params = message
        .get("params")
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    if !params.is_object() {
        return id.map_or_else(
            || invalid_request("JSON-RPC notification params must be an object"),
            |id| error(id, INVALID_PARAMS, "JSON-RPC params must be an object"),
        );
    }
    let Some(id) = id else {
        return HttpResponse::Accepted().finish();
    };

    match method {
        "initialize" => match initialize_result(&params) {
            Ok(result) => ok(id, result),
            Err(message) => error(id, INVALID_PARAMS, message),
        },
        "ping" => ok(id, json!({})),
        "tools/list" => ok(id, json!({ "tools": tools_for::<P>(profile) })),
        "tools/call" => call_tool::<P>(&request, id, &params, profile).await,
        _ => error(id, METHOD_NOT_FOUND, &format!("Method not found: {method}")),
    }
}

async fn method_not_allowed() -> HttpResponse {
    HttpResponse::MethodNotAllowed()
        .insert_header((header::ALLOW, "POST"))
        .finish()
}

fn initialize_result(params: &Value) -> Result<Value, &'static str> {
    let requested = params
        .get("protocolVersion")
        .and_then(Value::as_str)
        .ok_or("initialize requires a string protocolVersion")?;
    if !params.get("capabilities").is_some_and(Value::is_object) {
        return Err("initialize requires an object capabilities field");
    }
    let client_info = params
        .get("clientInfo")
        .and_then(Value::as_object)
        .ok_or("initialize requires an object clientInfo field")?;
    if !client_info.get("name").is_some_and(Value::is_string)
        || !client_info.get("version").is_some_and(Value::is_string)
    {
        return Err("initialize clientInfo requires string name and version fields");
    }
    let version = Some(requested)
        .filter(|version| SUPPORTED_PROTOCOL_VERSIONS.contains(version))
        .unwrap_or(SUPPORTED_PROTOCOL_VERSIONS[0]);
    Ok(json!({
        "protocolVersion": version,
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": {
            "name": "parseable",
            "title": "Parseable",
            "version": env!("CARGO_PKG_VERSION"),
        },
        "instructions": INSTRUCTIONS,
    }))
}

fn tools_for<P: McpToolProvider>(profile: ToolProfile) -> Vec<Value> {
    P::tools()
        .into_iter()
        .filter(|tool| {
            tool["name"]
                .as_str()
                .is_some_and(|name| profile.allows(name))
        })
        .collect()
}

async fn call_tool<P: McpToolProvider>(
    request: &HttpRequest,
    id: Value,
    params: &Value,
    profile: ToolProfile,
) -> HttpResponse {
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return error(id, INVALID_PARAMS, "tools/call requires a tool name");
    };
    let known = tools_for::<P>(profile)
        .iter()
        .any(|tool| tool["name"].as_str() == Some(name));
    if !known {
        return error(id, INVALID_PARAMS, &format!("Unknown tool: {name}"));
    }
    let arguments = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    if !arguments.is_object() {
        return error(id, INVALID_PARAMS, "Tool arguments must be a JSON object");
    }
    match P::call(request, name, arguments).await {
        Ok(result) => ok(
            id,
            serde_json::to_value(result).expect("tool call result is JSON serializable"),
        ),
        Err(McpCallError::Unauthorized(message)) => {
            HttpResponse::Unauthorized().json(error_body(id, INVALID_REQUEST, &message))
        }
    }
}

/// Browsers send `Origin`; only explicitly configured origins are trusted.
/// Comparing it with `Host` is insufficient because DNS rebinding controls
/// both values. Non-browser clients send no `Origin` and are allowed.
fn origin_allowed(request: &HttpRequest) -> bool {
    let Some(origin) = header_str(request, "origin") else {
        return true;
    };
    request.app_data::<web::Data<McpHttpConfig>>().map_or(
        origin == PARSEABLE_CDN_ORIGIN,
        |config| {
            config
                .trusted_origins
                .iter()
                .any(|allowed| allowed == origin)
        },
    )
}

fn header_str<'a>(request: &'a HttpRequest, name: &str) -> Option<&'a str> {
    request
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
}

fn ok(id: Value, result: Value) -> HttpResponse {
    HttpResponse::Ok().json(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
}

fn error(id: Value, code: i64, message: &str) -> HttpResponse {
    HttpResponse::Ok().json(error_body(id, code, message))
}

fn error_body(id: Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

fn invalid_request(message: &str) -> HttpResponse {
    HttpResponse::BadRequest().json(error_body(Value::Null, INVALID_REQUEST, message))
}

fn valid_request_id(id: &Value) -> bool {
    id.is_string() || id.as_i64().is_some() || id.as_u64().is_some()
}

fn valid_response(message: &Map<String, Value>) -> bool {
    message.get("id").is_some_and(valid_request_id)
        && (message.contains_key("result") ^ message.contains_key("error"))
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use actix_web::{App, cookie::Cookie, http::StatusCode, test, web};
    use chrono::TimeDelta;
    use serde_json::{Value, json};
    use ulid::Ulid;

    use super::{
        INVALID_PARAMS, McpCallError, McpToolProvider, OssTools, SUPPORTED_PROTOCOL_VERSIONS,
        method_not_allowed, post, resource_with_origins,
    };
    use crate::{
        rbac::{
            GLOBAL_QUERIER_ROLE, Users,
            map::{ROLES, SESSIONS, SessionKey, USER_GROUPS, USERS},
            user::User,
        },
        tool_catalog::ToolCallResult,
    };

    struct FakeTools;

    impl McpToolProvider for FakeTools {
        fn tools() -> Vec<Value> {
            vec![
                json!({
                    "name": "list_datasets",
                    "inputSchema": { "type": "object" },
                    "annotations": { "readOnlyHint": true },
                }),
                json!({
                    "name": "delete_alert",
                    "inputSchema": { "type": "object" },
                    "annotations": { "readOnlyHint": false, "destructiveHint": true },
                }),
            ]
        }

        async fn call(
            _request: &actix_web::HttpRequest,
            name: &str,
            arguments: Value,
        ) -> Result<ToolCallResult, McpCallError> {
            if name == "delete_alert" {
                return Err(McpCallError::Unauthorized("session expired".to_owned()));
            }
            Ok(ToolCallResult::success(
                json!({ "tool": name, "arguments": arguments }),
            ))
        }
    }

    macro_rules! app {
        () => {
            test::init_service(
                App::new()
                    .route("/mcp", web::post().to(post::<FakeTools>))
                    .route("/mcp", web::get().to(method_not_allowed)),
            )
            .await
        };
    }

    fn rpc(id: u64, method: &str, params: Value) -> Value {
        json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params })
    }

    fn initialize(id: u64, protocol_version: &str) -> Value {
        rpc(
            id,
            "initialize",
            json!({
                "protocolVersion": protocol_version,
                "capabilities": {},
                "clientInfo": { "name": "test-client", "version": "1.0.0" },
            }),
        )
    }

    #[actix_web::test]
    async fn initialize_negotiates_protocol_version() {
        let app = app!();
        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .set_json(initialize(1, "2025-06-18"))
                .to_request(),
        )
        .await;
        assert_eq!(response["id"], 1);
        assert_eq!(response["result"]["protocolVersion"], "2025-06-18");
        assert_eq!(response["result"]["serverInfo"]["name"], "parseable");
        assert_eq!(
            response["result"]["capabilities"]["tools"]["listChanged"],
            false
        );

        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .set_json(initialize(2, "1999-01-01"))
                .to_request(),
        )
        .await;
        assert_eq!(
            response["result"]["protocolVersion"],
            SUPPORTED_PROTOCOL_VERSIONS[0]
        );

        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .set_json(initialize(3, "2025-03-26"))
                .to_request(),
        )
        .await;
        assert_eq!(
            response["result"]["protocolVersion"],
            SUPPORTED_PROTOCOL_VERSIONS[0]
        );
    }

    #[actix_web::test]
    async fn notifications_are_accepted_without_a_body() {
        let app = app!();
        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .set_json(json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
    }

    #[actix_web::test]
    async fn tools_list_returns_annotated_tools_and_honours_core_profile() {
        let app = app!();
        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .set_json(rpc(3, "tools/list", json!({})))
                .to_request(),
        )
        .await;
        let tools = response["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 2);
        assert!(
            tools[1]["annotations"]["destructiveHint"]
                .as_bool()
                .unwrap()
        );

        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .insert_header(("x-parseable-tool-profile", "core"))
                .set_json(rpc(4, "tools/list", json!({})))
                .to_request(),
        )
        .await;
        let names = response["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(names, ["list_datasets"]);
    }

    #[actix_web::test]
    async fn tools_call_runs_known_tools_and_rejects_unknown_ones() {
        let app = app!();
        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .set_json(rpc(
                    5,
                    "tools/call",
                    json!({ "name": "list_datasets", "arguments": { "limit": 5 } }),
                ))
                .to_request(),
        )
        .await;
        assert!(!response["result"]["isError"].as_bool().unwrap());
        assert_eq!(
            response["result"]["structuredContent"]["result"]["arguments"]["limit"],
            5
        );

        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .set_json(rpc(6, "tools/call", json!({ "name": "drop_everything" })))
                .to_request(),
        )
        .await;
        assert_eq!(response["error"]["code"], -32602);

        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .insert_header(("x-parseable-tool-profile", "core"))
                .set_json(rpc(7, "tools/call", json!({ "name": "delete_alert" })))
                .to_request(),
        )
        .await;
        assert_eq!(response["error"]["code"], -32602);
    }

    #[actix_web::test]
    async fn unauthenticated_tool_calls_return_401() {
        let app = app!();
        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .set_json(rpc(8, "tools/call", json!({ "name": "delete_alert" })))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[actix_web::test]
    async fn production_resource_enforces_route_and_tool_permissions() {
        ROLES.get_or_init(|| parking_lot::RwLock::new(crate::rbac::map::Roles::default()));
        USERS.get_or_init(|| parking_lot::RwLock::new(crate::rbac::map::Users::default()));
        SESSIONS.get_or_init(|| parking_lot::RwLock::new(crate::rbac::map::Sessions::default()));
        USER_GROUPS
            .get_or_init(|| parking_lot::RwLock::new(crate::rbac::map::UserGroups::default()));

        let app =
            test::init_service(App::new().service(resource_with_origins::<OssTools>(Vec::new())))
                .await;
        let missing_credentials = test::try_call_service(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .set_json(rpc(20, "tools/list", json!({})))
                .to_request(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            missing_credentials.as_response_error().status_code(),
            StatusCode::UNAUTHORIZED
        );

        let username = format!("mcp-query-test-{}", Ulid::new());
        let tenant = format!("mcp-query-test-{}", Ulid::new());
        let (mut user, _) = User::new_basic(username, Some(tenant), false);
        user.roles = HashSet::from([GLOBAL_QUERIER_ROLE.to_owned()]);
        Users.put_user(user.clone());
        let session_id = Ulid::new();
        Users.new_session(
            &user,
            SessionKey::SessionId(session_id),
            TimeDelta::hours(1),
        );

        let permitted: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .cookie(Cookie::new("session", session_id.to_string()))
                .set_json(rpc(21, "tools/list", json!({})))
                .to_request(),
        )
        .await;
        assert!(permitted["result"]["tools"].is_array());

        let denied: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .cookie(Cookie::new("session", session_id.to_string()))
                .set_json(rpc(
                    22,
                    "tools/call",
                    json!({ "name": "create_alert", "arguments": { "spec": {} } }),
                ))
                .to_request(),
        )
        .await;
        assert!(denied["result"]["isError"].as_bool().unwrap());
        assert!(
            denied["result"]["content"][0]["text"]
                .as_str()
                .is_some_and(|message| message.contains("not authorized to perform PutAlert"))
        );
    }

    #[actix_web::test]
    async fn protocol_errors_use_json_rpc_codes() {
        let app = app!();
        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .set_json(rpc(9, "resources/list", json!({})))
                .to_request(),
        )
        .await;
        assert_eq!(response["error"]["code"], -32601);

        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .insert_header(("content-type", "application/json"))
                .set_payload("{not json")
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .set_json(json!([rpc(10, "ping", json!({}))]))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[actix_web::test]
    async fn rejects_invalid_json_rpc_envelopes_and_initialize_params() {
        let app = app!();
        for body in [
            json!({}),
            json!({ "jsonrpc": "1.0", "id": 1, "method": "ping" }),
            json!({ "jsonrpc": "2.0", "id": null, "method": "ping" }),
            json!({ "jsonrpc": "2.0", "id": 1 }),
        ] {
            let response = test::call_service(
                &app,
                test::TestRequest::post()
                    .uri("/mcp")
                    .set_json(body)
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }

        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .set_json(rpc(
                    12,
                    "initialize",
                    json!({ "protocolVersion": "2025-11-25" }),
                ))
                .to_request(),
        )
        .await;
        assert_eq!(response["error"]["code"], INVALID_PARAMS);
    }

    #[actix_web::test]
    async fn rejects_unsupported_protocol_header_and_bad_profile() {
        let app = app!();
        for (name, value) in [
            ("mcp-protocol-version", "1999-01-01"),
            ("mcp-protocol-version", "2025-03-26"),
            ("x-parseable-tool-profile", "minimal"),
        ] {
            let response = test::call_service(
                &app,
                test::TestRequest::post()
                    .uri("/mcp")
                    .insert_header((name, value))
                    .set_json(rpc(11, "ping", json!({})))
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{name}");
        }
    }

    #[actix_web::test]
    async fn checks_origin_and_rejects_get() {
        let app = app!();
        let foreign = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .insert_header(("host", "parseable.example.com"))
                .insert_header(("origin", "https://evil.example.com"))
                .set_json(rpc(12, "ping", json!({})))
                .to_request(),
        )
        .await;
        assert_eq!(foreign.status(), StatusCode::FORBIDDEN);

        let allowed = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .insert_header(("host", "parseable.example.com"))
                .insert_header(("origin", "https://cdn.parseable.com"))
                .set_json(rpc(13, "ping", json!({})))
                .to_request(),
        )
        .await;
        assert_eq!(allowed.status(), StatusCode::OK);

        let rebound = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/mcp")
                .insert_header(("host", "evil.example.com"))
                .insert_header(("origin", "https://evil.example.com"))
                .set_json(rpc(14, "ping", json!({})))
                .to_request(),
        )
        .await;
        assert_eq!(rebound.status(), StatusCode::FORBIDDEN);

        let get = test::call_service(&app, test::TestRequest::get().uri("/mcp").to_request()).await;
        assert_eq!(get.status(), StatusCode::METHOD_NOT_ALLOWED);
    }

    #[actix_web::test]
    async fn oss_provider_exposes_the_annotated_oss_catalog() {
        let tools = OssTools::tools();
        assert_eq!(tools.len(), 50);
        assert!(
            tools
                .iter()
                .all(|tool| tool["annotations"]["readOnlyHint"].is_boolean())
        );
    }
}
