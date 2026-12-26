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

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};

use actix_web::http::StatusCode;
use actix_web::{
    HttpRequest, HttpResponse,
    cookie::{Cookie, SameSite, time},
    http::header::ContentType,
    web,
};

/// When set to true, cookies use SameSite::None + Secure (required for Clerk OAuth).
/// Enterprise sets this when P_CLERK_SECRET is configured.
static COOKIE_REQUIRE_CROSS_SITE: AtomicBool = AtomicBool::new(false);

pub fn set_cookie_cross_site(enabled: bool) {
    COOKIE_REQUIRE_CROSS_SITE.store(enabled, Ordering::Relaxed);
}
use chrono::{Duration, TimeDelta};
use openid::Bearer;
use serde::Deserialize;
use ulid::Ulid;
use url::Url;

use crate::handlers::http::modal::utils::rbac_utils::{get_metadata, put_metadata};
use crate::{
    handlers::{
        COOKIE_AGE_DAYS, SESSION_COOKIE_NAME, USER_COOKIE_NAME, USER_ID_COOKIE_NAME,
        http::{
            cluster::sync_user_creation,
            modal::{OIDC_CLIENT, OIDC_PENDING},
        },
    },
    oauth::OAuthSession,
    parseable::{DEFAULT_TENANT, PARSEABLE},
    rbac::{
        self, EXPIRY_DURATION, Users,
        map::{DEFAULT_ROLE, SessionKey},
        role::model::Role,
        user::{self, GroupUser, User, UserType},
    },
    storage::ObjectStorageError,
    utils::{
        actix::extract_session_key_from_req, get_tenant_id_from_key, get_tenant_id_from_request,
    },
};

/// Struct representing query params returned from oidc provider
#[derive(Deserialize, Debug)]
pub struct Login {
    pub code: String,
    pub state: Option<String>,
}

/// Struct representing query param when visiting /login
/// Caller can set the state for code auth flow and this is
/// at the end used as target for redirect
#[derive(Deserialize, Debug)]
pub struct RedirectAfterLogin {
    pub redirect: Url,
}

pub async fn login(
    req: HttpRequest,
    query: web::Query<RedirectAfterLogin>,
) -> Result<HttpResponse, OIDCError> {
    let conn = req.connection_info().clone();
    let base_url = format!("{}://{}/", conn.scheme(), conn.host());
    if !is_valid_redirect_url(&base_url, query.redirect.as_str()) {
        return Err(OIDCError::BadRequest(
            "Bad Request, Invalid Redirect URL!".to_string(),
        ));
    }

    // Read the pending flag before the client. `set_oidc_client` installs the client before clearing the flag
    // (release/acquire), so a request that sees "not pending" and no client really has no OIDC configured, and one
    // racing with recovery sees either the installed client or "pending", never a false "not configured".
    let oidc_pending = OIDC_PENDING.load(Ordering::Acquire);
    let oidc_client = OIDC_CLIENT.get();

    let session_key = extract_session_key_from_req(&req).ok();
    let (session_key, oidc_client) = match (session_key, oidc_client) {
        (None, None) if oidc_pending => {
            return Err(OIDCError::ProviderUnavailable);
        }
        (None, None) => return Ok(redirect_no_oauth_setup(query.redirect.clone())),
        (None, Some(client)) => {
            let redirect = query.into_inner().redirect.to_string();

            let scope = PARSEABLE.options.scope.to_string();
            let mut auth_url: String = client.read().await.auth_url(&scope, Some(redirect)).into();

            if let Some(query_params) = PARSEABLE.options.oidc_query_params.as_ref() {
                if !query_params.starts_with('&') {
                    auth_url = format!("{auth_url}&{query_params}");
                } else {
                    auth_url.push_str(query_params.as_str());
                }
            }
            return Ok(HttpResponse::TemporaryRedirect()
                .insert_header((actix_web::http::header::LOCATION, auth_url))
                .finish());
        }
        (Some(session_key), client) => (session_key, client),
    };
    // if control flow is here then it is most likely basic auth
    // try authorize
    match Users.authorize(session_key.clone(), rbac::role::Action::Login, None, None) {
        rbac::Response::Authorized => (),
        rbac::Response::UnAuthorized
        | rbac::Response::ReloadRequired
        | rbac::Response::Suspended(_) => {
            return Err(OIDCError::Unauthorized);
        }
    }
    let tenant_id = get_tenant_id_from_key(&session_key);
    match session_key {
        // We can exchange basic auth for session cookie
        SessionKey::BasicAuth { username, password } => match Users.get_user(&username, &tenant_id)
        {
            Some(
                ref user @ User {
                    ty: UserType::Native(ref basic),
                    ..
                },
            ) if basic.verify_password(&password) => {
                let user_cookie = cookie_username(&username);
                let user_id_cookie = cookie_userid(&username);
                let session_cookie = exchange_basic_for_cookie(
                    user,
                    SessionKey::BasicAuth { username, password },
                    EXPIRY_DURATION,
                );

                Ok(redirect_to_client(
                    query.redirect.as_str(),
                    [user_cookie, user_id_cookie, session_cookie],
                ))
            }
            _ => Err(OIDCError::BadRequest("Bad Request".to_string())),
        },
        // if it's a valid active session, just redirect back
        key @ SessionKey::SessionId(_) => {
            let resp = if Users.session_exists(&key) {
                redirect_to_client(query.redirect.as_str(), None)
            } else {
                Users.remove_session(&key);
                if let Some(oidc_client) = oidc_client {
                    let redirect = query.into_inner().redirect.to_string();
                    let scope = PARSEABLE.options.scope.to_string();
                    let mut auth_url: String = oidc_client
                        .read()
                        .await
                        .auth_url(&scope, Some(redirect))
                        .into();
                    if let Some(query_params) = PARSEABLE.options.oidc_query_params.as_ref() {
                        if !query_params.starts_with('&') {
                            auth_url = format!("{auth_url}&{query_params}");
                        } else {
                            auth_url.push_str(query_params.as_str());
                        }
                    }
                    HttpResponse::TemporaryRedirect()
                        .insert_header((actix_web::http::header::LOCATION, auth_url))
                        .finish()
                } else {
                    redirect_to_client(query.redirect.as_str(), None)
                }
            };
            Ok(resp)
        }
    }
}

pub async fn logout(
    req: HttpRequest,
    query: web::Query<RedirectAfterLogin>,
) -> Result<HttpResponse, OIDCError> {
    let oidc_client = OIDC_CLIENT.get();
    let conn = req.connection_info().clone();
    let base_url = format!("{}://{}/", conn.scheme(), conn.host());

    if !is_valid_redirect_url(&base_url, query.redirect.as_str()) {
        return Err(OIDCError::BadRequest(
            "Bad Request, Invalid Redirect URL!".to_string(),
        ));
    }

    let Some(session) = extract_session_key_from_req(&req).ok() else {
        return Ok(redirect_to_client(query.redirect.as_str(), None));
    };
    let tenant_id = get_tenant_id_from_key(&session);
    let user = Users.remove_session(&session);
    let logout_endpoint = if let Some(client) = oidc_client {
        client.read().await.logout_url()
    } else {
        None
    };

    match (user, logout_endpoint) {
        (Some(username), Some(logout_endpoint))
            if Users.is_oauth(&username, &tenant_id).unwrap_or_default() =>
        {
            Ok(redirect_to_oidc_logout(logout_endpoint, &query.redirect))
        }
        _ => Ok(redirect_to_client(query.redirect.as_str(), None)),
    }
}

/// Handler for code callback
/// User should be redirected to page they were trying to access with cookie
pub async fn reply_login(
    req: HttpRequest,
    login_query: web::Query<Login>,
) -> Result<HttpResponse, OIDCError> {
    let oidc_client = OIDC_CLIENT.get().ok_or(OIDCError::Unauthorized)?;
    let tenant_id = get_tenant_id_from_request(&req);

    let session = oidc_client
        .write()
        .await
        .exchange_code(&login_query.code)
        .await
        .map_err(|e| {
            tracing::error!("reply_login exchange_code failed: {e}");
            OIDCError::Unauthorized
        })?;

    let (username, user_id, user_info) = extract_identity(&session)?;
    let metadata = get_metadata(&tenant_id).await?;
    let existing_user = find_existing_user(&user_info, tenant_id.clone());
    let default_role = DEFAULT_ROLE
        .read()
        .get(tenant_id.as_deref().unwrap_or(DEFAULT_TENANT))
        .and_then(|r| r.clone())
        .map(|r| HashSet::from([r]))
        .unwrap_or_default();
    let final_roles = resolve_roles(
        &session.claims.groups,
        &metadata.roles,
        &metadata.users,
        &user_info,
        existing_user.as_ref(),
        default_role,
        PARSEABLE.options.oidc_sync_roles,
    );

    let expires_in = bearer_expiry(&session.bearer);
    let user = match (existing_user, final_roles) {
        (Some(user), roles) => {
            update_user_if_changed(user, roles, user_info, session.bearer).await?
        }
        (None, roles) => {
            put_user(
                &user_id,
                roles,
                user_info,
                session.bearer,
                tenant_id.clone(),
            )
            .await?
        }
    };

    if !PARSEABLE.options.is_multi_tenant() {
        let roles = Some(user.roles.clone());
        if let Err(e) = sync_user_creation(
            &req,
            user.clone(),
            &roles,
            &tenant_id,
            &PARSEABLE.options.username,
        )
        .await
        {
            tracing::error!("Failed to sync OAuth user with roles to cluster nodes: {e}");
        }
    }

    let id = Ulid::new();
    Users.new_session(&user, SessionKey::SessionId(id), expires_in);

    let cookies = [
        cookie_session(id),
        cookie_username(&username),
        cookie_userid(&user_id),
    ];

    Ok(build_login_response(
        &req,
        &login_query,
        cookies,
        id,
        &username,
        &user_id,
    ))
}

/// Extract username, user_id, and UserInfo from the OAuth session.
fn extract_identity(session: &OAuthSession) -> Result<(String, String, user::UserInfo), OIDCError> {
    let user_info = &session.userinfo;
    let username = user_info
        .name
        .clone()
        .or_else(|| user_info.email.clone())
        .or_else(|| user_info.sub.clone())
        .ok_or_else(|| {
            tracing::error!(
                "OAuth provider did not return a usable identifier (name, email or sub)"
            );
            OIDCError::Unauthorized
        })?;
    let user_id = user_info.sub.clone().ok_or_else(|| {
        tracing::error!("OAuth provider did not return a sub");
        OIDCError::Unauthorized
    })?;
    Ok((username, user_id, user_info.clone().into()))
}

/// Determine the final set of roles for the user.
///
/// With `sync_with_provider` (`P_OIDC_SYNC_ROLES`) the provider's groups are the only source of roles besides the
/// default role, so the native-account fallback below is skipped: otherwise removing a user's last group would
/// hand the removed role straight back through a native account with the same email.
///
/// It reads no global state (the caller passes the defined roles, the users and the tenant's default role), so it
/// can be unit-tested.
fn resolve_roles(
    groups: &HashSet<String>,
    defined_roles: &HashMap<String, Role>,
    users: &[User],
    user_info: &user::UserInfo,
    existing_user: Option<&User>,
    default_role: HashSet<String>,
    sync_with_provider: bool,
) -> HashSet<String> {
    let valid_oidc_roles: HashSet<String> = defined_roles
        .keys()
        .filter(|role_name| groups.contains(*role_name))
        .cloned()
        .collect();

    let mut roles = merge_oidc_roles(
        existing_user.map(|user| &user.roles),
        valid_oidc_roles,
        sync_with_provider,
    );

    if roles.is_empty() {
        roles = default_role;
    }

    // Inherit roles from a native user with the same email (e.g. tenant owner via OAuth)
    if roles.is_empty()
        && !sync_with_provider
        && let Some(email) = &user_info.email
        && let Some(native) = users.iter().find(|u| {
            matches!(u.ty, UserType::Native(_))
                && u.userid() == email.as_str()
                && !u.roles.is_empty()
        })
    {
        roles.clone_from(&native.roles);
    }

    roles
}

/// Combines the roles a returning user already has with the roles their provider groups grant.
///
/// By default roles accumulate: group roles are added and roles assigned inside Parseable are kept, which also
/// means removing a user from a group in the provider does not take the role away. With `P_OIDC_SYNC_ROLES` the
/// provider is authoritative and the user's roles become exactly the group roles at every login. An empty result
/// falls back to the default role in the caller.
fn merge_oidc_roles(
    existing: Option<&HashSet<String>>,
    group_roles: HashSet<String>,
    sync_with_provider: bool,
) -> HashSet<String> {
    match existing {
        Some(current) if !sync_with_provider => {
            let mut roles = current.clone();
            roles.extend(group_roles);
            roles
        }
        _ => group_roles,
    }
}

/// Compute session expiry from the bearer token.
fn bearer_expiry(bearer: &Bearer) -> TimeDelta {
    match bearer.expires_in.as_ref() {
        Some(&exp) if exp <= u32::MAX.into() => Duration::seconds(i64::from(exp as u32)),
        _ => EXPIRY_DURATION,
    }
}

/// Build the HTTP response for the login callback (XHR JSON or redirect).
fn build_login_response(
    req: &HttpRequest,
    login_query: &web::Query<Login>,
    cookies: [Cookie<'static>; 3],
    session_id: Ulid,
    username: &str,
    user_id: &str,
) -> HttpResponse {
    let is_xhr = req.headers().contains_key("x-p-tenant")
        || req
            .headers()
            .get("accept")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("application/json"));

    if is_xhr {
        let mut response = HttpResponse::Ok();
        for cookie in cookies {
            response.cookie(cookie);
        }
        response.json(serde_json::json!({
            "session": session_id.to_string(),
            "username": username,
            "user_id": user_id,
        }))
    } else {
        let redirect_url = login_query
            .state
            .clone()
            .unwrap_or_else(|| PARSEABLE.options.address.to_string());

        redirect_to_client(&redirect_url, cookies)
    }
}

fn find_existing_user(user_info: &user::UserInfo, tenant_id: Option<String>) -> Option<User> {
    if let Some(sub) = &user_info.sub
        && let Some(user) = Users.get_user(sub, &tenant_id)
        && matches!(user.ty, UserType::OAuth(_))
    {
        return Some(user);
    }

    if let Some(name) = &user_info.name
        && let Some(user) = Users.get_user(name, &tenant_id)
        && matches!(user.ty, UserType::OAuth(_))
    {
        return Some(user);
    }

    if let Some(email) = &user_info.email
        && let Some(user) = Users.get_user(email, &tenant_id)
        && matches!(user.ty, UserType::OAuth(_))
    {
        return Some(user);
    }

    None
}

fn exchange_basic_for_cookie(
    user: &User,
    key: SessionKey,
    expires_in: TimeDelta,
) -> Cookie<'static> {
    let id = Ulid::new();
    Users.remove_session(&key);
    Users.new_session(user, SessionKey::SessionId(id), expires_in);
    cookie_session(id)
}

fn redirect_to_oidc_logout(mut logout_endpoint: Url, redirect: &Url) -> HttpResponse {
    logout_endpoint.set_query(Some(&format!("post_logout_redirect_uri={redirect}")));
    HttpResponse::TemporaryRedirect()
        .insert_header((actix_web::http::header::CACHE_CONTROL, "no-store"))
        .insert_header((
            actix_web::http::header::LOCATION,
            logout_endpoint.to_string(),
        ))
        .finish()
}

pub fn redirect_to_client(
    url: &str,
    cookies: impl IntoIterator<Item = Cookie<'static>>,
) -> HttpResponse {
    let mut response = HttpResponse::MovedPermanently();
    response.insert_header((actix_web::http::header::LOCATION, url));
    for cookie in cookies {
        response.cookie(cookie);
    }
    response.insert_header((actix_web::http::header::CACHE_CONTROL, "no-store"));

    response.finish()
}

fn redirect_no_oauth_setup(mut url: Url) -> HttpResponse {
    url.set_path("oidc-not-configured");
    let mut response = HttpResponse::MovedPermanently();
    response.insert_header((actix_web::http::header::LOCATION, url.as_str()));
    response.insert_header((actix_web::http::header::CACHE_CONTROL, "no-store"));
    response.finish()
}

fn build_cookie(name: &str, value: String) -> Cookie<'static> {
    let mut cookie = Cookie::build(name.to_string(), value)
        .max_age(time::Duration::days(COOKIE_AGE_DAYS as i64))
        .path("/".to_string());

    if COOKIE_REQUIRE_CROSS_SITE.load(Ordering::Relaxed) {
        cookie = cookie.same_site(SameSite::None).secure(true);
    } else {
        cookie = cookie.same_site(SameSite::Lax);
    }

    cookie.finish()
}

pub fn cookie_session(id: Ulid) -> Cookie<'static> {
    build_cookie(SESSION_COOKIE_NAME, id.to_string())
}

pub fn cookie_username(username: &str) -> Cookie<'static> {
    build_cookie(USER_COOKIE_NAME, username.to_string())
}

pub fn cookie_userid(user_id: &str) -> Cookie<'static> {
    build_cookie(USER_ID_COOKIE_NAME, user_id.to_string())
}

// put new user in metadata if does not exit
// update local cache
pub async fn put_user(
    userid: &str,
    group: HashSet<String>,
    user_info: user::UserInfo,
    bearer: Bearer,
    tenant: Option<String>,
) -> Result<User, ObjectStorageError> {
    // If the userid matches the super admin (P_USERNAME), return the existing
    // Native user as-is. This prevents overwriting the super admin with an
    // OAuth user while still allowing OAuth login to create a session.
    if userid == PARSEABLE.options.username
        && let Some(user) = Users.get_user(userid, &tenant)
    {
        return Ok(user);
    }

    let mut metadata = get_metadata(&tenant).await?;

    let mut user = metadata
        .users
        .iter()
        .find(|user| user.userid() == userid)
        .cloned()
        .unwrap_or_else(|| {
            let user = User::new_oauth(
                userid.to_owned(),
                group,
                user_info,
                None,
                tenant.clone(),
                false,
            );
            metadata.users.push(user.clone());
            user
        });

    put_metadata(&metadata, &tenant).await?;

    // modify before storing
    if let user::UserType::OAuth(oauth) = &mut user.ty {
        oauth.bearer = Some(bearer);
    }
    Users.put_user(user.clone());
    Ok(user)
}

pub async fn update_user_if_changed(
    mut user: User,
    group: HashSet<String>,
    user_info: user::UserInfo,
    bearer: Bearer,
) -> Result<User, ObjectStorageError> {
    // Store the old username before modifying the user object
    let old_username = user.userid().to_string();
    let User { ty, roles, .. } = &mut user;
    let UserType::OAuth(oauth_user) = ty else {
        unreachable!()
    };

    // Check if userid needs migration to sub (even if nothing else changed)
    let needs_userid_migration = if let Some(ref sub) = user_info.sub {
        oauth_user.userid != *sub
    } else {
        false
    };

    // update user only if roles, userinfo has changed, or userid needs migration, or bearer is updated
    if roles == &group
        && oauth_user.user_info == user_info
        && !needs_userid_migration
        && oauth_user.bearer.as_ref() == Some(&bearer)
    {
        return Ok(user);
    }

    oauth_user.user_info.clone_from(&user_info);
    *roles = group;

    // Update userid to use sub if available (migration from name-based to sub-based identification)
    if let Some(ref sub) = user_info.sub {
        oauth_user.userid.clone_from(sub);
    }

    let mut metadata = get_metadata(&user.tenant).await?;

    // Find the user entry using the old username (before migration)
    if let Some(entry) = metadata
        .users
        .iter_mut()
        .find(|x| x.userid() == old_username)
    {
        entry.clone_from(&user);
        // migrate user references inside user groups
        for group in metadata.user_groups.iter_mut() {
            group.users.retain(|u| u.userid() != old_username);
            group.users.insert(GroupUser::from_user(&user));
        }
    }
    put_metadata(&metadata, &user.tenant).await?;
    Users.delete_user(&old_username, &user.tenant);
    // update oauth bearer
    if let user::UserType::OAuth(oauth) = &mut user.ty {
        oauth.bearer = Some(bearer);
    }
    Users.put_user(user.clone());
    Ok(user)
}

#[derive(Debug, thiserror::Error)]
pub enum OIDCError {
    #[error("Failed to connect to storage: {0}")]
    ObjectStorageError(#[from] ObjectStorageError),
    #[error("{0}")]
    Serde(#[from] serde_json::Error),
    #[error("{0}")]
    BadRequest(String),
    #[error("Unauthorized")]
    Unauthorized,
    #[error("The OIDC provider is not reachable yet; try again shortly")]
    ProviderUnavailable,
}

impl actix_web::ResponseError for OIDCError {
    fn status_code(&self) -> StatusCode {
        match self {
            Self::ObjectStorageError(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::Serde(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::ProviderUnavailable => StatusCode::SERVICE_UNAVAILABLE,
        }
    }

    fn error_response(&self) -> actix_web::HttpResponse<actix_web::body::BoxBody> {
        actix_web::HttpResponse::build(self.status_code())
            .insert_header(ContentType::plaintext())
            .body(self.to_string())
    }
}

fn is_valid_redirect_url(base_url: &str, redirect_url: &str) -> bool {
    let Ok(redirect_url) = Url::parse(redirect_url) else {
        return false;
    };

    let redirect_origin = redirect_url.origin();

    if PARSEABLE
        .options
        .allow_origins
        .iter()
        .any(|url| url.origin() == redirect_origin)
    {
        return true;
    }

    Url::parse(base_url)
        .map(|url| url.origin() == redirect_origin)
        .unwrap_or(false)
}

#[cfg(test)]
mod merge_oidc_roles_tests {
    use std::collections::{HashMap, HashSet};

    use super::{merge_oidc_roles, resolve_roles};
    use crate::rbac::{
        role::model::{DefaultPrivilege, Role},
        user::{self, User},
    };

    /// Roles `group-role` and `native-role`, and a native user `alice@example.com` holding `native-role`.
    fn roles_and_native_alice() -> (HashMap<String, Role>, Vec<User>) {
        let roles = ["group-role", "native-role"]
            .into_iter()
            .map(|role| {
                (
                    role.to_string(),
                    Role::create_user_role(vec![DefaultPrivilege::Reader {
                        resource: None,
                        rls_policy_id: None,
                    }]),
                )
            })
            .collect();
        let (mut native, _password) = User::new_basic("alice@example.com".to_string(), None, false);
        native.roles = set(&["native-role"]);
        (roles, vec![native])
    }

    fn alice() -> user::UserInfo {
        user::UserInfo {
            email: Some("alice@example.com".to_string()),
            ..Default::default()
        }
    }

    #[test]
    fn with_sync_removing_the_last_group_does_not_restore_roles_from_a_native_account() {
        let (defined_roles, users) = roles_and_native_alice();
        let (mut returning, _password) = User::new_basic("alice-oauth".to_string(), None, false);
        returning.roles = set(&["group-role"]);

        let roles = resolve_roles(
            &HashSet::new(),
            &defined_roles,
            &users,
            &alice(),
            Some(&returning),
            HashSet::new(),
            true,
        );

        assert!(roles.is_empty(), "got {roles:?}");
    }

    #[test]
    fn without_sync_a_user_with_no_roles_still_inherits_from_the_native_account() {
        let (defined_roles, users) = roles_and_native_alice();

        let roles = resolve_roles(
            &HashSet::new(),
            &defined_roles,
            &users,
            &alice(),
            None,
            HashSet::new(),
            false,
        );

        assert_eq!(roles, set(&["native-role"]));
    }

    #[test]
    fn with_sync_group_roles_replace_existing_roles_end_to_end() {
        let (defined_roles, users) = roles_and_native_alice();
        let (mut returning, _password) = User::new_basic("alice-oauth".to_string(), None, false);
        returning.roles = set(&["native-role", "group-role"]);

        let roles = resolve_roles(
            &set(&["group-role", "unknown-group"]),
            &defined_roles,
            &users,
            &alice(),
            Some(&returning),
            HashSet::new(),
            true,
        );

        assert_eq!(roles, set(&["group-role"]));
    }

    #[test]
    fn with_sync_and_no_groups_the_default_role_still_applies() {
        let (defined_roles, users) = roles_and_native_alice();
        let (mut returning, _password) = User::new_basic("alice-oauth".to_string(), None, false);
        returning.roles = set(&["group-role"]);

        let roles = resolve_roles(
            &HashSet::new(),
            &defined_roles,
            &users,
            &alice(),
            Some(&returning),
            set(&["default-role"]),
            true,
        );

        assert_eq!(roles, set(&["default-role"]));
    }

    fn set(roles: &[&str]) -> HashSet<String> {
        roles.iter().map(|r| r.to_string()).collect()
    }

    #[test]
    fn new_user_gets_exactly_the_group_roles() {
        assert_eq!(
            merge_oidc_roles(None, set(&["reader"]), false),
            set(&["reader"])
        );
        assert_eq!(
            merge_oidc_roles(None, set(&["reader"]), true),
            set(&["reader"])
        );
    }

    #[test]
    fn by_default_existing_roles_are_kept_and_group_roles_added() {
        let current = set(&["admin-assigned", "old-group"]);
        assert_eq!(
            merge_oidc_roles(Some(&current), set(&["new-group"]), false),
            set(&["admin-assigned", "old-group", "new-group"])
        );
    }

    #[test]
    fn with_sync_a_role_from_a_removed_group_is_revoked() {
        let current = set(&["old-group", "kept-group"]);
        assert_eq!(
            merge_oidc_roles(Some(&current), set(&["kept-group"]), true),
            set(&["kept-group"])
        );
    }

    #[test]
    fn with_sync_no_matching_groups_leaves_no_roles_for_the_default_fallback() {
        let current = set(&["old-group"]);
        assert!(merge_oidc_roles(Some(&current), HashSet::new(), true).is_empty());
    }
}
