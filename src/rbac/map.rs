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

use crate::handlers::TENANT_ID;
use crate::parseable::DEFAULT_TENANT;
use crate::rbac::role::ParseableResourceType;
use crate::rbac::role::model::Role;
use crate::rbac::user::{User, UserGroup};
use crate::{parseable::PARSEABLE, storage::StorageMetadata};
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use super::Response;
use super::{
    role::{Action, Permission, RoleBuilder, model::DefaultPrivilege},
    user,
};
use actix_web::dev::ServiceRequest;
use actix_web::http::header::{HeaderName, HeaderValue};
use chrono::{DateTime, Utc};
use itertools::Itertools;
use once_cell::sync::{Lazy, OnceCell};
use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use serde::{Deserialize, Serialize};

pub type Roles = HashMap<String, HashMap<String, Role>>;

// Lock order: SESSIONS -> USERS -> USER_GROUPS -> ROLES -> DEFAULT_ROLE.
// Never acquire a map while holding one later in this order, and never take a
// second guard on a map this thread already holds (even two reads): these
// locks are task-fair, so a queued writer blocks every new reader.
// `Sessions::check_auth` reads USERS, USER_GROUPS and ROLES, so its caller
// must hold no guard other than the SESSIONS one it is called on.
pub static USERS: OnceCell<RwLock<Users>> = OnceCell::new();
pub static ROLES: OnceCell<RwLock<Roles>> = OnceCell::new();
pub static DEFAULT_ROLE: Lazy<RwLock<HashMap<String, Option<String>>>> =
    Lazy::new(|| RwLock::new(HashMap::new()));
pub static SESSIONS: OnceCell<RwLock<Sessions>> = OnceCell::new();
pub static USER_GROUPS: OnceCell<RwLock<UserGroups>> = OnceCell::new();

/// Held by every test that writes the maps above. Some tests detect progress
/// by observing a queued writer, so an unrelated writer can fail them or let
/// them pass vacuously. Sync tests take it with `blocking_lock`, async tests
/// with `lock().await`; unlike a std mutex, a panicking test doesn't poison it.
#[cfg(test)]
pub(crate) static TEST_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub fn read_user_groups() -> RwLockReadGuard<'static, UserGroups> {
    USER_GROUPS
        .get()
        .expect("UserGroups map not created")
        .read()
    // .expect("UserGroups map is poisoned")
}

pub fn write_user_groups() -> RwLockWriteGuard<'static, UserGroups> {
    USER_GROUPS
        .get()
        .expect("UserGroups map not created")
        .write()
    // .expect("UserGroups map is poisoned")
}

pub fn users() -> RwLockReadGuard<'static, Users> {
    {
        USERS.get().expect("map is set").read()
        // .expect("not poisoned")
    }
}

pub fn mut_users() -> RwLockWriteGuard<'static, Users> {
    USERS.get().expect("map is set").write()
    // .expect("not poisoned")
}

pub fn roles() -> RwLockReadGuard<'static, Roles> {
    {
        ROLES.get().expect("map is set").read()
        // .expect("not poisoned")
    }
}

pub fn mut_roles() -> RwLockWriteGuard<'static, Roles> {
    ROLES.get().expect("map is set").write()
    // .expect("not poisoned")
}

pub fn sessions() -> RwLockReadGuard<'static, Sessions> {
    SESSIONS.get().expect("map is set").read()
    // .expect("not poisoned")
}

pub fn mut_sessions() -> RwLockWriteGuard<'static, Sessions> {
    SESSIONS.get().expect("map is set").write()
    // .expect("not poisoned")
}

// initialize the user and auth maps
// the user_map is initialized from the config file and has a list of all users
// the auth_map is initialized with admin user only and then gets lazily populated
// as users authenticate
pub fn init(metadata: &StorageMetadata) {
    let users = metadata.users.clone();
    let user_groups = metadata.user_groups.clone();
    let mut roles = metadata.roles.clone();

    DEFAULT_ROLE
        .write()
        .insert(DEFAULT_TENANT.to_owned(), metadata.default_role.clone());

    let admin_privilege = DefaultPrivilege::SuperAdmin;
    let admin_permissions = RoleBuilder::from(&admin_privilege).build();
    roles.insert(
        "super-admin".to_string(),
        Role::create_internal_role(vec![admin_privilege]),
    );

    let mut users = Users::from(users);
    let admin = user::get_super_admin_user();
    let admin_username = admin.userid().to_owned();
    users.insert(admin);

    let key = SessionKey::BasicAuth {
        username: PARSEABLE.options.username.clone(),
        password: PARSEABLE.options.password.clone(),
    };
    let mut sessions = Sessions::default();

    PARSEABLE
        .streams
        .write()
        .unwrap()
        .entry(DEFAULT_TENANT.to_owned())
        .or_default();

    sessions
        .user_sessions
        .entry(DEFAULT_TENANT.to_owned())
        .or_default()
        .insert(
            admin_username.clone(),
            vec![(key.clone(), chrono::DateTime::<Utc>::MAX_UTC)],
        );
    sessions.active_sessions.insert(
        key,
        (admin_username, DEFAULT_TENANT.to_owned(), admin_permissions),
    );
    let mut map = HashMap::new();
    map.insert(DEFAULT_TENANT.to_owned(), roles);
    ROLES.set(RwLock::new(map)).expect("map is only set once");

    // let all_users = Users::from(users.clone());
    // let basic_users = all_users.0.iter()
    //     .map(|(k,v)| {
    //         for (uid,user) in v.iter() {
    //             match &user.ty {
    //                 user::UserType::Native(basic) => {
    //                     (basic.username,)
    //                 },
    //                 _ => {},
    //             }
    //         }
    //     })
    // USERS2
    //     .set(RwLock::new(Users2 {
    //         all_users: all_users.0,
    //         basic_users: (),
    //     }))
    //     .unwrap();

    USERS.set(RwLock::new(users)).expect("map is only set once");

    SESSIONS
        .set(RwLock::new(sessions))
        .expect("map is only set once");

    USER_GROUPS
        .set(RwLock::new(UserGroups::from(user_groups)))
        .expect("Unable to create UserGroups map from storage");
}

/// A session that lives only as long as the request it authenticates: the
/// per-request session of an API key or of a forwarded intra-cluster request.
/// It carries everything a tracked session would hold, so it is never entered
/// into SESSIONS and authenticating with it takes no SESSIONS lock.
#[derive(Debug)]
pub struct EphemeralSession {
    pub id: ulid::Ulid,
    pub userid: String,
    pub tenant: String,
    pub expires_at: DateTime<Utc>,
    pub permissions: Vec<Permission>,
}

impl EphemeralSession {
    pub fn is_expired(&self) -> bool {
        self.expires_at <= Utc::now()
    }
}

// A session is loosly active mapping to permissions
// this is lazily initialized and
// cleanup of unused session is done when a new session is added
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SessionKey {
    BasicAuth {
        username: String,
        password: String,
    },
    SessionId(ulid::Ulid),
    /// Request-local; never stored in SESSIONS and never serialized.
    #[serde(skip)]
    Ephemeral(Arc<EphemeralSession>),
}

impl PartialEq for SessionKey {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                SessionKey::BasicAuth { username, password },
                SessionKey::BasicAuth {
                    username: other_username,
                    password: other_password,
                },
            ) => username == other_username && password == other_password,
            (SessionKey::SessionId(id), SessionKey::SessionId(other)) => id == other,
            (SessionKey::Ephemeral(session), SessionKey::Ephemeral(other)) => {
                session.id == other.id
            }
            _ => false,
        }
    }
}

impl Eq for SessionKey {}

impl std::hash::Hash for SessionKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            SessionKey::BasicAuth { username, password } => {
                username.hash(state);
                password.hash(state);
            }
            SessionKey::SessionId(id) => id.hash(state),
            SessionKey::Ephemeral(session) => session.id.hash(state),
        }
    }
}

pub type UserSessionMap = HashMap<String, Vec<(SessionKey, DateTime<Utc>)>>;

#[derive(Debug, Default)]
pub struct Sessions {
    // map session key to user, tenant, and their permission
    active_sessions: HashMap<SessionKey, (String, String, Vec<Permission>)>,
    // map (tenant, user) to one or more session
    // this tracks session based on session id. Not basic auth
    // Ulid time contains expiration datetime
    user_sessions: HashMap<String, UserSessionMap>,
}

impl Sessions {
    /// return session key, userid
    pub fn get_active_sessions(&self) -> Vec<(SessionKey, String, String)> {
        self.active_sessions
            .iter()
            .map(|(k, (userid, tenant, _))| (k.clone(), userid.clone(), tenant.clone()))
            .collect_vec()
    }

    pub fn remove_tenant_sessions(&mut self, tenant_id: &str) {
        self.active_sessions
            .retain(|_, (_, tenantid, _)| !tenant_id.eq(tenantid));
        self.user_sessions.remove(tenant_id);
    }

    // only checks if the session is expired or not
    pub fn is_session_expired(&self, key: &SessionKey) -> bool {
        if let SessionKey::Ephemeral(session) = key {
            return session.is_expired();
        }
        let Some((userid, tenant_id, _)) = self.active_sessions.get(key) else {
            return false;
        };
        // An active key without expiry tracking must never bypass revalidation.
        self.user_sessions
            .get(tenant_id)
            .and_then(|tenant| tenant.get(userid))
            .and_then(|sessions| sessions.iter().find(|(session, _)| session == key))
            .is_none_or(|(_, expiry)| expiry <= &Utc::now())
    }

    // track new session key
    pub fn track_new(
        &mut self,
        user: String,
        key: SessionKey,
        expiry: DateTime<Utc>,
        permissions: Vec<Permission>,
        tenant_id: &Option<String>,
    ) {
        if matches!(key, SessionKey::Ephemeral(_)) {
            debug_assert!(
                false,
                "ephemeral sessions are request-local and must not be tracked in SESSIONS"
            );
            return;
        }
        // let tenant_id = get_tenant_id_from_key(&key);
        let tenant_id = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        self.remove_expired_session(&user, tenant_id);

        let sessions = self.user_sessions.entry(tenant_id.to_owned()).or_default();
        let tracked = sessions.entry(user.clone()).or_default();
        tracked.retain(|(session, _)| session != &key);
        tracked.push((key.clone(), expiry));
        self.active_sessions
            .insert(key, (user, tenant_id.to_string(), permissions));
    }

    // remove a specific session
    pub fn remove_session(&mut self, key: &SessionKey) -> Option<String> {
        let (user, tenant_id, _) = self.active_sessions.remove(key)?;

        if let Some(tenant_sessions) = self.user_sessions.get_mut(&tenant_id)
            && let Some(sessions) = tenant_sessions.get_mut(&user)
        {
            sessions.retain(|(session, _)| session != key);
            Some(user)
        } else {
            None
        }
    }

    // refresh permissions for all sessions belonging to a user
    pub fn refresh_user_permissions(
        &mut self,
        username: &str,
        tenant_id: &str,
        new_permissions: &[Permission],
    ) {
        if let Some(tenant_sessions) = self.user_sessions.get(tenant_id)
            && let Some(sessions) = tenant_sessions.get(username)
        {
            let keys: Vec<_> = sessions.iter().map(|(key, _)| key.clone()).collect();
            for key in keys {
                if let Some((_, _, perms)) = self.active_sessions.get_mut(&key) {
                    *perms = new_permissions.to_vec();
                }
            }
        }
    }

    // remove sessions related to a user
    pub fn remove_user(&mut self, username: &str, tenant_id: &str) {
        if let Some(tenant_sessions) = self.user_sessions.get_mut(tenant_id) {
            tenant_sessions.remove(username);
        }
        // Also remove legacy orphaned keys left by the previous tracking scheme.
        // This scans every active session, so bulk callers should only invoke
        // it for users whose authorization actually changed.
        self.active_sessions
            .retain(|_, (user, tenant, _)| user != username || tenant != tenant_id);
    }

    fn remove_expired_session(&mut self, user: &str, tenant_id: &str) {
        let now = Utc::now();
        if let Some(tenant_sessions) = self.user_sessions.get_mut(tenant_id)
            && let Some(sessions) = tenant_sessions.get_mut(user)
        {
            sessions.retain(|(key, expiry)| {
                if expiry <= &now {
                    self.active_sessions.remove(key);
                    false
                } else {
                    true
                }
            });
        }
    }

    // get permission related to this session
    pub fn get<'a>(&'a self, key: &'a SessionKey) -> Option<&'a Vec<Permission>> {
        if let SessionKey::Ephemeral(session) = key {
            return Some(&session.permissions);
        }
        self.active_sessions.get(key).map(|(_, _, perms)| perms)
    }

    // returns None if user is not in the map
    // Otherwise returns Some(Response) where response is authorized/unauthorized
    pub fn check_auth(
        &self,
        key: &SessionKey,
        required_action: Action,
        context_resource: Option<&str>,
        context_user: Option<&str>,
    ) -> Option<Response> {
        if let SessionKey::Ephemeral(session) = key {
            return Some(check_ephemeral_auth(
                session,
                required_action,
                context_resource,
                context_user,
            ));
        }
        self.active_sessions
            .get(key)
            .map(|(username, tenant_id, perms)| {
                check_permissions(
                    username,
                    tenant_id,
                    perms,
                    required_action,
                    context_resource,
                    context_user,
                )
            })
    }

    pub fn get_user_and_tenant_id(&self, key: &SessionKey) -> Option<(String, String)> {
        if let SessionKey::Ephemeral(session) = key {
            return Some((session.userid.clone(), session.tenant.clone()));
        }
        self.active_sessions
            .get(key)
            .map(|(userid, tenant_id, _)| (userid.clone(), tenant_id.clone()))
    }

    pub fn mutate_request_with_tenant(&self, key: &SessionKey, req: &mut ServiceRequest) {
        let tenant = match key {
            SessionKey::Ephemeral(session) => Some(&session.tenant),
            key => self.active_sessions.get(key).map(|(_, tenant, _)| tenant),
        };
        if let Some(tenant) = tenant {
            req.headers_mut().insert(
                HeaderName::from_static(TENANT_ID),
                HeaderValue::from_bytes(tenant.as_bytes()).unwrap(),
            );
        }
    }
}

/// Authorizes a request-local session from the grants it carries, exactly as
/// `Sessions::check_auth` authorizes a tracked one, without taking SESSIONS.
/// Like `check_auth` it does not look at expiry; callers that admit a request
/// check `EphemeralSession::is_expired` first.
pub fn check_ephemeral_auth(
    session: &EphemeralSession,
    required_action: Action,
    context_resource: Option<&str>,
    context_user: Option<&str>,
) -> Response {
    check_permissions(
        &session.userid,
        &session.tenant,
        &session.permissions,
        required_action,
        context_resource,
        context_user,
    )
}

/// The authorization decision shared by tracked and request-local sessions.
/// Takes USERS, USER_GROUPS and ROLES (for group grants), so the caller must
/// hold no guard later than SESSIONS in the lock order.
fn check_permissions(
    username: &str,
    tenant_id: &String,
    perms: &[Permission],
    required_action: Action,
    context_resource: Option<&str>,
    context_user: Option<&str>,
) -> Response {
    let grants = |permission: &Permission| {
        permission_authorizes(
            permission,
            required_action,
            context_resource,
            context_user,
            username,
            tenant_id,
        )
    };

    // The session's own grants are checked in place; group grants are only
    // gathered (taking USERS, USER_GROUPS and ROLES) when none of them
    // applies. Checking the two sets one after the other decides exactly as
    // checking their union did.
    if perms.iter().any(grants)
        || aggregate_group_permissions(username, tenant_id)
            .iter()
            .any(grants)
    {
        Response::Authorized
    } else {
        Response::UnAuthorized
    }
}

fn permission_authorizes(
    permission: &Permission,
    required_action: Action,
    context_resource: Option<&str>,
    context_user: Option<&str>,
    username: &str,
    tenant_id: &str,
) -> bool {
    match permission {
        Permission::Unit(action) => action_authorizes(*action, required_action),
        Permission::Resource(action, resource_type) => resource_permission_authorizes(
            *action,
            resource_type.as_ref(),
            required_action,
            context_resource,
            tenant_id,
        ),
        Permission::SelfUser => {
            self_user_permission_authorizes(required_action, context_user, username)
        }
    }
}

fn resource_permission_authorizes(
    action: Action,
    resource_type: Option<&ParseableResourceType>,
    required_action: Action,
    context_resource: Option<&str>,
    tenant_id: &str,
) -> bool {
    match resource_type {
        Some(ParseableResourceType::Stream(resource_id)) => {
            is_stream_resource_action(action)
                && action_authorizes(action, required_action)
                && stream_resource_matches(resource_id, context_resource, tenant_id)
        }
        Some(ParseableResourceType::Llm(resource_id)) => {
            is_llm_resource_action(action)
                && action_authorizes(action, required_action)
                && named_resource_matches(resource_id, context_resource)
        }
        Some(ParseableResourceType::All) => action_authorizes(action, required_action),
        None => {
            is_global_resource_action(action)
                && action == required_action
                && context_resource
                    .is_none_or(|resource_id| !is_internal_stream(resource_id, tenant_id))
        }
    }
}

fn action_authorizes(action: Action, required_action: Action) -> bool {
    matches!(action, Action::All | Action::SuperAdmin) || action == required_action
}

fn stream_resource_matches(
    permitted_resource: &str,
    context_resource: Option<&str>,
    tenant_id: &str,
) -> bool {
    context_resource.is_none_or(|resource_id| {
        named_resource_matches(permitted_resource, Some(resource_id))
            || is_internal_stream(resource_id, tenant_id)
    })
}

fn named_resource_matches(permitted_resource: &str, context_resource: Option<&str>) -> bool {
    context_resource
        .is_none_or(|resource_id| permitted_resource == resource_id || permitted_resource == "*")
}

fn is_internal_stream(resource_id: &str, tenant_id: &str) -> bool {
    PARSEABLE
        .get_stream(resource_id, &Some(tenant_id.to_owned()))
        .is_ok_and(|stream| stream.get_stream_type() == crate::storage::StreamType::Internal)
}

fn self_user_permission_authorizes(
    required_action: Action,
    context_user: Option<&str>,
    username: &str,
) -> bool {
    matches!(required_action, Action::GetUserRoles | Action::PatchUser)
        && context_user == Some(username)
}

fn is_global_resource_action(action: Action) -> bool {
    is_stream_resource_action(action) || is_llm_resource_action(action)
}

fn is_stream_resource_action(action: Action) -> bool {
    matches!(
        action,
        Action::Ingest
            | Action::Query
            | Action::CreateStream
            | Action::DeleteStream
            | Action::GetStreamInfo
            | Action::ListStream
            | Action::GetSchema
            | Action::DetectSchema
            | Action::GetStats
            | Action::GetRetention
            | Action::PutRetention
            | Action::PutHotTierEnabled
            | Action::GetHotTierEnabled
            | Action::DeleteHotTierEnabled
    )
}

fn is_llm_resource_action(action: Action) -> bool {
    matches!(
        action,
        Action::AddLLM | Action::DeleteLLM | Action::GetLLM | Action::QueryLLM | Action::ListLLM
    )
}

// UserMap is a map of [(username, tenant_id) --> User]
// This map is populated at startup with the list of users from parseable.json file
#[derive(Debug, Default, Clone, derive_more::Deref, derive_more::DerefMut)]
pub struct Users(HashMap<String, HashMap<String, User>>);

impl Users {
    pub fn insert(&mut self, user: User) {
        let tenant_id = user.tenant.as_deref().unwrap_or(DEFAULT_TENANT);
        self.0
            .entry(tenant_id.to_owned())
            .or_default()
            .insert(user.userid().to_owned(), user);
    }
}

impl From<Vec<User>> for Users {
    fn from(users: Vec<User>) -> Self {
        let mut map = Self::default();
        for user in users {
            let tenant_id = user.tenant.as_deref().unwrap_or(DEFAULT_TENANT);
            map.entry(tenant_id.to_owned())
                .or_default()
                .insert(user.userid().to_owned(), user);
        }
        // map.extend(
        //     users
        //         .into_iter()
        //         .map(|user| (user.userid().to_owned(), user)),
        // );
        map
    }
}

fn aggregate_group_permissions(username: &str, tenant_id: &String) -> HashSet<Permission> {
    let mut group_perms = HashSet::new();

    // Only the group names are copied out, and only when there are any, so
    // the common case of a user without groups clones nothing. USERS is
    // released before USER_GROUPS is taken, as before.
    let user_groups = if let Some(tenant_users) = users().get(tenant_id)
        && let Some(user) = tenant_users.get(username)
        && !user.protected
        && !user.user_groups.is_empty()
    {
        user.user_groups.clone()
    } else {
        return group_perms;
    };

    for group_name in &user_groups {
        if let Some(groups) = read_user_groups().get(tenant_id)
            && let Some(group) = groups.get(group_name)
        {
            for role_name in group.roles.iter() {
                if let Some(tenant_roles) = roles().get(tenant_id)
                    && let Some(role) = tenant_roles.get(role_name)
                {
                    for privilege in role.privileges() {
                        group_perms.extend(RoleBuilder::from(privilege).build());
                    }
                }
            }
        } else {
            continue;
        };
        // let Some(group) = read_user_groups().get(group_name).cloned() else {
        //     continue;
        // };
    }

    group_perms
}
// Map of [user group ID --> UserGroup]
// This map is populated at startup with the list of user groups from parseable.json file
#[derive(Debug, Default, Clone, derive_more::Deref, derive_more::DerefMut)]
pub struct UserGroups(HashMap<String, HashMap<String, UserGroup>>);

impl UserGroups {
    pub fn insert(&mut self, user_group: UserGroup, tenant_id: &str) {
        self.0
            .entry(tenant_id.to_owned())
            .or_default()
            .insert(user_group.name.clone(), user_group);
        // self.0.insert(user_group.name.clone(), user_group);
    }
}

impl From<Vec<UserGroup>> for UserGroups {
    // only gets called for parseable metadata hence default tenant value
    fn from(user_groups: Vec<UserGroup>) -> Self {
        let mut map = Self::default();
        for group in user_groups.into_iter() {
            map.insert(group, DEFAULT_TENANT);
        }
        // map.extend(
        //     user_groups
        //         .into_iter()
        //         .map(|group| (group.name.to_owned(), group)),
        // );
        map
    }
}

#[cfg(test)]
mod session_expiry_tests {
    use super::*;
    use chrono::TimeDelta;
    use ulid::Ulid;

    fn key() -> SessionKey {
        SessionKey::SessionId(Ulid::new())
    }

    #[test]
    fn every_concurrent_session_retains_its_own_expiry_and_revokes_together() {
        let mut sessions = Sessions::default();
        let first = key();
        let second = key();
        let tenant = Some("oidc-test".to_owned());
        for key in [&first, &second] {
            sessions.track_new(
                "user".into(),
                key.clone(),
                Utc::now() + TimeDelta::minutes(5),
                Vec::new(),
                &tenant,
            );
        }
        assert_eq!(sessions.user_sessions["oidc-test"]["user"].len(), 2);
        assert!(!sessions.is_session_expired(&first));
        assert!(!sessions.is_session_expired(&second));
        sessions
            .user_sessions
            .get_mut("oidc-test")
            .unwrap()
            .get_mut("user")
            .unwrap()[0]
            .1 = Utc::now() - TimeDelta::seconds(1);
        assert!(sessions.is_session_expired(&first));
        assert!(!sessions.is_session_expired(&second));
        sessions.remove_user("user", "oidc-test");
        assert!(sessions.get(&first).is_none());
        assert!(sessions.get(&second).is_none());
    }

    #[test]
    fn renewing_one_session_preserves_other_sessions_and_cleans_expired_keys() {
        let mut sessions = Sessions::default();
        let expired = key();
        let active = key();
        sessions.track_new(
            "user".into(),
            expired.clone(),
            Utc::now() - TimeDelta::seconds(1),
            Vec::new(),
            &None,
        );
        sessions.track_new(
            "user".into(),
            active.clone(),
            Utc::now() + TimeDelta::minutes(5),
            Vec::new(),
            &None,
        );
        assert!(sessions.get(&expired).is_none());
        sessions.track_new(
            "user".into(),
            active.clone(),
            Utc::now() + TimeDelta::minutes(5),
            Vec::new(),
            &None,
        );
        assert_eq!(sessions.user_sessions[DEFAULT_TENANT]["user"].len(), 1);
        assert!(!sessions.is_session_expired(&active));
    }

    #[test]
    fn legacy_orphan_requires_refresh_and_user_revocation_cleans_it() {
        let mut sessions = Sessions::default();
        let orphan = key();
        let other_tenant = key();
        sessions
            .active_sessions
            .insert(orphan.clone(), ("user".into(), "one".into(), Vec::new()));
        sessions.track_new(
            "user".into(),
            other_tenant.clone(),
            Utc::now() + TimeDelta::minutes(5),
            Vec::new(),
            &Some("two".into()),
        );
        assert!(sessions.is_session_expired(&orphan));
        sessions.remove_user("user", "one");
        assert!(sessions.get(&orphan).is_none());
        assert!(sessions.get(&other_tenant).is_some());
    }
}

#[cfg(test)]
mod resource_scope_tests {
    use super::{
        EphemeralSession, SessionKey, Sessions, check_ephemeral_auth, is_llm_resource_action,
        is_stream_resource_action, permission_authorizes,
    };
    use crate::parseable::DEFAULT_TENANT;
    use crate::rbac::Response;
    use crate::rbac::role::{
        Action, ParseableResourceType, Permission, RoleBuilder, model::DefaultPrivilege,
    };
    use chrono::{TimeDelta, Utc};
    use std::sync::Arc;
    use ulid::Ulid;

    #[test]
    fn llm_and_stream_resource_actions_do_not_overlap() {
        assert!(is_llm_resource_action(Action::QueryLLM));
        assert!(!is_llm_resource_action(Action::Query));
        assert!(is_stream_resource_action(Action::Query));
        assert!(!is_stream_resource_action(Action::QueryLLM));
    }

    #[test]
    fn permission_authorizes_enforces_resource_type_and_action_boundaries() {
        let llm_query_bug =
            Permission::Resource(Action::Query, Some(ParseableResourceType::Llm("*".into())));
        assert!(!permission_authorizes(
            &llm_query_bug,
            Action::Query,
            Some("logs"),
            None,
            "alice",
            DEFAULT_TENANT,
        ));

        let stream_llm_bug = Permission::Resource(
            Action::QueryLLM,
            Some(ParseableResourceType::Stream("*".into())),
        );
        assert!(!permission_authorizes(
            &stream_llm_bug,
            Action::QueryLLM,
            Some("openai"),
            None,
            "alice",
            DEFAULT_TENANT,
        ));

        let llm_perm = Permission::Resource(
            Action::QueryLLM,
            Some(ParseableResourceType::Llm("openai".into())),
        );
        assert!(permission_authorizes(
            &llm_perm,
            Action::QueryLLM,
            Some("openai"),
            None,
            "alice",
            DEFAULT_TENANT,
        ));
        assert!(!permission_authorizes(
            &llm_perm,
            Action::QueryLLM,
            Some("other"),
            None,
            "alice",
            DEFAULT_TENANT,
        ));

        let ingest_all = Permission::Resource(Action::Ingest, Some(ParseableResourceType::All));
        assert!(permission_authorizes(
            &ingest_all,
            Action::Ingest,
            Some("logs"),
            None,
            "alice",
            DEFAULT_TENANT,
        ));
        assert!(!permission_authorizes(
            &ingest_all,
            Action::Query,
            Some("logs"),
            None,
            "alice",
            DEFAULT_TENANT,
        ));
    }

    #[test]
    fn tracked_and_ephemeral_sessions_enforce_resource_scope_identically() {
        let _serial = super::TEST_SERIAL.blocking_lock();
        crate::parseable::install_default_test_parseable();
        super::USERS.get_or_init(|| parking_lot::RwLock::new(super::Users::default()));
        super::USER_GROUPS.get_or_init(|| parking_lot::RwLock::new(super::UserGroups::default()));
        super::ROLES.get_or_init(|| parking_lot::RwLock::new(super::Roles::default()));

        let llm_perms = RoleBuilder::from(&DefaultPrivilege::Reader {
            resource: Some(ParseableResourceType::Llm("key-1".into())),
        })
        .build();
        let ingest_all_perms = RoleBuilder::from(&DefaultPrivilege::Ingestor {
            resource: Some(ParseableResourceType::All),
        })
        .build();
        let stream_perms = RoleBuilder::from(&DefaultPrivilege::Reader {
            resource: Some(ParseableResourceType::Stream("logs".into())),
        })
        .build();

        let assert_both =
            |perms: Vec<Permission>, action: Action, resource: Option<&str>, expected: Response| {
                let mut sessions = Sessions::default();
                let tracked = SessionKey::SessionId(Ulid::new());
                sessions.track_new(
                    "scope-user".into(),
                    tracked.clone(),
                    Utc::now() + TimeDelta::minutes(5),
                    perms.clone(),
                    &None,
                );
                let ephemeral = Arc::new(EphemeralSession {
                    id: Ulid::new(),
                    userid: "scope-user".into(),
                    tenant: DEFAULT_TENANT.to_owned(),
                    expires_at: Utc::now() + TimeDelta::minutes(5),
                    permissions: perms,
                });
                let ephemeral_key = SessionKey::Ephemeral(Arc::clone(&ephemeral));

                assert_eq!(
                    sessions
                        .check_auth(&tracked, action, resource, None)
                        .as_ref(),
                    Some(&expected)
                );
                assert_eq!(
                    sessions
                        .check_auth(&ephemeral_key, action, resource, None)
                        .as_ref(),
                    Some(&expected)
                );
                assert_eq!(
                    check_ephemeral_auth(&ephemeral, action, resource, None),
                    expected
                );
            };

        assert_both(
            llm_perms.clone(),
            Action::QueryLLM,
            Some("key-1"),
            Response::Authorized,
        );
        assert_both(
            llm_perms.clone(),
            Action::QueryLLM,
            Some("key-2"),
            Response::UnAuthorized,
        );
        assert_both(
            llm_perms.clone(),
            Action::GetStreamInfo,
            Some("logs"),
            Response::UnAuthorized,
        );
        assert_both(llm_perms, Action::GetAlert, None, Response::UnAuthorized);

        assert_both(
            ingest_all_perms.clone(),
            Action::Ingest,
            Some("logs"),
            Response::Authorized,
        );
        assert_both(
            ingest_all_perms,
            Action::Query,
            Some("logs"),
            Response::UnAuthorized,
        );

        assert_both(
            stream_perms.clone(),
            Action::GetStreamInfo,
            Some("logs"),
            Response::Authorized,
        );
        assert_both(
            stream_perms.clone(),
            Action::GetStreamInfo,
            Some("other"),
            Response::UnAuthorized,
        );
        assert_both(
            stream_perms,
            Action::QueryLLM,
            Some("key-1"),
            Response::UnAuthorized,
        );
    }

    #[test]
    fn stream_and_llm_scoped_roles_allow_self_user_patch_and_roles_but_deny_other_users() {
        for privilege in [
            DefaultPrivilege::Reader {
                resource: Some(ParseableResourceType::Stream("logs".to_owned())),
            },
            DefaultPrivilege::Writer {
                resource: Some(ParseableResourceType::Stream("logs".to_owned())),
            },
            DefaultPrivilege::Reader {
                resource: Some(ParseableResourceType::Llm("openai".to_owned())),
            },
            DefaultPrivilege::Writer {
                resource: Some(ParseableResourceType::Llm("openai".to_owned())),
            },
        ] {
            let perms = RoleBuilder::from(&privilege).build();
            let authorizes = |action: Action, target_user: Option<&str>| {
                perms.iter().any(|perm| {
                    permission_authorizes(perm, action, None, target_user, "alice", DEFAULT_TENANT)
                })
            };

            // Self-user access is permitted.
            assert!(
                authorizes(Action::GetUserRoles, Some("alice")),
                "{privilege:?}"
            );
            assert!(
                authorizes(Action::PatchUser, Some("alice")),
                "{privilege:?}"
            );

            // Cross-user access is strictly denied.
            assert!(
                !authorizes(Action::GetUserRoles, Some("bob")),
                "{privilege:?}"
            );
            assert!(!authorizes(Action::PatchUser, Some("bob")), "{privilege:?}");
            assert!(!authorizes(Action::PatchUser, None), "{privilege:?}");
        }

        // Admin retains cross-user PatchUser and GetUserRoles.
        let admin_perms = RoleBuilder::from(&DefaultPrivilege::Admin).build();
        assert!(admin_perms.iter().any(|perm| {
            permission_authorizes(
                perm,
                Action::PatchUser,
                None,
                Some("bob"),
                "admin",
                DEFAULT_TENANT,
            )
        }));
        assert!(admin_perms.iter().any(|perm| {
            permission_authorizes(
                perm,
                Action::GetUserRoles,
                None,
                Some("bob"),
                "admin",
                DEFAULT_TENANT,
            )
        }));
    }
}
