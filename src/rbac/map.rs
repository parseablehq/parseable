/*
 * Parseable Server (C) 2022 - 2027 Parseable, Inc.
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
use crate::rbac::role::model::{RlsPolicy, Role};
use crate::rbac::user::{User, UserGroup};
use crate::{parseable::PARSEABLE, storage::StorageMetadata};
use std::collections::HashMap;
use std::collections::HashSet;

use super::{Response, role_for};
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
use rayon::iter::{IntoParallelRefIterator, ParallelIterator};
use serde::{Deserialize, Serialize};

pub type Roles = HashMap<String, HashMap<String, Role>>;
pub type RlsPolicies = HashMap<String, HashMap<String, RlsPolicy>>;

pub static USERS: OnceCell<RwLock<Users>> = OnceCell::new();
pub static ROLES: OnceCell<RwLock<Roles>> = OnceCell::new();
pub static RLS_POLICIES: OnceCell<RwLock<RlsPolicies>> = OnceCell::new();
pub static DEFAULT_ROLE: Lazy<RwLock<HashMap<String, Option<String>>>> =
    Lazy::new(|| RwLock::new(HashMap::new()));
pub static SESSIONS: OnceCell<RwLock<Sessions>> = OnceCell::new();
pub static USER_GROUPS: OnceCell<RwLock<UserGroups>> = OnceCell::new();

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

pub fn rls_policies() -> RwLockReadGuard<'static, RlsPolicies> {
    RLS_POLICIES.get().expect("RLS policy map is set").read()
}

pub fn mut_rls_policies() -> RwLockWriteGuard<'static, RlsPolicies> {
    RLS_POLICIES.get().expect("RLS policy map is set").write()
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
    let mut policies = HashMap::new();
    policies.insert(DEFAULT_TENANT.to_owned(), metadata.rls_policies.clone());
    RLS_POLICIES
        .set(RwLock::new(policies))
        .expect("map is only set once");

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

// A session is loosly active mapping to permissions
// this is lazily initialized and
// cleanup of unused session is done when a new session is added
#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionKey {
    BasicAuth { username: String, password: String },
    SessionId(ulid::Ulid),
}

pub type UserSessionMap = HashMap<String, Vec<(SessionKey, DateTime<Utc>)>>;

#[derive(Debug, Default)]
pub struct Sessions {
    // map session key to user, tenant, and their permission
    active_sessions: HashMap<SessionKey, (String, String, Vec<Permission>)>,
    // map (tenant, user) to one or more session
    // includes cookie and BasicAuth keys, with explicit expiration times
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
        // fetch userid from session key
        let (userid, tenant_id) = if let Some((user, tenant_id, _)) = self.active_sessions.get(key)
        {
            (user, tenant_id)
        } else {
            return false;
        };

        // check against user sessions if this session is still valid
        let session = if let Some(tenant_sessions) = self.user_sessions.get(tenant_id)
            && let Some(session) = tenant_sessions.get(userid)
        {
            session
        } else {
            return true;
        };

        match session
            .par_iter()
            .find_first(|(sessionid, _)| sessionid.eq(key))
        {
            Some((_, expiry)) => expiry <= &Utc::now(),
            None => true,
        }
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
        // let tenant_id = get_tenant_id_from_key(&key);
        let tenant_id = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT);
        self.remove_expired_session(&user, tenant_id);

        let sessions = self
            .user_sessions
            .entry(tenant_id.to_owned())
            .or_default()
            .entry(user.clone())
            .or_default();

        sessions.retain(|(existing_key, _)| existing_key != &key);
        sessions.push((key.clone(), expiry));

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
        let sessions = if let Some(tenant_sessions) = self.user_sessions.get_mut(tenant_id) {
            tenant_sessions.remove(username)
        } else {
            None
        };
        if let Some(sessions) = sessions {
            sessions.into_iter().for_each(|(key, _)| {
                self.active_sessions.remove(&key);
            })
        }
    }

    fn remove_expired_session(&mut self, user: &str, tenant_id: &str) {
        let now = Utc::now();

        let sessions = if let Some(tenant_sessions) = self.user_sessions.get_mut(tenant_id)
            && let Some(sessions) = tenant_sessions.get_mut(user)
        {
            sessions
        } else {
            return;
        };
        sessions.retain(|(key, expiry)| {
            if expiry <= &now {
                self.active_sessions.remove(key);
                false
            } else {
                true
            }
        });
    }

    // get permission related to this session
    pub fn get(&self, key: &SessionKey) -> Option<&Vec<Permission>> {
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
        let (username, tenant_id, permissions) = self.active_sessions.get(key)?;
        let mut permissions: HashSet<Permission> = HashSet::from_iter(permissions.clone());
        permissions.extend(aggregate_group_permissions(username, tenant_id));

        let authorized = permissions.iter().any(|permission| {
            permission_authorizes(
                permission,
                required_action,
                context_resource,
                context_user,
                username,
                tenant_id,
            )
        });
        Some(if authorized {
            Response::Authorized
        } else {
            Response::UnAuthorized
        })
    }

    pub fn get_user_and_tenant_id(&self, key: &SessionKey) -> Option<(String, String)> {
        self.active_sessions
            .get(key)
            .map(|(userid, tenant_id, _)| (userid.clone(), tenant_id.clone()))
    }

    pub fn mutate_request_with_tenant(&self, key: &SessionKey, req: &mut ServiceRequest) {
        if let Some((_, tenant, _)) = self.active_sessions.get(key) {
            req.headers_mut().insert(
                HeaderName::from_static(TENANT_ID),
                HeaderValue::from_bytes(tenant.as_bytes()).unwrap(),
            );
        }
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
    matches!(
        required_action,
        Action::GetUserRoles | Action::GetUserPreferences | Action::PutUserPreferences
    ) && context_user == Some(username)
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

    let user = if let Some(tenant_users) = users().get(tenant_id)
        && let Some(user) = tenant_users.get(username)
        && !user.protected
    {
        user.to_owned()
    } else {
        return group_perms;
    };
    // let Some(user) = users().get(username).cloned() else {
    //     return group_perms;
    // };

    if user.user_groups.is_empty() {
        return group_perms;
    }

    for group_name in &user.user_groups {
        if let Some(groups) = read_user_groups().get(tenant_id)
            && let Some(group) = groups.get(group_name)
        {
            for role_name in group.roles.iter() {
                let Some(role) = role_for(tenant_id, role_name) else {
                    continue;
                };

                for privilege in role.privileges() {
                    group_perms.extend(RoleBuilder::from(privilege).build());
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
mod resource_scope_tests {
    use super::{is_llm_resource_action, is_stream_resource_action};
    use crate::rbac::role::Action;

    #[test]
    fn llm_and_stream_resource_actions_do_not_overlap() {
        assert!(is_llm_resource_action(Action::QueryLLM));
        assert!(!is_llm_resource_action(Action::Query));
        assert!(is_stream_resource_action(Action::Query));
        assert!(!is_stream_resource_action(Action::QueryLLM));
    }
}

#[cfg(test)]
mod session_tests {
    use super::*;
    use chrono::Duration;

    fn cookie() -> SessionKey {
        SessionKey::SessionId(ulid::Ulid::new())
    }

    fn track(sessions: &mut Sessions, key: &SessionKey, expiry: DateTime<Utc>) {
        sessions.track_new(
            "alice".to_owned(),
            key.clone(),
            expiry,
            vec![Permission::Unit(Action::All)],
            &None,
        );
    }

    #[test]
    fn all_logins_remain_tracked_and_are_revoked_together() {
        let mut sessions = Sessions::default();
        let keys = [
            SessionKey::BasicAuth {
                username: "alice".to_owned(),
                password: "test-password".to_owned(),
            },
            cookie(),
            cookie(),
        ];
        let expiry = Utc::now() + Duration::hours(1);
        for key in &keys {
            track(&mut sessions, key, expiry);
        }
        for key in &keys {
            assert!(!sessions.is_session_expired(key));
        }

        sessions.refresh_user_permissions("alice", DEFAULT_TENANT, &[]);
        for key in &keys {
            assert!(sessions.get(key).unwrap().is_empty());
        }
        sessions.remove_user("alice", DEFAULT_TENANT);
        for key in &keys {
            assert!(sessions.get(key).is_none());
            assert!(
                sessions
                    .check_auth(key, Action::Query, None, None)
                    .is_none()
            );
        }
    }

    #[test]
    fn repeating_a_key_updates_expiry_without_duplicate_entries() {
        let mut sessions = Sessions::default();
        let key = cookie();
        track(&mut sessions, &key, Utc::now() + Duration::hours(1));
        let expiry = Utc::now() + Duration::hours(2);
        track(&mut sessions, &key, expiry);

        assert_eq!(
            sessions.user_sessions[DEFAULT_TENANT]["alice"],
            vec![(key, expiry)]
        );
        assert_eq!(sessions.active_sessions.len(), 1);
    }

    #[test]
    fn cleanup_evicts_expired_keys_from_both_maps_and_keeps_valid_keys() {
        let mut sessions = Sessions::default();
        let expired = cookie();
        track(&mut sessions, &expired, Utc::now());
        assert!(sessions.is_session_expired(&expired));

        let valid = cookie();
        let newest = cookie();
        let expiry = Utc::now() + Duration::hours(1);
        track(&mut sessions, &valid, expiry);
        track(&mut sessions, &newest, expiry);

        assert!(sessions.get(&expired).is_none());
        assert!(
            sessions.user_sessions[DEFAULT_TENANT]["alice"]
                .iter()
                .all(|(key, _)| key != &expired)
        );
        for key in [&valid, &newest] {
            assert!(sessions.get(key).is_some());
            assert!(!sessions.is_session_expired(key));
        }
    }

    #[test]
    fn missing_tracking_entries_fail_closed() {
        for missing_level in 0..3 {
            let mut sessions = Sessions::default();
            let key = cookie();
            track(&mut sessions, &key, Utc::now() + Duration::hours(1));
            match missing_level {
                0 => {
                    sessions.user_sessions.clear();
                }
                1 => {
                    sessions
                        .user_sessions
                        .get_mut(DEFAULT_TENANT)
                        .unwrap()
                        .clear();
                }
                _ => {
                    sessions
                        .user_sessions
                        .get_mut(DEFAULT_TENANT)
                        .unwrap()
                        .get_mut("alice")
                        .unwrap()
                        .clear();
                }
            }

            assert!(sessions.get(&key).is_some());
            assert!(sessions.is_session_expired(&key));
        }
    }
}
