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
 *
 */

// Represents actions that corresponds to an api
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum Action {
    CreateUserGroup,
    GetUserGroup,
    ModifyUserGroup,
    DeleteUserGroup,
    Ingest,
    Query,
    CreateStream,
    ListStream,
    GetStreamInfo,
    DetectSchema,
    GetSchema,
    GetStats,
    DeleteStream,
    GetRetention,
    PatchUser,
    PutRetention,
    PutHotTierEnabled,
    GetHotTierEnabled,
    DeleteHotTierEnabled,
    PutAlert,
    GetAlert,
    DeleteAlert,
    PutUser,
    ListUser,
    DeleteUser,
    PutUserRoles,
    GetUserRoles,
    GetUserPreferences,
    PutUserPreferences,
    PutRole,
    GetRole,
    DeleteRole,
    ListRole,
    GetAbout,
    AddLLM,
    DeleteLLM,
    GetLLM,
    QueryLLM,
    ListLLM,
    ListCluster,
    ListClusterMetrics,
    DeleteNode,
    /// Intra-cluster: ingestor asks the schema authority to resolve field types.
    ResolveSchema,
    All,
    SuperAdmin,
    GetAnalytics,
    ListDashboard,
    GetDashboard,
    CreateDashboard,
    DeleteDashboard,
    ListFilter,
    GetFilter,
    CreateFilter,
    DeleteFilter,
    Login,
    Metrics,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum ParseableResourceType {
    #[serde(rename = "stream")]
    Stream(String),
    #[serde(rename = "llmKey")]
    Llm(String),
    #[serde(rename = "all")]
    All,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Permission {
    Unit(Action),
    Resource(Action, Option<ParseableResourceType>),
    SelfUser,
}

// Currently Roles are tied to one stream
#[derive(Debug, Default)]
pub struct RoleBuilder {
    actions: Vec<Action>,
    resource_type: Option<ParseableResourceType>,
}

// R x P
impl RoleBuilder {
    pub fn with_resource(mut self, resource_type: ParseableResourceType) -> Self {
        self.resource_type = Some(resource_type);
        self
    }

    pub fn build(self) -> Vec<Permission> {
        let mut perms = Vec::new();
        for action in self.actions {
            if !action_applies_to_resource(action, self.resource_type.as_ref()) {
                continue;
            }
            let perm = match action {
                Action::Login
                | Action::Metrics
                | Action::PutUser
                | Action::ListUser
                | Action::PatchUser
                | Action::PutUserRoles
                | Action::GetUserRoles
                | Action::GetUserPreferences
                | Action::PutUserPreferences
                | Action::DeleteUser
                | Action::GetAbout
                | Action::PutRole
                | Action::GetRole
                | Action::DeleteRole
                | Action::ListRole
                | Action::ListCluster
                | Action::ListClusterMetrics
                | Action::DeleteNode
                | Action::ResolveSchema
                | Action::ListDashboard
                | Action::GetDashboard
                | Action::CreateDashboard
                | Action::DeleteDashboard
                | Action::GetFilter
                | Action::ListFilter
                | Action::CreateFilter
                | Action::DeleteFilter
                | Action::PutAlert
                | Action::GetAlert
                | Action::DeleteAlert
                | Action::CreateUserGroup
                | Action::GetUserGroup
                | Action::DeleteUserGroup
                | Action::ModifyUserGroup
                | Action::GetAnalytics => Permission::Unit(action),
                Action::Query
                | Action::QueryLLM
                | Action::AddLLM
                | Action::DeleteLLM
                | Action::GetLLM
                | Action::ListLLM
                | Action::Ingest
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
                | Action::All
                | Action::SuperAdmin => Permission::Resource(action, self.resource_type.clone()),
            };
            perms.push(perm);
        }
        perms.push(Permission::SelfUser);
        perms
    }
}

fn action_applies_to_resource(
    action: Action,
    resource_type: Option<&ParseableResourceType>,
) -> bool {
    match resource_type {
        Some(ParseableResourceType::Llm(_)) => matches!(
            action,
            Action::Login
                | Action::GetAbout
                | Action::GetLLM
                | Action::QueryLLM
                | Action::ListLLM
                | Action::GetUserRoles
                | Action::PatchUser
        ),
        Some(ParseableResourceType::Stream(_)) => !matches!(
            action,
            Action::AddLLM
                | Action::DeleteLLM
                | Action::GetLLM
                | Action::QueryLLM
                | Action::ListLLM
        ),
        Some(ParseableResourceType::All) | None => true,
    }
}

// use facing model for /user/roles
// we can put same model in the backend
// user -> Vec<DefaultRoles>
pub mod model {
    use chrono::{DateTime, Utc};
    use serde::{Deserialize, Serialize, Serializer, de};
    use serde_json::Value;

    use crate::rbac::role::ParseableResourceType;
    use crate::utils::Conditions;

    use super::{Action, RoleBuilder};

    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, Hash)]
    #[serde(tag = "privilege", rename_all = "lowercase", deny_unknown_fields)]
    pub enum DefaultPrivilege {
        SuperAdmin,
        Admin,
        Editor,
        Writer {
            resource: Option<ParseableResourceType>,
        },
        Ingestor {
            resource: Option<ParseableResourceType>,
        },
        Reader {
            resource: Option<ParseableResourceType>,
            #[serde(
                rename = "rlsPolicyId",
                default,
                skip_serializing_if = "Option::is_none"
            )]
            rls_policy_id: Option<String>,
        },
    }

    #[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct RowPolicy {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub allow: Vec<Conditions>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub deny: Vec<Conditions>,
    }

    impl RowPolicy {
        pub fn is_empty(&self) -> bool {
            self.allow.is_empty() && self.deny.is_empty()
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
    #[serde(rename_all = "lowercase")]
    pub enum RlsPolicyStatus {
        Enabled,
        Disabled,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct RlsPolicy {
        pub id: String,
        pub name: String,
        pub dataset: String,
        #[serde(flatten)]
        pub policy: RowPolicy,
        pub status: RlsPolicyStatus,
        pub created_by: String,
        pub created_on: DateTime<Utc>,
        pub updated_on: DateTime<Utc>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    pub struct RlsPolicyRequest {
        pub name: String,
        pub dataset: String,
        #[serde(flatten)]
        pub policy: RowPolicy,
    }

    #[derive(Debug, Clone)]
    pub struct RoleUI(pub Role);
    impl Serialize for RoleUI {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            self.0.actions.serialize(serializer)
        }
    }

    #[derive(Debug, Default, serde::Serialize, serde::Deserialize, Clone, PartialEq, Eq)]
    #[serde(rename_all = "camelCase")]
    pub enum RoleType {
        #[default]
        User,
        Internal,
    }

    #[derive(Debug, serde::Serialize, Clone, PartialEq, Eq, Default)]
    #[serde(rename_all = "camelCase")]
    pub struct Role {
        actions: Vec<DefaultPrivilege>,
        role_type: RoleType,
    }

    impl Role {
        pub fn create_user_role(actions: Vec<DefaultPrivilege>) -> Self {
            Self {
                actions,
                role_type: RoleType::User,
            }
        }

        pub fn create_internal_role(actions: Vec<DefaultPrivilege>) -> Self {
            Self {
                actions,
                role_type: RoleType::Internal,
            }
        }

        pub fn privileges(&self) -> &Vec<DefaultPrivilege> {
            &self.actions
        }

        pub fn role_type(&self) -> &RoleType {
            &self.role_type
        }

        pub fn deny_super_admin(&self) -> bool {
            self.actions
                .iter()
                .any(|p| p.eq(&DefaultPrivilege::SuperAdmin))
        }

        pub fn has_rls_policy(&self) -> bool {
            self.actions.iter().any(|privilege| {
                matches!(
                    privilege,
                    DefaultPrivilege::Reader {
                        rls_policy_id: Some(_),
                        ..
                    }
                )
            })
        }
    }

    impl<'de> Deserialize<'de> for Role {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            let value = Value::deserialize(deserializer)?;

            match value {
                Value::Array(_) => {
                    let actions =
                        Vec::<DefaultPrivilege>::deserialize(value).map_err(de::Error::custom)?;
                    Ok(Role {
                        actions,
                        role_type: RoleType::User,
                    })
                }
                Value::Object(ref obj) => {
                    let actions = obj
                        .get("actions")
                        .ok_or_else(|| de::Error::missing_field("actions"))?;
                    let actions =
                        Vec::<DefaultPrivilege>::deserialize(actions).map_err(de::Error::custom)?;

                    let role_type = obj
                        .get("roleType")
                        .ok_or_else(|| de::Error::missing_field("roleType"))?;
                    let role_type = RoleType::deserialize(role_type).map_err(de::Error::custom)?;
                    Ok(Role { actions, role_type })
                }
                _ => Err(de::Error::custom("expected an array or an object")),
            }
        }
    }

    impl From<&DefaultPrivilege> for RoleBuilder {
        fn from(value: &DefaultPrivilege) -> Self {
            match value {
                DefaultPrivilege::SuperAdmin => super_admin_perm_builder(),
                DefaultPrivilege::Admin => admin_perm_builder(),
                DefaultPrivilege::Editor => editor_perm_builder(),
                DefaultPrivilege::Writer { resource } => {
                    if let Some(resource) = resource.as_ref() {
                        writer_perm_builder().with_resource(resource.to_owned())
                    } else {
                        writer_perm_builder()
                    }
                }
                DefaultPrivilege::Reader { resource, .. } => {
                    if let Some(resource) = resource.as_ref() {
                        reader_perm_builder().with_resource(resource.to_owned())
                    } else {
                        reader_perm_builder()
                    }
                }
                DefaultPrivilege::Ingestor { resource } => {
                    if let Some(resource) = resource.as_ref() {
                        ingest_perm_builder().with_resource(resource.to_owned())
                    } else {
                        ingest_perm_builder()
                    }
                }
            }
        }
    }

    fn super_admin_perm_builder() -> RoleBuilder {
        RoleBuilder {
            actions: vec![Action::SuperAdmin, Action::All],
            resource_type: Some(ParseableResourceType::All),
        }
    }

    fn admin_perm_builder() -> RoleBuilder {
        RoleBuilder {
            actions: vec![Action::All],
            resource_type: Some(ParseableResourceType::All),
        }
    }

    fn editor_perm_builder() -> RoleBuilder {
        RoleBuilder {
            actions: vec![
                Action::Login,
                Action::Metrics,
                Action::GetAbout,
                Action::Ingest,
                Action::Query,
                Action::CreateStream,
                Action::DeleteStream,
                Action::ListStream,
                Action::GetStreamInfo,
                Action::DetectSchema,
                Action::GetSchema,
                Action::GetStats,
                Action::GetRetention,
                Action::PutRetention,
                Action::PutHotTierEnabled,
                Action::GetHotTierEnabled,
                Action::DeleteHotTierEnabled,
                Action::PutAlert,
                Action::GetAlert,
                Action::DeleteAlert,
                Action::AddLLM,
                Action::DeleteLLM,
                Action::GetLLM,
                Action::QueryLLM,
                Action::ListLLM,
                Action::CreateFilter,
                Action::ListFilter,
                Action::GetFilter,
                Action::DeleteFilter,
                Action::ListDashboard,
                Action::GetDashboard,
                Action::CreateDashboard,
                Action::DeleteDashboard,
                Action::GetUserRoles,
                Action::PatchUser,
            ],
            resource_type: Some(ParseableResourceType::All),
        }
    }

    fn writer_perm_builder() -> RoleBuilder {
        RoleBuilder {
            actions: vec![
                Action::Login,
                Action::GetAbout,
                Action::Query,
                Action::ListStream,
                Action::GetSchema,
                Action::GetStats,
                Action::PutRetention,
                Action::PutAlert,
                Action::GetAlert,
                Action::DeleteAlert,
                Action::GetRetention,
                Action::PutHotTierEnabled,
                Action::GetHotTierEnabled,
                Action::DeleteHotTierEnabled,
                Action::ListDashboard,
                Action::GetDashboard,
                Action::CreateDashboard,
                Action::DeleteDashboard,
                Action::Ingest,
                Action::GetLLM,
                Action::QueryLLM,
                Action::ListLLM,
                Action::GetStreamInfo,
                Action::GetFilter,
                Action::ListFilter,
                Action::CreateFilter,
                Action::DeleteFilter,
                Action::GetUserRoles,
                Action::PatchUser,
            ],
            resource_type: None,
        }
    }

    fn reader_perm_builder() -> RoleBuilder {
        RoleBuilder {
            actions: vec![
                Action::Login,
                Action::GetAbout,
                Action::Query,
                Action::ListStream,
                Action::GetSchema,
                Action::GetStats,
                Action::GetLLM,
                Action::QueryLLM,
                Action::ListLLM,
                Action::ListFilter,
                Action::GetFilter,
                Action::CreateFilter,
                Action::DeleteFilter,
                Action::ListDashboard,
                Action::GetDashboard,
                Action::CreateDashboard,
                Action::DeleteDashboard,
                Action::GetRetention,
                Action::GetHotTierEnabled,
                Action::GetStreamInfo,
                Action::GetUserRoles,
                Action::PatchUser,
                Action::GetAlert,
            ],
            resource_type: None,
        }
    }

    fn ingest_perm_builder() -> RoleBuilder {
        RoleBuilder {
            actions: vec![Action::Ingest],
            resource_type: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Action, ParseableResourceType, Permission, RoleBuilder};
    use crate::rbac::role::model::DefaultPrivilege;

    #[test]
    fn llm_reader_does_not_receive_stream_or_alert_permissions() {
        let resource = ParseableResourceType::Llm("*".to_owned());
        let permissions = RoleBuilder::from(&DefaultPrivilege::Reader {
            resource: Some(resource.clone()),
            rls_policy_id: None,
        })
        .build();

        assert!(permissions.contains(&Permission::Resource(Action::QueryLLM, Some(resource))));
        assert!(!permissions.iter().any(|permission| matches!(
            permission,
            Permission::Resource(Action::Query | Action::GetStreamInfo, _)
                | Permission::Unit(Action::GetStreamInfo | Action::GetAlert)
        )));
    }

    #[test]
    fn stream_reader_keeps_stream_permissions_resource_scoped() {
        let resource = ParseableResourceType::Stream("logs".to_owned());
        let permissions = RoleBuilder::from(&DefaultPrivilege::Reader {
            resource: Some(resource.clone()),
            rls_policy_id: None,
        })
        .build();

        assert!(permissions.contains(&Permission::Resource(Action::Query, Some(resource.clone()))));
        assert!(permissions.contains(&Permission::Resource(Action::GetStreamInfo, Some(resource))));
        assert!(!permissions.iter().any(|permission| matches!(
            permission,
            Permission::Resource(Action::GetLLM | Action::QueryLLM | Action::ListLLM, _)
        )));
    }

    #[test]
    fn reader_role_round_trips_rls_policy_reference() {
        let value = serde_json::json!({
            "actions": [{
                "privilege": "reader",
                "resource": { "stream": "logs" },
                "rlsPolicyId": "01RLS"
            }],
            "roleType": "user"
        });

        let role: crate::rbac::role::model::Role = serde_json::from_value(value).unwrap();
        assert!(role.has_rls_policy());
        let serialized = serde_json::to_value(&role).unwrap();
        let reparsed: crate::rbac::role::model::Role = serde_json::from_value(serialized).unwrap();
        assert_eq!(reparsed, role);
    }

    #[test]
    fn dataset_reader_has_no_rls_policy_reference() {
        let value = serde_json::json!([{
            "privilege": "reader",
            "resource": { "stream": "logs" }
        }]);

        let role: crate::rbac::role::model::Role = serde_json::from_value(value).unwrap();
        assert!(!role.has_rls_policy());
    }

    #[test]
    fn inline_row_policy_is_rejected() {
        let value = serde_json::json!([{
            "privilege": "reader",
            "resource": { "stream": "logs" },
            "rowPolicy": { "allow": [], "deny": [] }
        }]);

        assert!(serde_json::from_value::<crate::rbac::role::model::Role>(value).is_err());
    }
}
