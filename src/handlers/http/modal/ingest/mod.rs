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

use serde::{Deserialize, Serialize};

use crate::rbac::role::model::{RlsPolicy, Role};

pub mod ingestor_logstream;
pub mod ingestor_rbac;
pub mod ingestor_role;

#[derive(Deserialize, Serialize)]
pub struct SyncRole {
    privileges: Role,
    tenant_id: Option<String>,
}

impl SyncRole {
    pub fn new(privileges: Role, tenant_id: Option<String>) -> Self {
        Self {
            privileges,
            tenant_id,
        }
    }
}

#[derive(Deserialize, Serialize)]
pub struct SyncRlsPolicy {
    pub policy: RlsPolicy,
    pub tenant_id: Option<String>,
}

impl SyncRlsPolicy {
    pub fn new(policy: RlsPolicy, tenant_id: Option<String>) -> Self {
        Self { policy, tenant_id }
    }
}
