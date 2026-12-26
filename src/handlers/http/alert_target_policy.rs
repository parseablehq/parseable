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

use actix_web::{
    Responder,
    web::{self, Json},
};

use crate::alerts::{
    AlertError,
    outbound_http_policy::{
        AlertTargetPolicyConfig, active_policy, replace_policy, validate_policy,
    },
};
use crate::utils::get_tenant_id_from_request;
use actix_web::HttpRequest;

pub async fn get(req: HttpRequest) -> Result<impl Responder, AlertError> {
    let tenant_id = get_tenant_id_from_request(&req);
    let policy = active_policy(&tenant_id).await?;
    Ok(web::Json(policy))
}

pub async fn put(
    req: HttpRequest,
    Json(policy): Json<AlertTargetPolicyConfig>,
) -> Result<impl Responder, AlertError> {
    // validate before replacing so a bad policy never becomes active
    let tenant_id = get_tenant_id_from_request(&req);
    validate_policy(&policy)?;
    replace_policy(&tenant_id, policy.clone()).await?;
    Ok(web::Json(policy))
}
