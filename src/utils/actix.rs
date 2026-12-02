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

use std::rc::Rc;

use actix_web::{
    Error, FromRequest, HttpMessage, HttpRequest,
    dev::ServiceRequest,
    error::{ErrorUnauthorized, ErrorUnprocessableEntity},
};
use actix_web_httpauth::extractors::basic::BasicAuth;

use crate::rbac::map::SessionKey;

// Keep parsed credentials separate from the identity attached by API-key or
// intra-cluster middleware. Those identities always take precedence.
pub(crate) struct ParsedSessionKey(Rc<SessionKey>);

pub fn extract_session_key(req: &mut ServiceRequest) -> Result<SessionKey, Error> {
    extract_session_key_from_req(req.request())
}

pub fn extract_session_key_from_req(req: &HttpRequest) -> Result<SessionKey, Error> {
    if let Some(session) = req.extensions().get::<SessionKey>() {
        return Ok(session.clone());
    }
    Ok(parsed_session_key(req)?.as_ref().clone())
}

pub(crate) fn shared_session_key(req: &HttpRequest) -> Result<Rc<SessionKey>, Error> {
    if let Some(session) = req.extensions().get::<SessionKey>() {
        return Ok(Rc::new(session.clone()));
    }
    parsed_session_key(req)
}

fn parsed_session_key(req: &HttpRequest) -> Result<Rc<SessionKey>, Error> {
    if let Some(parsed) = req.extensions().get::<ParsedSessionKey>() {
        return Ok(Rc::clone(&parsed.0));
    }
    let key = if let Ok(creds) = BasicAuth::extract(req).into_inner() {
        SessionKey::BasicAuth {
            username: creds.user_id().trim().to_owned(),
            password: creds.password().unwrap_or("").trim().to_owned(),
        }
    } else if let Some(cookie) = req.cookie("session") {
        let ulid = ulid::Ulid::from_string(cookie.value())
            .map_err(|_| ErrorUnprocessableEntity("Cookie is tampered with or invalid"))?;
        SessionKey::SessionId(ulid)
    } else {
        return Err(ErrorUnauthorized("No authentication method supplied"));
    };
    let key = Rc::new(key);
    req.extensions_mut()
        .insert(ParsedSessionKey(Rc::clone(&key)));
    Ok(key)
}
