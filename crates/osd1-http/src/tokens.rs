//! Issued API tokens. The root token is `OSD1_API_TOKEN` and is not stored.
//!
//! A new secret is returned once. The database stores its SHA-256 hex.
//! The SQL thread copies that table into the token directory after the commit.

use std::io::Read;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use osd1_types::{
    SqlAccess, SqlRequest, SqlResponse, SqlValue, TokenRole, ERROR_BAD_REQUEST, ERROR_SQL,
};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    authorize, bad_request, execute_result, fail, forbidden_tokens, json_response,
    observation_from, proxy, route_target, AppState, Caller, Target,
};

const ENSURE_TOKENS: &str = "CREATE TABLE IF NOT EXISTS osd1_tokens (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,
    role TEXT NOT NULL,
    created_at INTEGER NOT NULL
)";
const INSERT_TOKEN: &str = "INSERT INTO osd1_tokens (name, token_hash, role, created_at)
SELECT ?1, ?2, ?3, ?4
WHERE (SELECT COUNT(*) FROM osd1_tokens) < 64";
const LIST_TOKENS: &str = "SELECT id, name, role, created_at FROM osd1_tokens ORDER BY id";
const DELETE_TOKEN: &str = "DELETE FROM osd1_tokens WHERE id = ?1";
const TABLE_EXISTS: &str =
    "SELECT 1 AS present FROM sqlite_master WHERE type = 'table' AND name = 'osd1_tokens'";

pub(crate) fn token_hash(secret: &str) -> String {
    let digest = Sha256::digest(secret.as_bytes());
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        hex.push(char::from(b"0123456789abcdef"[(byte >> 4) as usize]));
        hex.push(char::from(b"0123456789abcdef"[(byte & 0xf) as usize]));
    }
    hex
}

/// Compare two secrets by their hashes so the loop does not stop early.
pub(crate) fn secrets_match(presented: &str, expected: &str) -> bool {
    let left = token_hash(presented);
    let right = token_hash(expected);
    let (left, right) = (left.as_bytes(), right.as_bytes());
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right) {
        diff |= a ^ b;
    }
    diff == 0
}

pub(crate) async fn session(
    State(state): State<AppState>,
    Path((account, database)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    match route_target(&state, &database) {
        Target::Local => {}
        Target::Proxy(upstream) => {
            return forward(
                &state,
                &upstream,
                &account,
                &database,
                "GET",
                "session",
                &headers,
                &[],
            )
            .await;
        }
        Target::Unknown => {
            return unknown_database(&database);
        }
    }
    let caller = match authorize(&state, &headers) {
        Ok(caller) => caller,
        Err(response) => return *response,
    };
    json_response(
        StatusCode::OK,
        SessionBody {
            role: caller.role_name(),
            manage_tokens: caller.can_manage_tokens(),
        },
    )
}

pub(crate) async fn list(
    State(state): State<AppState>,
    Path((account, database)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    match route_target(&state, &database) {
        Target::Local => list_local(&state, &headers).await,
        Target::Proxy(upstream) => {
            forward(
                &state,
                &upstream,
                &account,
                &database,
                "GET",
                "tokens",
                &headers,
                &[],
            )
            .await
        }
        Target::Unknown => unknown_database(&database),
    }
}

pub(crate) async fn create(
    State(state): State<AppState>,
    Path((account, database)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    match route_target(&state, &database) {
        Target::Local => create_local(&state, &headers, &body).await,
        Target::Proxy(upstream) => {
            forward(
                &state, &upstream, &account, &database, "POST", "tokens", &headers, &body,
            )
            .await
        }
        Target::Unknown => unknown_database(&database),
    }
}

pub(crate) async fn delete(
    State(state): State<AppState>,
    Path((account, database, token_id)): Path<(String, String, String)>,
    headers: HeaderMap,
) -> Response {
    let id: i64 = match token_id.parse() {
        Ok(id) if id >= 1 => id,
        _ => return bad_request("token id must be an integer of 1 or more"),
    };
    match route_target(&state, &database) {
        Target::Local => delete_local(&state, &headers, id).await,
        Target::Proxy(upstream) => {
            forward(
                &state,
                &upstream,
                &account,
                &database,
                "DELETE",
                &format!("tokens/{id}"),
                &headers,
                &[],
            )
            .await
        }
        Target::Unknown => unknown_database(&database),
    }
}

async fn forward(
    state: &AppState,
    upstream: &str,
    account: &str,
    database: &str,
    method: &str,
    suffix: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> Response {
    if let Err(response) = crate::authorize_forward(state, headers) {
        return *response;
    }
    proxy(
        state, upstream, account, database, method, suffix, headers, body,
    )
    .await
}

async fn list_local(state: &AppState, headers: &HeaderMap) -> Response {
    if let Err(response) = require_manager(state, headers) {
        return response;
    }
    match table_present(state, headers).await {
        Ok(false) => return json_response(StatusCode::OK, TokenList { tokens: Vec::new() }),
        Ok(true) => {}
        Err(response) => return response,
    }
    let response = match run_internal(state, headers, LIST_TOKENS.to_string(), Vec::new()).await {
        Ok(response) => response,
        Err(response) => return response,
    };
    let Ok(tokens) = rows_to_public(&response) else {
        return fail(
            StatusCode::BAD_REQUEST,
            ERROR_SQL,
            "token list is unreadable",
        );
    };
    json_response(StatusCode::OK, TokenList { tokens })
}

async fn create_local(state: &AppState, headers: &HeaderMap, body: &[u8]) -> Response {
    if let Err(response) = require_manager(state, headers) {
        return response;
    }
    let (name, role) = match parse_create(body) {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    let secret = match random_token() {
        Ok(secret) => secret,
        Err(message) => return fail(StatusCode::INTERNAL_SERVER_ERROR, ERROR_SQL, message),
    };
    if let Err(response) = run_internal(state, headers, ENSURE_TOKENS.to_string(), Vec::new()).await
    {
        return response;
    }
    let created_at = unix_millis();
    let inserted = match run_internal(
        state,
        headers,
        INSERT_TOKEN.to_string(),
        vec![
            SqlValue::Text(name.clone()),
            SqlValue::Text(token_hash(&secret)),
            SqlValue::Text(role.as_str().to_string()),
            SqlValue::Integer(created_at),
        ],
    )
    .await
    {
        Ok(response) => response,
        Err(response) => return response,
    };
    let Some(statement) = inserted.statements.last() else {
        return fail(StatusCode::BAD_REQUEST, ERROR_SQL, "token was not stored");
    };
    if statement.meta.changes == 0 {
        return bad_request("token limit is 64");
    }
    json_response(
        StatusCode::OK,
        CreatedToken {
            id: statement.meta.last_row_id,
            name,
            role: role.as_str(),
            token: secret,
            created_at,
        },
    )
}

async fn delete_local(state: &AppState, headers: &HeaderMap, id: i64) -> Response {
    if let Err(response) = require_manager(state, headers) {
        return response;
    }
    match table_present(state, headers).await {
        Ok(false) => return token_missing(),
        Ok(true) => {}
        Err(response) => return response,
    }
    let response = match run_internal(
        state,
        headers,
        DELETE_TOKEN.to_string(),
        vec![SqlValue::Integer(id)],
    )
    .await
    {
        Ok(response) => response,
        Err(response) => return response,
    };
    let changes = response
        .statements
        .last()
        .map(|statement| statement.meta.changes)
        .unwrap_or(0);
    if changes == 0 {
        return token_missing();
    }
    json_response(StatusCode::OK, DeletedBody { deleted: true })
}

fn require_manager(state: &AppState, headers: &HeaderMap) -> Result<Caller, Response> {
    match authorize(state, headers) {
        Ok(caller) if caller.can_manage_tokens() => Ok(caller),
        Ok(caller) => Err(forbidden_tokens(caller)),
        Err(response) => Err(*response),
    }
}

async fn table_present(state: &AppState, headers: &HeaderMap) -> Result<bool, Response> {
    let response = run_internal(state, headers, TABLE_EXISTS.to_string(), Vec::new()).await?;
    let present = response
        .statements
        .first()
        .is_some_and(|statement| !statement.rows.is_empty());
    Ok(present)
}

async fn run_internal(
    state: &AppState,
    headers: &HeaderMap,
    sql: String,
    params: Vec<SqlValue>,
) -> Result<SqlResponse, Response> {
    let request = SqlRequest {
        sql,
        params,
        shape: osd1_types::ResultShape::Objects,
        deadline: None,
        min_commit_index: None,
        access: SqlAccess::Full,
        internal: true,
    };
    let response = execute_result(state, headers, request).await?;
    state.metrics.observe_sql(
        "ok",
        osd1_types::ResultShape::Objects,
        Some(observation_from(&response)),
    );
    Ok(response)
}

fn parse_create(body: &[u8]) -> Result<(String, TokenRole), Response> {
    let value: Value = serde_json::from_slice(body).map_err(|_| bad_request("malformed json"))?;
    let Some(object) = value.as_object() else {
        return Err(bad_request("name is required"));
    };
    let name = object
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if name.is_empty() || name.chars().count() > 64 || name.chars().any(char::is_control) {
        return Err(bad_request("name must be 1 to 64 characters"));
    }
    let role = object
        .get("role")
        .and_then(Value::as_str)
        .and_then(TokenRole::parse)
        .ok_or_else(|| bad_request("role must be read, write, or admin"))?;
    Ok((name.to_string(), role))
}

fn rows_to_public(response: &SqlResponse) -> Result<Vec<PublicToken>, ()> {
    let Some(statement) = response.statements.first() else {
        return Ok(Vec::new());
    };
    let mut tokens = Vec::with_capacity(statement.rows.len());
    for row in &statement.rows {
        let id = match row.first() {
            Some(SqlValue::Integer(id)) => *id,
            _ => return Err(()),
        };
        let name = match row.get(1) {
            Some(SqlValue::Text(name)) => name.clone(),
            _ => return Err(()),
        };
        let role = match row.get(2) {
            Some(SqlValue::Text(role)) => role.clone(),
            _ => return Err(()),
        };
        let created_at = match row.get(3) {
            Some(SqlValue::Integer(created_at)) => *created_at,
            _ => return Err(()),
        };
        tokens.push(PublicToken {
            id,
            name,
            role,
            created_at,
        });
    }
    Ok(tokens)
}

fn unknown_database(database: &str) -> Response {
    fail(
        StatusCode::NOT_FOUND,
        ERROR_BAD_REQUEST,
        format!("unknown database {database}"),
    )
}

fn token_missing() -> Response {
    fail(
        StatusCode::NOT_FOUND,
        ERROR_BAD_REQUEST,
        "token was not found",
    )
}

fn random_token() -> Result<String, String> {
    let mut bytes = [0u8; 32];
    let mut file = std::fs::File::open("/dev/urandom").map_err(|error| error.to_string())?;
    file.read_exact(&mut bytes)
        .map_err(|error| error.to_string())?;
    Ok(format!("osd1_{}", base64url(&bytes)))
}

fn base64url(bytes: &[u8]) -> String {
    const TABLE: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    let mut index = 0;
    while index + 3 <= bytes.len() {
        let n = ((bytes[index] as u32) << 16)
            | ((bytes[index + 1] as u32) << 8)
            | (bytes[index + 2] as u32);
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(TABLE[((n >> 6) & 63) as usize] as char);
        out.push(TABLE[(n & 63) as usize] as char);
        index += 3;
    }
    if index < bytes.len() {
        let mut n = (bytes[index] as u32) << 16;
        if index + 1 < bytes.len() {
            n |= (bytes[index + 1] as u32) << 8;
        }
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        if index + 1 < bytes.len() {
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
        }
    }
    out
}

fn unix_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Serialize)]
struct SessionBody {
    role: &'static str,
    manage_tokens: bool,
}

#[derive(Serialize)]
struct TokenList {
    tokens: Vec<PublicToken>,
}

#[derive(Serialize)]
struct PublicToken {
    id: i64,
    name: String,
    role: String,
    created_at: i64,
}

#[derive(Serialize)]
struct CreatedToken {
    id: i64,
    name: String,
    role: &'static str,
    token: String,
    created_at: i64,
}

#[derive(Serialize)]
struct DeletedBody {
    deleted: bool,
}
