//! Management API authentication middleware (SEC-C1).
//!
//! Every route except the public ones (login endpoints, health checks,
//! static dashboard assets, MQTT-over-WebSocket) requires credentials.
//! The middleware resolves them, enforces the must-change-password gate
//! and the viewer read-only rule, and publishes the resolved
//! [`TokenInfo`] into request extensions for handlers.

use axum::{
    extract::{Extension, Request},
    http::{HeaderMap, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};

use crate::admin_users::AdminRole;
use crate::v5::api_keys::{KeyDecision, KeyGrant, KeyRole, PathAccess, ResolvedApiKey};
use crate::v5::auth::{authenticated_user, effective_user_scopes, TokenInfo};
use crate::ApiState;

/// Credentials presented on a management API request.
///
/// The management API accepts these credentials:
/// - the token of a user who logged in (`Authorization: Bearer`);
/// - an API key that `POST /api_key` made
///   ([`crate::v5::api_keys::ApiKeyStore`]): `Authorization: Basic
///   base64(api_key:api_secret)` as in the reference API, or the secret
///   as `Authorization: Bearer <api_secret>` as an extension;
/// - an operator key from the environment of the process
///   ([`crate::api_keys::ApiKeyStore`]), as a bearer credential.
///
/// [`resolve_credentials`] is the one place that gives an identity.
#[derive(Debug)]
pub enum Credentials {
    Bearer(String),
    Basic { username: String, secret: String },
}

/// Parse the `Authorization` header into [`Credentials`].
/// Only the `Bearer` and `Basic` schemes (case-insensitive) are accepted;
/// anything else, including a bare token with no scheme, returns `None`.
pub fn parse_credentials(headers: &HeaderMap) -> Option<Credentials> {
    let value = headers.get("authorization")?.to_str().ok()?;
    if let Some(token) = strip_scheme(value, "Bearer") {
        if token.is_empty() {
            return None;
        }
        return Some(Credentials::Bearer(token.to_string()));
    }
    if let Some(decoded) = strip_scheme(value, "Basic") {
        let bytes = base64_decode(decoded)?;
        let text = String::from_utf8(bytes).ok()?;
        let (username, secret) = text.split_once(':')?;
        if username.is_empty() {
            return None;
        }
        return Some(Credentials::Basic {
            username: username.to_string(),
            secret: secret.to_string(),
        });
    }
    None
}

/// The identity of a request, and the grant when the credential is an
/// API key of the key store.
#[derive(Debug, Clone)]
pub struct ResolvedIdentity {
    pub info: TokenInfo,
    /// `Some` for an API key that `POST /api_key` made. The middleware
    /// applies the role and the scopes to the request path. `None` for a
    /// user token and for an operator key from the environment.
    pub key_grant: Option<KeyGrant>,
    /// True for the token of a dashboard user. The middleware applies the
    /// effective dashboard scopes to the request path. False for an API
    /// key and for an operator key from the environment.
    pub is_login_user: bool,
}

/// The lifetime of the identity of one API-key request. The key does
/// not expire. Each request finds the key again, thus this time must
/// only be longer than one request.
const API_KEY_IDENTITY_TTL: std::time::Duration = std::time::Duration::from_secs(60 * 60);

/// Resolve credentials to an authenticated identity.
///
/// The order for a Bearer credential is: the token of a user (the role is
/// read again from the user store, and the token of a removed user does
/// not work), then an API key of the key store, then an operator key from
/// the environment. A Basic credential is an API key of the key store:
/// the user name is the `api_key` identifier and the password is the
/// `api_secret`. The key store gives no identity to a disabled key or to
/// an expired key.
///
/// An API key of the key store has the name `api-key:<name>` in the audit
/// log. A `viewer` or `publisher` key has the viewer role of a user who
/// logged in, and an `administrator` key has the administrator role. The role and the scopes
/// limit the paths (see [`crate::v5::api_keys::key_decision`]). An
/// operator key from the environment has no scopes and no path limit: the
/// person who sets the environment of the process controls the broker
/// already.
pub fn resolve_credentials(state: &ApiState, headers: &HeaderMap) -> Option<ResolvedIdentity> {
    let identity = match parse_credentials(headers)? {
        Credentials::Bearer(token) => {
            if let Some(info) = authenticated_user(state, headers) {
                ResolvedIdentity {
                    info,
                    key_grant: None,
                    is_login_user: true,
                }
            } else if let Some(key) = state.api_keys.resolve(&token) {
                key_identity(key)
            } else {
                state
                    .operator_api_keys
                    .resolve(&token)
                    .map(|info| ResolvedIdentity {
                        info,
                        key_grant: None,
                        is_login_user: false,
                    })?
            }
        }
        Credentials::Basic { username, secret } => state
            .api_keys
            .resolve_basic(&username, &secret)
            .map(key_identity)?,
    };
    if let Some(tenant) = identity.info.role.tenant() {
        if broker_config::is_reserved_tenant_namespace(tenant) {
            return None;
        }
    }
    Some(identity)
}

/// The identity of a request that an API key of the key store signed.
fn key_identity(key: ResolvedApiKey) -> ResolvedIdentity {
    let role = match (key.grant.role, key.namespace) {
        (KeyRole::Viewer | KeyRole::Publisher, Some(ns)) => AdminRole::TenantViewer(ns),
        (KeyRole::Viewer | KeyRole::Publisher, None) => AdminRole::Viewer,
        (KeyRole::Administrator, Some(ns)) => AdminRole::TenantAdministrator(ns),
        (KeyRole::Administrator, None) => AdminRole::Administrator,
    };
    ResolvedIdentity {
        info: TokenInfo {
            username: format!("api-key:{}", key.name),
            role,
            expires_at: std::time::Instant::now() + API_KEY_IDENTITY_TTL,
            must_change_password: false,
            scopes: None,
        },
        key_grant: Some(key.grant),
        is_login_user: false,
    }
}

fn strip_scheme<'a>(value: &'a str, scheme: &str) -> Option<&'a str> {
    if value.len() > scheme.len()
        && value[..scheme.len()].eq_ignore_ascii_case(scheme)
        && value[scheme.len()..].starts_with(' ')
    {
        Some(value[scheme.len() + 1..].trim())
    } else {
        None
    }
}

fn base64_decode(input: &str) -> Option<Vec<u8>> {
    use base64::engine::general_purpose::STANDARD as BASE64;
    use base64::Engine;
    BASE64.decode(input.trim()).ok()
}

fn unauthorized(message: &str) -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(serde_json::json!({ "code": "UNAUTHORIZED", "message": message })),
    )
        .into_response()
}

fn password_change_required() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({
            "code": "PASSWORD_CHANGE_REQUIRED",
            "message": "password change required before using the API"
        })),
    )
        .into_response()
}

/// Set by the middleware on each request: true when the caller is a full
/// administrator (the administrator role with no explicit scope list).
#[derive(Debug, Clone, Copy)]
pub struct FullAdministrator(pub bool);

/// Set by the middleware on each request: true when the caller is a global
/// administrator with no explicit scope list or with the `system` scope.
#[derive(Clone, Copy, Debug)]
pub struct TenantManager(pub bool);

/// Fallible extractor that allows only requests carrying [`TenantManager(true)`].
pub struct RequireTenantManager;

#[async_trait::async_trait]
impl<S> axum::extract::FromRequestParts<S> for RequireTenantManager
where
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        match parts.extensions.get::<TenantManager>() {
            Some(TenantManager(true)) => Ok(Self),
            _ => Err(crate::errors::ApiError::Forbidden(
                "tenant manager role or system scope required".to_string(),
            )
            .into_response()),
        }
    }
}

fn scope_forbidden() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({
            "code": "FORBIDDEN",
            "message": "this API key does not have the right to call this path"
        })),
    )
        .into_response()
}

fn login_scope_forbidden() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({
            "code": "FORBIDDEN",
            "message": "the scopes of this user do not allow this path"
        })),
    )
        .into_response()
}

/// Canonical form of a request path for the scope check.
/// The function removes empty and dot segments, resolves `..` and
/// percent-decodes each segment. A malformed escape, a NUL or a segment
/// that decodes to a leading slash returns `None`, and the caller denies
/// the request. An encoded slash inside a segment stays in that segment.
fn canonical_scope_path(path: &str) -> Option<String> {
    let mut segments: Vec<String> = Vec::new();
    for raw in path.split('/') {
        if raw.is_empty() {
            continue;
        }
        let decoded = percent_decode(raw)?;
        if decoded.starts_with('/') || decoded.contains('\0') {
            return None;
        }
        match decoded.as_str() {
            "." => {}
            ".." => {
                segments.pop();
            }
            _ => segments.push(decoded.replace('/', "%2F")),
        }
    }
    Some(format!("/{}", segments.join("/")))
}

/// True for a management path that any authenticated dashboard user can
/// call, whatever the explicit scope list. These are the public paths of
/// the reference scope map plus the public status paths.
/// Only the caller's own password change is public. Another user's
/// password change needs `user_management`. The MFA self-service route
/// stays public for the caller; the handler needs `mfa_management` for
/// another user.
fn login_public_path(segments: &[&str], username: &str) -> bool {
    match segments {
        ["status"]
        | ["error_codes"]
        | ["logout"]
        | ["user_scopes"]
        | ["current_user"]
        | ["current_user", ..]
        | ["api_key_scopes"]
        | ["schemas"]
        | ["schemas", _]
        | ["sso", "mfa", ..]
        | ["sso", "running"]
        | ["sso", "login", _]
        | ["sso", "oidc", "callback"]
        | ["sso", "saml", "acs"]
        | ["sso", "saml", "metadata"]
        | ["sso", "token_exchange"] => true,
        ["users", name, "change_pwd"] => *name == username,
        _ => false,
    }
}

/// The login-only scope of a management path, when it has one.
fn login_scope_for_path(segments: &[&str]) -> Option<&'static str> {
    match segments {
        ["api_key"] | ["api_key", _] => Some("api_key_management"),
        ["users"] | ["users", _] => Some("user_management"),
        ["users", _, "change_pwd"] => Some("user_management"),
        ["users", _, "mfa"] => Some("mfa_management"),
        ["sso"] | ["sso", _] => Some("sso_management"),
        _ => None,
    }
}

/// Strip `/api/v1` only at a path boundary (end of path or `/`).
/// Paths such as `/api/v10/...` and bare unprefixed paths return `None`.
fn strip_api_prefix(path: &str) -> Option<&str> {
    let rest = path.strip_prefix("/api/v1")?;
    if rest.is_empty() || rest.starts_with('/') {
        Some(rest)
    } else {
        None
    }
}

/// Tenant roles may reach only routes whose handlers enforce the tenant boundary.
/// All other management routes operate on global broker state. Keep this
/// allowlist aligned with the handlers when adding a tenant-facing route.
fn tenant_may_call(tenant: &str, method: &axum::http::Method, path: &str) -> bool {
    let Some(relative) = strip_api_prefix(path) else {
        return false;
    };
    let segments: Vec<&str> = relative
        .split('/')
        .filter(|part| !part.is_empty())
        .collect();
    let get = *method == axum::http::Method::GET;
    let delete = *method == axum::http::Method::DELETE;
    match segments.as_slice() {
        ["mt", "ns", ns, "client_count" | "client_list" | "metrics" | "config"] => {
            *ns == tenant && get
        }
        ["mt", "ns", ns, "kick_all_clients"] => {
            *ns == tenant && *method == axum::http::Method::POST
        }
        // These identities and resources are filtered by caller tenant in
        // their handlers. The scope and viewer checks still apply below.
        ["logout" | "current_user" | "user_scopes" | "api_key_scopes"] => true,
        ["sso", "mfa", "setup" | "setup_info" | "verify"] => true,
        ["users"] | ["users", _] | ["users", _, "change_pwd"] => true,
        ["api_key"] | ["api_key", _] => true,
        // Rule engine read-only catalogue & SQL tester (bounded by spawn_blocking + semaphores).
        ["rule_engine"] => get,
        ["rule_events"] => get,
        ["rule_test"] => *method == axum::http::Method::POST,
        ["rules", "functions" | "sources"] => get,
        // Legacy global rule test remains super-admin only.
        ["rules", "test"] => false,
        ["rules"] | ["rules", _] => true,
        ["rules", _, "test"] => *method == axum::http::Method::POST,
        ["rules", _, "metrics"] => get,
        ["rules", _, "metrics", "reset"] => *method == axum::http::Method::PUT,
        ["connectors"]
        | ["connectors", _]
        | ["connectors", _, "enable", _]
        | ["connectors", _, _] => true,
        ["connectors_probe"] | ["actions_probe"] => *method == axum::http::Method::POST,
        ["schemas", "connectors" | "actions"] => get,
        ["action_types"] => get,
        ["nodes", _, "connectors", _, _] => true,
        ["actions"] | ["actions", _] | ["actions_summary"] => true,
        ["actions", _, "enable", _] => *method == axum::http::Method::PUT,
        ["actions", _, "metrics"] => get,
        ["actions", _, "metrics", "reset"] => *method == axum::http::Method::PUT,
        ["actions", _, _] => *method == axum::http::Method::POST,
        ["audit"] => get,
        ["banned"] => get || *method == axum::http::Method::POST,
        ["banned", _, _] => delete,
        ["subscriptions"] => get,
        ["mqtt", "retainer", "messages"] => get,
        ["mqtt", "retainer", "message", _] => get || delete,
        ["mqtt", "delayed", "messages"] => get,
        ["mqtt", "delayed", "messages", _, _] => get || delete,
        ["mqtt", "delayed", "messages", _] => delete,
        ["certs", "ns", ns, "list"] => *ns == tenant && get,
        ["certs", "ns", ns, "name", _] => *ns == tenant,
        ["prometheus", "namespaced_stats" | "data_integration"] => get,
        ["direct", ..] => false,
        _ => false,
    }
}

/// True when a tenant-scoped caller accesses one of its own namespace routes
/// mapped to `PathAccess::AdminScope(_)`.
fn tenant_own_mt_ns(role: &AdminRole, method: &axum::http::Method, path: &str) -> bool {
    matches!(
        crate::v5::api_keys::access_for_path(path),
        PathAccess::AdminScope(_)
    ) && role
        .tenant()
        .is_some_and(|tenant| tenant_may_call(tenant, method, path))
}

/// True when the effective scopes of a dashboard user allow the path.
/// The function mirrors the API key access table. The login-only scopes
/// replace the role-only rule of that table.
fn user_may_call(info: &TokenInfo, path: &str) -> bool {
    if let Some(tenant) = info.role.tenant() {
        if broker_config::is_reserved_tenant_namespace(tenant) {
            return false;
        }
    }
    let relative = strip_api_prefix(path).unwrap_or(path);
    let segments: Vec<&str> = relative
        .split('/')
        .filter(|part| !part.is_empty())
        .collect();
    if login_public_path(&segments, &info.username) {
        return true;
    }
    let effective = effective_user_scopes(info.role.clone(), &info.scopes);
    let has_scope = |name: &str| effective.iter().any(|scope| scope == name);
    if let Some(needed) = login_scope_for_path(&segments) {
        return has_scope(needed);
    }
    if segments == ["features"] {
        return has_scope("system");
    }
    match crate::v5::api_keys::access_for_path(path) {
        PathAccess::Anonymous => true,
        PathAccess::AnyKey => match &info.scopes {
            Some(list) => !list.is_empty(),
            None => true,
        },
        PathAccess::Scope(needed) => has_scope(needed),
        PathAccess::AdminScope(needed) => {
            info.role == AdminRole::Administrator && has_scope(needed)
        }
        PathAccess::RoleOnly => match &info.scopes {
            Some(_) => false,
            None => info.role.is_administrator(),
        },
        // A dashboard login user holds a bearer token. The public list
        // and the login-only scopes handle each bearer-only route above.
        PathAccess::BearerOnly => true,
        // Unscoped global administrators reach the router so unknown/removed
        // routes return 404; viewers, tenant admins, and scoped callers fail
        // closed with 403.
        PathAccess::Closed => {
            info.scopes.is_none() && matches!(info.role, AdminRole::Administrator)
        }
    }
}

/// The answer to a key that calls an operation which the reference lists
/// for a bearer token only. `POST /logout` documents 401 and the other
/// operations document 403 or nothing, thus they get 403.
fn login_only(path: &str) -> Response {
    if strip_api_prefix(path.trim_end_matches('/')) == Some("/logout") {
        return unauthorized("this operation needs the token of a user who logged in");
    }
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({
            "code": "FORBIDDEN",
            "message": "this operation needs the token of a user who logged in"
        })),
    )
        .into_response()
}

/// Return `true` when every `tenant` or `ns` query parameter is absent,
/// empty after decoding, or equals the caller's tenant namespace.
/// Keys and values decode `+` as space and `%XX` escapes; malformed
/// percent-encoding returns `false` so the caller fails closed with 403.
fn query_tenant_matches(query: Option<&str>, tenant: &str) -> bool {
    let Some(query) = query else {
        return true;
    };
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let Some((raw_key, raw_value)) = pair.split_once('=') else {
            continue;
        };
        let Some(key) = query_decode(raw_key) else {
            return false;
        };
        if key != "tenant" && key != "ns" {
            continue;
        }
        let Some(value) = query_decode(raw_value) else {
            return false;
        };
        if !value.is_empty() && value != tenant {
            return false;
        }
    }
    true
}

fn query_decode(part: &str) -> Option<String> {
    percent_decode(&part.replace('+', " "))
}

fn forbidden() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({
            "code": "FORBIDDEN",
            "message": "insufficient permissions"
        })),
    )
        .into_response()
}

/// Path of `PUT`/`POST /api/v1/users/<own username>/change_pwd`, the one
/// mutating route a must-change-password user may still call. The username
/// segment is percent-decoded before comparing; malformed encodings never
/// match.
pub(crate) fn is_own_change_pwd(method: &axum::http::Method, path: &str, username: &str) -> bool {
    if *method != axum::http::Method::PUT && *method != axum::http::Method::POST {
        return false;
    }
    let Some(rest) = strip_api_prefix(path).and_then(|r| r.strip_prefix("/users/")) else {
        return false;
    };
    let Some((name, tail)) = rest.split_once('/') else {
        return false;
    };
    if tail != "change_pwd" {
        return false;
    }
    let Some(decoded) = percent_decode(name) else {
        return false;
    };
    decoded == username
}

/// Tiny `%XX` percent-decoder for a single path segment. Returns `None`
/// on malformed encodings (`%` not followed by two hex digits, including
/// a truncated tail).
fn percent_decode(segment: &str) -> Option<String> {
    let bytes = segment.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hi = hex_val(bytes[i + 1])?;
            let lo = hex_val(bytes[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// True for the three routes with which a user enrols MFA. A viewer can
/// call them, and the route functions let a viewer name only that viewer
/// (see `v5::mfa::caller_may_target`).
fn is_mfa_self_service(method: &axum::http::Method, path: &str) -> bool {
    *method == axum::http::Method::POST
        && matches!(
            strip_api_prefix(path),
            Some("/sso/mfa/setup" | "/sso/mfa/setup_info" | "/sso/mfa/verify")
        )
}

/// Require authentication on every route behind this layer.
///
/// Exemptions are structural: public routes (login, health, dashboard
/// assets, `/ws/mqtt`) never pass through here. Inside, the only
/// exemptions are logout and current_user plus a user's own password
/// change while `must_change_password` is set, and GET-only access for
/// viewers. A viewer can also call the three MFA enrolment routes for
/// that viewer.
pub async fn require_api_auth(
    Extension(state): Extension<ApiState>,
    req: Request,
    next: Next,
) -> Response {
    // Because the auth middleware wraps the merged router's fallback,
    // unmatched non-API paths (such as the removed dashboard routes)
    // arrive here with no `MatchedPath`. Return 404 directly instead of
    // 401 while keeping auth enforcement on `/api/*` paths (including
    // malformed ones such as `/api/v1/%zz` and `/api/v1//logout`).
    if req
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .is_none()
        && !req.uri().path().starts_with("/api/")
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(identity) = resolve_credentials(&state, req.headers()) else {
        return unauthorized("missing or invalid credentials");
    };
    let method = req.method().clone();
    let Some(path) = canonical_scope_path(req.uri().path()) else {
        return forbidden();
    };
    if let Some(grant) = &identity.key_grant {
        let tenant_mt_allowed = tenant_own_mt_ns(&identity.info.role, &method, &path)
            && grant.role != KeyRole::Publisher
            && grant
                .scopes
                .as_ref()
                .is_none_or(|list| list.iter().any(|scope| scope == "system"));
        if !tenant_mt_allowed {
            match crate::v5::api_keys::key_decision(grant, &path) {
                KeyDecision::Allowed => {}
                KeyDecision::LoginOnly => return login_only(&path),
                KeyDecision::Forbidden => return scope_forbidden(),
            }
        }
    }
    // The full administrator may read raw secrets: the administrator role
    // with no explicit scope list, for a key, a login user or an operator key.
    let full_admin = FullAdministrator(
        identity.info.role == AdminRole::Administrator
            && identity.info.scopes.is_none()
            && identity
                .key_grant
                .as_ref()
                .is_none_or(|grant| grant.scopes.is_none() && grant.role == KeyRole::Administrator),
    );
    let has_system_scope = |scopes: &Option<Vec<String>>| {
        scopes
            .as_ref()
            .is_none_or(|list| list.iter().any(|scope| scope == "system"))
    };
    let tenant_manager = TenantManager(
        identity.info.role == AdminRole::Administrator
            && has_system_scope(&identity.info.scopes)
            && identity.key_grant.as_ref().is_none_or(|grant| {
                grant.role == KeyRole::Administrator && has_system_scope(&grant.scopes)
            }),
    );
    let info = identity.info;
    if identity.is_login_user && !user_may_call(&info, &path) {
        let tenant_mt_allowed = tenant_own_mt_ns(&info.role, &method, &path)
            && info
                .scopes
                .as_ref()
                .is_none_or(|list| list.iter().any(|scope| scope == "system"));
        if !tenant_mt_allowed {
            return login_scope_forbidden();
        }
    }
    // `resolve_credentials` already loaded the user fresh from the store
    // (revoking tokens of deleted users), so `info` carries the current
    // role and `must_change_password` with no second `admin_users.get`.
    let must_change = info.must_change_password;

    let is_logout =
        method == axum::http::Method::POST && strip_api_prefix(&path) == Some("/logout");
    let is_current_user =
        method == axum::http::Method::GET && strip_api_prefix(&path) == Some("/current_user");
    let own_change = is_own_change_pwd(&method, &path, &info.username);
    let is_publisher_publish = identity.key_grant.as_ref().is_some_and(|grant| {
        grant.role == KeyRole::Publisher
            && crate::v5::api_keys::access_for_path(&path) == PathAccess::Scope("publish")
    });

    if must_change && !(own_change || is_logout || is_current_user) {
        return password_change_required();
    }
    if info.role.is_viewer()
        && !(method == axum::http::Method::GET
            || is_logout
            || own_change
            || is_mfa_self_service(&method, &path)
            || is_publisher_publish)
    {
        return forbidden();
    }
    if let Some(tenant) = info.role.tenant() {
        if !tenant_may_call(tenant, &method, &path) {
            return forbidden();
        }
        if !query_tenant_matches(req.uri().query(), tenant) {
            return forbidden();
        }
    }

    let audited = matches!(method.as_str(), "POST" | "PUT" | "DELETE");
    let query_ns = req.uri().query().and_then(|q| {
        q.split('&').find_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            if k == "ns" && !v.trim().is_empty() {
                Some(v.trim().to_string())
            } else {
                None
            }
        })
    });
    let mut req = req;
    req.extensions_mut().insert(info.clone());
    req.extensions_mut().insert(full_admin);
    req.extensions_mut().insert(tenant_manager);
    let started = std::time::Instant::now();
    let response = next.run(req).await;
    // Management audit (W2-28): one fire-and-forget entry per
    // authenticated management write, recorded after the response so
    // the audited request never waits on the ring. Reads make no
    // record: the documented audit methods are post, put and delete.
    // Management-plane only; publish and deliver never pass through
    // here. The peer address is not available in this layer without
    // connection info, so the record carries no address and the render
    // omits `source_ip`.
    if !audited {
        return response;
    }
    let status = response.status().as_u16();
    let exec_tenant = info
        .role
        .tenant()
        .map(str::to_string)
        .or(query_ns)
        .unwrap_or_else(|| broker_session::tenant::DEFAULT_TENANT_ID.to_string());
    let http_request = if strip_api_prefix(&path).is_some_and(|r| r.starts_with("/rules")) {
        Some(serde_json::json!({ "namespace": exec_tenant }))
    } else {
        None
    };
    state.audit.record(crate::v5::audit::AuditRecordInput {
        created_at_us: crate::v5::audit::now_micros(),
        node: state.node_id.clone(),
        from: crate::v5::audit::AUDIT_FROM.to_string(),
        source: info.username.clone(),
        source_ip: String::new(),
        operation_id: path.clone(),
        operation_type: crate::v5::audit::operation_type_for_path(&path),
        operation_result: crate::v5::audit::outcome_for_status(status).to_string(),
        http_method: method.as_str().to_lowercase(),
        http_status_code: status,
        duration_ms: started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,
        tenant: exec_tenant,
        http_request,
    });
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers_with(value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", value.parse().expect("header value"));
        headers
    }

    #[test]
    fn parses_bearer_case_insensitively() {
        let creds = parse_credentials(&headers_with("Bearer abc123")).expect("bearer");
        assert!(matches!(creds, Credentials::Bearer(ref t) if t == "abc123"));
        let creds = parse_credentials(&headers_with("bearer abc123")).expect("lowercase");
        assert!(matches!(creds, Credentials::Bearer(ref t) if t == "abc123"));
    }

    #[test]
    fn parses_basic_credentials() {
        // "admin:secret" in base64.
        let creds = parse_credentials(&headers_with("Basic YWRtaW46c2VjcmV0")).expect("basic");
        match creds {
            Credentials::Basic { username, secret } => {
                assert_eq!(username, "admin");
                assert_eq!(secret, "secret");
            }
            other => panic!("expected Basic, got {other:?}"),
        }
    }

    #[test]
    fn rejects_missing_and_empty_credentials() {
        assert!(parse_credentials(&HeaderMap::new()).is_none());
        assert!(parse_credentials(&headers_with("Bearer ")).is_none());
        assert!(parse_credentials(&headers_with("Basic !!!not-base64!!!")).is_none());
    }

    #[test]
    fn a_basic_credential_with_an_empty_user_name_is_refused() {
        // ":secret" in base64.
        assert!(parse_credentials(&headers_with("Basic OnNlY3JldA==")).is_none());
    }

    #[test]
    fn matches_own_change_pwd_path() {
        let put = axum::http::Method::PUT;
        assert!(is_own_change_pwd(
            &put,
            "/api/v1/users/admin/change_pwd",
            "admin"
        ));
        assert!(!is_own_change_pwd(
            &put,
            "/api/v1/users/other/change_pwd",
            "admin"
        ));
        assert!(!is_own_change_pwd(
            &axum::http::Method::GET,
            "/api/v1/users/admin/change_pwd",
            "admin"
        ));
        assert!(!is_own_change_pwd(&put, "/api/v1/users/admin", "admin"));
    }

    #[test]
    fn canonical_scope_path_removes_trailing_slash_and_dot_segments() {
        assert_eq!(
            canonical_scope_path("/api/v1/users/").as_deref(),
            Some("/api/v1/users")
        );
        assert_eq!(
            canonical_scope_path("/api/v1/metrics/../users").as_deref(),
            Some("/api/v1/users")
        );
        assert_eq!(
            canonical_scope_path("/api/v1/./users").as_deref(),
            Some("/api/v1/users")
        );
    }

    #[test]
    fn canonical_scope_path_decodes_and_refuses_encoded_slashes() {
        assert_eq!(
            canonical_scope_path("/api/v1/%75sers").as_deref(),
            Some("/api/v1/users")
        );
        assert_eq!(
            canonical_scope_path("/api/v1/%2e%2e/users").as_deref(),
            Some("/api/users")
        );
        assert_eq!(canonical_scope_path("/api/v1/%2fetc"), None);
        assert_eq!(canonical_scope_path("/api/v1/%zz"), None);
    }

    #[test]
    fn reserved_tenant_identity_is_rejected() {
        let reserved_info = TokenInfo {
            username: "bad".to_string(),
            role: AdminRole::TenantAdministrator("global".to_string()),
            expires_at: std::time::Instant::now() + std::time::Duration::from_secs(60),
            must_change_password: false,
            scopes: None,
        };
        assert!(!user_may_call(&reserved_info, "/api/v1/users"));
    }

    #[test]
    fn unscoped_viewer_is_denied_on_closed_paths() {
        let expires_at = std::time::Instant::now() + std::time::Duration::from_secs(60);
        for (username, role, scopes) in [
            ("viewer", AdminRole::Viewer, None),
            ("tview", AdminRole::TenantViewer("t1".to_string()), None),
            (
                "tadmin",
                AdminRole::TenantAdministrator("t1".to_string()),
                None,
            ),
            (
                "scoped-admin",
                AdminRole::Administrator,
                Some(vec!["monitoring".to_string()]),
            ),
        ] {
            let info = TokenInfo {
                username: username.to_string(),
                role,
                expires_at,
                must_change_password: false,
                scopes,
            };
            assert!(
                !user_may_call(&info, "/api/v1/unmapped_closed_route"),
                "{username} must be denied on closed paths"
            );
        }

        let admin_info = TokenInfo {
            username: "admin".to_string(),
            role: AdminRole::Administrator,
            expires_at,
            must_change_password: false,
            scopes: None,
        };
        assert!(user_may_call(&admin_info, "/api/v1/unmapped_closed_route"));
    }

    #[test]
    fn key_identity_maps_publisher_to_viewer_role() {
        let global_pub = ResolvedApiKey {
            name: "pub-global".to_string(),
            grant: KeyGrant {
                role: KeyRole::Publisher,
                scopes: None,
            },
            namespace: None,
        };
        assert_eq!(key_identity(global_pub).info.role, AdminRole::Viewer);

        let tenant_pub = ResolvedApiKey {
            name: "pub-tenant".to_string(),
            grant: KeyGrant {
                role: KeyRole::Publisher,
                scopes: None,
            },
            namespace: Some("t1".to_string()),
        };
        assert_eq!(
            key_identity(tenant_pub).info.role,
            AdminRole::TenantViewer("t1".to_string())
        );
    }

    #[test]
    fn tenant_may_call_normalizes_prefixes_and_guards_native_routes() {
        let get = axum::http::Method::GET;
        let post = axum::http::Method::POST;
        let put = axum::http::Method::PUT;
        for path in [
            "/api/v1/rules/test",
            "/api/v1/prometheus/node",
            "/api/v1/direct/connectors",
            "/api/v1/sources",
            "/api/v1/transformations",
            "/api/v1/schemas",
        ] {
            assert!(
                !tenant_may_call("t1", &get, path),
                "tenant must be denied GET {path}"
            );
        }
        assert!(!tenant_may_call("t1", &post, "/api/v1/rules/test"));
        assert!(!tenant_may_call("t1", &put, "/api/v1/rule_engine"));

        for path in [
            "/api/v1/rules",
            "/api/v1/rules/r1",
            "/api/v1/rules/r1/metrics",
            "/api/v1/rules/functions",
            "/api/v1/rules/sources",
            "/api/v1/rule_events",
            "/api/v1/rule_engine",
            "/api/v1/connectors",
            "/api/v1/mt/ns/t1/config",
            "/api/v1/certs/ns/t1/list",
            "/api/v1/actions",
            "/api/v1/actions/a1/metrics",
            "/api/v1/users",
            "/api/v1/api_key",
            "/api/v1/prometheus/namespaced_stats",
        ] {
            assert!(
                tenant_may_call("t1", &get, path),
                "tenant must be allowed GET {path}"
            );
        }
        assert!(tenant_may_call("t1", &post, "/api/v1/rules"));
        assert!(tenant_may_call("t1", &post, "/api/v1/rule_test"));
        assert!(tenant_may_call("t1", &post, "/api/v1/rules/r1/test"));
        assert!(tenant_may_call(
            "t1",
            &put,
            "/api/v1/rules/r1/metrics/reset"
        ));
        assert!(tenant_may_call(
            "t1",
            &put,
            "/api/v1/actions/a1/enable/true"
        ));
        assert!(tenant_may_call(
            "t1",
            &put,
            "/api/v1/actions/a1/metrics/reset"
        ));
        assert!(tenant_may_call("t1", &post, "/api/v1/actions/a1/start"));
        assert!(tenant_may_call("t1", &post, "/api/v1/connectors"));
    }

    #[test]
    fn tenant_may_call_denies_direct_sink_routes() {
        let get = axum::http::Method::GET;
        let post = axum::http::Method::POST;
        let delete = axum::http::Method::DELETE;
        for (method, path) in [
            (&get, "/api/v1/direct/connectors"),
            (&post, "/api/v1/direct/connectors"),
            (&get, "/api/v1/direct/rules"),
            (&post, "/api/v1/direct/rules"),
            (&get, "/api/v1/direct/rules/r1"),
            (&delete, "/api/v1/direct/rules/r1"),
        ] {
            assert!(
                !tenant_may_call("t1", method, path),
                "tenant must be denied {method} {path}"
            );
        }
    }

    #[test]
    fn user_may_call_enforces_scopes_and_rejects_legacy_prefix() {
        let expires_at = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let admin = TokenInfo {
            username: "admin".to_string(),
            role: AdminRole::Administrator,
            expires_at,
            must_change_password: false,
            scopes: None,
        };
        let scoped_monitoring = TokenInfo {
            username: "mon".to_string(),
            role: AdminRole::Administrator,
            expires_at,
            must_change_password: false,
            scopes: Some(vec!["monitoring".to_string()]),
        };
        assert!(user_may_call(&admin, "/api/v1/features"));
        assert!(!user_may_call(&scoped_monitoring, "/api/v1/features"));
        assert!(user_may_call(&scoped_monitoring, "/api/v1/metrics"));
        let legacy_prefix = concat!("/api/", "v5");
        assert!(!user_may_call(
            &scoped_monitoring,
            &format!("{legacy_prefix}/metrics")
        ));
        assert!(!user_may_call(
            &scoped_monitoring,
            &format!("{legacy_prefix}/features")
        ));
        assert!(user_may_call(&scoped_monitoring, "/api/v1/logout"));
        assert!(user_may_call(&scoped_monitoring, "/api/v1/current_user"));

        let scoped_system = TokenInfo {
            username: "sys".to_string(),
            role: AdminRole::Administrator,
            expires_at,
            must_change_password: false,
            scopes: Some(vec!["system".to_string()]),
        };
        let viewer = TokenInfo {
            username: "viewer".to_string(),
            role: AdminRole::Viewer,
            expires_at,
            must_change_password: false,
            scopes: None,
        };
        for path in [
            "/api/v1/tenants",
            "/api/v1/tenants/acme/limits",
            "/api/v1/mt",
            "/api/v1/mt/ns/acme/client_count",
        ] {
            assert!(user_may_call(&admin, path), "admin must call {path}");
            assert!(
                user_may_call(&scoped_system, path),
                "scoped system admin must call {path}"
            );
            assert!(
                !user_may_call(&scoped_monitoring, path),
                "scoped monitoring admin must not call {path}"
            );
        }
        assert!(!user_may_call(&viewer, "/api/v1/tenants"));
        assert!(!user_may_call(&viewer, "/api/v1/tenants/acme/limits"));
        assert!(!user_may_call(
            &scoped_system,
            &format!("{legacy_prefix}/tenants/acme/limits")
        ));
        assert!(!user_may_call(
            &scoped_system,
            &format!("{legacy_prefix}/mt/ns/acme/client_count")
        ));

        let admin_key = KeyGrant {
            role: KeyRole::Administrator,
            scopes: None,
        };
        let tenant_key = KeyGrant {
            role: KeyRole::Administrator,
            scopes: Some(vec!["system".to_string()]),
        };
        for grant in [&admin_key, &tenant_key] {
            assert_eq!(
                crate::v5::api_keys::key_decision(grant, "/api/v1/api_key"),
                KeyDecision::LoginOnly
            );
        }
        assert_eq!(
            login_only("/api/v1/api_key").status(),
            StatusCode::FORBIDDEN
        );

        let reserved_tenant = TokenInfo {
            username: "bad".to_string(),
            role: AdminRole::TenantAdministrator("global".to_string()),
            expires_at,
            must_change_password: false,
            scopes: None,
        };
        assert!(!user_may_call(&reserved_tenant, "/api/v1/users"));
    }

    #[test]
    fn login_only_returns_401_on_logout_and_403_otherwise() {
        assert_eq!(
            login_only("/api/v1/logout").status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            login_only(&format!("{}/logout", concat!("/api/", "v5"))).status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            login_only("/api/v1/logout/").status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            login_only("/api/v1/api_key").status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            login_only("/api/v10/logout").status(),
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn self_service_paths_accept_v1_and_reject_unprefixed_or_v10() {
        let put = axum::http::Method::PUT;
        let post = axum::http::Method::POST;
        assert!(is_own_change_pwd(
            &put,
            "/api/v1/users/alice/change_pwd",
            "alice"
        ));
        assert!(is_own_change_pwd(
            &post,
            "/api/v1/users/alice/change_pwd",
            "alice"
        ));
        assert!(is_own_change_pwd(
            &put,
            "/api/v1/users/alice%20b/change_pwd",
            "alice b"
        ));
        assert!(!is_own_change_pwd(&put, "/users/alice/change_pwd", "alice"));
        assert!(!is_own_change_pwd(
            &put,
            "/api/v10/users/alice/change_pwd",
            "alice"
        ));

        for suffix in ["/sso/mfa/setup", "/sso/mfa/setup_info", "/sso/mfa/verify"] {
            assert!(is_mfa_self_service(&post, &format!("/api/v1{suffix}")));
            assert!(!is_mfa_self_service(
                &post,
                &format!("{}{suffix}", concat!("/api/", "v5"))
            ));
            assert!(!is_mfa_self_service(&post, suffix));
            assert!(!is_mfa_self_service(&post, &format!("/api/v10{suffix}")));
        }
    }

    #[test]
    fn tenant_may_call_denies_unprefixed_paths() {
        let get = axum::http::Method::GET;
        let post = axum::http::Method::POST;
        for path in [
            "/rules",
            "/rules/r1",
            "/connectors",
            "/connectors/c1",
            "/actions",
            "/actions/a1",
            "/api/v10/rules",
        ] {
            assert!(
                !tenant_may_call("t1", &get, path),
                "tenant must be denied GET {path}"
            );
            assert!(
                !tenant_may_call("t1", &post, path),
                "tenant must be denied POST {path}"
            );
        }
        for path in ["/api/v1/rules", "/api/v1/connectors", "/api/v1/actions"] {
            assert!(
                tenant_may_call("t1", &get, path),
                "tenant must be allowed GET {path}"
            );
        }
    }

    #[test]
    fn query_tenant_matches_checks_encoding_and_repeated_keys() {
        for query in [
            None,
            Some(""),
            Some("tenant="),
            Some("ns="),
            Some("tenant=a"),
            Some("ns=a"),
            Some("tenant=a&ns=a"),
            Some("tenant=a&other=ignored"),
            Some("other=x%zz"),
        ] {
            assert!(
                query_tenant_matches(query, "a"),
                "expected query {query:?} to match tenant a"
            );
        }
        for query in [
            Some("tenant=b"),
            Some("ns=b"),
            Some("tenant=a&tenant=b"),
            Some("ns=a&ns=b"),
            Some("tenant=a&ns=b"),
            Some("tenant=%zz"),
            Some("ns=%2"),
            Some("%74enant=b"),
            Some("%6es=b"),
            Some("%zz=b"),
            Some("tenant=a+"),
            Some("tenant=a%20b"),
        ] {
            assert!(
                !query_tenant_matches(query, "a"),
                "expected query {query:?} to be rejected for tenant a"
            );
        }
        assert!(query_tenant_matches(Some("tenant=a+b"), "a b"));
        assert!(query_tenant_matches(Some("tenant=a%20b"), "a b"));
        assert!(query_tenant_matches(Some("tenant=a%2Bb"), "a+b"));
        assert!(!query_tenant_matches(Some("tenant=a+b"), "a"));
    }
}
