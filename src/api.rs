//! HTTP + WebSocket API.
//!
//! REST (document paths are JSON pointers):
//!   GET    /doc[/{path}]?raw=true   read (plain by default, raw shows formulas)
//!   PUT    /doc[/{path}]            set value
//!   POST   /doc[/{path}]            append to array
//!   PATCH  /doc[/{path}]            RFC 6902 JSON Patch (array body; subset:
//!                                   add/replace/remove/test) or RFC 7396
//!                                   JSON Merge Patch (object body)
//!   DELETE /doc/{path}              remove
//!   POST   /txn                     {"ops": [...], "conditions": [...]}
//!   GET    /formulas                every formula in the document
//!                                   (path + expression, off the index)
//!   POST   /formulas/preview        {"path", "expr"} — evaluate a formula
//!                                   without saving it
//!   GET    /info[/{path}]           server liveness metadata — a read-only
//!                                   sibling namespace backed by its own
//!                                   in-memory store, so its once-a-second
//!                                   churn never touches /doc subscribers
//!                                   or the WAL; carries the doc store's
//!                                   version at /info/doc/version
//!
//! Writes on document paths honor `If-Match` / `If-Unmodified-Since` (412 on
//! failure); see `write_conditions`.
//!
//! GET on a document path is fully content-negotiated: a WebSocket upgrade
//! subscribes to that path (snapshot, then ordered changes — event format
//! chosen by `Sec-WebSocket-Protocol: json-patch` (default) or
//! `merge-patch`); `Accept: text/event-stream` subscribes over SSE — named
//! frames, `event: snapshot` / `event: change`, matching the WS `type`
//! field; format via an Accept parameter, `text/event-stream;patch=
//! merge-patch` — an Accept preferring text/html gets the embedded UI;
//! everything else gets JSON.
//!
//! Auth (TODO #6, `auth` module): every request passes the auth middleware,
//! which resolves its credential into a `Caller` extension — unrestricted
//! when auth is disabled. Reads and subscriptions need `read` on the path
//! (no holes: a grant on the path or an ancestor); writes commit through
//! `Store::commit_with` with the caller as `WriteGuard`, so they authorize
//! on the commit's effect; conditions need `read`. Live streams close when
//! the caller's credential or grant goes away. `/info` stays public.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::auth::{self, Auth, Caller, Perm};
use crate::error::StoreError;
use crate::formulas;
use crate::meta::Stamp;
use crate::model::{self, from_value, get_at, to_plain_value, Node, PlainView, Pointer};
use crate::store::{Condition, Op, Store};
use crate::subscriptions::CommitEvent;

/// The API with auth disabled: every caller is unrestricted.
pub fn router(doc: Arc<Store>, info: Arc<Store>) -> Router {
    router_with_auth(doc, info, None)
}

/// The API, with `auth` (if any) enforcing credentials and grants.
pub fn router_with_auth(doc: Arc<Store>, info: Arc<Store>, auth: Option<Arc<Auth>>) -> Router {
    Router::new()
        .route("/", get(root_redirect))
        .route(
            "/doc",
            get(get_root)
                .put(put_root)
                .post(post_root)
                .patch(patch_root)
                .delete(delete_root),
        )
        .route(
            "/doc/*path",
            get(get_path)
                .put(put_path)
                .post(post_path)
                .patch(patch_path)
                .delete(delete_path),
        )
        .route("/txn", post(txn_handler))
        .route("/formulas", get(formulas_handler))
        .route("/formulas/preview", post(preview_handler))
        .with_state(doc)
        // /info is a sibling namespace over its own store, GET-only (reads,
        // the UI, and WebSocket subscriptions all negotiate off GET; writes
        // 405). Same handlers, different state.
        .merge(
            Router::new()
                .route("/info", get(get_root))
                .route("/info/*path", get(get_path))
                .with_state(info)
                // Public: liveness metadata is readable by anyone. Route
                // layers run after the auth middleware, so this overrides
                // whatever caller it resolved.
                .layer(Extension(Caller::unrestricted())),
        )
        .merge(auth::http::routes(auth.clone()))
        .layer(axum::middleware::from_fn_with_state(
            auth.clone(),
            auth::http::authenticate,
        ))
        .layer(Extension(AuthHandle(auth)))
}

/// The auth service (if enabled), for handlers that re-validate callers.
#[derive(Clone)]
struct AuthHandle(Option<Arc<Auth>>);

struct ApiError(StoreError);

impl From<StoreError> for ApiError {
    fn from(e: StoreError) -> Self {
        ApiError(e)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        error_response(self.0)
    }
}

/// The JSON error response for a store error — shared with the auth
/// endpoints so every error has the same shape and status mapping.
pub(crate) fn error_response(e: StoreError) -> Response {
    {
        let status = match &e {
            StoreError::NotFound(_) => StatusCode::NOT_FOUND,
            StoreError::Conflict(_) | StoreError::RetryLimit(_) => StatusCode::CONFLICT,
            StoreError::PreconditionFailed(_) => StatusCode::PRECONDITION_FAILED,
            StoreError::FormulaCycle(_) => StatusCode::UNPROCESSABLE_ENTITY,
            StoreError::InvalidPointer(_)
            | StoreError::TypeMismatch { .. }
            | StoreError::FormulaParse { .. }
            | StoreError::Unsupported(_) => StatusCode::BAD_REQUEST,
            StoreError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            StoreError::Forbidden(_) => StatusCode::FORBIDDEN,
            StoreError::WalBroken(_) => StatusCode::SERVICE_UNAVAILABLE,
            StoreError::Io(_) | StoreError::Serde(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let body = Json(json!({ "error": e.to_string() }));
        if status == StatusCode::UNAUTHORIZED {
            let challenge = [(header::WWW_AUTHENTICATE, "Bearer realm=\"visijson\"")];
            return (status, challenge, body).into_response();
        }
        (status, body).into_response()
    }
}

type ApiResult = Result<Response, ApiError>;

fn pointer_of(rest: &str) -> String {
    if rest.is_empty() {
        String::new()
    } else {
        format!("/{rest}")
    }
}

#[derive(Deserialize, Default)]
struct GetQuery {
    #[serde(default)]
    raw: bool,
}

// ------------------------------------------------------------------ GET

/// The embedded live UI, compiled into the binary.
const UI_HTML: &str = include_str!("ui.html");

/// Browsers announce `text/html` ahead of anything else in Accept; API
/// clients (curl's `*/*`, fetch with `application/json`) do not.
fn wants_html(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .map(
            |accept| match (accept.find("text/html"), accept.find("application/json")) {
                (Some(h), Some(j)) => h < j,
                (Some(_), None) => true,
                _ => false,
            },
        )
        .unwrap_or(false)
}

/// A browser landing on the bare origin goes to the UI; API clients keep the
/// plain 404 (there's no document at `/`).
async fn root_redirect(headers: HeaderMap) -> Response {
    if wants_html(&headers) {
        Redirect::temporary("/doc").into_response()
    } else {
        StatusCode::NOT_FOUND.into_response()
    }
}

/// Who is asking, and how to re-validate them later (for live streams).
#[derive(Clone)]
struct Asker {
    caller: Caller,
    auth: Option<Arc<Auth>>,
}

async fn get_root(
    State(store): State<Arc<Store>>,
    Extension(caller): Extension<Caller>,
    Extension(AuthHandle(auth)): Extension<AuthHandle>,
    Query(q): Query<GetQuery>,
    headers: HeaderMap,
    ws: Option<WebSocketUpgrade>,
) -> ApiResult {
    let asker = Asker { caller, auth };
    match ws {
        Some(ws) => subscribe(ws, store, String::new(), &headers, asker),
        None => read(store, String::new(), q, headers, asker).await,
    }
}

async fn get_path(
    State(store): State<Arc<Store>>,
    Extension(caller): Extension<Caller>,
    Extension(AuthHandle(auth)): Extension<AuthHandle>,
    Path(path): Path<String>,
    Query(q): Query<GetQuery>,
    headers: HeaderMap,
    ws: Option<WebSocketUpgrade>,
) -> ApiResult {
    let asker = Asker { caller, auth };
    match ws {
        Some(ws) => subscribe(ws, store, pointer_of(&path), &headers, asker),
        None => read(store, pointer_of(&path), q, headers, asker).await,
    }
}

async fn read(
    store: Arc<Store>,
    ptr: String,
    q: GetQuery,
    headers: HeaderMap,
    asker: Asker,
) -> ApiResult {
    // `Accept: text/event-stream` subscribes over SSE instead of reading.
    if let Some(format) = sse_request(&headers) {
        // EventSource reconnects with the last event id it saw — a commit
        // version — letting a current client resume without a snapshot.
        let last_seen = headers
            .get("last-event-id")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<u64>().ok());
        return subscribe_sse(store, ptr, format?, last_seen, asker);
    }
    // Browsers get the live UI for any path — even one that doesn't exist
    // yet, so you can navigate somewhere and create it. `?raw=true` stays
    // JSON as an escape hatch for looking at formulas from the address bar.
    // The page is immutable per build, so it carries a content-hash ETag
    // and revalidations answer 304.
    if !q.raw && wants_html(&headers) {
        static UI_ETAG: std::sync::OnceLock<String> = std::sync::OnceLock::new();
        let etag = UI_ETAG.get_or_init(|| {
            use std::hash::{Hash, Hasher};
            let mut h = std::collections::hash_map::DefaultHasher::new();
            UI_HTML.hash(&mut h);
            format!("\"ui-{:016x}\"", h.finish())
        });
        let matched = headers
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|inm| {
                inm.split(',')
                    .any(|t| t.trim().strip_prefix("W/").unwrap_or(t.trim()) == etag)
            });
        let validators = [
            (header::ETAG, etag.clone()),
            (header::CACHE_CONTROL, "no-cache".to_string()),
        ];
        if matched {
            return Ok((StatusCode::NOT_MODIFIED, validators).into_response());
        }
        return Ok((validators, Html(UI_HTML)).into_response());
    }
    // Checked before existence, so a 404 never reveals what's unreadable.
    asker.caller.require(Perm::Read, &Pointer::parse(&ptr)?)?;
    let Some(node) = store.get_node(&ptr)? else {
        return Err(ApiError(StoreError::NotFound(ptr)));
    };
    // Cache validators: the subtree's last-modified commit. `no-cache`
    // means "reuse only after revalidating" — right for live data.
    let stamp = store.last_modified(&ptr)?;
    let etag = etag_for(stamp, q.raw);
    let validators = [
        (header::ETAG, etag.clone()),
        (header::LAST_MODIFIED, http_date(stamp.time_ms)),
        (header::CACHE_CONTROL, "no-cache".to_string()),
    ];
    if is_not_modified(&headers, &etag, stamp.time_ms) {
        return Ok((StatusCode::NOT_MODIFIED, validators).into_response());
    }
    // Serialize straight from the tree — no intermediate Value.
    if q.raw {
        Ok((validators, Json(node)).into_response())
    } else {
        Ok((validators, Json(PlainView(node))).into_response())
    }
}

// ------------------------------------------------------------------ PUT

// Bodies deserialize straight into `Node` trees (no intermediate Value).

/// Commits block: preparation (path-copy, diff) can run hundreds of ms for
/// large documents and `Durability::Sync` waits on an fsync — neither may
/// pin a tokio worker.
async fn commit_blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, StoreError> + Send + 'static,
) -> Result<T, StoreError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| StoreError::Io(std::io::Error::other(format!("commit task: {e}"))))?
}

/// Write preconditions from `If-Match` / `If-Unmodified-Since` (RFC 9110).
/// The ETag for a path *is* its last-modified version, so `If-Match: "7"`
/// means "unmodified since version 7"; a list matches if the newest listed
/// version does; `*` (and, weakly, unparsable tags) impose no constraint.
/// Failures surface as 412.
fn write_conditions(headers: &HeaderMap, path: &str) -> Vec<Condition> {
    let mut conds = Vec::new();
    if let Some(im) = headers.get(header::IF_MATCH).and_then(|v| v.to_str().ok()) {
        if im.trim() != "*" {
            let newest = im
                .split(',')
                .map(|t| t.trim())
                .map(|t| t.strip_prefix("W/").unwrap_or(t))
                .map(|t| t.trim_matches('"'))
                .map(|t| t.strip_suffix("-raw").unwrap_or(t))
                .filter_map(|t| t.parse::<u64>().ok())
                .max();
            if let Some(version) = newest {
                conds.push(Condition {
                    path: path.to_string(),
                    expected: None,
                    unmodified_version: Some(version),
                    unmodified_ms: None,
                });
            }
        }
    }
    if let Some(secs) = headers
        .get(header::IF_UNMODIFIED_SINCE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_http_date)
    {
        // The header has second granularity; anything within that final
        // second still counts as unmodified.
        let ms = u64::try_from(secs).unwrap_or(0) * 1000 + 999;
        conds.push(Condition {
            path: path.to_string(),
            expected: None,
            unmodified_version: None,
            unmodified_ms: Some(ms),
        });
    }
    conds
}

/// Conditions reveal values and modification times, so each needs `read`
/// on its path — whatever the caller may write.
fn check_conditions_readable(caller: &Caller, conds: &[Condition]) -> Result<(), StoreError> {
    for c in conds {
        caller.require(Perm::Read, &Pointer::parse(&c.path)?)?;
    }
    Ok(())
}

/// Commit `ops` as `caller`: conditions must be readable, and the commit's
/// effect is authorized inside the commit loop (the caller is the guard).
async fn commit_as(
    store: Arc<Store>,
    caller: Caller,
    ops: Vec<Op>,
    conds: Vec<Condition>,
) -> ApiResult {
    check_conditions_readable(&caller, &conds)?;
    Ok(
        Json(commit_blocking(move || store.commit_with(ops, &conds, caller.ctx())).await?)
            .into_response(),
    )
}

/// One conditional write: `op` at `ptr`, guarded by any `If-Match` /
/// `If-Unmodified-Since` the request carried.
async fn write_one(
    store: Arc<Store>,
    caller: Caller,
    headers: &HeaderMap,
    ptr: &str,
    op: impl FnOnce(String) -> Op,
) -> ApiResult {
    let conds = write_conditions(headers, ptr);
    let ops = vec![op(ptr.to_string())];
    commit_as(store, caller, ops, conds).await
}

async fn put_root(
    State(store): State<Arc<Store>>,
    Extension(caller): Extension<Caller>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> ApiResult {
    put_reconciling(store, caller, &headers, String::new(), body).await
}

async fn put_path(
    State(store): State<Arc<Store>>,
    Extension(caller): Extension<Caller>,
    Path(path): Path<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> ApiResult {
    let ptr = pointer_of(&path);
    put_reconciling(store, caller, &headers, ptr, body).await
}

/// PUT parses the body against the current subtree at the target path
/// (`model::node_from_slice_reconciling`): an almost-unchanged poll-style
/// body arrives already sharing structure with the tree, so commit-time
/// reconcile/diff short-circuit on pointer equality. The hint is read
/// before the commit loop and is purely an optimization — a stale hint
/// just means less sharing, never a wrong result.
async fn put_reconciling(
    store: Arc<Store>,
    caller: Caller,
    headers: &HeaderMap,
    ptr: String,
    body: axum::body::Bytes,
) -> ApiResult {
    let conds = write_conditions(headers, &ptr);
    check_conditions_readable(&caller, &conds)?;
    Ok(Json(
        commit_blocking(move || {
            // The hint only shapes parsing (structural sharing); nothing
            // about it reaches the caller, so it needs no permission.
            let hint = store.get_node(&ptr)?;
            let value = model::node_from_slice_reconciling(&body, hint.as_ref())
                .map_err(|e| StoreError::Unsupported(format!("invalid JSON body: {e}")))?;
            store.commit_with(vec![Op::Put { path: ptr, value }], &conds, caller.ctx())
        })
        .await?,
    )
    .into_response())
}

// ------------------------------------------------------------------ POST (append)

async fn post_root(
    State(store): State<Arc<Store>>,
    Extension(caller): Extension<Caller>,
    headers: HeaderMap,
    Json(node): Json<Node>,
) -> ApiResult {
    let value = Arc::new(node);
    write_one(store, caller, &headers, "", |path| Op::Append {
        path,
        value,
    })
    .await
}

async fn post_path(
    State(store): State<Arc<Store>>,
    Extension(caller): Extension<Caller>,
    Path(path): Path<String>,
    headers: HeaderMap,
    Json(node): Json<Node>,
) -> ApiResult {
    let value = Arc::new(node);
    write_one(store, caller, &headers, &pointer_of(&path), |path| {
        Op::Append { path, value }
    })
    .await
}

// ------------------------------------------------------------------ DELETE

async fn delete_root(
    State(store): State<Arc<Store>>,
    Extension(caller): Extension<Caller>,
    headers: HeaderMap,
) -> ApiResult {
    write_one(store, caller, &headers, "", |path| Op::Remove { path }).await
}

async fn delete_path(
    State(store): State<Arc<Store>>,
    Extension(caller): Extension<Caller>,
    Path(path): Path<String>,
    headers: HeaderMap,
) -> ApiResult {
    write_one(store, caller, &headers, &pointer_of(&path), |path| {
        Op::Remove { path }
    })
    .await
}

// ------------------------------------------------------------------ PATCH

#[derive(Deserialize)]
struct PatchOp {
    op: String,
    path: String,
    #[serde(default)]
    value: Option<Value>,
}

fn patch_to_ops(
    prefix: &str,
    patch: Vec<PatchOp>,
) -> Result<(Vec<Op>, Vec<Condition>), StoreError> {
    let mut ops = Vec::new();
    let mut conditions = Vec::new();
    for p in patch {
        let full = format!("{prefix}{}", p.path);
        match p.op.as_str() {
            "add" => ops.push(Op::Insert {
                path: full,
                value: from_value(
                    &p.value
                        .ok_or_else(|| StoreError::Unsupported("`add` requires a value".into()))?,
                ),
            }),
            "replace" => {
                ops.push(Op::Put {
                    path: full,
                    value: from_value(&p.value.ok_or_else(|| {
                        StoreError::Unsupported("`replace` requires a value".into())
                    })?),
                })
            }
            "remove" => ops.push(Op::Remove { path: full }),
            "test" => conditions.push(Condition {
                path: full,
                expected: p.value,
                unmodified_version: None,
                unmodified_ms: None,
            }),
            other => {
                return Err(StoreError::Unsupported(format!(
                    "patch op `{other}` not supported (use add/replace/remove/test)"
                )))
            }
        }
    }
    Ok((ops, conditions))
}

async fn patch_root(
    State(store): State<Arc<Store>>,
    Extension(caller): Extension<Caller>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> ApiResult {
    apply_patch(store, caller, String::new(), headers, body).await
}

async fn patch_path(
    State(store): State<Arc<Store>>,
    Extension(caller): Extension<Caller>,
    Path(path): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> ApiResult {
    apply_patch(store, caller, pointer_of(&path), headers, body).await
}

/// PATCH speaks both standards. `application/json-patch+json` (RFC 6902) and
/// `application/merge-patch+json` (RFC 7396) select explicitly; a plain JSON
/// content type is sniffed — an array must be a JSON Patch, anything else is
/// a merge patch.
async fn apply_patch(
    store: Arc<Store>,
    caller: Caller,
    prefix: String,
    headers: HeaderMap,
    body: Value,
) -> ApiResult {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let is_json_patch = ct.starts_with("application/json-patch+json")
        || (!ct.starts_with("application/merge-patch+json") && body.is_array());
    if is_json_patch {
        let patch: Vec<PatchOp> = serde_json::from_value(body).map_err(StoreError::Serde)?;
        let (ops, mut conditions) = patch_to_ops(&prefix, patch)?;
        conditions.extend(write_conditions(&headers, &prefix));
        commit_as(store, caller, ops, conditions).await
    } else {
        let conditions = write_conditions(&headers, &prefix);
        let ops = vec![Op::Merge {
            path: prefix,
            value: from_value(&body),
        }];
        commit_as(store, caller, ops, conditions).await
    }
}

// ------------------------------------------------------------------ /txn

#[derive(Deserialize)]
struct TxnRequest {
    #[serde(default)]
    ops: Vec<Op>,
    #[serde(default)]
    conditions: Vec<Condition>,
}

async fn txn_handler(
    State(store): State<Arc<Store>>,
    Extension(caller): Extension<Caller>,
    Json(req): Json<TxnRequest>,
) -> ApiResult {
    commit_as(store, caller, req.ops, req.conditions).await
}

// ------------------------------------------------------------------ /formulas

/// Discovery: every formula in the document, path + expression, straight
/// off the formula index carried in the committed head — no tree scan.
/// Sorted by path; only formulas the caller can read are listed.
async fn formulas_handler(
    State(store): State<Arc<Store>>,
    Extension(caller): Extension<Caller>,
) -> ApiResult {
    let head = store.head();
    let formulas: Vec<Value> = head
        .formulas
        .iter()
        .filter(|(path, _)| caller.allows(Perm::Read, path))
        .map(|(path, info)| json!({ "path": path.to_string(), "expr": info.expr }))
        .collect();
    Ok(Json(json!({ "version": head.version, "formulas": formulas })).into_response())
}

#[derive(Deserialize)]
struct PreviewRequest {
    /// Where the formula would be stored.
    path: String,
    expr: String,
}

/// Dry run: what would `expr` evaluate to if it were written at `path`
/// right now? Nothing is committed. Authorized exactly like writing the
/// formula would be (`formula` on the path, read on every dependency), so
/// a preview can never reveal more than a saved formula could. Evaluation
/// errors come back as the `#ERR: ...` value a commit would store; a parse
/// error is 400 and a dependency on the formula's own path is 422.
async fn preview_handler(
    State(store): State<Arc<Store>>,
    Extension(caller): Extension<Caller>,
    Json(req): Json<PreviewRequest>,
) -> ApiResult {
    let path = Pointer::parse(&req.path)?;
    caller.require(Perm::Formula, &path)?;
    // Parse first so denied dependencies are reported before anything runs.
    let ast = formulas::parse(&req.expr)?;
    for dep in formulas::dependencies(&ast) {
        if !caller.allows(Perm::Read, &dep) {
            return Err(caller
                .deny(format!(
                    "formula at {path} reads {dep}, which you cannot read"
                ))
                .into());
        }
    }
    let head = store.head();
    let version = head.version;
    // JavaScript bodies can run up to their time limit.
    let (info, value) =
        commit_blocking(move || formulas::preview(&req.expr, &path, &head.root)).await?;
    let deps: Vec<String> = info.deps.iter().map(|d| d.to_string()).collect();
    Ok(Json(json!({ "version": version, "value": value, "deps": deps })).into_response())
}

// ------------------------------------------------------------------ /info ticker

/// Spawn the liveness ticker: rewrites the root of the (dedicated, in-memory)
/// info store with wall-clock time, uptime, and the document store's current
/// version every `period`. Subscribers of `/info` get a heartbeat; the
/// document store never sees the churn. `/info/doc/version` lags a live
/// commit by at most one tick — the authoritative version for a write is in
/// its commit response, ETag, or subscription event.
pub fn spawn_info_ticker(
    store: Arc<Store>,
    doc: Arc<Store>,
    period: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let started = SystemTime::now();
        let started_iso = rfc3339(started);
        let mut interval = tokio::time::interval(period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            let now = SystemTime::now();
            let epoch_ms = now
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let uptime = now.duration_since(started).unwrap_or_default().as_secs();
            let head = doc.head();
            let info = json!({
                "time": rfc3339(now),
                "epoch_ms": epoch_ms,
                "uptime_secs": uptime,
                "started": started_iso,
                "doc": { "version": head.version, "time_ms": head.time_ms },
            });
            if let Err(e) = store.put("", info) {
                tracing::warn!(error = %e, "info ticker write failed");
            }
        }
    })
}

// ------------------------------------------------------------------ dates
//
// Civil-date math per Howard Hinnant's algorithms, so no date crate.

/// (year, month, day) for a count of days since the epoch.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Inverse of `civil_from_days`.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// UTC RFC 3339 timestamp.
fn rfc3339(t: SystemTime) -> String {
    let secs = t
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (h, mi, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z")
}

const DOW: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

/// An HTTP-date (RFC 9110 IMF-fixdate): `Sun, 06 Nov 1994 08:49:37 GMT`.
fn http_date(time_ms: u64) -> String {
    let secs = (time_ms / 1000) as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (h, mi, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let (y, m, d) = civil_from_days(days);
    // 1970-01-01 was a Thursday.
    let dow = DOW[(days + 4).rem_euclid(7) as usize];
    let mon = MONTHS[(m - 1) as usize];
    format!("{dow}, {d:02} {mon} {y:04} {h:02}:{mi:02}:{s:02} GMT")
}

/// Parse an IMF-fixdate into epoch seconds. Obsolete formats (RFC 850,
/// asctime) return None, which simply skips the conditional check and
/// serves a full response — safe, never a false 304.
fn parse_http_date(s: &str) -> Option<i64> {
    let f: Vec<&str> = s.split_whitespace().collect();
    if f.len() != 6 || f[5] != "GMT" {
        return None;
    }
    let d: i64 = f[1].parse().ok()?;
    let m = MONTHS.iter().position(|m| *m == f[2])? as i64 + 1;
    let y: i64 = f[3].parse().ok()?;
    let mut hms = f[4].split(':');
    let h: i64 = hms.next()?.parse().ok()?;
    let mi: i64 = hms.next()?.parse().ok()?;
    let sec: i64 = hms.next()?.parse().ok()?;
    if hms.next().is_some() || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    Some(days_from_civil(y, m, d) * 86_400 + h * 3600 + mi * 60 + sec)
}

// ------------------------------------------------------- HTTP validators

/// The strong validator for a read: the version of the last commit that
/// touched this subtree, qualified by the representation (`?raw=true`
/// renders formulas differently from the same version's plain view).
fn etag_for(stamp: Stamp, raw: bool) -> String {
    if raw {
        format!("\"{}-raw\"", stamp.version)
    } else {
        format!("\"{}\"", stamp.version)
    }
}

/// Does a conditional request let us answer 304? Per RFC 9110,
/// `If-None-Match` wins outright when present; `If-Modified-Since` is only
/// consulted in its absence.
fn is_not_modified(headers: &HeaderMap, etag: &str, time_ms: u64) -> bool {
    if let Some(inm) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    {
        let inm = inm.trim();
        if inm == "*" {
            return true;
        }
        // Weak comparison: `W/"x"` and `"x"` are a match.
        return inm
            .split(',')
            .map(|t| t.trim().strip_prefix("W/").unwrap_or(t.trim()))
            .any(|t| t == etag);
    }
    if let Some(ims) = headers
        .get(header::IF_MODIFIED_SINCE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_http_date)
    {
        // Second granularity, per the header's own resolution.
        return (time_ms / 1000) as i64 <= ims;
    }
    false
}

// ------------------------------------------------------------------ subscriptions

/// Wire format for change events (WebSocket and SSE alike).
#[derive(Clone, Copy)]
enum PatchFormat {
    /// RFC 6902 JSON Patch, paths relative to the subscription root.
    JsonPatch,
    /// RFC 7396 JSON Merge Patch against the subscribed subtree.
    MergePatch,
}

/// Subprotocols a subscriber may offer via `Sec-WebSocket-Protocol`.
const WS_PROTOCOLS: [&str; 2] = ["json-patch", "merge-patch"];

/// A WebSocket upgrade on a document path subscribes to that path. The event
/// format is the first recognized subprotocol the client offered (echoed back
/// in the handshake); offering none means json-patch, offering only unknown
/// ones is a 400.
fn subscribe(
    ws: WebSocketUpgrade,
    store: Arc<Store>,
    path: String,
    headers: &HeaderMap,
    asker: Asker,
) -> ApiResult {
    let ptr = Pointer::parse(&path)?;
    asker.caller.require(Perm::Read, &ptr)?;
    let offered: Vec<&str> = headers
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|v| v.to_str().ok())
        .map(|v| {
            v.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let format = match offered.iter().find(|p| WS_PROTOCOLS.contains(p)) {
        Some(&"merge-patch") => PatchFormat::MergePatch,
        Some(_) => PatchFormat::JsonPatch,
        None if offered.is_empty() => PatchFormat::JsonPatch,
        None => {
            return Err(ApiError(StoreError::Unsupported(format!(
                "subprotocol {:?} (offer json-patch or merge-patch)",
                offered.join(", ")
            ))))
        }
    };
    Ok(ws
        .protocols(WS_PROTOCOLS)
        .on_upgrade(move |socket| handle_ws(socket, store, ptr, format, asker)))
}

/// Resolves when `asker` loses read access to `ptr`: its credential is
/// revoked or expires, its account is disabled, or the grant goes away.
/// Re-validates on every sys-store commit (admin-rate) and at expiry;
/// never resolves with auth disabled or for unrestricted callers.
async fn access_revoked(asker: Asker, ptr: Pointer) {
    let (Some(auth), false) = (asker.auth, asker.caller.is_unrestricted()) else {
        return std::future::pending().await;
    };
    let (_, mut rx) = auth.sys().subscribe();
    let mut caller = asker.caller;
    loop {
        // Re-check first: closes the window between the request's own
        // authentication and this subscription.
        match auth.revalidate(&caller) {
            Some(c) if c.allows(Perm::Read, &ptr) => caller = c,
            _ => return,
        }
        let until_expiry = caller
            .expires_ms()
            .map(|e| Duration::from_millis(e.saturating_sub(crate::store::now_ms())));
        tokio::select! {
            ev = rx.recv() => {
                if let Err(tokio::sync::broadcast::error::RecvError::Closed) = ev {
                    return std::future::pending().await;
                }
            }
            _ = tokio::time::sleep(until_expiry.unwrap_or_default()), if until_expiry.is_some() => {}
        }
    }
}

/// The snapshot message opening (or resyncing) any subscription transport.
/// `exists` distinguishes an absent path (`value` is null as a placeholder)
/// from a path explicitly set to JSON null — subscribing to a path that
/// doesn't exist yet is supported, and its creation arrives as a change.
fn snapshot_msg(version: u64, root: &Arc<Node>, ptr: &Pointer, resync: bool) -> Value {
    let node = get_at(root, ptr);
    let mut msg = json!({
        "type": "snapshot",
        "version": version,
        "path": ptr.to_string(),
        "exists": node.is_some(),
        "value": node.map(|n| to_plain_value(&n)).unwrap_or(Value::Null),
    });
    if resync {
        msg["resync"] = json!(true);
    }
    msg
}

/// Encode one commit as a change message in the subscriber's chosen format.
/// None = nothing relevant to this subscription.
fn change_msg(
    format: PatchFormat,
    sub: &Pointer,
    old_root: &Arc<Node>,
    ev: &CommitEvent,
) -> Option<Value> {
    match format {
        PatchFormat::JsonPatch => json_patch_event(sub, old_root, ev),
        PatchFormat::MergePatch => merge_patch_event(sub, old_root, ev),
    }
}

/// Encode a change event as an RFC 6902 JSON Patch relative to `sub`.
/// `old_root` is the tree as of the previous event (or snapshot), letting us
/// distinguish add/replace/remove and skip no-ops. None = nothing relevant.
fn json_patch_event(
    sub: &Pointer,
    old_root: &Arc<crate::model::Node>,
    ev: &CommitEvent,
) -> Option<Value> {
    let mut targets = std::collections::BTreeSet::new();
    for c in ev.changed_paths.iter() {
        let Ok(c) = Pointer::parse(c) else { continue };
        if !sub.overlaps(&c) {
            continue;
        }
        // Clamp to the subscription root when an ancestor changed.
        targets.insert(if sub.is_prefix_of(&c) { c } else { sub.clone() });
    }
    let mut patch = Vec::new();
    for t in &targets {
        let rel = t.relative_to(sub).expect("target is always under sub");
        let (old, new) = (get_at(old_root, t), get_at(&ev.committed.root, t));
        match (old, new) {
            (None, Some(n)) => patch.push(json!({
                "op": "add", "path": rel.to_string(), "value": to_plain_value(&n),
            })),
            (Some(o), Some(n)) => {
                if !crate::model::nodes_equal(&o, &n) {
                    patch.push(json!({
                        "op": "replace", "path": rel.to_string(), "value": to_plain_value(&n),
                    }));
                }
            }
            (Some(_), None) => patch.push(json!({"op": "remove", "path": rel.to_string()})),
            (None, None) => {}
        }
    }
    if patch.is_empty() {
        return None;
    }
    Some(json!({"type": "change", "version": ev.version, "patch": patch}))
}

/// Encode a change event as an RFC 7396 JSON Merge Patch for the subtree.
fn merge_patch_event(
    sub: &Pointer,
    old_root: &Arc<crate::model::Node>,
    ev: &CommitEvent,
) -> Option<Value> {
    let relevant = ev
        .changed_paths
        .iter()
        .any(|c| Pointer::parse(c).map(|c| sub.overlaps(&c)).unwrap_or(false));
    if !relevant {
        return None;
    }
    let old = get_at(old_root, sub);
    let new = get_at(&ev.committed.root, sub);
    let merge = crate::model::merge_patch_diff(old.as_ref(), new.as_ref())?;
    Some(json!({"type": "change", "version": ev.version, "merge": merge}))
}

async fn handle_ws(
    mut socket: WebSocket,
    store: Arc<Store>,
    ptr: Pointer,
    format: PatchFormat,
    asker: Asker,
) {
    let revoked = access_revoked(asker, ptr.clone());
    tokio::pin!(revoked);
    let (snapshot, mut rx) = store.subscribe();
    let mut last_root = snapshot.root.clone();
    let hello = snapshot_msg(snapshot.version, &snapshot.root, &ptr, false);
    if socket.send(Message::Text(hello.to_string())).await.is_err() {
        return;
    }
    loop {
        tokio::select! {
            event = rx.recv() => match event {
                Ok(ev) => {
                    let msg = change_msg(format, &ptr, &last_root, &ev);
                    last_root = ev.committed.root.clone();
                    let Some(msg) = msg else { continue };
                    if socket.send(Message::Text(msg.to_string())).await.is_err() {
                        return;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    // Fell behind the broadcast buffer: resync with a fresh
                    // snapshot rather than deliver a gapped stream.
                    tracing::warn!(missed = n, "subscriber lagged; resyncing");
                    let (snap, new_rx) = store.subscribe();
                    rx = new_rx;
                    last_root = snap.root.clone();
                    let msg = snapshot_msg(snap.version, &snap.root, &ptr, true);
                    if socket.send(Message::Text(msg.to_string())).await.is_err() {
                        return;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
            },
            msg = socket.recv() => match msg {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return,
                Some(Ok(_)) => {} // ignore pings/client chatter
            },
            _ = &mut revoked => {
                let frame = axum::extract::ws::CloseFrame {
                    code: axum::extract::ws::close_code::POLICY,
                    reason: "access revoked".into(),
                };
                let _ = socket.send(Message::Close(Some(frame))).await;
                return;
            }
        }
    }
}

// ------------------------------------------------------------------ SSE

/// Did the Accept header ask for `text/event-stream`, and if so in which
/// patch format? The format rides an Accept media-type parameter —
/// `text/event-stream;patch=merge-patch` — because `EventSource` can't set
/// custom headers (it always sends exactly `Accept: text/event-stream`,
/// which gets the json-patch default). Returns None when SSE wasn't asked
/// for, Some(Err) for an unknown format.
fn sse_request(headers: &HeaderMap) -> Option<Result<PatchFormat, StoreError>> {
    let accept = headers.get(header::ACCEPT)?.to_str().ok()?;
    for range in accept.split(',') {
        let mut parts = range.trim().split(';');
        let media_type = parts.next().unwrap_or("").trim();
        if !media_type.eq_ignore_ascii_case("text/event-stream") {
            continue;
        }
        for param in parts {
            if let Some(v) = param.trim().strip_prefix("patch=") {
                return Some(match v.trim().trim_matches('"') {
                    "json-patch" => Ok(PatchFormat::JsonPatch),
                    "merge-patch" => Ok(PatchFormat::MergePatch),
                    other => Err(StoreError::Unsupported(format!(
                        "patch format `{other}` (use json-patch or merge-patch)"
                    ))),
                });
            }
        }
        return Some(Ok(PatchFormat::JsonPatch));
    }
    None
}

/// Subscribe over Server-Sent Events: one **named** frame per message —
/// `event: snapshot` (initial state, and resyncs, which additionally carry
/// `"resync": true` in the payload) or `event: change` — with payloads
/// identical to the WebSocket transport (whose `type` field uses the same
/// names) and the commit version as the SSE event id. Consume with
/// `EventSource.addEventListener("snapshot" | "change", ...)`; named events
/// do not fire `onmessage`. Lag resyncs with a fresh snapshot, exactly like
/// the WebSocket path.
///
/// `last_seen` (the reconnect's `Last-Event-ID`) resumes without any
/// snapshot when the modification index proves the subscribed subtree is
/// untouched since that version — the client is already current, so the
/// stream just continues. The index only over-estimates, so a false
/// "changed" merely downgrades to what any unresumable reconnect gets: a
/// fresh snapshot marked `"resync": true`.
fn subscribe_sse(
    store: Arc<Store>,
    path: String,
    format: PatchFormat,
    last_seen: Option<u64>,
    asker: Asker,
) -> ApiResult {
    let ptr = Pointer::parse(&path)?;
    asker.caller.require(Perm::Read, &ptr)?;
    let revoked: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> =
        Box::pin(access_revoked(asker, ptr.clone()));
    let (snapshot, rx) = store.subscribe();
    let still_current = last_seen
        .is_some_and(|v| v <= snapshot.version && snapshot.mods.last_modified(&ptr).version <= v);
    let first = (!still_current).then(|| {
        Event::default()
            .event("snapshot")
            .id(snapshot.version.to_string())
            .data(
                snapshot_msg(snapshot.version, &snapshot.root, &ptr, last_seen.is_some())
                    .to_string(),
            )
    });

    struct Ctx {
        store: Arc<Store>,
        ptr: Pointer,
        format: PatchFormat,
        rx: tokio::sync::broadcast::Receiver<Arc<CommitEvent>>,
        last_root: Arc<Node>,
        revoked: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
    }
    let ctx = Ctx {
        store,
        ptr,
        format,
        rx,
        last_root: snapshot.root.clone(),
        revoked,
    };
    let stream = futures_util::stream::unfold((ctx, first), |(mut ctx, queued)| async move {
        if let Some(ev) = queued {
            return Some((Ok::<_, std::convert::Infallible>(ev), (ctx, None)));
        }
        loop {
            // Losing access ends the stream; the client's reconnect then
            // gets the honest 401/403.
            let event = tokio::select! {
                ev = ctx.rx.recv() => ev,
                _ = &mut ctx.revoked => return None,
            };
            match event {
                Ok(ev) => {
                    let msg = change_msg(ctx.format, &ctx.ptr, &ctx.last_root, &ev);
                    ctx.last_root = ev.committed.root.clone();
                    if let Some(msg) = msg {
                        let e = Event::default()
                            .event("change")
                            .id(ev.version.to_string())
                            .data(msg.to_string());
                        return Some((Ok(e), (ctx, None)));
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(missed = n, "SSE subscriber lagged; resyncing");
                    let (snap, rx) = ctx.store.subscribe();
                    ctx.rx = rx;
                    ctx.last_root = snap.root.clone();
                    let e = Event::default()
                        .event("snapshot")
                        .id(snap.version.to_string())
                        .data(snapshot_msg(snap.version, &snap.root, &ctx.ptr, true).to_string());
                    return Some((Ok(e), (ctx, None)));
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
            }
        }
    });
    Ok(Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response())
}
