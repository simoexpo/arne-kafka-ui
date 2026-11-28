use crate::cluster::admin;
use crate::error::ApiError;
use crate::state::AppState;
use axum::Json;
use axum::extract::{Path, Query, State};

pub async fn list(
    State(state): State<AppState>,
    Path(cluster): Path<String>,
) -> Result<Json<std::sync::Arc<admin::GroupList>>, ApiError> {
    let handle = state.registry.get(&cluster)?;
    Ok(Json(admin::list_groups(handle).await?))
}

/// Lag for the groups named in `?groups=a,b,c` — the rows a paginated
/// consumers list is actually showing.
pub async fn lag(
    State(state): State<AppState>,
    Path(cluster): Path<String>,
    Query(params): Query<LagQuery>,
) -> Result<Json<admin::GroupLagBatch>, ApiError> {
    let handle = state.registry.get(&cluster)?;
    let groups: Vec<String> = params
        .groups
        .split(',')
        .map(str::trim)
        .filter(|g| !g.is_empty())
        .map(str::to_string)
        .collect();
    Ok(Json(admin::groups_lag(handle, groups).await?))
}

#[derive(serde::Deserialize)]
pub struct LagQuery {
    #[serde(default)]
    pub groups: String,
}

pub async fn detail(
    State(state): State<AppState>,
    Path((cluster, group)): Path<(String, String)>,
) -> Result<Json<std::sync::Arc<admin::GroupDetail>>, ApiError> {
    let handle = state.registry.get(&cluster)?;
    Ok(Json(admin::group_detail(handle, group).await?))
}

#[derive(serde::Deserialize)]
pub struct ResetPreviewBody {
    pub to: String,
    #[serde(default)]
    pub offset: Option<i64>,
    #[serde(default)]
    pub timestamp_ms: Option<i64>,
    #[serde(default)]
    pub topic: Option<String>,
}

impl ResetPreviewBody {
    fn target(&self) -> Result<admin::ResetTarget, ApiError> {
        Ok(match self.to.as_str() {
            "committed" => admin::ResetTarget::Committed,
            "earliest" => admin::ResetTarget::Earliest,
            "latest" => admin::ResetTarget::Latest,
            "offset" => admin::ResetTarget::Offset(
                self.offset
                    .ok_or_else(|| ApiError::bad_request("to=offset needs an offset"))?,
            ),
            "timestamp" => admin::ResetTarget::Timestamp(
                self.timestamp_ms
                    .ok_or_else(|| ApiError::bad_request("to=timestamp needs a timestamp_ms"))?,
            ),
            other => {
                return Err(ApiError::bad_request(format!(
                    "unknown reset target '{other}': committed, earliest, latest, offset or timestamp"
                )));
            }
        })
    }
}

pub async fn reset_preview(
    State(state): State<AppState>,
    Path((cluster, group)): Path<(String, String)>,
    Json(body): Json<ResetPreviewBody>,
) -> Result<Json<admin::ResetPreview>, ApiError> {
    let handle = state.registry.get(&cluster)?;
    let target = body.target()?;
    Ok(Json(
        admin::reset_preview(handle, group, target, body.topic).await?,
    ))
}

#[derive(serde::Deserialize)]
pub struct ResetBody {
    pub offsets: Vec<ResetOffset>,
}

#[derive(serde::Deserialize, serde::Serialize)]
pub struct ResetOffset {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
}

pub async fn reset(
    State(state): State<AppState>,
    Path((cluster, group)): Path<(String, String)>,
    Json(body): Json<ResetBody>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let handle = state.registry.get(&cluster)?;
    let offsets = body
        .offsets
        .into_iter()
        .map(|o| (o.topic, o.partition, o.offset))
        .collect();
    let applied: Vec<ResetOffset> = admin::reset_offsets(handle, group, offsets)
        .await?
        .into_iter()
        .map(|(topic, partition, offset)| ResetOffset {
            topic,
            partition,
            offset,
        })
        .collect();
    Ok(Json(serde_json::json!({
        "applied": applied,
        "as_of": crate::util::now_ms(),
    })))
}
