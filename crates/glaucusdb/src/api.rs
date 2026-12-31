//! The subset of the KairosDB REST API that GlaucusDB implements.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use glaucus_storage::{DataPoint, Engine, SeriesData, TagFilter, Tags};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::aggregate::{aggregate, Aggregator, Kind};

const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;

pub fn router(engine: Arc<Engine>) -> Router {
    Router::new()
        .route("/api/v1/datapoints", post(ingest_handler))
        .route("/api/v1/datapoints/query", post(query_handler))
        .route("/api/v1/metricnames", get(metric_names_handler))
        .route(
            "/api/v1/health/check",
            get(|| async { StatusCode::NO_CONTENT }),
        )
        .route("/api/v1/version", get(version_handler))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(engine)
}

#[derive(Debug)]
pub enum ApiError {
    BadRequest(String),
    Internal(String),
}

impl From<glaucus_storage::Error> for ApiError {
    fn from(e: glaucus_storage::Error) -> Self {
        Self::Internal(e.to_string())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, message) = match self {
            Self::BadRequest(m) => (StatusCode::BAD_REQUEST, m),
            Self::Internal(m) => {
                tracing::error!("request failed: {m}");
                (StatusCode::INTERNAL_SERVER_ERROR, m)
            }
        };
        (status, Json(json!({ "errors": [message] }))).into_response()
    }
}

fn bad(message: impl Into<String>) -> ApiError {
    ApiError::BadRequest(message.into())
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?
}

async fn ingest_handler(
    State(engine): State<Arc<Engine>>,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    blocking(move || ingest(&engine, &body)).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn query_handler(
    State(engine): State<Arc<Engine>>,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    Ok(Json(blocking(move || query(&engine, &body, now)).await?))
}

async fn metric_names_handler(State(engine): State<Arc<Engine>>) -> Json<Value> {
    Json(json!({ "results": engine.metric_names() }))
}

async fn version_handler() -> Json<Value> {
    Json(json!({ "version": concat!("GlaucusDB ", env!("CARGO_PKG_VERSION")) }))
}

#[derive(Deserialize)]
#[serde(untagged)]
enum OneOrMany<T> {
    Many(Vec<T>),
    One(T),
}

impl<T> OneOrMany<T> {
    fn into_vec(self) -> Vec<T> {
        match self {
            Self::Many(items) => items,
            Self::One(item) => vec![item],
        }
    }
}

#[derive(Deserialize)]
struct MetricIn {
    name: String,
    #[serde(default)]
    tags: Tags,
    #[serde(default)]
    datapoints: Vec<(i64, Value)>,
    timestamp: Option<i64>,
    value: Option<Value>,
}

pub fn ingest(engine: &Engine, body: &[u8]) -> Result<(), ApiError> {
    let metrics: OneOrMany<MetricIn> =
        serde_json::from_slice(body).map_err(|e| bad(format!("invalid JSON body: {e}")))?;

    let mut points = Vec::new();
    for metric in metrics.into_vec() {
        if metric.name.is_empty() {
            return Err(bad("metric name may not be empty"));
        }
        if metric.tags.is_empty() {
            return Err(bad(format!(
                "metric {}: at least one tag is required",
                metric.name
            )));
        }
        let single = match (metric.timestamp, metric.value) {
            (Some(ts), Some(value)) => Some((ts, value)),
            (None, None) => None,
            _ => {
                return Err(bad(format!(
                    "metric {}: timestamp and value must be given together",
                    metric.name
                )))
            }
        };
        for (timestamp, value) in metric.datapoints.into_iter().chain(single) {
            let value = number(&value).ok_or_else(|| {
                bad(format!(
                    "metric {}: only numeric values are supported",
                    metric.name
                ))
            })?;
            points.push(DataPoint {
                metric: metric.name.clone(),
                tags: metric.tags.clone(),
                timestamp,
                value,
            });
        }
    }
    engine.write(points)?;
    Ok(())
}

fn number(value: &Value) -> Option<f64> {
    let n = match value {
        Value::Number(n) => n.as_f64()?,
        Value::String(s) => s.trim().parse().ok()?,
        _ => return None,
    };
    n.is_finite().then_some(n)
}

#[derive(Deserialize)]
struct QueryIn {
    start_absolute: Option<i64>,
    start_relative: Option<Duration>,
    end_absolute: Option<i64>,
    end_relative: Option<Duration>,
    metrics: Vec<MetricQuery>,
}

#[derive(Deserialize)]
struct Duration {
    value: Value,
    unit: String,
}

impl Duration {
    fn millis(&self) -> Result<i64, ApiError> {
        let value = match &self.value {
            Value::Number(n) => n.as_i64(),
            Value::String(s) => s.trim().parse().ok(),
            _ => None,
        }
        .filter(|v| *v > 0)
        .ok_or_else(|| bad("duration value must be a positive integer"))?;
        let unit = match self.unit.to_ascii_lowercase().as_str() {
            "milliseconds" => 1,
            "seconds" => 1_000,
            "minutes" => 60_000,
            "hours" => 3_600_000,
            "days" => 86_400_000,
            "weeks" => 7 * 86_400_000,
            // Fixed-length approximations; calendar-aware months and years are not implemented.
            "months" => 30 * 86_400_000,
            "years" => 365 * 86_400_000,
            other => return Err(bad(format!("unknown time unit: {other}"))),
        };
        value
            .checked_mul(unit)
            .ok_or_else(|| bad("duration is too large"))
    }
}

#[derive(Deserialize)]
struct MetricQuery {
    name: String,
    #[serde(default)]
    tags: BTreeMap<String, OneOrMany<String>>,
    #[serde(default)]
    aggregators: Vec<AggregatorIn>,
    #[serde(default)]
    group_by: Vec<GroupByIn>,
}

#[derive(Deserialize)]
struct AggregatorIn {
    name: String,
    sampling: Option<Duration>,
    #[serde(default)]
    align_sampling: bool,
    #[serde(default)]
    align_start_time: bool,
}

#[derive(Deserialize)]
struct GroupByIn {
    name: String,
    #[serde(default)]
    tags: Vec<String>,
}

pub fn query(engine: &Engine, body: &[u8], now: i64) -> Result<Value, ApiError> {
    let request: QueryIn =
        serde_json::from_slice(body).map_err(|e| bad(format!("invalid JSON body: {e}")))?;

    let start = match (&request.start_absolute, &request.start_relative) {
        (Some(ts), _) => *ts,
        (None, Some(rel)) => now - rel.millis()?,
        (None, None) => return Err(bad("start_absolute or start_relative is required")),
    };
    let end = match (&request.end_absolute, &request.end_relative) {
        (Some(ts), _) => *ts,
        (None, Some(rel)) => now - rel.millis()?,
        (None, None) => now,
    };
    if start > end {
        return Err(bad("start time must not be after end time"));
    }

    let mut queries = Vec::new();
    for metric in request.metrics {
        queries.push(run_metric(engine, metric, start, end)?);
    }
    Ok(json!({ "queries": queries }))
}

fn run_metric(
    engine: &Engine,
    metric: MetricQuery,
    start: i64,
    end: i64,
) -> Result<Value, ApiError> {
    let aggregators = metric
        .aggregators
        .iter()
        .map(|a| {
            let kind = Kind::parse(&a.name)
                .ok_or_else(|| bad(format!("unsupported aggregator: {}", a.name)))?;
            let sampling = a
                .sampling
                .as_ref()
                .ok_or_else(|| bad(format!("aggregator {} requires sampling", a.name)))?;
            Ok(Aggregator {
                kind,
                sampling_ms: sampling.millis()?,
                align_sampling: a.align_sampling,
                align_start_time: a.align_start_time,
            })
        })
        .collect::<Result<Vec<_>, ApiError>>()?;

    let mut group_tags = Vec::new();
    for group_by in &metric.group_by {
        if group_by.name != "tag" {
            return Err(bad(format!("unsupported group_by: {}", group_by.name)));
        }
        group_tags.extend(group_by.tags.iter().cloned());
    }

    let filter: TagFilter = metric
        .tags
        .into_iter()
        .map(|(name, values)| (name, values.into_vec()))
        .collect();
    let data = engine.query(&metric.name, start, end, &filter)?;
    let sample_size: usize = data.values().map(BTreeMap::len).sum();

    let mut groups: BTreeMap<Tags, SeriesData> = BTreeMap::new();
    for (tags, points) in data {
        let group: Tags = group_tags
            .iter()
            .filter_map(|name| Some((name.clone(), tags.get(name)?.clone())))
            .collect();
        groups.entry(group).or_default().insert(tags, points);
    }
    if groups.is_empty() {
        groups.insert(Tags::new(), SeriesData::new());
    }

    let mut results = Vec::new();
    for (group, series) in groups {
        let mut tag_values: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        let mut points = Vec::new();
        for (tags, series_points) in &series {
            for (name, value) in tags {
                tag_values.entry(name).or_default().insert(value);
            }
            points.extend(series_points.iter().map(|(&ts, &v)| (ts, v)));
        }
        points.sort_by_key(|p| p.0);
        for agg in &aggregators {
            points = aggregate(&points, agg, start);
        }

        let values: Vec<Value> = points
            .iter()
            .map(|&(ts, v)| json!([ts, number_out(v)]))
            .collect();
        let mut result = json!({
            "name": metric.name,
            "tags": tag_values,
            "values": values,
        });
        if !group_tags.is_empty() {
            result["group_by"] = json!([{ "name": "tag", "tags": group_tags, "group": group }]);
        }
        results.push(result);
    }
    Ok(json!({ "sample_size": sample_size, "results": results }))
}

// KairosDB returns whole numbers without a fractional part.
fn number_out(v: f64) -> Value {
    if v.fract() == 0.0 && v.abs() < 9_007_199_254_740_992.0 {
        json!(v as i64)
    } else {
        json!(v)
    }
}

#[cfg(test)]
mod tests {
    use glaucus_storage::Config;

    use super::*;

    fn engine() -> (tempfile::TempDir, Engine) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(Config::new(dir.path())).unwrap();
        (dir, engine)
    }

    fn seed(engine: &Engine) {
        let body = json!([
            { "name": "cpu", "tags": { "host": "a", "dc": "x" },
              "datapoints": [[1000, 1], [2000, 2.5], [61000, 4]] },
            { "name": "cpu", "tags": { "host": "b", "dc": "x" }, "timestamp": 1500, "value": "10" }
        ]);
        ingest(engine, body.to_string().as_bytes()).unwrap();
    }

    fn run(engine: &Engine, request: Value) -> Value {
        query(engine, request.to_string().as_bytes(), 100_000).unwrap()
    }

    #[test]
    fn merges_matching_series_into_one_result() {
        let (_dir, engine) = engine();
        seed(&engine);
        let response = run(
            &engine,
            json!({ "start_absolute": 0, "metrics": [{ "name": "cpu" }] }),
        );
        assert_eq!(
            response,
            json!({ "queries": [{ "sample_size": 4, "results": [{
                "name": "cpu",
                "tags": { "dc": ["x"], "host": ["a", "b"] },
                "values": [[1000, 1], [1500, 10], [2000, 2.5], [61000, 4]]
            }]}]})
        );
    }

    #[test]
    fn filters_groups_and_aggregates() {
        let (_dir, engine) = engine();
        seed(&engine);
        engine.flush().unwrap();
        let response = run(
            &engine,
            json!({
                "start_relative": { "value": "100", "unit": "seconds" },
                "metrics": [{
                    "name": "cpu",
                    "tags": { "dc": ["x"] },
                    "group_by": [{ "name": "tag", "tags": ["host"] }],
                    "aggregators": [{
                        "name": "sum",
                        "sampling": { "value": 1, "unit": "minutes" },
                        "align_start_time": true
                    }]
                }]
            }),
        );
        let results = &response["queries"][0]["results"];
        assert_eq!(results[0]["values"], json!([[0, 3.5], [60000, 4]]));
        assert_eq!(results[0]["group_by"][0]["group"], json!({ "host": "a" }));
        assert_eq!(results[1]["values"], json!([[0, 10]]));
        assert_eq!(results[1]["tags"], json!({ "dc": ["x"], "host": ["b"] }));
    }

    #[test]
    fn unknown_metric_returns_an_empty_result() {
        let (_dir, engine) = engine();
        let response = run(
            &engine,
            json!({ "start_absolute": 0, "metrics": [{ "name": "nope" }] }),
        );
        assert_eq!(
            response["queries"][0],
            json!({ "sample_size": 0, "results": [{ "name": "nope", "tags": {}, "values": [] }] })
        );
    }

    #[test]
    fn rejects_bad_requests() {
        let (_dir, engine) = engine();
        let no_tags = json!({ "name": "cpu", "timestamp": 1, "value": 1 }).to_string();
        assert!(matches!(
            ingest(&engine, no_tags.as_bytes()),
            Err(ApiError::BadRequest(_))
        ));
        let text_value =
            json!({ "name": "cpu", "tags": { "h": "a" }, "timestamp": 1, "value": "up" })
                .to_string();
        assert!(matches!(
            ingest(&engine, text_value.as_bytes()),
            Err(ApiError::BadRequest(_))
        ));
        let no_start = json!({ "metrics": [{ "name": "cpu" }] }).to_string();
        assert!(matches!(
            query(&engine, no_start.as_bytes(), 0),
            Err(ApiError::BadRequest(_))
        ));
        let bad_aggregator = json!({
            "start_absolute": 0,
            "metrics": [{ "name": "cpu", "aggregators": [{ "name": "percentile" }] }]
        })
        .to_string();
        assert!(matches!(
            query(&engine, bad_aggregator.as_bytes(), 0),
            Err(ApiError::BadRequest(_))
        ));
    }
}
