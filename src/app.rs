//! The application server Streamgres asks for query definitions.

use crate::{Args, Res};
use axum::{Json, Router, http::HeaderMap, routing::{get, post}};
use serde_json::{Value, json};

async fn query(headers: HeaderMap, Json(body): Json<Value>) -> Json<Value> {
    let user = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("anonymous");
    let queries: Vec<Value> = body[1]
        .as_array()
        .into_iter()
        .flatten()
        .map(|q| json!({"id": q["id"], "name": q["name"], "ast": ast(&q["name"], &q["args"][0])}))
        .collect();
    Json(json!({"kind": "QueryResponse", "queries": queries, "userID": user}))
}

fn channel_is(channel: &Value) -> Value {
    json!({"type": "simple", "op": "=", "left": {"type": "column", "name": "channel"},
        "right": {"type": "literal", "value": channel}})
}

/// The query each name stands for. `items` takes an optional channel and an
/// optional limit, newest edit first.
fn ast(name: &Value, args: &Value) -> Value {
    if name == "channelMessages" {
        return json!({"table": "messages", "where": channel_is(&args["channel"]), "orderBy": [["id", "asc"]]});
    }
    let mut ast = json!({"table": "items", "orderBy": [["edited", "desc"], ["id", "asc"]]});
    if !args["channel"].is_null() {
        ast["where"] = channel_is(&args["channel"]);
    }
    if !args["limit"].is_null() {
        ast["limit"] = args["limit"].clone();
    }
    ast
}

pub async fn serve(args: &Args) -> Res<()> {
    let router = Router::new()
        .route("/query", post(query))
        .route("/health", get(|| async { "ok" }));
    // A long accept queue, so a burst of connections from Streamgres is never turned away here.
    let socket = tokio::net::TcpSocket::new_v4()?;
    socket.set_reuseaddr(true)?;
    socket.bind(args.get("addr", "127.0.0.1:3001").parse()?)?;
    let listener = socket.listen(4096)?;
    axum::serve(listener, router).await?;
    Ok(())
}
