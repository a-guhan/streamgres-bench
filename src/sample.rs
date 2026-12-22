//! Once a second: CPU and memory of each pod, and where changes are waiting.

use crate::{Args, Res, db};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// `GET /stats` from Streamgres.
pub async fn streamgres(addr: &str) -> Res<Value> {
    let mut socket = tokio::net::TcpStream::connect(addr).await?;
    socket.write_all(b"GET /stats HTTP/1.0\r\nHost: bench\r\n\r\n").await?;
    let mut text = String::new();
    socket.read_to_string(&mut text).await?;
    let body = text.split_once("\r\n\r\n").ok_or("bad reply")?.1;
    let all: Value = serde_json::from_str(body)?;
    Ok(json!({"threads": all["threads_cpu_s"], "engine_busy_s": all["engine_busy_s"],
        "inbox": all["gauges"]["engine_inbox"], "groups_inbox": all["groups_inbox"],
        "feed_lsn": all["gauges"]["feed_lsn"], "rss": all["gauges"]["process_rss_bytes"], "stages": all["stages_us"]}))
}

/// A number after `key` in a cgroup file.
fn field(text: &str, key: &str) -> Option<u64> {
    text.lines().find_map(|l| l.strip_prefix(key)?.trim().parse().ok())
}

/// `--pods name=container-id,...`; runs until it is stopped.
pub async fn run(args: &Args) -> Res<()> {
    let pods = args.get("pods", "");
    let addr = args.get("stats", "127.0.0.1:4848");
    let pg = db::connect(&args.get("dsn", "postgres://postgres@127.0.0.1:5432/bench")).await?;
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tick.tick().await;
        let mut line = json!({"t": crate::uptime()?});
        for (name, id) in pods.split(',').filter_map(|p| p.split_once('=')) {
            let dir = format!("/cg/machine.slice/libpod-{id}.scope");
            let read = |file: &str| std::fs::read_to_string(format!("{dir}/{file}")).unwrap_or_default();
            line[name] = json!({"cpu_us": field(&read("cpu.stat"), "usage_usec "),
                "throttled": field(&read("cpu.stat"), "nr_throttled "),
                "anon": field(&read("memory.stat"), "anon "), "oom": field(&read("memory.events"), "oom_kill ")});
        }
        let row = pg
            .query_one(
                "SELECT (pg_current_wal_lsn() - '0/0')::float8, \
                 (SELECT max(sent_lsn - '0/0')::float8 FROM pg_stat_replication), \
                 (SELECT max(pg_current_wal_lsn() - confirmed_flush_lsn)::float8 FROM pg_replication_slots)",
                &[],
            )
            .await?;
        line["pg"] = json!({"wal": row.get::<_, f64>(0), "sent": row.get::<_, Option<f64>>(1),
            "unconfirmed": row.get::<_, Option<f64>>(2)});
        line["sg"] = streamgres(&addr).await.unwrap_or(Value::Null);
        println!("{line}");
    }
}
