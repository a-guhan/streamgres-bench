//! The writers, and one measured run.

use crate::analyze::{self, View, Write, stats};
use crate::client::{self, Fault, Row, State};
use crate::{Args, CHANNELS, MESSAGES, PER_CHANNEL, Res, db, now};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const SEC: i64 = 1_000_000_000;

/// Edits go round the messages of the first `channels` channels in a mixed
/// order, so each gets the same share. 1,777 is prime, so no count of
/// messages here shares a factor with it.
fn message(ticket: u64, channels: i64) -> i64 {
    let messages = channels * PER_CHANNEL;
    (ticket as i64 % messages) * 1777 % messages
}

async fn sleep_until(at: i64) {
    let wait = at - now();
    if wait > 0 {
        tokio::time::sleep(Duration::from_nanos(wait as u64)).await;
    }
}

/// Run `writers` connections until `end`. With a rate, they share one fixed
/// timetable: edit `i` is due at `begin + i / rate`. Without, they go flat out.
async fn write_all(dsn: &str, writers: usize, rate: Option<f64>, channels: i64, begin: i64, end: i64) -> Res<(Vec<Write>, Vec<String>)> {
    let ticket = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::new();
    for _ in 0..writers {
        let db = db::connect(dsn).await?;
        let edit = db.prepare(db::EDIT).await?;
        let ticket = ticket.clone();
        tasks.push(tokio::spawn(async move {
            let (mut done, mut failed) = (Vec::new(), Vec::new());
            sleep_until(begin).await;
            loop {
                let i = ticket.fetch_add(1, Ordering::Relaxed);
                let due = rate.map_or_else(now, |r| begin + (i as f64 * 1e9 / r) as i64);
                if due >= end {
                    break;
                }
                sleep_until(due).await;
                let id = message(i, channels);
                let body = db::body(i + MESSAGES as u64);
                let sent = now();
                if sent >= end {
                    break;
                }
                match db.query_one(&edit, &[&id, &body]).await {
                    Ok(row) => done.push(Write { id, version: row.get(0), due, sent, acked: now() }),
                    Err(error) => {
                        failed.push(error.to_string());
                        break;
                    }
                }
            }
            (done, failed)
        }));
    }
    if now() > begin {
        return Err("writers were not connected in time".into());
    }
    let (mut writes, mut failures) = (Vec::new(), Vec::new());
    for task in tasks {
        let (done, failed) = task.await?;
        writes.extend(done);
        failures.extend(failed);
    }
    Ok((writes, failures))
}

/// PostgreSQL alone, as fast as it goes.
pub async fn dry(args: &Args) -> Res<()> {
    let dsn = args.get("dsn", "postgres://postgres@127.0.0.1:5432/bench");
    let writers = args.num("writers", 16.0)? as usize;
    let secs = args.num("secs", 10.0)?;
    let begin = now() + 2 * SEC;
    // The first two seconds are warm-up.
    let from = begin + 2 * SEC;
    let end = from + (secs * 1e9) as i64;
    let (writes, failures) = write_all(&dsn, writers, None, CHANNELS, begin, end).await?;
    let measured: Vec<&Write> = writes.iter().filter(|w| (from..end).contains(&w.acked)).collect();
    println!("{}", json!({
        "writers": writers, "rate": measured.len() as f64 / secs, "failures": failures.len(),
        "commit_ms": stats(measured.iter().map(|w| w.acked - w.sent).collect()),
    }));
    Ok(())
}

/// What differs between a client's copy and the database.
fn differences(state: &State, truth: &HashMap<i64, Row>) -> Vec<String> {
    let first = state.channel * PER_CHANNEL;
    let mut out = Vec::new();
    for id in first..first + PER_CHANNEL {
        match (state.rows.get(&id), &truth[&id]) {
            (None, _) => out.push(format!("message {id} is missing")),
            (Some(have), want) if have.version != want.version || have.body != want.body => {
                out.push(format!("message {id} is at version {}, not {}", have.version, want.version));
            }
            _ => {}
        }
    }
    if state.rows.len() as i64 > PER_CHANNEL {
        out.push(format!("{} rows instead of {PER_CHANNEL}", state.rows.len()));
    }
    out
}

/// One full run: connect, warm up, measure, wait for the rest, check.
pub async fn run(args: &Args) -> Res<()> {
    let dsn = args.get("dsn", "postgres://postgres@127.0.0.1:5432/bench");
    let gateway = args.get("gateway", "ws://127.0.0.1:4848/sync");
    let rate = args.num("rate", 500.0)?;
    let secs = args.num("secs", 120.0)? as i64;
    let warmup = args.num("warmup", 10.0)? as i64;
    let drain = args.num("drain", 120.0)? as i64;
    let writers = args.num("writers", 32.0)? as usize;
    let viewers = args.num("viewers", 2.0)? as i64;
    // How many channels are written and watched. 1 makes one busy channel.
    let channels = args.num("channels", CHANNELS as f64)? as i64;
    if !(1..=CHANNELS).contains(&channels) {
        return Err(format!("--channels must be 1 to {CHANNELS}").into());
    }
    let fault = match args.get("fault", "none").as_str() {
        "none" => Fault::None,
        "drop" => Fault::Drop,
        other => Fault::Delay(other.strip_prefix("delay:").ok_or("--fault none|drop|delay:MS")?.parse()?),
    };

    let mut clients: Vec<Arc<Mutex<State>>> = Vec::new();
    for n in 0..channels * viewers {
        // Only the first client misbehaves when a dropped change is planted.
        let fault = if fault == Fault::Drop && n > 0 { Fault::None } else { fault };
        clients.push(client::open(&gateway, n as usize, client::channel_messages(n % channels), State::new(n % channels, fault)).await?);
    }
    // Loading takes longer with more clients.
    let deadline = now() + (60 + clients.len() as i64 / 50) * SEC;
    while !clients.iter().all(|c| {
        let c = c.lock().unwrap();
        c.ready && c.rows.len() as i64 == PER_CHANNEL
    }) {
        if now() > deadline {
            let c = clients[0].lock().unwrap();
            return Err(format!("clients did not load their data: {} rows, {:?}", c.rows.len(), c.problems).into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let begin = now() + 2 * SEC;
    let start = begin + warmup * SEC;
    let end = start + secs * SEC;
    // How late a sleeping task wakes shows whether this process is short of CPU.
    let wake = tokio::spawn(async move {
        let mut late = Vec::new();
        while now() < end {
            let due = now() + 10_000_000;
            sleep_until(due).await;
            if due > start {
                late.push(now() - due);
            }
        }
        late
    });
    // When the measured part starts, on the clock the sampler uses.
    let started_at = crate::uptime()? + (start - now()) as f64 / 1e9;
    let (writes, failures) = write_all(&dsn, writers, Some(rate), channels, begin, end).await?;

    let db = db::connect(&dsn).await?;
    let truth: HashMap<i64, Row> = db
        .query("SELECT id, channel, version, body FROM messages", &[])
        .await?
        .iter()
        .map(|r| (r.get(0), Row { id: r.get(0), channel: r.get(1), version: r.get(2), body: r.get(3) }))
        .collect();
    let stopped_writing = now();
    let caught_up = |c: &Arc<Mutex<State>>| {
        let c = c.lock().unwrap();
        c.rows.values().all(|r| r.version >= truth[&r.id].version)
    };
    // Wait for the rest. "stalled": nothing arrives any more, yet something is
    // missing, so it is lost. "timeout": still arriving, so only slow.
    let newest = || clients.iter().filter_map(|c| c.lock().unwrap().log.last().map(|s| s.at)).max().unwrap_or(0);
    let drain_end = loop {
        if clients.iter().all(caught_up) {
            break "done";
        }
        if now() - newest().max(stopped_writing) > 15 * SEC {
            break "stalled";
        }
        if now() > stopped_writing + drain * SEC {
            break "timeout";
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let drained = now() - stopped_writing;
    // A moment more, to catch anything sent that should not be.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let stopped = now();

    let guards: Vec<_> = clients.iter().map(|c| c.lock().unwrap()).collect();
    let mut problems: Vec<String> = Vec::new();
    let mut wrong_clients = 0;
    for (n, state) in guards.iter().enumerate() {
        let mut found = state.problems.clone();
        if drain_end != "timeout" {
            found.extend(differences(state, &truth));
        }
        wrong_clients += usize::from(!found.is_empty());
        problems.extend(found.into_iter().take(3).map(|p| format!("client {n}: {p}")));
    }
    // Every edit must be in our notes, or the latency would leave some out.
    let edits: i64 = truth.values().map(|r| r.version - 1).sum();
    if edits != writes.len() as i64 {
        problems.push(format!("database holds {edits} edits, we recorded {}", writes.len()));
    }
    problems.truncate(20);
    let views: Vec<View> = guards
        .iter()
        .map(|s| View { ids: s.channel * PER_CHANNEL..(s.channel + 1) * PER_CHANNEL, log: &s.log })
        .collect();
    let mut out: Value = analyze::report(&writes, &views, start, secs, stopped);
    let versions_seen: usize = guards.iter().map(|s| s.log.iter().filter(|e| e.version > 1).count()).sum();
    out["target_rate"] = json!(rate);
    out["secs"] = json!(secs);
    out["writers"] = json!(writers);
    out["viewers"] = json!(viewers);
    out["channels"] = json!(channels);
    out["started_at"] = json!(started_at);
    out["drain_end"] = json!(drain_end);
    out["drain_s"] = json!(drained as f64 / 1e9);
    out["write_failures"] = json!(failures);
    out["wrong_clients"] = json!(wrong_clients);
    out["problems"] = json!(problems);
    out["pokes"] = json!(guards.iter().map(|s| s.pokes).sum::<u64>());
    out["merged_share"] = json!(1.0 - versions_seen as f64 / (writes.len() as i64 * viewers).max(1) as f64);
    out["wake_late_ms"] = stats(wake.await?);
    println!("{out}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_message_is_edited_equally() {
        for channels in [1, 7, CHANNELS] {
            let messages = (channels * PER_CHANNEL) as usize;
            let mut count = vec![0; MESSAGES as usize];
            (0..messages as u64 * 3).for_each(|t| count[message(t, channels) as usize] += 1);
            assert!(count[..messages].iter().all(|c| *c == 3), "{channels}");
            assert!(count[messages..].iter().all(|c| *c == 0), "{channels}");
        }
    }

    #[test]
    fn a_stale_or_altered_copy_is_found() {
        let row = |id, version, body: &str| Row { id, channel: 0, version, body: body.into() };
        let truth: HashMap<i64, Row> = (0..PER_CHANNEL).map(|id| (id, row(id, 2, "new"))).collect();
        let mut state = State::new(0, Fault::None);
        state.rows = truth.clone();
        assert!(differences(&state, &truth).is_empty());
        state.rows.insert(1, row(1, 1, "old"));
        state.rows.insert(2, row(2, 2, "altered"));
        state.rows.remove(&3);
        assert_eq!(differences(&state, &truth).len(), 3);
    }
}
