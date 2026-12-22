# streamgres-bench

End-to-end benchmarks for Streamgres: a change is committed in PostgreSQL, and we time how long it takes to reach each client that's watching it.

- **Latency** runs from PostgreSQL confirming a commit until a client's local copy holds that version or a newer one.
- **Keeping up** means the p99 latency over the first 30, 60 and 120 seconds of a run is about the same, so no backlog is building. The exact rules are in `judge.py`.
- Every run starts with a fresh database and a fresh Streamgres, and ends by comparing every client's copy with PostgreSQL.

`./bench.py report` writes `results/report.html`, with one tab per test.

## Test 1: write rate

**As writes per second increase, when does Streamgres stop keeping up?**

The data is 100 channels of 50 messages, each about 1 KB. There are 200 clients, 2 per channel. Each write edits one message in its own transaction, and only the write rate changes between runs.

**Result: at least 28,000 writes/s, held in 5 of 5 runs.** At that rate p50 was 0.75 ms and p99 6.9 ms. At 32,000/s the writers and PostgreSQL only reached about 29,000/s, so Streamgres's own limit wasn't found. It was using about 1 of its 2 cores.

## Test 2: busy channel

**How many people can watch the same channel before delivery falls behind?**

All clients watch one channel of 50 messages, and 100 writes/s go to it, so each write is sent to every viewer. Only the number of viewers changes between runs.

| Setup | Kept up with | First count that didn't hold |
|---|---|---|
| **Defaults: 2 cores, 1 group thread** | **2,800 viewers** (280,000 deliveries/s, p99 60 ms, 5 of 5 runs) | 3,200: 4 of 5 runs unstable, p99 0.5–1 s |
| 2 cores, 2 group threads | 2,400 (1 run) | 3,200: none of 3 runs held (1 falling behind, 2 unstable) |
| 3 cores, 1 group thread | **4,800**, the highest count tested (p99 50 ms, 3 of 3 runs) | Not reached |
| 3 cores, 2 group threads | 3,200, the highest count tested (p99 38 ms, 3 of 3 runs) | Not reached |

**What limits Streamgres here is its CPU budget, not one thread:**
- A third core moves 3,200 viewers from a p99 of about 0.6 s to 28 ms.
- A second group thread on the same 2 cores doesn't help: 3,200 viewers failed in all 3 runs. With 3 cores it isn't needed either (p99 38 ms with two threads, 28 ms with one). The threads compete for the same cores.
- With the defaults at 3,200 viewers, a poke waited about 94 ms between being built and being written to its socket, while building it took about 6 ms. The socket-writing threads were short of CPU.
- With 3 cores, CPU levels off at about 2 cores while viewers rise from 3,200 to 4,800. Streamgres puts more edits into each poke instead (about 2.2 per poke at 4,800 viewers), so latency rises gradually rather than piling up.

Streamgres's memory grows by about 0.57 MB per viewer. That's for the whole process, including socket buffers and each client's copy of its view, unlike benchmarks that count only engine memory.

## Test 3: hydrate

**How long does a client wait for a query's first result?**

The data is 55,500 items of about 1 KB in 30 channels: 10 channels each of 50, 500 and 5,000 items. Timing runs from just before the client opens its WebSocket until it has applied the poke with its complete result. Each first result is compared with PostgreSQL.

| Query | Rows | Cold p50 (Streamgres reads PostgreSQL) | Warm p50 (query already held) |
|---|---|---|---|
| Filter, one channel | 50 | 1.4 ms | 0.9 ms |
| Filter, one channel | 500 | 3.9 ms | 2.0 ms |
| Filter, one channel | 5,000 | 25.1 ms | 11.5 ms |
| Page: a channel's 100 newest, of 5,000 | 100 | 2.0 ms | 1.1 ms |
| Top 50 newest of all 55,500 | 50 | 1.5 ms | 0.9 ms |

**Many clients connecting at once** (each asks for 500 rows):
- With 200 clients, all usually have their result in 0.11–0.21 s.
- With 3,200 clients, half wait about 1.3–2.0 s and all are ready within about 2.5–3.2 s. During these storms Streamgres used about 2 of its 2 cores, mostly in the threads that serve sockets. Our load pod used about 2.4 of its 4 cores.
- **Streamgres's accept queue overflows.** In 13 of 18 storm runs, the kernel turned away connection attempts because the queue was full: from 14 to 4,557 in a run, including once at 200 clients. Those clients retry about a second later. Every run with turn-aways took at least 1.08 s until all clients were ready, and the slowest run without them took 0.2 s. Our app server listens with a queue of 4,096, and its pod used under 0.2 of a core, so the turn-aways and the slow query lookups are on Streamgres's side. Streamgres listens with a backlog of 128 (seen with `ss`), so its queue fills when hundreds of clients connect within a few milliseconds.

## Test 4: update

**How long does a single change take to arrive when nothing else is queued?**

The data is the same 55,500 items. Each run makes 300 edits, one at a time, waiting 20 ms after each change arrives before the next edit. Every edit moves its item to the top of the sorted queries, so for Page and Top 50 one item enters and another leaves.

| Query | 1 client, p50 / p99 | 100 clients, p50 / p99 | Streamgres engine step |
|---|---|---|---|
| Filter, one channel of 500 | 0.99 / 2.9 ms | 4.4 / 10.4 ms | 75 µs |
| Page: a channel's 100 newest | 1.04 / 3.9 ms | 4.4 / 10.0 ms | 178 µs |
| Top 50 of all | 1.09 / 4.3 ms | 4.4 / 10.4 ms | 157 µs |

Every client matched PostgreSQL, and none missed a change.

**Comparing with Rindle:** Rindle's Hydrate and Update numbers are engine-only, in microseconds, on Chinook. Ours are end to end, through PostgreSQL's change feed, Streamgres and the WebSocket. The engine step from `/stats` is the closest Streamgres number to theirs.

## Limits of these results

- Every viewer runs the same query. This doesn't cover many different queries, bigger queries, or larger rows.
- The runs are 2 minutes long.
- This is a Mac, not a server. macOS can move the VM's cores at any time, and its disk confirms commits quickly.
- Above about 4,800 viewers, the VM's 10 GB isn't enough for both Streamgres and the load pod. That's why the 3-core limit wasn't found.
- p50 and p99 are slightly optimistic, because a writer learns about its commit a little after the commit happens. The report also shows latency measured from when the write was sent.
- A "cold" hydrate is cold for Streamgres only. The items were just loaded, so PostgreSQL has them in memory.
- The shell commands below pass every option explicitly, because zsh, the Mac's default shell, does not split `$VAR` into separate words.

## Run it

Needs Podman, Nix, `just` and an Apple Silicon Mac. Run one benchmark at a time, and close heavy apps. Each test takes about an hour.

The `justfile` holds every step: `just vm images test`, then `just write-rate`, `just busy`, `just busy3`, `just shapes` and `just report`, or `just all`. Set `PY` to a Python that has psutil. `just images` builds Streamgres at the commit these results were measured on. The commands below are the same steps written out.

```bash
podman machine init sync-bench --cpus 8 --memory 10240 --disk-size 40 --rootful
podman machine start sync-bench
git clone https://github.com/juspay/streamgres .work/streamgres
podman --connection sync-bench-root build -f .work/streamgres/docker/server/Dockerfile -t localhost/streamgres:bench .work/streamgres
podman --connection sync-bench-root build -f Containerfile -t localhost/syncbench:latest .
nix-shell -p 'python3.withPackages(p: [p.psutil])'

# Test 1: write rate
./bench.py setup --layout more-pg
./bench.py selftest --layout more-pg --writers 64    # planted faults must be caught
./bench.py dry --layout more-pg --writers 64         # what PostgreSQL can do alone
caffeinate -dimsu ./bench.py ladder --layout more-pg --writers 64 --rates 500,1000,2000,4000,8000,16000
caffeinate -dimsu ./bench.py fine --layout more-pg --writers 64 --rates 20000,24000,28000,32000

# Test 2: busy channel (results/<name>/raw/busy-<viewers>-<repeat>.json)
./bench.py setup --layout busy
caffeinate -dimsu ./bench.py busy --writers 8 --rate 100 --layout busy --name busy --repeats 1 --viewers 200,400,800,1200,1600,2000,2400,2800,3200
caffeinate -dimsu ./bench.py busy --writers 8 --rate 100 --layout busy --name busy --repeats 5 --viewers 2000,2400,2800,3200
caffeinate -dimsu ./bench.py busy --writers 8 --rate 100 --layout busy --name busy-g2 --group-threads 2 --repeats 1 --viewers 2400
caffeinate -dimsu ./bench.py busy --writers 8 --rate 100 --layout busy --name busy-g2 --group-threads 2 --repeats 3 --viewers 3200
./bench.py setup --layout busy3
caffeinate -dimsu ./bench.py busy --writers 8 --rate 100 --layout busy3 --name busy3 --repeats 3 --viewers 2400,3200,4000,4800
caffeinate -dimsu ./bench.py busy --writers 8 --rate 100 --layout busy3 --name busy3-g2 --group-threads 2 --repeats 1 --viewers 2400
caffeinate -dimsu ./bench.py busy --writers 8 --rate 100 --layout busy3 --name busy3-g2 --group-threads 2 --repeats 3 --viewers 3200

# Tests 3 and 4: hydrate and update (fresh items data and Streamgres for every run)
./bench.py setup --layout busy
./bench.py shape-selftest --layout busy
caffeinate -dimsu ./bench.py hydrate --layout busy --repeats 3
caffeinate -dimsu ./bench.py storm --layout busy --repeats 3 --clients 200,800,3200
caffeinate -dimsu ./bench.py update --layout busy --repeats 3 --clients 1,100

./bench.py report           # results/report.html
```

Runs that already have a saved file are skipped, so a stopped benchmark picks up where it left off. `cargo test` and `python3 -m unittest` check the maths and the rules.

| Layout | Streamgres | PostgreSQL | Load pod |
|---|---|---|---|
| `more-pg` | cores 0–1, 4 GB | 2–4, 2 GB | 5–6, 2 GB |
| `busy` | cores 0–1, 3 GB | 2, 1.5 GB | 3–6, 4 GB |
| `busy3` | cores 0–2, 3 GB | 3, 1 GB | 4–6, 4.5 GB |

Core 7, with 512 MB, runs our app server (which hands Streamgres its query definitions), the sampler and the VM's own services. Memory limits are hard: no pod can swap. The first runs at 2,400 and 3,200 viewers with 3 cores (both `busy3` and `busy3-g2`) had PostgreSQL at 1.5 GB and the load pod at 4 GB. Neither limit was close to being reached.

## Files

| File | What it does |
|---|---|
| `bench.py` | Pods, core pinning, order of the runs |
| `src/load.rs` | Writers on a fixed timetable, clients, and the final data check |
| `src/client.rs` | Simulated client with a local copy |
| `src/analyze.rs` | Timestamps to latency, backlog and last-viewer time |
| `src/shapes.rs` | The hydrate, storm and update tests on the items data |
| `src/sample.rs` | CPU, memory and queue samples, once a second |
| `judge.py` | Verdict for each run |
| `report.py`, `report.html` | The report, one tab per test |
