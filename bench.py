#!/usr/bin/env python3
"""Runs the benchmark: pods, dry run, rate ladder, limit search.

  ./bench.py setup       images, PostgreSQL and the app server
  ./bench.py selftest    planted faults that the checks must catch
  ./bench.py dry         what PostgreSQL can do without Streamgres
  ./bench.py ladder      each rate once
  ./bench.py fine        rates around the turning point, five times each
  ./bench.py busy        one busy channel, more and more viewers
  ./bench.py report      results/<name>/report.html
"""
import argparse
import json
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
MACHINE = "sync-bench"
# Pinned, so every run uses the same PostgreSQL (17.12).
PG_IMAGE = "docker.io/library/postgres:17@sha256:1b1eb5b6a5814539681da4115da7c68dba070af277f94e0a771b05d3b2ff4b3a"
SG_IMAGE = "localhost/streamgres:bench"
BENCH_IMAGE = "localhost/syncbench:latest"
# Which VM cores and how much memory each pod gets.
LAYOUTS = {
    "agreed": {"streamgres": ("0-1", "4g"), "postgres": ("2-3", "2g"), "load": ("4-6", "2g"), "side": ("7", "512m")},
    # PostgreSQL gets the core the load pod does not need.
    "more-pg": {"streamgres": ("0-1", "4g"), "postgres": ("2-4", "2g"), "load": ("5-6", "2g"), "side": ("7", "512m")},
    # Streamgres gets a single core, so its own limit comes within reach.
    "one-core": {"streamgres": ("0", "4g"), "postgres": ("1-4", "2g"), "load": ("5-6", "2g"), "side": ("7", "512m")},
    # Few writes, many viewers: the load pod receives every copy, so it gets the cores.
    "busy": {"streamgres": ("0-1", "3g"), "postgres": ("2", "1536m"), "load": ("3-6", "4g"), "side": ("7", "512m")},
    # Same, with a third core moved from the load pod to Streamgres.
    "busy3": {"streamgres": ("0-2", "3g"), "postgres": ("3", "1g"), "load": ("4-6", "4608m"), "side": ("7", "512m")},
}
PODS = dict(LAYOUTS["agreed"])
LADDER = [500, 1000, 2000, 4000, 8000]
REPEATS = 5
WRITERS = 32
# Streamgres settings that differ from its defaults, from --group-threads.
SG_ENV = {}


def sh(*cmd, check=True, timeout=None):
    done = subprocess.run([str(c) for c in cmd], capture_output=True, text=True, timeout=timeout)
    if check and done.returncode:
        raise RuntimeError(f"{' '.join(map(str, cmd))}\n{done.stdout[-1500:]}\n{done.stderr[-1500:]}")
    return done.stdout.strip()


def podman(*cmd, **kw):
    return sh("podman", "--connection", f"{MACHINE}-root", *cmd, **kw)


def fence(pod, name=None):
    cores, memory = PODS[pod]
    # Same swap as memory means no swap.
    return ["--name", name or f"sb-{pod}", "--network", "host", "--cpuset-cpus", cores,
            "--memory", memory, "--memory-swap", memory, "--ulimit", "nofile=65536:65536"]


def bench(pod, *cmd, timeout=None):
    """One harness command in a pod of its own; its last output line is JSON."""
    name = f"sb-{pod}-{cmd[0]}"
    podman("rm", "-f", "-i", name)
    out = podman("run", "--rm", *fence(pod, name), BENCH_IMAGE, *cmd, timeout=timeout)
    return json.loads(out.splitlines()[-1]) if out else None


def wait_http(url, seconds=60):
    end = time.time() + seconds
    while time.time() < end:
        if sh("podman", "machine", "ssh", MACHINE, f"curl -fs -o /dev/null {url} && echo ok || true") == "ok":
            return
        time.sleep(0.3)
    raise RuntimeError(f"{url} did not answer\n" + podman("logs", "--tail", "20", "sb-streamgres", check=False))


def setup():
    # The VM's own services stay on the last core, away from the pods.
    sh("podman", "machine", "ssh", MACHINE,
       "sudo systemctl set-property --runtime system.slice AllowedCPUs=7 && "
       "sudo systemctl set-property --runtime user.slice AllowedCPUs=7")
    podman("rm", "-f", "-i", "sb-streamgres", "sb-postgres", "sb-side", "sb-sample")
    podman("volume", "rm", "-f", "sb-pgdata")
    podman("run", "-d", *fence("postgres"), "--shm-size", "1g", "-v", "sb-pgdata:/var/lib/postgresql/data",
           "-e", "POSTGRES_HOST_AUTH_METHOD=trust", PG_IMAGE, "postgres",
           "-c", "wal_level=logical", "-c", "max_connections=200", "-c", "shared_buffers=512MB",
           "-c", "max_wal_size=4GB", "-c", "listen_addresses=127.0.0.1")
    podman("run", "-d", *fence("side"), BENCH_IMAGE, "app")
    wait_http("http://127.0.0.1:3001/health")
    for _ in range(100):
        # The first start of the image restarts PostgreSQL once; TCP is up only after that.
        if podman("exec", "sb-postgres", "pg_isready", "-h", "127.0.0.1", check=False).endswith("accepting connections"):
            break
        time.sleep(0.3)
    print("pods are up")


def start_streamgres():
    env = {"STREAMGRES_ADDR": "127.0.0.1:4848", "STREAMGRES_BASE_PATH": "/sync",
           "STREAMGRES_PG_DSN": "postgresql://postgres@127.0.0.1:5432/bench",
           "STREAMGRES_MASTER_PG_DSN": "postgresql://postgres@127.0.0.1:5432/bench",
           "STREAMGRES_QUERY_URL": "http://127.0.0.1:3001/query", "STREAMGRES_MUTATE_URL": "http://127.0.0.1:3001/push",
           "STREAMGRES_APP_ID": "bench", "STREAMGRES_SHARD": "0", "STREAMGRES_PUBLICATION": "bench_pub",
           "STREAMGRES_WARM_START_MS": "0", "STREAMGRES_ENABLE_ADMIN_ENDPOINTS": "true", "STREAMGRES_LOG": "warn", "STREAMGRES_METRICS_INTERVAL_MS": "1000", **SG_ENV}
    podman("rm", "-f", "-i", "-t", "20", "sb-streamgres")
    podman("run", "-d", *fence("streamgres"), *[x for k, v in env.items() for x in ("-e", f"{k}={v}")], SG_IMAGE)
    wait_http("http://127.0.0.1:4848/healthz")


def stop_streamgres():
    podman("stop", "-i", "-t", "30", "sb-streamgres")


def probe():
    """The fixed work on each of Streamgres's two cores."""
    out = []
    first, _, last = PODS["streamgres"][0].partition("-")
    for core in range(int(first), int(last or first) + 1):
        text = podman("run", "--rm", "--cpuset-cpus", core, BENCH_IMAGE, "probe")
        out.append(json.loads(text)["median_ms"])
    return out


class HostWatch:
    """How busy the Mac's slow and fast cores are, seen from outside the VM."""

    def __enter__(self):
        import psutil
        self.rows, self.stop = [], threading.Event()
        self.slow = int(sh("sysctl", "-n", "hw.perflevel1.physicalcpu"))

        def loop():
            psutil.cpu_percent(percpu=True)
            while not self.stop.wait(1):
                cores = psutil.cpu_percent(percpu=True)
                self.rows.append({"t": time.time(), "slow": sum(cores[:self.slow]) / 100,
                                  "fast": sum(cores[self.slow:]) / 100})
        self.thread = threading.Thread(target=loop)
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join()


def one_run(rate, secs=120, warmup=10, fault="none", viewers=2, writers=WRITERS, channels=100):
    """A fresh database and a fresh Streamgres, then one measured run."""
    stop_streamgres()
    bench("side", "seed")
    start_streamgres()
    before = probe()
    ids = {p: podman("inspect", "-f", "{{.Id}}", f"sb-{p}") for p in ("streamgres", "postgres")}
    podman("rm", "-f", "-i", "sb-load", "sb-sample")
    podman("create", *fence("load"), BENCH_IMAGE, "run", "--rate", rate, "--secs", secs, "--warmup", warmup,
           "--writers", writers, "--fault", fault, "--viewers", viewers, "--channels", channels, "--drain", 180)
    ids["load"] = podman("inspect", "-f", "{{.Id}}", "sb-load")
    podman("run", "-d", *fence("side", "sb-sample"), "-v", "/sys/fs/cgroup:/cg:ro", "--security-opt", "label=disable",
           BENCH_IMAGE, "sample", "--pods", ",".join(f"{k}={v}" for k, v in ids.items()))
    with HostWatch() as host:
        text = podman("start", "-a", "sb-load", timeout=secs + warmup + 400)
    result = json.loads(text.splitlines()[-1])
    podman("stop", "-t", "1", "sb-sample")
    result["samples"] = [json.loads(line) for line in podman("logs", "sb-sample").splitlines() if line.startswith("{")]
    result["host"] = host.rows
    result["probe_ms"] = {"before": before, "after": probe()}
    state = json.loads(podman("inspect", "-f", "{{json .State}}", "sb-streamgres"))
    result["streamgres_died"] = not state["Running"]
    result["cores"] = {pod: cores for pod, (cores, _) in PODS.items()}
    result["streamgres_env"] = dict(SG_ENV)
    result["streamgres_log"] = podman("logs", "--tail", "20", "sb-streamgres", check=False)
    podman("rm", "-f", "-i", "sb-load", "sb-sample")
    return result


def shape_run(*cmd):
    """Fresh items data and a fresh Streamgres, then one hydrate, storm or update command."""
    stop_streamgres()
    bench("side", "seed", "--data", "items")
    start_streamgres()
    # The sampler watches every pod, as in the other tests.
    ids = {p: podman("inspect", "-f", "{{.Id}}", f"sb-{p}") for p in ("streamgres", "postgres", "side")}
    podman("rm", "-f", "-i", "sb-load", "sb-sample")
    podman("create", *fence("load"), BENCH_IMAGE, *cmd)
    ids["load"] = podman("inspect", "-f", "{{.Id}}", "sb-load")
    podman("run", "-d", *fence("side", "sb-sample"), "-v", "/sys/fs/cgroup:/cg:ro", "--security-opt", "label=disable",
           BENCH_IMAGE, "sample", "--pods", ",".join(f"{k}={v}" for k, v in ids.items()))
    def overflows():
        # `podman machine ssh` now and then fails for a moment, so try again.
        for attempt in range(5):
            try:
                return int(sh("podman", "machine", "ssh", MACHINE, "nstat -az TcpExtListenOverflows").split()[-2])
            except RuntimeError:
                time.sleep(2)
        raise RuntimeError("could not read the kernel's listen overflow counter")
    before = overflows()
    result = json.loads(podman("start", "-a", "sb-load", timeout=1800).splitlines()[-1])
    # Connections the kernel turned away because Streamgres's accept queue was full.
    result["listen_overflows"] = overflows() - before
    podman("stop", "-t", "1", "sb-sample")
    result["pods"] = [json.loads(line) for line in podman("logs", "sb-sample").splitlines() if line.startswith("{")]
    podman("rm", "-f", "-i", "sb-load", "sb-sample")
    result["cores"] = {pod: cores for pod, (cores, _) in PODS.items()}
    result["streamgres_env"] = dict(SG_ENV)
    return result


def show_shape(r):
    if r["test"] == "update":
        line = f"update {r['shape']:>6} x{r['clients']:<4} p50 {r['latency_ms']['p50']:>7.2f}  p99 {r['latency_ms']['p99']:>7.2f} ms  missing {r['missing']}"
    elif r["test"] == "storm":
        line = f"storm {r['spread']:>4} x{r['clients']:<5} p50 {r['wait']['p50']:>8.1f}  p99 {r['wait']['p99']:>8.1f}  all {r['all_ready_ms']:>8.1f} ms  failed {len(r['failed'])}"
    else:
        line = f"hydrate {r['case']:>11} ({r['rows']} rows) cold p50 {r['cold']['p50']:>7.2f}  warm p50 {r['warm']['p50']:>7.2f} ms"
    wrong = r.get("wrong_clients", 0) or sum(not s["right"] for s in r.get("samples", []))
    print(line, f" wrong {wrong}", "; ".join(r["problems"][:2]), flush=True)
    return wrong == 0 and not r.get("failed") and not r.get("missing")


def shape_selftest():
    """Each planted fault must change the result in the way we expect."""
    clean = shape_run("update", "--shape", "filter", "--writes", 100)
    slow = shape_run("update", "--shape", "filter", "--writes", 100, "--fault", "delay:20")
    dropped = shape_run("update", "--shape", "filter", "--writes", 100, "--fault", "drop")
    fast = shape_run("hydrate", "--case", "filter-50", "--warm", 20, "--fault", "delay:20")
    late = shape_run("hydrate", "--case", "filter-50", "--warm", 20, "--fault", "delay:40")
    for r in (clean, slow, dropped, fast, late):
        show_shape(r)
    print("pokes until ready:", sorted({s["pokes"] for s in fast["samples"] + late["samples"]}))
    p50 = lambda r: r["latency_ms"]["p50"]
    pokes = lambda r: __import__("statistics").median(s["pokes"] for s in r["samples"] if s["kind"] == "warm")
    checks = {
        "a clean update run has no problems": clean["problems"] == [] and clean["missing"] == 0,
        "a planted 20 ms delay adds 20 ms to an update": 19 <= p50(slow) - p50(clean) <= 24,
        "a dropped change is caught": dropped["wrong_clients"] == 1 and dropped["missing"] > 0,
        # The delay is per poke, and a hydrate may take more than one.
        # Two delays, so any fixed overhead cancels: 20 ms more per poke must show as 20 ms more.
        "20 ms more delay per poke adds 20 ms per poke to a hydrate": 19 * pokes(late) <= late["warm"]["p50"] - fast["warm"]["p50"] <= 22 * pokes(late),
    }
    print("hydrate delay per poke: %.1f ms" % ((late["warm"]["p50"] - fast["warm"]["p50"]) / pokes(late)))
    for name, passed in checks.items():
        print("PASS" if passed else "FAIL", name)
    return all(checks.values())


def save(folder, name, data):
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"{name}.json").write_text(json.dumps(data))


def show(result):
    from judge import judge
    verdict = judge(result)
    p99 = [w["latency_ms"]["p99"] for w in result["windows"]]
    print(f"target {result['target_rate']:>6.0f}  committed {result['committed_rate']:>7.1f}/s  "
          f"p50 {result['windows'][-1]['latency_ms']['p50']:>8.2f}  p99 by duration {p99} ms  "
          f"{verdict['verdict'].upper()}  {'; '.join(verdict['notes'])}", flush=True)
    return verdict


def selftest():
    """Each planted fault must change the result in the way we expect."""
    clean = one_run(500, secs=12, warmup=3)
    show(clean)
    dropped = one_run(500, secs=12, warmup=3, fault="drop")
    slow = one_run(500, secs=12, warmup=3, fault="delay:20")
    p50 = lambda r: r["windows"][-1]["latency_ms"]["p50"]
    checks = {
        "a clean run has no problems": clean["problems"] == [] and clean["never_delivered"] == 0,
        "a dropped change is caught": dropped["wrong_clients"] == 1 and dropped["never_delivered"] > 0,
        "a planted 20 ms delay is measured as 20 ms": 19 <= p50(slow) - p50(clean) <= 24,
    }
    for name, passed in checks.items():
        print("PASS" if passed else "FAIL", name)
    print("p50 clean / delayed:", p50(clean), p50(slow), "| planted drop:", dropped["problems"][:2])
    return all(checks.values())


def dry(folder, alone=(1, 2, 4, 8, 16, 32, 64), streaming=(8, 16, 32, 64)):
    """PostgreSQL alone, then PostgreSQL also streaming its changes to a reader
    that throws them away. The second is the ceiling for any sync engine here."""
    stop_streamgres()
    plain, streamed = [], []
    for writers in alone:
        bench("side", "seed")
        plain.append(bench("load", "dry", "--writers", writers, "--secs", 8))
        print("alone    ", plain[-1], flush=True)
    psql = lambda sql: podman("exec", "sb-postgres", "psql", "-U", "postgres", "-h", "127.0.0.1", "-Atc", sql, "bench")
    for writers in streaming:
        bench("side", "seed")
        psql("CREATE PUBLICATION p FOR ALL TABLES; ")
        psql("SELECT pg_create_logical_replication_slot('nullreader', 'pgoutput')")
        podman("rm", "-f", "-i", "sb-null")
        podman("run", "-d", *fence("load", "sb-null"), PG_IMAGE, "sh", "-c",
               "exec pg_recvlogical -h 127.0.0.1 -U postgres -d bench -S nullreader --start "
               "-o proto_version=1 -o publication_names=p -F 1 -s 1 -f - > /dev/null")
        row = bench("load", "dry", "--writers", writers, "--secs", 8)
        behind = float(psql("SELECT pg_current_wal_lsn() - sent_lsn FROM pg_stat_replication"))
        written = float(psql("SELECT pg_current_wal_lsn() - restart_lsn FROM pg_replication_slots"))
        row.update(unsent_bytes=behind, wal_bytes=written)
        streamed.append(row)
        print("streaming", row, flush=True)
        podman("rm", "-f", "-i", "-t", "3", "sb-null")
    save(folder, "dry", {"alone": plain, "streaming": streamed})


def versions():
    return {"streamgres_commit": sh("git", "-C", ROOT / ".work/streamgres", "rev-parse", "HEAD"),
            "postgres": podman("run", "--rm", PG_IMAGE, "postgres", "--version"),
            "machine": sh("sysctl", "-n", "machdep.cpu.brand_string"),
            "macos": sh("sw_vers", "-productVersion"), "podman": sh("podman", "--version"),
            "pods": PODS}


def main():
    options = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    options.add_argument("command", choices=["setup", "selftest", "dry", "ladder", "fine", "busy", "report", "one",
                                                  "shape-selftest", "hydrate", "storm", "update"])
    options.add_argument("--name", default="local")
    options.add_argument("--layout", choices=LAYOUTS, default="agreed")
    options.add_argument("--writers", type=int, default=WRITERS)
    options.add_argument("--rates", type=lambda t: [int(x) for x in t.split(",")])
    options.add_argument("--repeats", type=int, default=REPEATS)
    options.add_argument("--secs", type=int, default=120)
    options.add_argument("--viewers", type=lambda t: [int(x) for x in t.split(",")])
    options.add_argument("--rate", type=int, default=100, help="writes per second for busy")
    options.add_argument("--cases", default="filter-50,filter-500,filter-5000,page,top", help="hydrate cases")
    options.add_argument("--clients", type=lambda t: [int(x) for x in t.split(",")], help="storm or update clients")
    options.add_argument("--shapes", default="filter,page,top", help="update shapes")
    options.add_argument("--group-threads", type=int, help="Streamgres threads that build pokes (its default: 1)")
    args = options.parse_args()
    if args.name == "local" and args.command in ("hydrate", "storm", "update"):
        args.name = "update" if args.command == "update" else "hydrate"
    folder = ROOT / "results" / args.name
    PODS.update(LAYOUTS[args.layout])
    if args.group_threads:
        SG_ENV["STREAMGRES_GROUP_THREADS"] = str(args.group_threads)
    if args.command == "setup":
        setup()
    elif args.command == "selftest":
        sys.exit(0 if selftest() else 1)
    elif args.command == "dry":
        dry(folder, *([(), (32, 64, 96)] if args.layout != "agreed" else []))
    elif args.command == "one":
        for rate in args.rates:
            one = {"viewers": args.viewers[0], "channels": 1} if args.viewers else {}
            result = one_run(rate, secs=args.secs, writers=args.writers, **one)
            save(ROOT / ".work", f"one-{rate}", result)
            show(result)
    elif args.command == "ladder":
        save(folder, "versions", versions())
        for rate in args.rates or LADDER:
            result = one_run(rate, writers=args.writers)
            save(folder / "raw", f"ladder-{rate}", result)
            show(result)
    elif args.command == "fine":
        # Go through all rates, then repeat, so a slow spell on the Mac
        # does not hit only one rate.
        for repeat in range(1, args.repeats + 1):
            for rate in args.rates:
                path = folder / "raw" / f"fine-{rate}-{repeat}.json"
                if not path.exists():
                    result = one_run(rate, writers=args.writers)
                    save(folder / "raw", path.stem, result)
                    print(f"#{repeat} ", end="")
                    show(result)
    elif args.command == "busy":
        # All viewers on one channel. As with fine: all counts, then repeat.
        save(folder, "versions", versions())
        for repeat in range(1, args.repeats + 1):
            for viewers in args.viewers:
                path = folder / "raw" / f"busy-{viewers}-{repeat}.json"
                if not path.exists():
                    result = one_run(args.rate, secs=args.secs, writers=args.writers, viewers=viewers, channels=1)
                    save(folder / "raw", path.stem, result)
                    print(f"#{repeat} {viewers:>5} viewers ", end="")
                    show(result)
    elif args.command == "shape-selftest":
        sys.exit(0 if shape_selftest() else 1)
    elif args.command in ("hydrate", "storm", "update"):
        save(folder, "versions", versions())
        if args.command == "hydrate":
            plan = [(f"one-{c}", ("hydrate", "--case", c)) for c in args.cases.split(",")]
        elif args.command == "storm":
            plan = [(f"storm-{spread}-{n}", ("storm", "--clients", n, "--spread", spread))
                    for n in args.clients for spread in ("same", "ten")]
        else:
            plan = [(f"update-{shape}-{n}", ("update", "--shape", shape, "--clients", n))
                    for shape in args.shapes.split(",") for n in args.clients]
        # As with fine: everything once, then repeat.
        for repeat in range(1, args.repeats + 1):
            for name, cmd in plan:
                path = folder / "raw" / f"{name}-{repeat}.json"
                if not path.exists():
                    result = shape_run(*cmd)
                    save(folder / "raw", path.stem, result)
                    print(f"#{repeat} ", end="")
                    show_shape(result)
    else:
        from report import build_all
        print(build_all(ROOT / "results"))


if __name__ == "__main__":
    main()
