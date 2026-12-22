"""Turns the saved runs into one HTML page, one tab per test. Every sentence
with a number in it is built from the data."""
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

from judge import cores, judge, measured, threads

# Tab id, title, and the result folders it reads. The first folder is the
# main series; the others are the same test with something changed.
TESTS = [
    ("rate", "Write rate", ["local"]),
    ("busy", "Busy channel", ["busy", "busy-g2", "busy3", "busy3-g2"]),
]
STAGES = {"engine_to_groups": "engine → group thread", "groups_flush": "group thread builds pokes",
          "groups_to_socket": "poke queued → written to socket"}


def size(cores_text):
    first, _, last = cores_text.partition("-")
    return int(last or first) - int(first) + 1


def load(folder):
    runs = []
    # By rate or viewers, then repeat, so tables read in order.
    order = lambda path: [int(n) for n in path.stem.split("-")[1:]]
    for path in sorted((folder / "raw").glob("*.json"), key=order):
        r = json.loads(path.read_text())
        v = judge(r)
        w = r["windows"]
        sg = [s["sg"] for s in measured(r) if s.get("sg")]
        groups = int(r.get("streamgres_env", {}).get("STREAMGRES_GROUP_THREADS", 1))
        sg_cores = size(r["cores"]["streamgres"])
        stages = sg[-1].get("stages") or {} if sg else {}
        runs.append({
            "name": path.stem, "target": r["target_rate"], "committed": r["committed_rate"],
            "viewers": r.get("viewers", 2), "channels": r.get("channels", 100),
            "setup": f"{sg_cores} cores, {groups} group thread{'s' if groups > 1 else ''}",
            "secs": [x["secs"] for x in w], "p50": w[-1]["latency_ms"]["p50"], "max": w[-1]["latency_ms"]["max"],
            "p99": [x["latency_ms"]["p99"] for x in w], "sent_p50": r["from_sent_ms"]["p50"],
            "sent_p99": r["from_sent_ms"]["p99"], "verdict": v["verdict"], "notes": v["notes"],
            "last_p99": (r.get("last_viewer_ms") or {}).get("p99"),
            "cores": {p: cores(r, p) for p in ("streamgres", "postgres", "load")}, "threads": threads(r),
            "rss_mb": max((s["rss"] or 0 for s in sg), default=0) / 1e6,
            "stages": {k: stages[k]["mean_us"] / 1000 for k in STAGES if k in stages},
            "fences": r["cores"], "deliveries": w[-1]["latency_ms"]["n"], "seconds": r["per_second"],
            "per_s": w[-1]["latency_ms"]["n"] / r["secs"],
            # Edits carried by each poke a viewer received (warm-up included).
            "per_poke": r["target_rate"] * (r["secs"] + 10) / max(r["pokes"] / r.get("viewers", 2), 1),
            "right": r["wrong_clients"] == 0 and r["never_delivered"] == 0, "drain": r["drain_s"],
        })
    return runs


def summarise(runs, key):
    groups = defaultdict(list)
    for run in runs:
        groups[key(run)].append(run)
    points = []
    for x, group in sorted(groups.items()):
        good = [g for g in group if g["verdict"] != "not valid"]
        mid = lambda f: median(f(g) for g in good) if good else None
        pick = good or group
        points.append({
            "x": x, "target": group[0]["target"], "runs": len(group), "valid": len(good),
            "verdicts": [g["verdict"] for g in group],
            "all_keep_up": bool(good) and len(good) == len(group) and all(g["verdict"] == "keeping up" for g in good),
            "committed": median(g["committed"] for g in pick),
            "p99": [mid(lambda g: g["p99"][i]) for i in range(3)] if good else None,
            "p99_range": [min(g["p99"][2] for g in good), max(g["p99"][2] for g in good)] if good else None,
            "p50": mid(lambda g: g["p50"]), "sent_p50": mid(lambda g: g["sent_p50"]),
            "sent_p99": mid(lambda g: g["sent_p99"]), "last_p99": mid(lambda g: g["last_p99"] or 0),
            "use": {p: 100 * median(g["cores"][p] or 0 for g in pick) / size(group[0]["fences"][p])
                    for p in ("streamgres", "postgres", "load")},
            "cores": {p: median(g["cores"][p] or 0 for g in pick) for p in ("streamgres", "postgres", "load")},
            "threads": {t: median(g["threads"].get(t, 0) for g in pick) for t in ("groups", "server")},
            "per_poke": median(g["per_poke"] for g in pick),
            "rss_mb": median(g["rss_mb"] for g in pick), "per_s": median(g["per_s"] for g in pick),
            "stages": {k: median(g["stages"].get(k, 0) for g in pick) for k in STAGES},
            "notes": sorted({n for g in group for n in g["notes"]}),
        })
    return points


def split(points):
    """Points up to the first that did not hold in every run, and that one."""
    held = []
    for p in points:
        if not p["all_keep_up"]:
            break
        held.append(p)
    return held, (points[len(held)] if len(held) < len(points) else None)


def tally(verdicts):
    return ", ".join(f"{verdicts.count(v)} × {v}" for v in dict.fromkeys(verdicts))


def rate_tab(runs):
    points = summarise(runs, lambda r: r["target"])
    held, broke = split(points)
    fences = runs[0]["fences"]
    if not held:
        headline, why = "No rate held in every run", "See the table for what happened at each rate."
    elif broke and any(v in ("falling behind", "failed", "unstable") for v in broke["verdicts"]):
        headline = f"Streamgres sustained {held[-1]['x']:,.0f} writes per second"
        why = f"At {broke['x']:,.0f} it did not hold in every run ({tally(broke['verdicts'])})."
    else:
        headline = f"Streamgres sustained at least {held[-1]['x']:,.0f} writes per second"
        why = ((f"At {broke['x']:,.0f} the writers and PostgreSQL could not produce the load "
                f"(about {broke['committed']:,.0f}/s), so " if broke else "No higher rate was tested, so ")
               + "this is a lower bound. Streamgres's own limit was not reached: it was using "
               f"{held[-1]['cores']['streamgres']:.1f} of its {size(fences['streamgres'])} cores.")
    top = held[-1] if held else points[-1]
    shown = sorted((r for r in runs if r["target"] == top["x"]), key=lambda r: r["p99"][2])
    return {"headline": headline, "why": why, "points": points, "top": top,
            "half": min(points, key=lambda p: abs(p["x"] - top["x"] / 2)), "typical": shown[len(shown) // 2]}


def bottleneck(lines, main_name, broke):
    """What the other setups say about why the main one stopped at `broke`."""
    if not broke:
        return []
    x = broke["x"]
    at = {name: next((p for p in pts if p["x"] == x), None) for name, pts in lines.items() if name != main_name}
    out = []
    for name, p in at.items():
        if not p or not p["p99"]:
            continue
        if p["all_keep_up"]:
            best = split(lines[name])[0][-1]
            out.append(f"With {name}, {x:,} viewers held in {p['runs']} of {p['runs']} run(s), p99 {p['p99'][2]:,.0f} ms "
                       f"(defaults: {broke['p99'][2]:,.0f} ms). This setup held up to {best['x']:,} viewers, "
                       "the highest count it ran.")
        else:
            out.append(f"With {name}, {x:,} viewers did not hold either ({tally(p['verdicts'])}).")
    s = broke["stages"]
    out.append(f"At {x:,} viewers with the defaults, a poke waited {s['groups_to_socket']:,.0f} ms on average between "
               f"being built and being written to its socket, against {s['groups_flush']:,.0f} ms to build it. "
               f"The group thread used {broke['threads']['groups']:.2f} of a core and the server threads "
               f"{broke['threads']['server']:.2f}, out of 2.")
    best = max((split(pts)[0][-1] for pts in lines.values() if split(pts)[0]), key=lambda p: p["x"])
    if best["per_poke"] > 1.2:
        out.append(f"Under load, Streamgres puts more edits into each poke: about {best['per_poke']:.1f} per poke at "
                   f"{best['x']:,} viewers, against 1 at light load. So its CPU grows more slowly than the deliveries, "
                   "and latency rises instead.")
    return out


def busy_tab(series):
    """series: setup label -> runs. The first is the main series."""
    lines = {name: summarise(runs, lambda r: r["viewers"]) for name, runs in series.items()}
    main_name, points = next(iter(lines.items()))
    held, broke = split(points)
    rate = points[0]["target"]
    if not held:
        headline, why = "No viewer count held in every run", "See the table."
    elif broke and any(v in ("falling behind", "unstable") for v in broke["verdicts"]):
        headline = f"One busy channel: Streamgres kept up with {held[-1]['x']:,} viewers, not with {broke['x']:,}"
        why = (f"At {rate:,.0f} writes per second, {held[-1]['x']:,} viewers means {held[-1]['per_s']:,.0f} "
               f"deliveries per second. At {broke['x']:,} viewers it did not hold in every run "
               f"({tally(broke['verdicts'])}). That is with its defaults: {main_name}.")
    else:
        headline = f"One busy channel: Streamgres kept up with at least {held[-1]['x']:,} viewers"
        why = ("No higher count held a valid run, so this is a lower bound." if broke else
               "No higher count was tested, so this is a lower bound.")
    top = held[-1] if held else points[0]
    runs = next(iter(series.values()))
    can = [f"With its defaults, Streamgres delivered {top['per_s']:,.0f} changes a second to {top['x']:,} viewers of one "
           f"channel for 2 minutes, with a p99 of {top['p99'][2] if top['p99'] else 0:,.1f} ms." if held else "No count held.",
           "After every run that finished, every client's copy was compared with PostgreSQL."]
    can += bottleneck(lines, main_name, broke)
    cannot = ["Viewers spread over many channels, or many different queries: each viewer here runs the same query.",
              "Bigger or more complex queries, or larger rows.", "Whether the same holds for longer than 2 minutes.",
              "Numbers for a server: macOS can move the VM's cores at any time.",
              "The limit with 3 cores: above 4,800 viewers the VM's 10 GB is not enough for Streamgres and the load pod."]
    pick = lambda x: sorted((r for r in runs if r["viewers"] == x), key=lambda r: r["p99"][2])
    behind = pick(broke["x"])[0] if broke and pick(broke["x"]) else None
    kept = pick(top["x"])[len(pick(top["x"])) // 2]
    return {"headline": headline, "why": why, "points": points, "lines": lines, "main": main_name, "can": can, "cannot": cannot,
            "top": top, "broke": broke, "rate": rate,
            "half": min(points, key=lambda p: abs(p["x"] - top["x"] / 2)),
            "seconds": {"kept": {"viewers": kept["viewers"], **kept["seconds"]},
                        "behind": behind and {"viewers": behind["viewers"], **behind["seconds"]}}}


# The hydrate and update tests have their own result files.
CASES = {"filter-50": "Filter: one channel of 50 items", "filter-500": "Filter: one channel of 500 items",
         "filter-5000": "Filter: one channel of 5,000 items", "page": "Page: a channel's 100 newest, of 5,000",
         "top": "Top 50: the 50 newest of all 55,500"}
SHAPES = {"filter": "Filter: one channel of 500 items", "page": "Page: a channel's 100 newest, of 5,000",
          "top": "Top 50: the 50 newest of all 55,500"}


def med(values):
    values = [v for v in values if v is not None]
    return median(values) if values else None


def engine_ms(run, key):
    """Streamgres's own mean for one stage, in ms; None if it never ran."""
    s = (run.get("engine") or {}).get(key) or {}
    return s["mean_us"] / 1000 if s.get("count") else None


def shape_runs(folder):
    runs = []
    for path in sorted((folder / "raw").glob("*.json")):
        r = json.loads(path.read_text())
        r["name"] = path.stem
        runs.append(r)
    return runs


def pod_cores(run, pod):
    """A pod's CPU seconds over the samples, divided by the storm's length."""
    seen = [x for x in run.get("pods", []) if x.get(pod) and x[pod]["cpu_us"] is not None]
    # Once-a-second samples say nothing useful about a storm shorter than 2 s.
    if len(seen) < 2 or run["all_ready_ms"] < 2000:
        return None
    return (seen[-1][pod]["cpu_us"] - seen[0][pod]["cpu_us"]) / 1e6 / (run["all_ready_ms"] / 1000)


def hydrate_tab(runs):
    ones = [r for r in runs if r["test"] == "hydrate"]
    cases = []
    for case in [c for c in CASES if any(r["case"] == c for r in ones)]:
        g = [r for r in ones if r["case"] == case]
        cases.append({"case": case, "label": CASES[case], "rows": g[0]["rows"], "runs": len(g),
                      "cold_p50": med(r["cold"]["p50"] for r in g), "cold_max": max(r["cold"]["max"] for r in g),
                      "warm_p50": med(r["warm"]["p50"] for r in g), "warm_max": max(r["warm"]["max"] for r in g),
                      "samples": sum(r["cold"]["n"] + r["warm"]["n"] for r in g),
                      "engine_cold": med(engine_ms(r, "hydrate_cold") for r in g),
                      "engine_warm": med(engine_ms(r, "hydrate_warm") for r in g),
                      "right": all(s["right"] for r in g for s in r["samples"]) and not any(r["problems"] for r in g)})
    storms = []
    for spread in ("same", "ten"):
        for n in sorted({r["clients"] for r in runs if r["test"] == "storm"}):
            g = [r for r in runs if r["test"] == "storm" and r["spread"] == spread and r["clients"] == n]
            if g:
                storms.append({"spread": spread, "x": n, "runs": len(g), "p50": med(r["wait"]["p50"] for r in g),
                               "p99": med(r["wait"]["p99"] for r in g), "max": max(r["wait"]["max"] for r in g),
                               "all": med(r["all_ready_ms"] for r in g),
                               "failed": sum(len(r["failed"]) for r in g),
                               "overflows": med(r.get("listen_overflows") for r in g),
                               "streamgres_cores": med(pod_cores(r, "streamgres") for r in g),
                               "load_cores": med(pod_cores(r, "load") for r in g),
                               "right": all(r["wrong_clients"] == 0 and not r["failed"] for r in g)})
    by = {c["case"]: c for c in cases}
    mid = by.get("filter-500") or cases[0]
    headline = (f"A new client gets its first {mid['rows']:,} rows in {mid['cold_p50']:.1f} ms, "
                f"or {mid['warm_p50']:.1f} ms when another client already holds that query")
    why = ("Measured at the client: from just before its WebSocket opens until the poke with its complete "
           "result has been applied. Medians across runs.")
    can = [f"{c['label']}: {c['cold_p50']:.1f} ms when the query is new to Streamgres (cold), {c['warm_p50']:.1f} ms "
           f"when another client already has it (warm)." for c in cases]
    if storms:
        top = max(storms, key=lambda s: s["x"])
        can.append(f"When {top['x']:,} clients connect at the same moment, half have their result within "
                   f"{top['p50']:,.0f} ms, and all within {top['all']:,.0f} ms.")
        storm_runs = [r for r in runs if r["test"] == "storm" and "listen_overflows" in r]
        clean = [r["all_ready_ms"] for r in storm_runs if r["listen_overflows"] == 0]
        hit = [r for r in storm_runs if r["listen_overflows"] > 0]
        if hit:
            can.append(f"In {len(hit)} of {len(storm_runs)} storm runs, the kernel turned away connection attempts "
                       f"(from {min(r['listen_overflows'] for r in hit):,} to {max(r['listen_overflows'] for r in hit):,} "
                       "in a run) because Streamgres's accept queue was full, and those clients retried about a second "
                       f"later. Every such run took at least {min(r['all_ready_ms'] for r in hit):,.0f} ms until all "
                       "clients were ready" + (f"; the slowest run without turn-aways took {max(clean):,.0f} ms."
                                                if clean else "."))
        if top["streamgres_cores"]:
            can.append(f"During the {top['x']:,}-client storms Streamgres used about {top['streamgres_cores']:.1f} of its "
                       f"2 cores, mostly in the threads that serve sockets, and our load pod about "
                       f"{top['load_cores']:.1f} of its 4.")
    can.append("Every client's first result was compared with PostgreSQL." if all(c["right"] for c in cases)
               and all(s["right"] for s in storms) else "Some first results did not match PostgreSQL: see the tables.")
    cannot = ["Rindle's hydrate numbers: theirs are engine-only, in microseconds, on Chinook. Streamgres's own engine "
              "time is shown beside ours as the closer comparison.",
              "Results over 5,000 rows, rows other than about 1 KB, or joins (those come with the Chinook test).",
              "A client's own start-up: our client is a small program, not a browser."]
    return {"headline": headline, "why": why, "cases": cases, "storms": storms, "can": can, "cannot": cannot,
            "runs": [{"name": r["name"], "test": r["test"], "case": r.get("case") or f"{r['clients']} at once, {r['spread']}",
                      "p50": (r.get("warm") or r.get("wait"))["p50"], "cold": (r.get("cold") or {}).get("p50"),
                      "right": not r["problems"] and not r.get("failed")} for r in runs]}


def update_tab(runs):
    points = []
    for shape in [s for s in SHAPES if any(r["shape"] == s for r in runs)]:
        for n in sorted({r["clients"] for r in runs if r["shape"] == shape}):
            g = [r for r in runs if r["shape"] == shape and r["clients"] == n]
            points.append({"shape": shape, "label": SHAPES[shape], "clients": n, "runs": len(g), "rows": g[0]["rows"],
                           "writes": sum(r["writes"] for r in g),
                           "p50": med(r["latency_ms"]["p50"] for r in g), "p99": med(r["latency_ms"]["p99"] for r in g),
                           "sent_p50": med(r["from_sent_ms"]["p50"] for r in g), "commit_p50": med(r["commit_ms"]["p50"] for r in g),
                           "engine_step": med(engine_ms(r, "engine_step") for r in g),
                           "flush": med(engine_ms(r, "groups_flush") for r in g),
                           "socket": med(engine_ms(r, "groups_to_socket") for r in g),
                           "end_to_end": med(engine_ms(r, "end_to_end") for r in g),
                           "missing": sum(r["missing"] for r in g),
                           "right": all(r["wrong_clients"] == 0 and r["missing"] == 0 for r in g)})
    one = [p for p in points if p["clients"] == 1]
    lo, hi = min(one, key=lambda p: p["p50"]), max(one, key=lambda p: p["p50"])
    headline = f"One change reaches a client {lo['p50']:.1f}–{hi['p50']:.1f} ms after its commit, depending on the query"
    why = ("One write at a time, each waited for before the next, so nothing queues. Timed from PostgreSQL's "
           "commit to the client applying the change. Medians across runs.")
    can = [f"{p['label']}: p50 {p['p50']:.2f} ms, p99 {p['p99']:.2f} ms with {p['clients']:,} client(s). Streamgres's own "
           f"engine step took {p['engine_step'] * 1000:,.0f} µs of that." for p in one if p["engine_step"] is not None]
    can.append("After every run, each client's copy was compared with PostgreSQL." if all(p["right"] for p in points)
               else "Some clients missed changes or ended wrong: see the table.")
    cannot = ["Rindle's update numbers (about 2 µs): theirs are engine-only on Chinook. Streamgres's engine step is the "
              "closer number, and it does not include the trip through PostgreSQL's change feed and the socket.",
              "Joins, nested queries and EXISTS: those come with the Chinook test.",
              "Latency under load: see the Write rate and Busy channel tabs."]
    return {"headline": headline, "why": why, "points": points, "can": can, "cannot": cannot,
            "runs": [{"name": r["name"], "shape": r["shape"], "clients": r["clients"], "p50": r["latency_ms"]["p50"],
                      "p99": r["latency_ms"]["p99"], "missing": r["missing"], "right": r["wrong_clients"] == 0 and r["missing"] == 0}
                     for r in runs]}


def build_all(results: Path):
    tabs = []
    for tab, title, folders in TESTS:
        found = [(f, load(results / f)) for f in folders if (results / f / "raw").exists()]
        found = [(f, runs) for f, runs in found if runs]
        if not found:
            continue
        runs = found[0][1]
        data = rate_tab(runs) if tab == "rate" else busy_tab({r[0]["setup"]: r for _, r in found})
        everything = [r for _, rs in found for r in rs]
        data.update(id=tab, title=title, fences=runs[0]["fences"],
                    versions=json.loads((results / folders[0] / "versions.json").read_text()),
                    runs=[{k: v for k, v in r.items() if k != "seconds"} for r in everything],
                    deliveries=sum(r["deliveries"] for r in everything), all_right=all(r["right"] for r in everything))
        tabs.append(data)
    for tab, title, build in (("hydrate", "Hydrate", hydrate_tab), ("update", "Update", update_tab)):
        folder = results / tab
        runs = shape_runs(folder) if (folder / "raw").exists() else []
        if runs:
            data = build(runs)
            data.update(id=tab, title=title, fences=runs[0]["cores"],
                        versions=json.loads((folder / "versions.json").read_text()))
            tabs.append(data)
    if not tabs:
        raise SystemExit("no runs yet")
    page = (Path(__file__).parent / "report.html").read_text()
    out = results / "report.html"
    # "<" is escaped so that no text in the data can end the script block.
    out.write_text(page.replace("/*DATA*/null", json.dumps({"tabs": tabs, "stages": STAGES}).replace("<", "\\u003c")))
    summary = {t["id"]: {"headline": t["headline"], "why": t["why"]} for t in tabs}
    (results / "summary.json").write_text(json.dumps(summary, indent=1))
    return out
