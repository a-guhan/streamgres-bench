"""Decides what a run means. The rules were fixed before the first real run."""


def rate_of(samples, get):
    """Average growth per second of a counter between the first and last sample."""
    points = [(s["t"], get(s)) for s in samples]
    points = [(t, v) for t, v in points if v is not None]
    if len(points) < 2 or points[-1][0] == points[0][0]:
        return None
    return (points[-1][1] - points[0][1]) / (points[-1][0] - points[0][0])


def measured(result):
    start = result["started_at"]
    return [s for s in result["samples"] if start <= s["t"] <= start + result["secs"]]


def cores(result, pod):
    used = rate_of(measured(result), lambda s: (s.get(pod) or {}).get("cpu_us"))
    return None if used is None else used / 1e6


def threads(result):
    """Cores used by each Streamgres thread."""
    samples = [s for s in measured(result) if s.get("sg")]
    names = samples[-1]["sg"]["threads"] if samples else {}
    out = {n: rate_of(samples, lambda s: s["sg"]["threads"].get(n)) for n in names}
    return {n: v for n, v in out.items() if v}


def judge(result):
    """verdict: keeping up / falling behind / unstable / failed / not valid."""
    first, _, whole = [w["latency_ms"] for w in result["windows"]]
    notes, invalid = [], []
    if result["committed_rate"] < 0.98 * result["target_rate"]:
        invalid.append(f"only {result['committed_rate']:.0f}/s were committed")
    samples = [s for s in measured(result) if s.get("sg")]
    if len(samples) < 0.9 * result["secs"]:
        invalid.append(f"only {len(samples)} resource samples for {result['secs']} s")
    if result["write_failures"]:
        invalid.append("some writes failed")
    for pod, share in {"load": 0.85, "postgres": 0.90}.items():
        first_core, _, last_core = result["cores"][pod].partition("-")
        limit = share * (int(last_core or first_core) - int(first_core) + 1)
        used = cores(result, pod)
        if used is not None and used > limit:
            invalid.append(f"{pod} was out of CPU ({used:.2f} cores)")
    if result["wake_late_ms"]["p99"] > 5:
        invalid.append(f"the load pod woke up {result['wake_late_ms']['p99']:.0f} ms late")

    # Same p99 for a quarter and for all of the run, give or take noise.
    steady = whole["p99"] <= max(1.25 * first["p99"], first["p99"] + 10)
    # A typical change at the end waits longer than almost any at the start.
    growing = result["last_tenth_ms"]["p50"] > max(first["p99"], 10)

    lost = result["never_delivered"] and result["drain_end"] == "stalled"
    if result["drain_end"] == "timeout":
        notes.append("clients had still not caught up when we stopped waiting")
    if result["streamgres_died"] or result["wrong_clients"] or lost:
        # Wrong data is Streamgres's failure, whatever else happened.
        verdict = "failed"
        notes.append("Streamgres stopped" if result["streamgres_died"] else
                     f"{result['wrong_clients']} clients wrong, {result['never_delivered']} changes missing")
    elif invalid:
        verdict = "not valid"
    elif steady:
        verdict = "keeping up"
    elif growing:
        verdict = "falling behind"
    else:
        verdict = "unstable"
    slow = sum(c < 0.8 * result["target_rate"] for c in result["per_second"]["committed"])
    if slow and not invalid:
        notes.append(f"writes slowed down in {slow} of {result['secs']} seconds, then caught up")
    probes = result["probe_ms"]["before"] + result["probe_ms"]["after"]
    if max(probes) > 1.15 * min(probes):
        notes.append(f"speed probe varied {min(probes):.0f}-{max(probes):.0f} ms")
    return {"verdict": verdict, "notes": invalid + notes}
