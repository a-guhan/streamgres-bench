"""python3 -m unittest"""
import unittest
from judge import judge


def result(p99=(2, 2, 2), last=1, **change):
    base = {
        "target_rate": 1000, "committed_rate": 1000, "secs": 20, "started_at": 100, "write_failures": [],
        "windows": [{"secs": s, "latency_ms": {"p99": p}} for s, p in zip((5, 10, 20), p99)],
        "last_tenth_ms": {"p50": last}, "wake_late_ms": {"p99": 1}, "never_delivered": 0, "drain_end": "done",
        "wrong_clients": 0, "per_second": {"committed": [1000] * 20}, "streamgres_died": False, "probe_ms": {"before": [97, 97], "after": [98, 97]},
        "cores": {"load": "4-6", "postgres": "2-3"},
        "samples": [{"t": 100 + i, "sg": {"threads": {"engine": i * 0.1}},
                     "load": {"cpu_us": i * 1e6}, "postgres": {"cpu_us": i * 1e6}} for i in range(21)],
    }
    return base | change


class Judge(unittest.TestCase):
    def verdict(self, **change):
        return judge(result(**change))["verdict"]

    def test_steady(self):
        self.assertEqual(self.verdict(), "keeping up")

    def test_p99_that_grows_with_duration(self):
        self.assertEqual(self.verdict(p99=(2000, 5000, 11000), last=11000), "falling behind")

    def test_a_blip_is_not_called_overload(self):
        self.assertEqual(self.verdict(p99=(2, 2, 90), last=1), "unstable")

    def test_a_writer_that_misses_its_rate(self):
        self.assertEqual(self.verdict(committed_rate=900), "not valid")

    def test_missing_samples(self):
        self.assertEqual(self.verdict(samples=[]), "not valid")

    def test_a_busy_load_pod(self):
        self.assertEqual(self.verdict(cores={"load": "4", "postgres": "2-3"}), "not valid")

    def test_lost_data_fails_even_a_run_that_is_not_valid(self):
        self.assertEqual(self.verdict(committed_rate=900, never_delivered=3, drain_end="stalled"), "failed")

    def test_slow_is_not_lost(self):
        self.assertEqual(self.verdict(p99=(2, 5000, 9000), last=9000, never_delivered=3, drain_end="timeout"),
                         "falling behind")


if __name__ == "__main__":
    unittest.main()
