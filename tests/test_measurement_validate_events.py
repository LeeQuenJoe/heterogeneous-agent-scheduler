import copy
import unittest

from agent_scheduler.measurement.validate_events import validate_events


def make(types):
    rows = []
    latest_evidence = None
    for i, item in enumerate(types, 1):
        typ, payload = (item, {}) if isinstance(item, str) else item
        row = dict(
            type=typ, payload=payload, seq=i, event_id=f"r:{i}", run_id="r", t_ns=i, clock_id="c"
        )
        if typ not in ("run_started", "run_ended"):
            row.update(
                call_id="a",
                attempt_id=0,
                reservation_id="res" if typ in ("reserve", "release") else None,
            )
        if typ == "backend_end" and not payload:
            row["payload"] = {"status": "ok", "terminal_known": True}
        if typ == "release":
            row["caused_by_event_id"] = latest_evidence
        if (
            typ in ("backend_end", "end", "reconcile")
            and row["payload"].get("terminal_known") is True
        ):
            latest_evidence = row["event_id"]
        rows.append(row)
    return rows


def normal():
    return make(
        [
            "run_started",
            "ready",
            ("reserve", {"resources": {"tokens": 10}}),
            "admitted",
            "sent",
            "backend_end",
            ("release", {"resources": {"tokens": 10}}),
            ("end", {"status": "ok", "terminal_known": True}),
            "run_ended",
        ]
    )


class CoreValidationTests(unittest.TestCase):
    def test_normal(self):
        self.assertEqual(validate_events(normal())["status"], "passed_core")

    def test_early_release(self):
        r = normal()
        r[5]["type"] = "first_output"
        self.assertIn("release_before_terminal_confirmation:res", validate_events(r)["errors"])

    def test_unknown_reconciled(self):
        r = make(
            [
                "run_started",
                "ready",
                ("reserve", {"resources": {"tokens": 10}}),
                "admitted",
                "sent",
                "unknown",
                ("end", {"status": "unknown", "terminal_known": False}),
                ("reconcile", {"status": "ok", "terminal_known": True}),
                ("release", {"resources": {"tokens": 10}}),
                "run_ended",
            ]
        )
        self.assertEqual(validate_events(r)["status"], "passed_core")

    def test_unknown_not_release(self):
        r = make(
            [
                "run_started",
                "ready",
                ("reserve", {"resources": {"tokens": 10}}),
                "unknown",
                ("end", {"status": "unknown", "terminal_known": False}),
                ("release", {"resources": {"tokens": 10}}),
                "run_ended",
            ]
        )
        self.assertEqual(validate_events(r)["status"], "invalid")

    def test_release_missing_or_future_reference(self):
        for value in (None, "r:8", "missing"):
            r = normal()
            r[6]["caused_by_event_id"] = value
            self.assertIn(
                "release_missing_prior_terminal_evidence:res", validate_events(r)["errors"]
            )

    def test_release_old_evidence_after_unknown(self):
        r = make(
            [
                "run_started",
                "ready",
                ("reserve", {"resources": {"tokens": 10}}),
                "admitted",
                "sent",
                "backend_end",
                "unknown",
                ("end", {"status": "unknown", "terminal_known": False}),
                ("reconcile", {"status": "ok", "terminal_known": True}),
                ("release", {"resources": {"tokens": 10}}),
                "run_ended",
            ]
        )
        r[-2]["caused_by_event_id"] = "r:6"
        self.assertIn("release_evidence_predates_unknown:res", validate_events(r)["errors"])

    def test_release_cross_attempt_reference(self):
        r = normal()
        # An independent completed attempt supplies valid evidence but cannot release a's budget.
        other = make(["ready", ("end", {"status": "ok", "terminal_known": True})])
        for j, e in enumerate(other):
            e.update(call_id="b", event_id=f"b:{j}", t_ns=5)
        r[5:5] = other
        for j, e in enumerate(r, 1):
            e["seq"] = j
        release = next(e for e in r if e["type"] == "release")
        release["caused_by_event_id"] = "b:1"
        self.assertIn("release_evidence_wrong_attempt:res", validate_events(r)["errors"])

    def test_no_execution_after_end(self):
        for typ in ("sent", "admitted", "ready", "first_output", "io_started", "reserve"):
            r = make(
                [
                    "run_started",
                    "ready",
                    ("end", {"status": "rejected", "terminal_known": True}),
                    typ,
                    "run_ended",
                ]
            )
            self.assertTrue(
                any("execution_after_end" in e for e in validate_events(r)["errors"]), typ
            )

    def test_duplicate_end(self):
        r = normal()
        r.insert(-1, copy.deepcopy(r[-2]))
        self.assertTrue(any("duplicate_end" in e for e in validate_events(r)["errors"]))

    def test_interrupted(self):
        r = normal()[:5]
        v = validate_events(r)
        self.assertEqual(v["status"], "interrupted")
        self.assertEqual(v["remaining_reservations"]["res"]["tokens"], 10)

    def test_over_release(self):
        r = normal()
        r[6]["payload"]["resources"]["tokens"] = 11
        self.assertTrue(any("over_release" in e for e in validate_events(r)["errors"]))

    def test_time_domain(self):
        r = normal()
        r[4]["t_ns"] = 1
        self.assertTrue(any("time_order" in e for e in validate_events(r)["errors"]))
        r[4]["clock_id"] = "remote"
        self.assertEqual(validate_events(r)["status"], "passed_core")

    def test_missing_manifest_call(self):
        self.assertEqual(
            validate_events(normal(), expected_attempts=[("a", 0), ("b", 0)])["status"], "invalid"
        )

    def test_scalar_event(self):
        self.assertEqual(validate_events([1])["status"], "invalid")

    def test_seq_gap(self):
        r = normal()
        r[4]["seq"] = 99
        self.assertIn("sequence_gap_or_duplicate", validate_events(r)["errors"])


if __name__ == "__main__":
    unittest.main()
