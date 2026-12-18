import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from agent_scheduler.measurement.replay import export_run, reconstruct
from agent_scheduler.measurement.simulate import run


class ReplayTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        asyncio.run(run(self.root, unknown=True))
        self.manifest = json.loads((self.root / "manifest.json").read_text())
        self.rows = [
            json.loads(line) for line in (self.root / "events.jsonl").read_text().splitlines()
        ]

    def test_reconciled_join_and_wake(self):
        rows = self.rows[:-2]
        proof = next(r for r in rows if r["type"] == "reconcile")
        clock = rows[0]["clock_id"]

        def append(kind, call, payload, **fields):
            seq = len(rows) + 1
            ts = rows[-1]["emitted_ns"] + 1000
            row = dict(
                proof,
                type=kind,
                call_id=call,
                payload=payload,
                seq=seq,
                t_ns=ts,
                emitted_ns=ts,
                clock_id=clock,
                emitted_clock_id=clock,
                caused_by_event_id=None,
                event_id=f"join:{seq}",
                reason=None,
            )
            row.update(fields)
            rows.append(row)
            return row

        self.manifest["calls"] += [
            dict(task_id="t1", call_id="second", attempt_id=0, deps=[], kind="cpu"),
            dict(task_id="t1", call_id="join", attempt_id=0, deps=["c1", "second"], kind="cpu"),
        ]
        wait = append("wait", "join", {"deps": ["c1", "second"]}, reason="parent confirmation")
        second = append("end", "second", dict(status="ok", terminal_known=True))
        wake = append(
            "wake",
            "join",
            dict(wait_event_id=wait["event_id"]),
            caused_by_event_id=second["event_id"],
            reason="confirmed",
        )
        refs = [
            dict(call_id=p["call_id"], attempt_id=0, evidence_event_id=p["event_id"])
            for p in (proof, second)
        ]
        append("ready", "join", dict(deps=["c1", "second"], resolved_parent_attempts=refs))
        summary, trace = reconstruct(self.manifest, rows)
        self.assertEqual([r["verified"] for r in summary["dependencies"]], [True, True])
        self.assertEqual(summary["waits"][0]["duration_ns"], wake["t_ns"] - wait["t_ns"])
        self.assertEqual(summary["waits"][0]["cause"]["event_id"], second["event_id"])
        self.assertEqual(sum(r["ph"] == "s" for r in trace["traceEvents"]), 3)
        refs[0]["evidence_event_id"] = next(r["event_id"] for r in rows if r["type"] == "unknown")
        self.assertFalse(reconstruct(self.manifest, rows)[0]["dependencies"][0]["verified"])

    def test_clock_mismatch_does_not_draw_cross_domain_interval(self):
        end = next(r for r in self.rows if r["type"] == "end")
        end.update(t_ns=1, clock_id="another-boot")
        summary, trace = reconstruct(self.manifest, self.rows)
        self.assertTrue(
            any(g["reason"] == "incomparable_interval" for g in summary["coverage_gaps"])
        )
        self.assertFalse(any("dispatch to client" in r["name"] for r in trace["traceEvents"]))

    def test_truncated_tail_preserves_unknown_and_ledger(self):
        path = self.root / "events.jsonl"
        stop = next(i for i, r in enumerate(self.rows) if r["type"] == "reconcile")
        path.write_text("".join(json.dumps(r) + "\n" for r in self.rows[:stop]) + '{"seq":')
        summary = export_run(self.root, self.root / "output")
        self.assertEqual(summary["attempts"][0]["status"], "unknown")
        self.assertIsNone(summary["attempts"][0]["reconciled_status"])
        self.assertEqual(summary["run"]["status"], "interrupted")
        self.assertEqual(summary["ledger"][-1]["balance"], {"kv_tokens": 32, "gpu_slots": 1})
        self.assertIn("incomplete_event_tail", [g["reason"] for g in summary["coverage_gaps"]])
        self.assertEqual([r["action"] for r in summary["ledger"]], ["reserve"])
        full, trace = reconstruct(self.manifest, self.rows)
        self.assertEqual(full["ledger"][-1]["balance"], {"kv_tokens": 0, "gpu_slots": 0})
        self.assertEqual(
            [
                r["args"]["value"]
                for r in trace["traceEvents"]
                if r["ph"] == "C" and r["name"] == "ledger / gpu_slots"
            ],
            [1, 0],
        )
