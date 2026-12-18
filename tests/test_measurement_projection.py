import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from agent_scheduler.measurement.projection import project_run, project_tables
from agent_scheduler.measurement.simulate import run
from agent_scheduler.measurement.validate_events import validate_decisions


class ProjectionTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        asyncio.run(run(self.directory, unknown=True))
        self.manifest = json.loads((self.directory / "manifest.json").read_text())
        self.rows = [
            json.loads(line) for line in (self.directory / "events.jsonl").read_text().splitlines()
        ]

    def test_reconciliation_preserves_client_end(self):
        tables = project_run(self.directory)
        self.assertEqual(
            set(tables), {"runs", "tasks", "edges", "calls", "events", "controls", "samples"}
        )
        call = tables["calls"][0]
        self.assertEqual(call["status"], "unknown")
        self.assertEqual(call["reconciled_status"], "ok")
        self.assertIsNone(call["backend_end_ns"])
        self.assertTrue(call["terminal_known"])
        self.assertLess(call["end_ns"], call["reconciled_ns"])
        partial = project_tables(self.manifest, self.rows[:2])
        self.assertIsNone(partial["calls"][0]["end_ns"])
        self.assertEqual(partial["runs"][0]["status"], "interrupted")

    def test_dependent_ready_requires_success_receipt(self):
        proof = next(row for row in self.rows if row["type"] == "reconcile")
        child = dict(self.manifest["calls"][0], call_id="child", deps=["c1"])
        decls = self.manifest["calls"] + [child]
        ref = dict(call_id="c1", attempt_id=0, evidence_event_id=proof["event_id"])
        ready = dict(
            self.rows[-1],
            type="ready",
            call_id="child",
            attempt_id=0,
            task_id="t1",
            payload={"deps": ["c1"], "resolved_parent_attempts": [ref]},
        )
        self.assertEqual(validate_decisions(self.rows + [ready], decls), [])
        for changed in (
            dict(ready, emitted_ns=proof["emitted_ns"] - 1),
            dict(ready, emitted_clock_id="other"),
            dict(ready, t_ns=proof["emitted_ns"] - 1),
        ):
            self.assertTrue(validate_decisions(self.rows + [changed], decls))
        ref["evidence_event_id"] = next(
            row["event_id"] for row in self.rows if row["type"] == "end"
        )
        self.assertTrue(validate_decisions(self.rows + [ready], decls))

    def test_snapshot_excludes_own_reserve_and_cap_freezes(self):
        admitted = next(r for r in self.rows if r["type"] == "admitted")
        admitted["payload"]["ledger_before"] = {"gpu_slots": 1}
        admitted["payload"]["sample_event_ids"] = ["missing"]
        next(r for r in self.rows if r["type"] == "sent")["payload"][
            "max_output_tokens_applied"
        ] = 9
        errors = validate_decisions(self.rows, self.manifest["calls"])
        for code in ("ledger_before_mismatch", "sample_not_visible", "output_cap_changed"):
            self.assertTrue(any(error.startswith(code) for error in errors))

    def test_declared_execution_time_cannot_fill_missing_event(self):
        self.manifest["calls"][0].update(end_ns=999, status="ok", input_tokens_actual=123)
        self.manifest["end_ns"] = 999
        projected = project_tables(self.manifest, [])
        self.assertIsNone(projected["runs"][0]["end_ns"])
        for field in ("end_ns", "status", "input_tokens_actual"):
            self.assertIsNone(projected["calls"][0][field])

    def test_effective_control_follows_acceptance_and_version(self):
        sample = self.rows[0]
        payload = dict(request_id="cap", domain="request", knob="max_tokens_cap", old=None, new=4)
        controls = [
            dict(
                sample,
                type="control_" + phase,
                payload=payload,
                control_version=1 if phase == "effective" else 0,
            )
            for phase in ("requested", "accepted", "effective")
        ]
        admission = dict(
            next(row for row in self.rows if row["type"] == "admitted"),
            control_version=1,
            payload=dict(max_output_tokens_applied=4, max_tokens_control_version=1),
        )
        rows = self.rows[:3] + controls + [admission]
        self.assertEqual(validate_decisions(rows, self.manifest["calls"]), [])
        controls[-1]["control_version"] = 3
        self.assertIn(
            "control_version_not_increasing", validate_decisions(rows, self.manifest["calls"])
        )
        controls[-1]["control_version"] = 1
        self.assertIn(
            "effective_without_unique_acceptance",
            validate_decisions(self.rows[:3] + controls[::2] + [admission], self.manifest["calls"]),
        )

    def test_cycles_and_wrong_task_owner(self):
        calls = [
            dict(self.manifest["calls"][0], deps=["child"]),
            dict(self.manifest["calls"][0], call_id="child", deps=["c1"]),
        ]
        self.rows[2]["task_id"] = "wrong"
        errors = validate_decisions(self.rows, calls)
        self.assertIn("manifest_dependency_cycle", errors)
        self.assertTrue(any(e.startswith("manifest_task_owner_mismatch") for e in errors))

    def test_adapter_confirmation_clock_is_distinct_from_collection(self):
        row = next(r for r in self.rows if r["type"] == "reconcile")
        row["payload"].update(
            confirmation_received_ns=77,
            confirmation_clock_id="adapter",
            backend_actual_end_ns=12,
            backend_actual_end_clock_id="device",
        )
        call = project_tables(self.manifest, self.rows)["calls"][0]
        self.assertEqual(call["backend_confirmed_ns"], 77)
        self.assertEqual(call["timestamp_sources"]["backend_confirmed_ns"]["clock_id"], "adapter")
        self.assertEqual(call["backend_end_ns"], 12)
        self.assertEqual(call["timestamp_sources"]["backend_end_ns"]["clock_id"], "device")
        del row["payload"]["evidence"]
        self.assertTrue(
            any(
                e.startswith("unsubstantiated_reconciliation")
                for e in validate_decisions(self.rows, self.manifest["calls"])
            )
        )


class TokenProjectionTests(unittest.TestCase):
    def test_response_usage_survives_following_release(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            asyncio.run(run(path))
            manifest = json.loads((path / "manifest.json").read_text())
            rows = [json.loads(line) for line in (path / "events.jsonl").read_text().splitlines()]
            next(row for row in rows if row["type"] == "end")["payload"]["usage"] = {
                "prompt_tokens": 4,
                "completion_tokens": 8,
            }
            call = project_tables(manifest, rows)["calls"][0]
            self.assertEqual(call["input_tokens_actual"], 4)
            self.assertEqual(call["output_tokens_actual"], 8)

    def test_sample_series_scope_and_trace_links_survive_projection(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            asyncio.run(run(path))
            manifest = json.loads((path / "manifest.json").read_text())
            rows = [json.loads(line) for line in (path / "events.jsonl").read_text().splitlines()]
            for scope in ("gpu_device", "engine_request_timing"):
                sample = dict(
                    clock_id=rows[0]["clock_id"],
                    collection_seq=1,
                    pool_id="gpu",
                    instance_id=None,
                    scope=scope,
                    collect_start_ns=1,
                    collect_end_ns=2,
                    source_observed_ns=None,
                    source_seq=None,
                    metrics={},
                    metric_validity={},
                    valid=True,
                    errors=[],
                    trace_id="trace",
                    request_id="request",
                    raw_file="otlp.pb",
                    timing_semantics="elapsed",
                )
                rows.append(
                    dict(
                        rows[-1],
                        seq=len(rows) + 1,
                        event_id=f"r:{len(rows) + 1}",
                        type="sample_collected",
                        task_id="t1",
                        call_id="c1",
                        attempt_id=0,
                        payload={"sample": sample},
                    )
                )
            samples = project_tables(manifest, rows)["samples"]
            self.assertEqual(len(samples), 2)
            self.assertEqual(samples[1]["scope"], "engine_request_timing")
            self.assertEqual(samples[1]["call_id"], "c1")
            self.assertEqual(samples[1]["raw_file"], "otlp.pb")
