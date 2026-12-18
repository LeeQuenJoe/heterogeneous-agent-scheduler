import copy
import unittest

from measurement_fixtures import host_fixture

from agent_scheduler.measurement.contracts import validate_event


class ContractTests(unittest.TestCase):
    def setUp(self):
        _, rows = host_fixture()
        self.row = rows[0]
        self.sample = rows[1]

    def test_generated_fixture_contract(self):
        _, rows = host_fixture()
        for row in rows:
            self.assertEqual(validate_event(row), [])

    def test_integer_boundaries_and_required_fields(self):
        for key in ("seq", "t_ns", "emitted_ns", "control_version", "attempt_id"):
            for value in (True, 2**63, 10**1000, -1):
                r = copy.deepcopy(self.row)
                r[key] = value
                self.assertTrue(validate_event(r), (key, value))
        for key in self.row:
            r = copy.deepcopy(self.row)
            del r[key]
            self.assertTrue(validate_event(r), key)

    def test_json_types_and_nonfinite(self):
        for value in (float("nan"), float("inf"), {1: "nonstring"}, (1, 2)):
            r = copy.deepcopy(self.row)
            r["payload"]["bad"] = value
            self.assertTrue(validate_event(r))
        self.assertTrue(validate_event([]))

    def test_clock_domains(self):
        r = copy.deepcopy(self.row)
        r["t_ns"] = r["emitted_ns"] + 1
        self.assertTrue(validate_event(r))
        r["clock_id"] = "other:boot:CLOCK_MONOTONIC"
        self.assertEqual(validate_event(r), [])
        r = copy.deepcopy(self.sample)
        r["payload"]["sample"]["collect_end_ns"] = r["emitted_ns"] + 1
        self.assertTrue(validate_event(r))
        r["payload"]["sample"]["clock_id"] = "other:boot:CLOCK_MONOTONIC"
        self.assertEqual(validate_event(r), [])

    def test_unknown_and_invalid_sample_contract(self):
        r = copy.deepcopy(self.sample)
        s = r["payload"]["sample"]
        key = next(iter(s["metrics"]))
        s["metrics"][key] = None
        self.assertTrue(validate_event(r))
        s["metric_validity"][key] = False
        s["valid"] = False
        s["errors"] = [{"source": "test", "error": "unavailable"}]
        self.assertEqual(validate_event(r), [])
        s["metrics"][key] = 0
        self.assertTrue(validate_event(r))
        s["metrics"][key] = None
        s["errors"] = []
        self.assertTrue(validate_event(r))


if __name__ == "__main__":
    unittest.main()
