import unittest

from scripts.document_replay import overlap_ms, verify_order


class ComparisonTests(unittest.TestCase):
    def test_intersection_union(self):
        self.assertEqual(overlap_ms([(0, 4), (1, 6)], [(2, 3), (2, 5), (6, 8)]), 3)
        self.assertEqual(overlap_ms([(0, 4)], [(4, 5)]), 0)

    def test_order_audit(self):
        def event(action, name):
            return dict(
                type=action,
                task_id=name[0],
                call_id=name,
                payload={"kind": "gpu", "resources": {"gpu_slots": 1}},
            )

        ready = [event("ready", n) for n in ("a1", "a2", "b1")]
        order = ready + [event("reserve", n) for n in ("a1", "b1", "a2")]
        verify_order(order, ["a", "b"], "round_robin")
        with self.assertRaises(ValueError):
            verify_order(order, ["a", "b"], "fifo")
