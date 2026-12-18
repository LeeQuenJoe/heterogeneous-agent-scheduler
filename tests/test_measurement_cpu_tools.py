import unittest

from agent_scheduler.measurement.cpu_tools import execute


class CpuToolTests(unittest.TestCase):
    def test_compile_and_execute_assertions(self):
        self.assertEqual(execute("compile_test"), {"assertions_passed": 3})

    def test_count_tokens_in_parsed_pages(self):
        self.assertEqual(execute("parse"), {"pages": 1500, "scheduling_count": 36000})
