import json
import unittest
from dataclasses import MISSING, fields

from agent_scheduler.hardware import (
    CatalogEvent,
    CatalogSnapshot,
    ExecutionRecord,
    Operation,
    PerformanceProfile,
    PerformanceSample,
    PoolInfo,
    PoolState,
    hardware_schema,
)


class HardwareSchemaTests(unittest.TestCase):
    def test_schema_fields_and_required_match_constructor(self):
        models = (
            PoolInfo,
            PoolState,
            CatalogEvent,
            CatalogSnapshot,
            ExecutionRecord,
            Operation,
            PerformanceSample,
            PerformanceProfile,
        )
        schema = json.loads(json.dumps(hardware_schema()))
        self.assertEqual(set(schema["$defs"]), {cls.__name__ for cls in models})
        for model in models:
            body = schema["$defs"][model.__name__]
            self.assertEqual(set(body["properties"]), {f.name for f in fields(model)})
            self.assertEqual(
                set(body["required"]),
                {
                    f.name
                    for f in fields(model)
                    if f.default is MISSING and f.default_factory is MISSING
                },
            )
            self.assertFalse(body["additionalProperties"])
        self.assertEqual(hardware_schema(PoolInfo)["$ref"], "#/$defs/PoolInfo")
        profile = schema["$defs"]["PerformanceProfile"]["properties"]
        self.assertEqual(profile["samples"]["items"], {"$ref": "#/$defs/PerformanceSample"})
        info = schema["$defs"]["PoolInfo"]["properties"]
        self.assertIn("llm", info["kind"]["enum"])
        self.assertIn({"type": "null"}, info["capabilities"]["additionalProperties"]["anyOf"])

    def test_rejects_invalid_primitives_literals_collections_and_nested_types(self):
        for name, kw in [
            ("pool_id", {"pool_id": 123}),
            ("device_ids", {"device_ids": "cpu0"}),
            ("device_ids", {"device_ids": [True]}),
            ("capabilities", {"capabilities": {"x": 1}}),
            ("kind", {"kind": "custom"}),
            ("schema_version", {"schema_version": 1}),
        ]:
            with self.subTest(kw=kw), self.assertRaisesRegex(ValueError, name):
                PoolInfo(**({"pool_id": "p", "kind": "cpu", "device_ids": []} | kw))
        with self.assertRaisesRegex(ValueError, "attempt_id"):
            Operation(task_id="t", pool_id="p", op_id="o", kind="gpu", attempt_id=True)
        with self.assertRaisesRegex(ValueError, "samples"):
            PerformanceProfile(profile_id="v", deployment_key="d", measurement={}, samples=[{}])
        with self.assertRaisesRegex(ValueError, "keys"):
            PoolState(pool_id="p", metrics={42: 1})
        with self.assertRaisesRegex(ValueError, "finite"):
            PoolState(pool_id="p", metrics={"load": float("nan")})

    def test_serialized_operation_roundtrip_preserves_tuples_and_payload(self):
        op = Operation(
            task_id="t",
            pool_id="p",
            op_id="o",
            kind="gpu",
            attempt_id=1,
            dependencies=("before",),
            payload={"tokens": [1, 2]},
            timeout_s=2,
        )
        self.assertEqual(Operation(**json.loads(json.dumps(op.to_dict()))), op)
