# Hardware resource contract

The scheduler reads a `ResourceView` from `Catalog.view()`. Its coherent
`snapshot()` captures all pools, states and matching profiles under one lock and
one clock reading. Each mapping is keyed by stable pool ID. Dataclass objects,
nested mappings and sequences are immutable. Use `to_dict(snapshot)` for an
independent JSON object. Unknown capacity, cost, metric values and time of last
observation can remain null. Missing metric keys also mean unknown.

## Writers and chronology

* Assembly calls `register_pool`. Repeating identical info is idempotent.
  Changing kind, device IDs or model identity for an existing ID raises an
  error. Shared devices produce a warning because the catalog provides no
  shared-device budget. One LLM pool can span multiple GPU IDs.
* A trusted lifecycle writer sends a complete state via `set_instance` or
  its contract spelling `update_state`. It owns instance and deployment IDs,
  health, and startup facts such as `kv_capacity_tokens` and `kv_block_tokens`
  in metrics. A restart supplies a new unique instance ID and a fresh state.
  Capacity comes from that startup, independent of scheduling budgets.
* Monitoring calls `update_metrics` with the expected instance ID and optional
  source event ID. Each accepted observation replaces all dynamic metrics for
  that instance. Omitted keys disappear and explicit nulls indicate unavailable
  readings. Only startup-owned KV capacity and block size survive replacement.
  Publish one complete sample per pool so its timestamp and source apply to
  every dynamic reading. Independent device samples belong in their own stream.
  The monitor cannot change identity, deployment, health or startup capacity.
* Each update supplies a timestamp and the catalog's clock ID. Producers must
  share the clock's epoch and units (integer nanoseconds). Live cross-process
  producers should use an explicit host/boot clock ID. Invalid, foreign or
  future timestamps raise an error. Older observations and updates targeting a
  replaced instance return false. Accepted updates return true. Equal timestamps
  use catalog arrival order. Retired instance IDs cannot be reactivated during
  the lifetime of the catalog. Age is integer milliseconds since observation.
* Calibration writes immutable versions with `put_profile`. The latest newly
  inserted version for the current deployment is returned by `get_profile`.
  Reinserting an identical version has no effect. Old versions can be retrieved
  with `get_profile_version(deployment_key, profile_id)`. Unmatched pools
  return null. Samples include measured conditions and optional latency and
  throughput fields. Their coverage bounds the conclusions a caller can draw.
* Register subscriptions in a running asyncio event loop. Publications schedule
  callbacks on that loop. Handlers should be short and yield work back to the
  loop. Closed loops cease receiving events. Read a fresh snapshot on receipt.

## Operations and terminal evidence

`Operation` identifies task, operation, attempt and target pool. Its kind
uses `gpu` for GPU work, including inference on a legacy `llm` pool.
CPU, retrieval and I/O kinds retain the corresponding distinctions. LLM
prompt tokens and generation options live in payload. Demand describes
requested resources, dependencies identify prerequisite operations and
`timeout_s` bounds the client wait. An execution adapter binds submission to the
expected instance and reports unsupported controls in `unapplied_controls`.

Each submission produces one client-terminal `ExecutionRecord` per attempt.
`end_ns` marks client completion. On a timeout or cancellation the backend may
still run. `terminal_known` records whether the adapter knows its terminal
disposition. `backend_end_ns` records a known backend end in the declared clock
domain and `confirmed_ns` records when evidence was obtained. Either timestamp
can remain null. Later confirmation belongs in a separate reconciliation
record referring to the same attempt. Actual use remains null until measured.

## JSON Schema

Import `hardware_schema` from `agent_scheduler.hardware`. Calling
`hardware_schema()` returns a JSON-serializable Draft 2020-12 document for the
contract models. Pass a class, such as `hardware_schema(PoolInfo)`, to select
one root. Definitions and required properties follow the same dataclass field
annotations and defaults used at construction. Constructors also check domain
rules such as required LLM deployment fields and positive operation timeouts.
