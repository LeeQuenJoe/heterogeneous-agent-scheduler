# Owned single GPU smoke run

`python -m agent_scheduler.measurement gpu-smoke OUTPUT` starts one independent vLLM service and submits one synthetic non-streaming completion with prompt `Count: 1` and `max_tokens=8`. This checks one real execution path. It does not implement FCFS, a T1–T4 workload runner, prediction or a performance baseline.

Required options are `--vllm`, `--model`, `--expected-boot-id` and `--gpu-uuid`. The default new port is 18081. OUTPUT must not exist. The runner never attaches to an existing service. It verifies the expected boot and GPU, checks a free loopback port, hashes every local model file, and saves the exact new service command. Its engine settings are max model length 1024, one sequence, 1024 batched tokens, 192 MiB KV cache, 16-token blocks, GPU memory utilization 0.80, disabled prefix caching and enabled chunked prefill. Model access is offline. Each run uses a random served-model name and sets `CUDA_VISIBLE_DEVICES` to the verified GPU UUID.

## Ownership and readiness

The service begins behind a pipe gate in a new session/process group. Before opening the gate, the parent saves the leader PID, Linux process start time, boot, group/session, command and model fingerprint. If identity capture fails, closing the unopened gate exits the bootstrap process before vLLM or its children can start.

The saved deployment key hashes boot, GPU UUID, driver, vLLM version, model contents and engine configuration. Fingerprint version 2 normalizes the per-run served-model alias, service port and private OTLP endpoint, retaining trace enablement and engine flags. The exact command remains in both deployment and instance receipts. The instance key also includes the owned leader identity. The runner retains the leader without reaping it until cleanup signals are complete, preventing leader PID reuse. Readiness requires a listening socket inode owned by a member of this process group, HTTP health and the random served-model name. The listening socket is rechecked before the single request. This owned lifecycle is separate from the read-only preflight command; generic HTTP health has not been promoted into instance proof.

The initial temperature must be below 80°C. During startup, request execution and cleanup, a separate asynchronous task queries the GPU roughly once per second. A temperature at or above the configured stop threshold (default 90°C), or a failed status read, stops the experiment. This limit is enforced at actual sampling points; it does not guarantee an unobserved between-sample peak. Startup defaults to 180 seconds, and the single HTTP request defaults to 30 seconds. There is no retry or parameter adjustment after startup, OOM or request failure.

## Events and uncertainty

The pre-saved manifest declares the one call and marks `scope=single_call_smoke`, `scheduler_policy=null`, `admission_mode=conservative_budget` and `performance_evidence=false`. The call records ready, reserve, admitted and sent. The KV reservation is 1024 tokens: the entire configured context envelope. `input_tokens_declared=1016` is a conservative upper bound with eight output tokens reserved, not a tokenizer measurement. Actual usage comes from the final HTTP response.

A known successful terminal requires a full HTTP 200 response for the random served-model name, one choice, a stop/length finish reason and consistent integer usage within the declared bounds. The backend confirmation event references the saved response. It preserves `backend_actual_end_ns=null`, because a client response does not reveal the actual backend completion timestamp. Non-streaming mode also provides no first-output timestamp. One client end is followed by a release that references the terminal confirmation.

A timeout, safety stop or unverified response produces unknown and a single client end, retaining the reservation. Killing the owned service does not rewrite that request as successful and does not fabricate a release. If a failure occurs after reserve but before the request file is saved, the in-memory reservation ledger remains populated. Final bookkeeping uses those actual reserve/release transitions, not the existence of output files.

## Cleanup and evidence

Cleanup checks boot, leader start time, group and session before signaling the owned process group. It sends TERM, waits up to five seconds, then KILL if needed and waits up to three seconds. Other groups are not signaled. Remaining active members or a cleanup error prevent a complete run. Startup failures, interrupted calls and their raw evidence are retained.

OUTPUT contains the manifest, original Collector events, model-file hashes, deployment and owned-instance records, GPU status samples, readiness HTTP observations, request/response files when reached, raw service stdout/stderr, cleanup result and scoped validation. The runner retains GPU status as raw JSONL and emits device memory and temperature samples into the collector. Immediately before reserving and after the HTTP lifecycle it also scrapes the owned engine for running/waiting counts and KV usage fraction. Admission references the pre-reserve sample event and its age since the scrape completed. The exporter source observation time is unknown. A missing, ambiguous or invalid gauge stays null and invalidates the sample. The validation report retains the generic validator's `not_checked` list; `single_call_smoke_complete` is the additional runner-level outcome.

Unit tests use synthetic HTTP responses and ordinary owned Python processes. They check known-terminal release, unknown retention, request-file failure after reserve, unopened-gate cleanup, identity mismatch refusing group signals, isolation from an unrelated process, and response model/output-cap validation. These tests do not launch vLLM. Live run evidence belongs under ignored runs/artifacts directories, never inside the frozen historical experiment tree.

## Optional existing CUDA toolkit

`--cuda-home PATH` selects an already installed toolkit for this owned service only. Before spawning the service, the runner resolves the path, requires executable `bin/nvcc` plus `include` and `lib` directories, and invokes that `nvcc --version` with a ten-second timeout. Invalid paths or a failed version check stop the run before the startup gate is created.

The runner copies the inherited environment, sets `CUDA_HOME` and prepends the selected `bin` directory to that copy of `PATH`. It does not change the parent environment, shell configuration or toolkit installation. Existing GPU/offline settings remain applied. Omitting the option retains the previous inherited CUDA discovery behavior.

`toolchain.json` records the resolved paths, nvcc version output, nvcc binary SHA-256 and selected child-environment fields. The same information becomes part of the new deployment fingerprint. The recorded binary hash covers nvcc, not all SDK headers, libraries or subsidiary compiler binaries; the receipt is not a complete SDK content snapshot. This option does not assert that every JIT dependency is present. A subsequent compilation error is retained as a new startup failure without retrying or changing engine parameters.

The runner prepends the serving executable's bin directory to the child PATH. With an explicit toolkit it resolves ninja from that effective PATH and records its version before launch.

## Request-level tracing

The optional `--request-tracing` starts a loopback HTTP/protobuf receiver on a new ephemeral port, sets the vLLM OTLP endpoint, and sends a random sampled W3C traceparent on the single completion. The receiver retains up to 32 raw batches of at most 1 MiB each. Only the owned vLLM environment needs the optional OpenTelemetry and protobuf packages. The runner uses that environment's interpreter for decoding.

`request-trace.json` records the number of matching llm_request spans and, for a unique match, its raw filename, engine request ID, and queue, prefill and decode durations in seconds. Correlation checks the trace ID and parent span ID. vLLM 0.31.0 computes these intervals from queued to scheduled, scheduled to first token and first to last token respectively. Missing or ambiguous evidence leaves the durations null. These engine-side observations use a different measurement boundary from client timing. The smoke completion status still describes the owned HTTP lifecycle and cleanup. Check the trace receipt separately when a run requires phase evidence.
