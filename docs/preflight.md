# Deployment preflight

`python -m agent_scheduler.measurement preflight OUTPUT` performs read-only host, GPU and local HTTP observations. It never starts vLLM, submits inference, changes a cgroup, or releases a reservation. This standalone check is not yet wired into an adapter or admission gate.

Required arguments are `--expected-boot-id`, `--expected-gpu-uuid` and `--expected-model`. `--base-url` defaults to `http://127.0.0.1:8000`; only HTTP origins using the explicit loopback addresses `127.0.0.1` and `::1` are supported. Credentials, non-root base paths, proxies and redirects are rejected or disabled. No hostname resolution is needed. Each HTTP probe has a parent-side wait deadline (default 2 seconds) enforced by a dedicated child process, and a response-size limit (default 65,536 bytes; maximum 1 MiB). Cleanup terminates only that child, with bounded waits and a kill fallback. GPU queries have their own subprocess timeout. Process startup and up to approximately 0.5 seconds of cleanup are outside the HTTP wait deadline. GPU and the two HTTP observations run sequentially; there is no single whole-preflight deadline.

The check reads Linux host and boot identity, GPU UUID/name/driver, `/health` and `/v1/models`. Every observation carries collection timestamps in the local monotonic domain; missing facts remain null and errors are retained. `/health` must return HTTP 200. The expected model must appear in a structurally valid `/v1/models` response.

## Interpretation

- `bindings` reports boot, GPU and model matching separately: true means an observed match, false means an observed mismatch, and null means unavailable evidence.
- `binding_matches` requires all three observed matches. It does not include service health, which has a separate `service_healthy` field.
- `execution_ready` remains false in this version. A model ID and successful health response do not identify a service process or establish which GPU that process uses. `instance_id`, actual `deployment_key` and `engine_config_observed` therefore remain null. `instance_identity_unverified` explains this remaining requirement.
- `require_ready` fails closed, including if passed a fabricated ready report. Verified service-instance binding is not implemented yet.
- `declared_configuration_key` hashes the canonical requested specification: URL, expected boot/GPU/model and declared restart configuration. It identifies declared intent, not a live service instance or verified deployment.

`--engine-config PATH` accepts a JSON object containing declared engine restart settings, such as `max_num_seqs`, `max_num_batched_tokens` or KV pool configuration. The original declaration is saved and fingerprinted. This step does not observe or validate those settings against the engine.

## Evidence and failure behavior

OUTPUT must not exist. The directory contains `requested-deployment.json`, `observations.json` and `preflight.json`. HTTP bodies within the size limit are saved as base64 in observations so model parsing can be audited. Oversized bodies are rejected without storing a truncated value as a successful response. Policy parameters are saved in the report.

The CLI exits 1 for `not_ready`, including expected absence of a service, and exits 2 for input/output errors. Successful identity matching is available in the report even when service-instance evidence prevents readiness. Existing `simulate`, `probe`, `validate` and the original configuration CLI retain their behavior.

The preflight tests use synthetic host/GPU facts and a local test HTTP server. They cover matching declarations, each identity mismatch, absent services, response-size bounds, total timeout, redirect refusal, local-only enforcement at library entry points, configuration fingerprinting and exclusive evidence output. Live WSL verification is kept separately under ignored `runs/` and `artifacts/` paths.
