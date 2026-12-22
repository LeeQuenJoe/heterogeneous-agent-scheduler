# Hardware validation with paired static T1–T4 workloads

The experiment runner supplies these workloads directly to exercise hardware interfaces, admission, accounting and trace collection before an Agent application exists. The runner fixes dependencies in advance. A successful run provides no evidence of model-driven tool selection or application-level output quality.

Two frozen seeds (61831 and 72467) each generate eight tasks, two per template.
The same ordered tasks and zero arrival offsets are reused across all four
conditions within a seed. T1 is one model call; T2 alternates calls and timer IO;
T3 alternates model calls and fixed CPU tools; T4 parses, fans out, and joins
all model branches. The template context scale is 512 with a 32-token prompt
floor. The plan records the exact graph, token demands and IO timers before launch.
The static prompt token IDs and fixtures do not consume generated text.

| Seed | First | Second | Third | Fourth |
|---|---|---|---|---|
| 61831 | isolated1 | mixed1 | mixed3 | isolated3 |
| 72467 | isolated3 | mixed3 | mixed1 | isolated1 |

Each cell starts one owned engine, uses one warm-up, fixed CPU capacity,
tracing, and a fixed GPU admission limit. In isolated cells a task ends before
the next arrives. Its own siblings can still contend. In mixed cells eight tasks
are released as a burst. FCFS refers to the host GPU admission gate. vLLM runs
with max-num-seqs=1 throughout. Host slots measure pending/submitted requests.
Neither their count nor overlapping client intervals measures simultaneous GPU
kernel computation.

Run `scripts/complex_templates_v1.py plan --help` for configuration. Supply
absolute paths, current boot identity and GPU UUID. Inspect plan.json before
launch. In plan order invoke `scripts/complex_templates_v1.py run CELL --output DIR`
with the repository Python interpreter. Each invocation enforces its frozen
source hashes. Stop on any nonzero exit; preserve interrupted and skipped cells.
No automatic replacement. Entry requires at most 60°C within 180 seconds and
the runner stops at a sampled 90°C. Monitoring has sampling latency. Operating
conditions can drift between separate engine instances. Samples across each run
include startup temperature. Workload memory and engine summaries use the first
arrival through last completion. Missing observations remain missing.

Use `python scripts/complex_templates_analysis_v1.py DIR` to emit JSON.
Per-task latency spans actual arrival to end. Pair by seed, task ID and slot
limit only across matched deployment, boot, model and GPU. Makespan spans the
first arrival to last end, including any isolation gaps. Read per-call parent,
CPU and GPU wait durations independently; ready-to-admitted already includes
capacity wait. Parent waits on concurrent branches overlap. The parent end spread
and latest-parent-to-ready describe fan-in. CPU/GPU overlap is the intersection
of the unions of client sent-to-backend-confirmation intervals. Engine peaks are
sampled metrics, reservation counts are host ledger amounts, and device memory
includes other allocations. All summaries exclude invalid runs from pairing.

Two seeds describe graph execution and queueing effects without establishing
statistical significance or application-level fidelity. Real application fit
requires independent task traces with tool choice, branch rates, loop lengths,
token counts, IO, failure and retry behavior. Use those traces to calibrate and
hold out workloads before validating a dynamic state machine.
