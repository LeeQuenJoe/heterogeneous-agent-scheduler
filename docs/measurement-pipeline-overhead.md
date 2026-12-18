# T1–T4 foreground instrumentation overhead

Launch the benchmark in an exclusive GPU window with the owned-engine environment, including
`VLLM_USE_FLASHINFER_SAMPLER=0`. Call `await benchmark_pipeline.run(output, engine_options)`
from `agent_scheduler.measurement`. Supply fresh output and the functional run's engine options.
The port option is the first of 24 consecutive ports (default 18200–18223). Each arm
checks its assigned port before launch. Allow for 24 fresh engine startups, warmups, workloads and cleanups.

The harness writes design.json before the first engine starts. Six pairs run ON first and six
run OFF first in a fixed seeded shuffle. Every arm runs the same T1–T4 declarations after one
warmup. The primary endpoint is foreground elapsed time through the last task terminal.
Both arms run the safety monitors and the same owned workloads. ON enables event recording,
resource samples and request tracing. Output validation checks exact per-call usage, generated
text digests and finish reasons across paired arms. Early EOS is permitted by the backend.

The result reports the median paired ratio minus one and two-sided percentile bootstrap bounds
from 5,000 fixed-seed resamples of the twelve complete pairs. The upper bound must be strictly
below 0.01 to meet the target. This inference describes foreground latency for this workload.
Whole-arm wall time includes engine startup and cleanup. Final event flush is reported separately.
The runner separately records trace drain and collector close time. CPU fixture output and IO
timer declarations must also match in both arms.

Each arm keeps its stdout, stderr, execution result, timing and native engine evidence. An invalid
arm or mismatch stops the experiment with a traceback and completed ratios. There are no retries,
replacement arms or performance-based early stops.
