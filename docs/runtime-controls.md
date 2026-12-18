# Runtime GPU admission control

The first runtime knob is `gpu.max_inflight`. It controls outstanding client attempts admitted by the scheduler. It does not change the engine restart setting `max_num_seqs`. KV reservations remain constrained by the unchanged conservative budget.

Start the existing `templates` command with the usual verified deployment arguments and a fresh output directory, adding:

```sh
--enable-controls --initial-gpu-max-inflight 2 --gpu-max-inflight-ceiling 3
```

In another terminal on the same host, start the dashboard against that exact output directory:

```sh
.venv/bin/python -m agent_scheduler.measurement.dashboard \
  --source /absolute/path/to/new-run/live-state.json \
  --port 18761 --enable-controls
```

Forward that loopback port from the client after setting SSH_HOST to your verified SSH alias:

```sh
ssh -N -L 18761:127.0.0.1:18761 "$SSH_HOST"
```

Open `http://localhost:18761`. Once the workload is running, enter the new positive integer limit and click Apply. The configured ceiling bounds accepted values. Both runner and dashboard require explicit enabling; without it the dashboard is read-only. Completed, stale or unavailable snapshots disable the form. The run-owned socket is available only during workload execution.

A change from 2 to 1 immediately changes the admission rule. Existing work continues. While two or one attempts remain outstanding, no new GPU attempt is admitted. After both release their reservations, the next FIFO request may enter. Raising the limit wakes the queue, but every request must still fit the KV budget. Unknown terminal outcomes retain reservations.

Each request includes a run ID, unique request ID and expected version. The same request ID with the same body returns its original receipt. A conflicting body or stale version is rejected. Accepted changes emit requested, accepted and effective events; rejected changes do not increment the version. The output-token control version remains independent.

HTTP writes are restricted to the local endpoint, same-origin requests and a session token. The dashboard forwards only this knob to the fixed `control.sock` in its source directory. Socket permissions are 0600. Credentials are not written to event logs. These checks are for a local research interface, not a multi-user control service.

Seven-table projection and replay retain control events. The validators reconstruct limits and ledger balances to check each new reservation. CPU reservations remain valid while an existing GPU workload drains above a reduced limit.

The overhead benchmark's frozen design does not accept runtime-control flags. Functional control runs are kept separately from performance datasets. This feature does not establish collector overhead below 1%.
