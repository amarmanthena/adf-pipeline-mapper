# run-trace.json fields

```text
tool, version          "adf-run-trace" and its version
summary                from, to (UTC), pipeline_runs, activity_runs, root_runs (top-level runs),
                       failed_root_runs, pipelines, mapped (true when a pipeline map was given), factory
sources[]              file, pipeline_runs, activity_runs: what was read
insights[]             severity error|warning|info, code, message, and pipeline / activity / trigger
pipelines{name}        runs, status{}, started_by{} (trigger, or "parent / activity"), p50_s, p95_s, max_s, total_s
activities[]           pipeline, activity, type, runs, status{}, p50_s, p95_s, total_s, per_pipeline_run (median),
                       queue_p50_s, queue_p95_s, throughput_p50_kbps, data_read_p50, diu, startup_p50_s,
                       startup_share_p50, integration_runtime, bound source|sink|balanced, errors[] {message, count}
integration_runtimes{} activities, queue_p50_s, queue_p95_s
traces[]               one per top-level run
  run_id, pipeline, start, duration, status, trigger, trigger_type, runs, activities
  rows[]               kind pipeline|activity|not_run, name, type, pipeline, run_id, start (seconds from the
                       top-level start), duration, status, depth, parent (row index), critical
    metrics            integration_runtime, self_hosted, queue_s, data_read, data_written, rows, files, copy_s,
                       throughput_kbps, diu, parallel_copies, read_s, write_s, bound, source_type, sink_type,
                       startup_s, cores, compute_type, wait_on_completion, billing[] {meter, quantity, unit}
    error              code, message (activity rows)
    unmet[]            activity, needed[], was (not_run rows)
    message, parameters, invoked_by   (pipeline rows)
```

## Insight codes

| Code | Meaning |
|---|---|
| activity-failing | an activity failed, with the error from the log and the map's issue when it names the same cause |
| alert-needs-all-failed | an activity waits for several dependencies to fail, so one failure never reaches it |
| held-back | an activity did not run because a dependency it needs did not succeed |
| no-runs | a started trigger should have run a pipeline in the window, and the log has none |
| slowest-step | the longest step on the critical path of a pipeline's successful runs |
| dataflow-startup | a data flow spends half or more of its time starting its cluster |
| copy-queue | a copy waits a large share of its time for an integration runtime |
| copy-slow | a copy moves more than 50 MB at under 1 MB/s |
| polling-loop | an Until loop polls with a Wait, and how much of the run that takes |
| rerun-loop | an Execute Pipeline activity re-runs the pipeline it is part of |
