#!/usr/bin/env python3
"""Build a week of invented run history for the sample factory, in the shape the Azure CLI returns it.

Writes pipeline-runs.json (like `az datafactory pipeline-run query-by-factory`) and activity-runs.json (like
`az datafactory activity-run query-by-pipeline-run`, every run joined into one list). Nothing here comes from a
real factory. The numbers are seeded, so the files come out the same on every run.

The week has a few stories planted in it, so the run trace and cost estimator have something to find:

- Nightly load, Dec 14 to 20. From Dec 18 the published orchestrator stops passing WarehouseId, so
  ExecRefreshInventory fails in a second, sales facts are not built, and NotifyFailure does not fire.
- The customer dimension data flow runs on a 32-core memory optimized cluster that spends most of its time
  starting up.
- Inventory copies through the self-hosted runtime are slow to read, after a polling loop waits for a snapshot.
- The hourly customer sync copies a few hundred KB with 32 DIU, and three merges on Dec 20 hit a deadlock and
  re-run the whole sync.

    python examples/runs/make_sample_runs.py examples/runs
"""
import json
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

RNG = random.Random(20261220)
AZURE_IR = "AutoResolveIntegrationRuntime (West US 2)"
SHIR = "ir-selfhosted-wms"
STORES = [f"S{n}" for n in range(101, 117)]

pipeline_runs: list[dict] = []
activity_runs: list[dict] = []


def rid() -> str:
    return str(uuid.UUID(int=RNG.getrandbits(128), version=4))


def iso(t: datetime) -> str:
    return t.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}" + "0000Z"


def secs(lo: float, hi: float) -> timedelta:
    return timedelta(seconds=round(RNG.uniform(lo, hi), 3))


def minutes_up(seconds: float) -> float:
    """ADF bills by the minute, rounded up."""
    return -(-max(seconds, 1) // 60)


def billing(kind: str, meter: str, hours: float, unit: str) -> dict:
    item = {"meterType": meter, "duration": round(hours, 4), "unit": unit}
    return {"activityType": kind, "billableDuration": [item], "totalBillableDuration": [item]}


def no_error(target: str) -> dict:
    return {"errorCode": "", "message": "", "failureType": "", "target": target, "details": ""}


class Run:
    def __init__(self, pipeline, start, invoked_by, parameters=None):
        self.id = rid()
        self.pipeline = pipeline
        self.start = start
        self.invoked_by = invoked_by
        self.parameters = parameters or {}
        self.end = start
        self.status = "Succeeded"
        self.message = ""

    def act(self, name, kind, start, duration, status="Succeeded", output=None, inp=None, error=None):
        end = start + duration
        self.end = max(self.end, end)
        activity_runs.append({
            "activityName": name, "activityRunId": rid(), "activityType": kind, "pipelineName": self.pipeline,
            "pipelineRunId": self.id, "activityRunStart": iso(start), "activityRunEnd": iso(end),
            "durationInMs": int(duration.total_seconds() * 1000), "status": status,
            "error": error or no_error(name), "input": inp or {}, "output": output or {},
            "retryAttempt": None, "userProperties": {},
        })
        return activity_runs[-1], end

    def close(self, end=None):
        self.end = (end or self.end) + secs(0.4, 1.2)
        pipeline_runs.append({
            "runId": self.id, "runGroupId": self.id, "isLatest": True, "pipelineName": self.pipeline,
            "parameters": self.parameters, "runDimensions": {}, "invokedBy": self.invoked_by,
            "lastUpdated": iso(self.end), "runStart": iso(self.start), "runEnd": iso(self.end),
            "durationInMs": int((self.end - self.start).total_seconds() * 1000), "status": self.status,
            "message": self.message,
        })
        return self.end


def trigger(name, kind):
    return {"name": name, "id": rid(), "invokedByType": kind}


def child_of(run: Run, activity: str):
    return {"name": activity, "id": rid(), "invokedByType": "PipelineActivity",
            "pipelineName": run.pipeline, "pipelineRunId": run.id}


def copy_output(queue, transfer, read_bytes, rows, diu, src, sink, ir=AZURE_IR, read_share=0.6, files=None):
    reading = round(transfer * read_share)
    out = {"dataRead": read_bytes, "dataWritten": int(read_bytes * RNG.uniform(0.92, 1.05)), "rowsRead": rows,
           "rowsCopied": rows, "copyDuration": round(transfer), "throughput": round(read_bytes / 1024 / max(transfer, 1), 3),
           "errors": [], "effectiveIntegrationRuntime": ir, "usedParallelCopies": 1,
           "executionDetails": [{
               "source": {"type": src}, "sink": {"type": sink}, "status": "Succeeded", "duration": round(queue + transfer),
               "usedParallelCopies": 1,
               "profile": {"queue": {"status": "Completed", "duration": round(queue)},
                           "transfer": {"status": "Completed", "duration": round(transfer), "details": {
                               "readingFromSource": {"type": src, "workingDuration": reading},
                               "writingToSink": {"type": sink, "workingDuration": max(round(transfer) - reading - 1, 0)}}}},
               "detailedDurations": {"queuingDuration": round(queue), "timeToFirstByte": RNG.randint(1, 4),
                                     "transferDuration": round(transfer)}}],
           "durationInQueue": {"integrationRuntimeQueue": round(queue)}}
    if files is not None:
        out["filesRead"] = files
    total = queue + transfer + 3
    if ir == AZURE_IR:
        out["usedDataIntegrationUnits"] = diu
        out["executionDetails"][0]["usedDataIntegrationUnits"] = diu
        out["billingReference"] = billing("DataMovement", "AzureIR", diu * minutes_up(transfer + 3) / 60, "DIUHours")
    else:
        out["billingReference"] = billing("DataMovement", "SelfhostedIR", minutes_up(total) / 60, "Hours")
    return out


def activity_output(kind, seconds, ir=AZURE_IR, **extra):
    meter = "SelfhostedIR" if ir == SHIR else "AzureIR"
    out = {"effectiveIntegrationRuntime": ir, "billingReference": billing(kind, meter, minutes_up(seconds) / 60, "Hours")}
    out.update(extra)
    return out


def dataflow_output(startup, processing, cores, compute, sources, sink, rows):
    total = startup + processing
    metrics = {sink: {"rowsWritten": rows, "sinkProcessingTime": int(processing * 400),
                      "sources": {s: {"rowsRead": int(rows * RNG.uniform(0.3, 1.1))} for s in sources}}}
    return {"runStatus": {"computeAcquisitionDuration": int(startup * 1000), "metrics": metrics,
                          "coreCount": cores, "computeType": compute},
            "effectiveIntegrationRuntime": AZURE_IR,
            "billingReference": billing("executedataflow", compute, cores * minutes_up(total) / 60, "coreHour")}


def execute(parent: Run, name, start, child_name, params, body, wait=True):
    """An Execute Pipeline activity and the child run it starts. body(child, start) runs the child's activities."""
    child = Run(child_name, start + secs(1.0, 2.2), child_of(parent, name), params)
    child_end = body(child, child.start)
    child_end = child.close(child_end)
    end = (child_end if wait else child.start) + secs(0.8, 2.0)
    out = {"pipelineName": child_name, "pipelineRunId": child.id}
    status = child.status if wait else "Succeeded"
    error = None
    if status != "Succeeded":
        error = {"errorCode": "2011", "message": f"Operation on target {child_name} failed: {child.message}",
                 "failureType": "UserError", "target": name, "details": ""}
    parent.act(name, "ExecutePipeline", start, end - start, status, out,
               {"pipeline": {"referenceName": child_name, "type": "PipelineReference"}, "waitOnCompletion": wait,
                "parameters": params}, error)
    return end, child


def ingest_pos(run: Run, t):
    stores = [{"StoreId": s, "Region": "West" if i % 3 else "Mountain"} for i, s in enumerate(STORES)]
    d = secs(5, 9)
    _, t = run.act("GetStoreList", "Lookup", t + secs(0.3, 1), d,
                   output=activity_output("PipelineActivity", d.total_seconds(), count=len(stores), value=stores))
    loop_start = t + secs(0.5, 1.5)
    slots = [loop_start] * 8
    for store in stores:
        i = min(range(8), key=lambda k: slots[k])
        s = slots[i] + secs(0.2, 1.0)
        queue, transfer = RNG.uniform(18, 75), RNG.uniform(7, 19)
        size = RNG.randint(900_000, 3_200_000)
        _, e = run.act("CopyStoreSales", "Copy", s, timedelta(seconds=queue + transfer + 3),
                       output=copy_output(queue, transfer, size, size // 160, 4, "Sftp", "AzureSqlDatabase", files=1),
                       inp={"source": {"type": "DelimitedTextSource"}, "sink": {"type": "AzureSqlSink"}})
        _, e = run.act("SetLastStore", "SetVariable", e + secs(0.3, 0.9), secs(0.2, 0.6),
                       output={"name": "LastStore", "value": store["StoreId"]})
        slots[i] = e
    loop_end = max(slots) + secs(0.5, 1.5)
    run.act("ForEachStore", "ForEach", loop_start, loop_end - loop_start, output={})
    d = secs(2, 4)
    _, t = run.act("LogStoreCount", "SqlServerStoredProcedure", loop_end + secs(0.5, 1.2), d,
                   output=activity_output("ExternalActivity", d.total_seconds()))
    return t


def ingest_ecom(run: Run, t):
    queue, transfer = RNG.uniform(5, 15), RNG.uniform(60, 100)
    size = RNG.randint(30_000_000, 46_000_000)
    _, t = run.act("CopyOrdersToLake", "Copy", t + secs(0.3, 1), timedelta(seconds=queue + transfer + 3),
                   output=copy_output(queue, transfer, size, size // 900, 4, "RestService", "AzureBlobFS", read_share=0.8))
    if_start = t + secs(0.5, 1.2)
    startup, processing = RNG.uniform(190, 232), RNG.uniform(115, 160)
    _, df_end = run.act("CleanOrders", "ExecuteDataFlow", if_start + secs(0.5, 1.2),
                        timedelta(seconds=startup + processing + 6),
                        output=dataflow_output(startup, processing, 16, "General", ["srcOrders"], "sinkStgOrders",
                                               RNG.randint(38_000, 52_000)))
    if_end = df_end + secs(0.4, 1.0)
    _, t = run.act("IfAnyOrders", "IfCondition", if_start, if_end - if_start, output={})
    return t


def refresh_inventory(run: Run, t):
    until_start = t + secs(0.3, 1.0)
    s = until_start + secs(0.3, 0.8)
    polls = RNG.randint(8, 14)
    for n in range(polls):
        d = secs(0.7, 2.1)
        status = "READY" if n == polls - 1 else "PENDING"
        _, e = run.act("CheckSnapshotStatus", "WebActivity", s, d,
                       output=activity_output("ExternalActivity", d.total_seconds(), status=status))
        _, e = run.act("PauseBeforeRetry", "Wait", e + secs(0.3, 0.8), secs(60.0, 60.4), output={})
        s = e + secs(0.4, 1.0)
    until_end = s
    run.act("WaitForWmsSnapshot", "Until", until_start, until_end - until_start, output={})
    queue, transfer = RNG.uniform(60, 200), RNG.uniform(360, 470)
    size = int(transfer * RNG.uniform(0.35, 0.5) * 1_048_576)
    _, t = run.act("CopyStockLevels", "Copy", until_end + secs(0.5, 1.2), timedelta(seconds=queue + transfer + 4),
                   output=copy_output(queue, transfer, size, size // 120, None, "SqlServer", "AzureSqlDatabase", ir=SHIR,
                                      read_share=RNG.uniform(0.88, 0.94)))
    return t


def build_dimensions(run: Run, t):
    startup, processing = RNG.uniform(258, 302), RNG.uniform(68, 100)
    _, e1 = run.act("LoadDimCustomer", "ExecuteDataFlow", t + secs(0.4, 1.2), timedelta(seconds=startup + processing + 7),
                    output=dataflow_output(startup, processing, 32, "MemoryOptimized", ["srcEcom", "srcPos", "srcCurrentDim"],
                                           "sinkDimCustomer", RNG.randint(11_800, 12_400)))
    d = secs(14, 26)
    _, e2 = run.act("LoadDimProduct", "SqlServerStoredProcedure", t + secs(0.4, 1.2), d,
                    output=activity_output("ExternalActivity", d.total_seconds()))
    d = secs(5, 10)
    _, e3 = run.act("MergeDimStore", "Script", t + secs(0.4, 1.2), d,
                    output=activity_output("ExternalActivity", d.total_seconds(), resultSetCount=0, recordsAffected=16))
    sw_start = max(e1, e2, e3) + secs(0.4, 1.0)
    _, w = run.act("SkipStatsOutsideProd", "Wait", sw_start + secs(0.3, 0.8), secs(1.0, 1.3), output={})
    _, t = run.act("CheckEnvironment", "Switch", sw_start, w + secs(0.3, 0.6) - sw_start, output={})
    return t


def build_facts(run: Run, t):
    if_start = t + secs(0.3, 1.0)
    d = secs(150, 205)
    _, e = run.act("LoadFactIncremental", "SqlServerStoredProcedure", if_start + secs(0.4, 1.0), d,
                   output=activity_output("ExternalActivity", d.total_seconds()))
    if_end = e + secs(0.3, 0.9)
    run.act("IfFullReload", "IfCondition", if_start, if_end - if_start, output={})
    queue, transfer = RNG.uniform(5, 10), RNG.uniform(54, 70)
    size = RNG.randint(330_000_000, 360_000_000)
    _, e = run.act("CopyFactsToCurated", "Copy", if_end + secs(0.4, 1.0), timedelta(seconds=queue + transfer + 3),
                   output=copy_output(queue, transfer, size, size // 210, 4, "AzureSqlDatabase", "AzureBlobFS", read_share=0.55))
    d = secs(1.5, 3)
    _, t = run.act("LogFactRows", "SqlServerStoredProcedure", e + secs(0.4, 1.0), d,
                   output=activity_output("ExternalActivity", d.total_seconds()))
    return t


def nightly(day: int):
    start = datetime(2026, 12, day, 10, 0, 4, tzinfo=timezone.utc) + secs(0, 6)
    broken = day >= 18
    run = Run("PL_Master_NightlyLoad", start, trigger("TR_Nightly_0200", "ScheduleTrigger"))
    run_date = f"2026-12-{day:02d}"
    _, t = run.act("SetRunDate", "SetVariable", start + secs(0.8, 1.6), secs(0.2, 0.5),
                   output={"name": "RunDate", "value": run_date})
    t += secs(0.4, 1.0)
    pos_end, _ = execute(run, "ExecIngestPOS", t, "PL_Ingest_POS_Sales", {"LoadDate": run_date, "StoreGroup": "all"}, ingest_pos)
    ecom_end, _ = execute(run, "ExecIngestEcom", t, "PL_Ingest_Ecom_Orders", {"LoadDate": run_date}, ingest_ecom)
    if broken:
        d = secs(0.6, 1.2)
        run.act("ExecRefreshInventory", "ExecutePipeline", t, d, "Failed", {},
                {"pipeline": {"referenceName": "PL_Refresh_Inventory", "type": "PipelineReference"},
                 "waitOnCompletion": True, "parameters": {"LoadDate": run_date}},
                {"errorCode": "BadRequest", "message": "Missing value for required parameter 'WarehouseId' of pipeline "
                 "'PL_Refresh_Inventory'.", "failureType": "UserError", "target": "ExecRefreshInventory", "details": ""})
        inv_end = None
    else:
        inv_end, _ = execute(run, "ExecRefreshInventory", t, "PL_Refresh_Inventory",
                             {"WarehouseId": "WH01", "LoadDate": run_date}, refresh_inventory)
    dims_end, _ = execute(run, "ExecBuildDimensions", max(pos_end, ecom_end) + secs(0.4, 1.0), "PL_Build_Dimensions", {},
                          build_dimensions)
    if broken:
        run.status = "Failed"
        run.message = ("Operation on target ExecRefreshInventory failed: Missing value for required parameter "
                       "'WarehouseId' of pipeline 'PL_Refresh_Inventory'.")
        run.close(dims_end)
        return
    facts_end, _ = execute(run, "ExecBuildFacts", max(dims_end, inv_end) + secs(0.4, 1.0), "PL_Build_Sales_Facts",
                           {"LoadDate": run_date}, build_facts)
    d = secs(1.5, 3)
    _, t = run.act("LogRunEnd", "SqlServerStoredProcedure", facts_end + secs(0.4, 1.0), d,
                   output=activity_output("ExternalActivity", d.total_seconds()))
    run.close(t)


def customer_sync(run: Run, t, merge_fails: bool):
    queue, transfer = RNG.uniform(8, 20), RNG.uniform(12, 25)
    size = RNG.randint(120_000, 700_000)
    _, t = run.act("CopyChangedCustomers", "Copy", t + secs(0.3, 1.0), timedelta(seconds=queue + transfer + 3),
                   output=copy_output(queue, transfer, size, size // 480, 32, "RestService", "AzureSqlDatabase", read_share=0.7))
    attempt = run.parameters.get("Attempt", 1)

    def merge(child: Run, s):
        d = secs(8, 26)
        if merge_fails:
            child.act("MergeCustomers", "SqlServerStoredProcedure", s + secs(0.3, 1.0), d, "Failed",
                      activity_output("ExternalActivity", d.total_seconds()), error={
                          "errorCode": "2402", "message": "Execution fail against sql server. Sql error number: 1205. "
                          "Error Message: Transaction was deadlocked on lock resources with another process and has been "
                          "chosen as the deadlock victim. Rerun the transaction.", "failureType": "UserError",
                          "target": "MergeCustomers", "details": ""})
            e = s + d + secs(0.4, 1.0)
            end, _ = execute(child, "RetryWholeSync", e, "PL_Customer_Sync", {"Attempt": attempt + 1},
                             lambda c, cs: customer_sync(c, cs, False))
            return end
        _, e = child.act("MergeCustomers", "SqlServerStoredProcedure", s + secs(0.3, 1.0), d,
                         output=activity_output("ExternalActivity", d.total_seconds()))
        return e

    exec_end, _ = execute(run, "ExecMergeCustomers", t + secs(0.3, 0.9), "PL_Customer_Merge", {"Attempt": attempt}, merge,
                          wait=False)
    d = secs(1.2, 2.5)
    _, t = run.act("LogSyncDone", "SqlServerStoredProcedure", exec_end + secs(0.3, 0.9), d,
                   output=activity_output("ExternalActivity", d.total_seconds()))
    return t


def hourly_sync(hour: int):
    start = datetime(2026, 12, 20, hour, 15, 2, tzinfo=timezone.utc) + secs(0, 5)
    run = Run("PL_Customer_Sync", start, trigger("TR_Hourly_CustomerSync", "ScheduleTrigger"), {"Attempt": 1})
    run.close(customer_sync(run, start, hour in (7, 13, 19)))


def storemaster_file():
    start = datetime(2026, 12, 17, 15, 42, 9, tzinfo=timezone.utc)
    run = Run("PL_Build_Dimensions", start, trigger("TR_StoreMaster_FileArrived", "BlobEventsTrigger"))
    run.close(build_dimensions(run, start))


def main(out: Path):
    for day in range(14, 21):
        nightly(day)
    storemaster_file()
    for hour in range(24):
        hourly_sync(hour)
    pipeline_runs.sort(key=lambda r: r["runStart"])
    activity_runs.sort(key=lambda r: (r["activityRunStart"], r["activityName"]))
    out.mkdir(parents=True, exist_ok=True)
    (out / "pipeline-runs.json").write_text(json.dumps({"value": pipeline_runs, "continuationToken": None}, indent=1) + "\n")
    (out / "activity-runs.json").write_text(json.dumps({"value": activity_runs, "continuationToken": None}, indent=1) + "\n")
    print(f"Wrote {len(pipeline_runs)} pipeline runs and {len(activity_runs)} activity runs to {out}", file=sys.stderr)


if __name__ == "__main__":
    main(Path(sys.argv[1] if len(sys.argv) > 1 else Path(__file__).parent))
