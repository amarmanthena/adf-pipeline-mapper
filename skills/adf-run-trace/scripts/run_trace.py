#!/usr/bin/env python3
"""Turn Azure Data Factory and Synapse run history into traces: a waterfall per pipeline run, with child
pipeline runs nested under the Execute Pipeline activity that started them, plus percentiles, the critical
path and plain findings.

Input is what the Azure CLI or Log Analytics gives you: pipeline runs and activity runs, as JSON or CSV.
With the map from adf-pipeline-mapper, activities are nested inside their ForEach, Until, If Condition and
Switch, activities that did not run are explained from their dependency conditions, and findings point at the
map's own issues.

Standard library only:

    python run_trace.py runs/ --map map/pipeline-map.json --out trace/
"""
from __future__ import annotations

import argparse
import csv
import html
import io
import json
import math
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
MAPPER = HERE.parents[1] / "adf-pipeline-mapper" / "scripts"
TOOL_VERSION = "0.2.0"
REPO_URL = "https://github.com/amarmanthena/adf-pipeline-mapper"

CONTAINERS = {"ForEach", "Until", "IfCondition", "Switch"}
TYPE_LABEL = {"SqlServerStoredProcedure": "Stored procedure", "SqlPoolStoredProcedure": "SQL pool procedure",
              "ExecuteDataFlow": "Data flow", "ExecutePipeline": "Execute Pipeline", "IfCondition": "If Condition",
              "WebActivity": "Web", "GetMetadata": "Get Metadata", "SetVariable": "Set variable",
              "AppendVariable": "Append variable"}
CATEGORY = {
    "Copy": "move", "ExecuteDataFlow": "flow", "Lookup": "move", "GetMetadata": "move", "Delete": "move",
    "SqlServerStoredProcedure": "sql", "SqlPoolStoredProcedure": "sql", "Script": "sql",
    "ExecutePipeline": "call", "pipeline": "pipeline",
    "ForEach": "control", "Until": "control", "IfCondition": "control", "Switch": "control", "Filter": "control",
    "Wait": "wait", "SetVariable": "control", "AppendVariable": "control", "Fail": "control",
}
CAT_COLOR = {"move": "#1565c0", "flow": "#00838f", "sql": "#ef6c00", "call": "#00796b", "pipeline": "#37474f",
             "control": "#6a1b9a", "wait": "#9e9e9e", "other": "#546e7a"}
CAT_LABEL = {"move": "data movement", "flow": "data flow", "sql": "SQL", "call": "runs a pipeline",
             "control": "control flow", "wait": "wait", "other": "external"}

# Column names accepted for each field, from the Azure CLI / REST API (camelCase) and the Log Analytics
# ADFPipelineRun / ADFActivityRun tables (PascalCase). Matching ignores case.
PIPELINE_FIELDS = {
    "run_id": ["runId", "RunId"], "pipeline": ["pipelineName", "PipelineName"],
    "start": ["runStart", "Start"], "end": ["runEnd", "End"], "duration_ms": ["durationInMs", "DurationInMs"],
    "status": ["status", "Status"], "invoked_by": ["invokedBy"], "parameters": ["parameters", "Parameters"],
    "message": ["message", "FailureType", "ErrorMessage"],
    "invoked_by_type": ["invokedByType", "InvokedByType"], "invoked_by_name": ["invokedByName", "InvokedByName"],
    "parent_run_id": ["parentRunId", "ParentRunId", "invokedByPipelineRunId"],
    "parent_pipeline": ["parentPipelineName", "invokedByPipelineName"],
}
ACTIVITY_FIELDS = {
    "id": ["activityRunId", "ActivityRunId"], "run_id": ["pipelineRunId", "PipelineRunId"],
    "pipeline": ["pipelineName", "PipelineName"], "name": ["activityName", "ActivityName"],
    "type": ["activityType", "ActivityType"], "start": ["activityRunStart", "Start"],
    "end": ["activityRunEnd", "End"], "duration_ms": ["durationInMs", "DurationInMs"],
    "status": ["status", "Status"], "error": ["error", "Error"], "output": ["output", "Output"],
    "input": ["input", "Input"], "error_code": ["ErrorCode"], "error_message": ["ErrorMessage"],
}


class TraceError(Exception):
    pass


# --------------------------------------------------------------------------- small helpers

def _get(row: dict, names: list[str]):
    low = {k.lower(): v for k, v in row.items()}
    for n in names:
        if n.lower() in low and low[n.lower()] not in (None, ""):
            return low[n.lower()]
    return None


def parse_time(value) -> datetime | None:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    text = str(value).strip().replace(" ", "T", 1)
    m = re.match(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d+)?(Z|[+-]\d{2}:?\d{2})?$", text)
    if not m:
        return None
    frac = (m.group(2) or ".0")[1:7].ljust(6, "0")
    zone = m.group(3) or "Z"
    zone = "+00:00" if zone == "Z" else (zone if ":" in zone else zone[:3] + ":" + zone[3:])
    return datetime.fromisoformat(f"{m.group(1)}.{frac}{zone}").astimezone(timezone.utc)


def _json_field(value):
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, str) and value.strip()[:1] in ("{", "["):
        try:
            return json.loads(value)
        except ValueError:
            return {}
    return {}


def _num(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def percentile(values, p: float):
    vals = sorted(v for v in values if v is not None)
    if not vals:
        return None
    k = (len(vals) - 1) * p
    lo, hi = math.floor(k), math.ceil(k)
    return vals[lo] + (vals[hi] - vals[lo]) * (k - lo)


def fmt_s(seconds) -> str:
    if seconds is None:
        return "-"
    if seconds < 1:
        return f"{seconds * 1000:.0f} ms"
    if seconds < 60:
        return f"{seconds:.1f} s" if seconds < 10 else f"{seconds:.0f} s"
    m, s = divmod(int(round(seconds)), 60)
    if m < 60:
        return f"{m}m {s:02d}s"
    h, m = divmod(m, 60)
    return f"{h}h {m:02d}m"


def fmt_bytes(n) -> str:
    if n is None:
        return "-"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def fmt_rate(kb_per_s) -> str:
    if kb_per_s is None:
        return "-"
    return f"{kb_per_s / 1024:.2f} MB/s" if kb_per_s >= 1024 else f"{kb_per_s:.0f} KB/s"


def type_label(t) -> str:
    return TYPE_LABEL.get(t, t or "")


def _plural(n, word) -> str:
    return f"{n} {word}" + ("" if n == 1 else "s")


def _day(t: datetime) -> str:
    return t.strftime("%b %d").replace(" 0", " ")


# --------------------------------------------------------------------------- loading

def _rows_from_file(path: Path) -> list[dict]:
    text = path.read_text(encoding="utf-8-sig")
    if path.suffix.lower() == ".csv":
        return list(csv.DictReader(io.StringIO(text)))
    try:
        obj = json.loads(text)
    except ValueError as exc:
        raise TraceError(f"{path.name} is not valid JSON: {exc}") from exc
    rows: list = []
    if isinstance(obj, list):
        rows = obj
    elif isinstance(obj, dict):
        for key in ("value", "pipelineRuns", "activityRuns", "runs", "tables"):
            if isinstance(obj.get(key), list):
                if key == "tables":  # Log Analytics query API: tables[].columns/rows
                    for table in obj["tables"]:
                        cols = [c.get("name") for c in table.get("columns", [])]
                        rows += [dict(zip(cols, r)) for r in table.get("rows", [])]
                else:
                    rows += obj[key]
        if not rows and ("runId" in obj or "activityRunId" in obj):
            rows = [obj]
    return [r for r in rows if isinstance(r, dict)]


def _invoked_by(row: dict) -> dict:
    inv = _json_field(_get(row, PIPELINE_FIELDS["invoked_by"])) or {}
    kind = inv.get("invokedByType") or _get(row, PIPELINE_FIELDS["invoked_by_type"])
    return {"type": kind, "name": inv.get("name") or _get(row, PIPELINE_FIELDS["invoked_by_name"]),
            "parent_run_id": inv.get("pipelineRunId") or _get(row, PIPELINE_FIELDS["parent_run_id"]),
            "parent_pipeline": inv.get("pipelineName") or _get(row, PIPELINE_FIELDS["parent_pipeline"])}


def _duration(row, fields, start, end):
    ms = _num(_get(row, fields["duration_ms"]))
    if ms is not None:
        return ms / 1000
    if start and end:
        return (end - start).total_seconds()
    return None


def _pipeline_run(row: dict) -> dict:
    start, end = parse_time(_get(row, PIPELINE_FIELDS["start"])), parse_time(_get(row, PIPELINE_FIELDS["end"]))
    return {"run_id": str(_get(row, PIPELINE_FIELDS["run_id"])), "pipeline": _get(row, PIPELINE_FIELDS["pipeline"]),
            "start": start, "end": end, "duration_s": _duration(row, PIPELINE_FIELDS, start, end),
            "status": _get(row, PIPELINE_FIELDS["status"]) or "Unknown", "invoked_by": _invoked_by(row),
            "parameters": _json_field(_get(row, PIPELINE_FIELDS["parameters"])) or {},
            "message": _get(row, PIPELINE_FIELDS["message"]) or ""}


def _activity_run(row: dict) -> dict:
    start, end = parse_time(_get(row, ACTIVITY_FIELDS["start"])), parse_time(_get(row, ACTIVITY_FIELDS["end"]))
    err = _json_field(_get(row, ACTIVITY_FIELDS["error"])) or {}
    code = err.get("errorCode") or _get(row, ACTIVITY_FIELDS["error_code"]) or ""
    message = err.get("message") or _get(row, ACTIVITY_FIELDS["error_message"]) or ""
    return {"id": str(_get(row, ACTIVITY_FIELDS["id"]) or ""), "run_id": str(_get(row, ACTIVITY_FIELDS["run_id"])),
            "pipeline": _get(row, ACTIVITY_FIELDS["pipeline"]), "name": _get(row, ACTIVITY_FIELDS["name"]),
            "type": _get(row, ACTIVITY_FIELDS["type"]) or "", "start": start, "end": end,
            "duration_s": _duration(row, ACTIVITY_FIELDS, start, end),
            "status": _get(row, ACTIVITY_FIELDS["status"]) or "Unknown",
            "error": {"code": str(code), "message": str(message)} if (code or message) else None,
            "output": _json_field(_get(row, ACTIVITY_FIELDS["output"])) or {},
            "input": _json_field(_get(row, ACTIVITY_FIELDS["input"])) or {}}


def load_runs(paths: list[Path]) -> dict:
    """Read pipeline and activity runs from files and folders (JSON or CSV), telling the two apart by their fields."""
    files: list[Path] = []
    for p in paths:
        if p.is_dir():
            files += sorted(f for f in p.rglob("*") if f.suffix.lower() in (".json", ".csv") and f.is_file())
        elif p.is_file():
            files.append(p)
        else:
            raise TraceError(f"{p} does not exist")
    pipeline_runs: dict[str, dict] = {}
    activity_runs: dict[str, dict] = {}
    sources = []
    for f in files:
        rows = _rows_from_file(f)
        kinds = {"pipeline": 0, "activity": 0}
        for row in rows:
            if _get(row, ACTIVITY_FIELDS["name"]) and _get(row, ACTIVITY_FIELDS["run_id"]):
                a = _activity_run(row)
                if a["start"] is None:
                    continue
                key = a["id"] or f"{a['run_id']}/{a['name']}/{a['start'].isoformat()}"
                activity_runs[key] = a
                kinds["activity"] += 1
            elif _get(row, PIPELINE_FIELDS["run_id"]) and _get(row, PIPELINE_FIELDS["pipeline"]):
                r = _pipeline_run(row)
                if r["start"] is None:
                    continue
                pipeline_runs[r["run_id"]] = r
                kinds["pipeline"] += 1
        if kinds["pipeline"] or kinds["activity"]:
            sources.append({"file": f.name, "pipeline_runs": kinds["pipeline"], "activity_runs": kinds["activity"]})
    if not pipeline_runs and not activity_runs:
        raise TraceError("no pipeline runs or activity runs found in the input")
    # Pipeline runs only known from their activities (an activity-run export alone) get a stand-in.
    for a in activity_runs.values():
        if a["run_id"] not in pipeline_runs:
            pipeline_runs[a["run_id"]] = {"run_id": a["run_id"], "pipeline": a["pipeline"], "start": a["start"],
                                          "end": a["end"], "duration_s": None, "status": "Unknown",
                                          "invoked_by": {"type": None, "name": None, "parent_run_id": None,
                                                         "parent_pipeline": None},
                                          "parameters": {}, "message": "", "inferred": True}
        else:
            r = pipeline_runs[a["run_id"]]
            if r.get("inferred"):
                r["start"] = min(r["start"], a["start"])
                if a["end"] and (r["end"] is None or a["end"] > r["end"]):
                    r["end"] = a["end"]
    for r in pipeline_runs.values():
        if r["duration_s"] is None and r["start"] and r["end"]:
            r["duration_s"] = (r["end"] - r["start"]).total_seconds()
    return {"pipeline_runs": pipeline_runs, "activity_runs": list(activity_runs.values()), "sources": sources}


# --------------------------------------------------------------------------- per-activity metrics

def billing_items(output: dict) -> list[dict]:
    ref = output.get("billingReference") or {}
    items = ref.get("billableDuration") or ref.get("totalBillableDuration") or []
    out = []
    for it in items if isinstance(items, list) else []:
        qty = _num(it.get("duration"))
        if qty is not None:
            out.append({"meter": it.get("meterType"), "quantity": qty, "unit": it.get("unit"),
                        "activity_type": ref.get("activityType")})
    return out


def metrics(a: dict) -> dict:
    """What the output of one activity run says beyond its duration."""
    out = a["output"] if isinstance(a["output"], dict) else {}
    m: dict = {}
    ir = out.get("effectiveIntegrationRuntime")
    if ir:
        m["integration_runtime"] = ir
        m["self_hosted"] = not str(ir).startswith("AutoResolveIntegrationRuntime") and "(" not in str(ir)
    queue = _num((out.get("durationInQueue") or {}).get("integrationRuntimeQueue"))
    details = out.get("executionDetails") if isinstance(out.get("executionDetails"), list) else []
    d0 = details[0] if details and isinstance(details[0], dict) else {}
    if queue is None:
        queue = _num((d0.get("detailedDurations") or {}).get("queuingDuration"))
    if queue is not None:
        m["queue_s"] = queue
    if a["type"] == "Copy":
        for key, field in (("data_read", "dataRead"), ("data_written", "dataWritten"), ("rows", "rowsCopied"),
                           ("files", "filesRead"), ("copy_s", "copyDuration"), ("throughput_kbps", "throughput"),
                           ("diu", "usedDataIntegrationUnits"), ("parallel_copies", "usedParallelCopies")):
            v = _num(out.get(field))
            if v is not None:
                m[key] = v
        if "throughput_kbps" not in m and m.get("data_read") and m.get("copy_s"):
            m["throughput_kbps"] = m["data_read"] / 1024 / max(m["copy_s"], 1)
        tdet = ((d0.get("profile") or {}).get("transfer") or {}).get("details") or {}
        reading = _num((tdet.get("readingFromSource") or {}).get("workingDuration"))
        writing = _num((tdet.get("writingToSink") or {}).get("workingDuration"))
        if reading is not None and writing is not None and reading + writing > 0:
            m["read_s"], m["write_s"] = reading, writing
            share = reading / (reading + writing)
            m["bound"] = "source" if share >= 0.7 else ("sink" if share <= 0.3 else "balanced")
        if d0.get("source"):
            m["source_type"] = (d0.get("source") or {}).get("type")
            m["sink_type"] = (d0.get("sink") or {}).get("type")
    if a["type"] == "ExecuteDataFlow":
        rs = out.get("runStatus") or {}
        startup = _num(rs.get("computeAcquisitionDuration"))
        if startup is not None:
            m["startup_s"] = startup / 1000
        for key, field in (("cores", "coreCount"), ("compute_type", "computeType")):
            if rs.get(field) is not None:
                m[key] = rs.get(field)
        rows = 0
        for sink in (rs.get("metrics") or {}).values():
            if isinstance(sink, dict):
                rows += int(_num(sink.get("rowsWritten")) or 0)
        if rows:
            m["rows"] = rows
    if a["type"] == "ExecutePipeline":
        if out.get("pipelineRunId"):
            m["child_run_id"] = str(out["pipelineRunId"])
        inp = a["input"] if isinstance(a["input"], dict) else {}
        if "waitOnCompletion" in inp:
            m["wait_on_completion"] = bool(inp["waitOnCompletion"])
    items = billing_items(out)
    if items:
        m["billing"] = items
    return m


# --------------------------------------------------------------------------- map

def load_map(map_path: Path | None, factory: list[Path] | None) -> dict | None:
    if map_path:
        try:
            return json.loads(map_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise TraceError(f"could not read the map {map_path}: {exc}") from exc
    if factory:
        sys.path.insert(0, str(MAPPER))
        import adf_map  # noqa: E402
        return adf_map.build_map(factory)
    return None


def map_activities(pmap: dict | None, pipeline: str) -> dict:
    if not pmap:
        return {}
    pipe = (pmap.get("pipelines") or {}).get(pipeline) or {}
    return {a["name"]: a for a in pipe.get("activities", [])}


# --------------------------------------------------------------------------- traces

class Tracer:
    def __init__(self, runs: dict, pmap: dict | None):
        self.pmap = pmap
        self.runs = runs["pipeline_runs"]
        self.by_run: dict[str, list[dict]] = {}
        for a in runs["activity_runs"]:
            a["metrics"] = metrics(a)
            self.by_run.setdefault(a["run_id"], []).append(a)
        for acts in self.by_run.values():
            acts.sort(key=lambda a: (a["start"], a["name"] or ""))
        self.child_of: dict[str, tuple[str, dict]] = {}
        for run_id, acts in self.by_run.items():
            for a in acts:
                cid = a["metrics"].get("child_run_id")
                if cid:
                    self.child_of[cid] = (run_id, a)
        self.parent: dict[str, str] = {}
        for r in self.runs.values():
            pid = r["invoked_by"].get("parent_run_id")
            if pid and pid in self.runs:
                self.parent[r["run_id"]] = pid
            elif r["run_id"] in self.child_of:
                self.parent[r["run_id"]] = self.child_of[r["run_id"]][0]

    def by_run_flat(self):
        for items in self.by_run.values():
            yield from items

    def root_of(self, run_id: str) -> str:
        seen = set()
        while run_id in self.parent and run_id not in seen:
            seen.add(run_id)
            run_id = self.parent[run_id]
        return run_id

    def roots(self) -> list[dict]:
        return sorted((r for r in self.runs.values() if r["run_id"] not in self.parent), key=lambda r: r["start"])

    # -- one run, nested

    def _nest(self, run: dict) -> list[dict]:
        """Activity runs of one pipeline run as a tree: containers hold the runs of what they contain."""
        acts = self.by_run.get(run["run_id"], [])
        defs = map_activities(self.pmap, run["pipeline"])
        nodes = [{"act": a, "children": []} for a in acts]
        tops = []
        open_containers: dict[str, list[dict]] = {}
        for n in nodes:
            if n["act"]["type"] in CONTAINERS:
                open_containers.setdefault(n["act"]["name"], []).append(n)
        for n in nodes:
            a = n["act"]
            d = defs.get(a["name"])
            container = d.get("container") if d else None
            holder = None
            if container:
                cname = container.split("/")[-1]
                for c in open_containers.get(cname, []):
                    ca = c["act"]
                    if ca["start"] <= a["start"] and (ca["end"] is None or a["start"] <= ca["end"]):
                        holder = c
                        break
            (holder["children"] if holder else tops).append(n)
        return tops

    def _not_run(self, run: dict) -> list[dict]:
        """Top-level activities in the map that have no run here, with the dependency that held them back."""
        defs = map_activities(self.pmap, run["pipeline"])
        if not defs:
            return []
        status = {}
        for a in self.by_run.get(run["run_id"], []):
            status[a["name"]] = a["status"]
        out = []
        for name, d in defs.items():
            if d.get("depth") != 0 or name in status or d.get("state") == "Inactive":
                continue
            unmet = []
            for dep in d.get("depends_on", []):
                if dep["activity"] not in defs:
                    continue
                got = status.get(dep["activity"], "Skipped")
                ok = any((c == "Completed" and got in ("Succeeded", "Failed")) or c == got for c in dep["conditions"])
                if not ok:
                    unmet.append({"activity": dep["activity"], "needed": dep["conditions"], "was": got})
            out.append({"activity": name, "type": d.get("type"), "unmet": unmet,
                        "depends_on": [x["activity"] for x in d.get("depends_on", [])]})
        # An activity whose blocker itself did not run reads as "did not run".
        return out

    def trace(self, root: dict) -> dict:
        """Flatten a root run and every child run below it into waterfall rows."""
        t0 = root["start"]
        rows: list[dict] = []
        seen: set[str] = set()

        def offset(t):
            return round((t - t0).total_seconds(), 3) if t else None

        def add_run(run: dict, depth: int, parent_row: int | None):
            if run["run_id"] in seen:
                return
            seen.add(run["run_id"])
            idx = len(rows)
            rows.append({"kind": "pipeline", "name": run["pipeline"], "type": "pipeline", "pipeline": run["pipeline"],
                         "run_id": run["run_id"], "start": offset(run["start"]),
                         "duration": run["duration_s"], "status": run["status"], "depth": depth, "parent": parent_row,
                         "message": run.get("message") or "", "parameters": run.get("parameters") or {},
                         "invoked_by": run["invoked_by"]})
            for n in self._nest(run):
                add_act(n, run, depth + 1, idx)
            for nr in self._not_run(run):
                rows.append({"kind": "not_run", "name": nr["activity"], "type": nr["type"], "pipeline": run["pipeline"],
                             "run_id": run["run_id"], "start": None, "duration": None, "status": "Not run",
                             "depth": depth + 1, "parent": idx, "unmet": nr["unmet"]})

        def add_act(node: dict, run: dict, depth: int, parent_row: int):
            a = node["act"]
            m = a["metrics"]
            row = {"kind": "activity", "name": a["name"], "type": a["type"], "pipeline": run["pipeline"],
                   "run_id": run["run_id"], "activity_run_id": a["id"], "start": offset(a["start"]),
                   "duration": a["duration_s"], "status": a["status"], "depth": depth, "parent": parent_row,
                   "metrics": {k: v for k, v in m.items() if k not in ("child_run_id",)}}
            if a["error"]:
                row["error"] = a["error"]
            rows.append(row)
            idx = len(rows) - 1
            for c in node["children"]:
                add_act(c, run, depth + 1, idx)
            cid = m.get("child_run_id")
            if cid and cid in self.runs:
                add_run(self.runs[cid], depth + 1, idx)

        add_run(root, 0, None)
        self._critical(rows)
        return {"run_id": root["run_id"], "pipeline": root["pipeline"], "start": root["start"].isoformat(),
                "duration": root["duration_s"], "status": root["status"],
                "trigger": root["invoked_by"].get("name"), "trigger_type": root["invoked_by"].get("type"),
                "runs": sum(1 for r in rows if r["kind"] == "pipeline"),
                "activities": sum(1 for r in rows if r["kind"] == "activity"), "rows": rows}

    def _critical(self, rows: list[dict]):
        """Mark the chain of activities that decided when each run finished, following the map's dependencies."""
        children: dict[int, list[int]] = {}
        for i, r in enumerate(rows):
            if r["parent"] is not None:
                children.setdefault(r["parent"], []).append(i)

        def end(i):
            r = rows[i]
            return (r["start"] or 0) + (r["duration"] or 0)

        def walk(i):
            rows[i]["critical"] = True
            kids = [k for k in children.get(i, []) if rows[k]["kind"] != "not_run" and rows[k]["start"] is not None]
            if not kids:
                return
            pipeline = rows[kids[0]]["pipeline"]
            defs = map_activities(self.pmap, pipeline)
            by_name: dict[str, list[int]] = {}
            for k in kids:
                by_name.setdefault(rows[k]["name"], []).append(k)
            cur = max(kids, key=end)
            chain = []
            while cur is not None and cur not in chain:
                chain.append(cur)
                r = rows[cur]
                deps = [x["activity"] for x in (defs.get(r["name"]) or {}).get("depends_on", [])]
                cands = [k for d in deps for k in by_name.get(d, []) if end(k) <= (r["start"] or 0) + 0.5]
                if not defs:
                    cands = [k for k in kids if k != cur and end(k) <= (r["start"] or 0) + 0.5]
                cur = max(cands, key=end) if cands else None
            for k in chain:
                walk(k)

        if rows:
            walk(0)


# --------------------------------------------------------------------------- statistics and findings

def _slowest_leaf(rows: list[dict]) -> dict | None:
    leaves = [r for r in rows if r.get("critical") and r["kind"] == "activity"
              and r["type"] not in CONTAINERS and r["type"] != "ExecutePipeline" and r["duration"]]
    return max(leaves, key=lambda r: r["duration"]) if leaves else None


def build_stats(tracer: Tracer, traces: list[dict]) -> tuple[dict, list[dict], dict]:
    pipes: dict[str, dict] = {}
    for r in tracer.runs.values():
        p = pipes.setdefault(r["pipeline"], {"runs": 0, "status": {}, "durations": [], "started_by": {}})
        p["runs"] += 1
        p["status"][r["status"]] = p["status"].get(r["status"], 0) + 1
        if r["duration_s"] is not None:
            p["durations"].append(r["duration_s"])
        who = r["invoked_by"].get("name") if r["invoked_by"].get("type") != "PipelineActivity" else \
            f"{r['invoked_by'].get('parent_pipeline') or 'a pipeline'} / {r['invoked_by'].get('name')}"
        p["started_by"][who or "unknown"] = p["started_by"].get(who or "unknown", 0) + 1
    pipelines = {}
    for name, p in sorted(pipes.items()):
        d = p.pop("durations")
        p.update({"p50_s": percentile(d, .5), "p95_s": percentile(d, .95), "max_s": max(d) if d else None,
                  "total_s": sum(d)})
        pipelines[name] = p
    acts: dict[tuple, dict] = {}
    for run_id, items in tracer.by_run.items():
        per_run: dict[str, int] = {}
        for a in items:
            per_run[a["name"]] = per_run.get(a["name"], 0) + 1
            s = acts.setdefault((a["pipeline"], a["name"]), {"pipeline": a["pipeline"], "activity": a["name"],
                                                             "type": a["type"], "runs": 0, "status": {}, "d": [], "q": [],
                                                             "thr": [], "read": [], "startup": [], "share": [],
                                                             "diu": [], "ir": {}, "bound": {}, "per_run": [],
                                                             "errors": {}})
            s["runs"] += 1
            s["status"][a["status"]] = s["status"].get(a["status"], 0) + 1
            m = a["metrics"]
            if a["duration_s"] is not None:
                s["d"].append(a["duration_s"])
            for key, field in (("q", "queue_s"), ("thr", "throughput_kbps"), ("read", "data_read"),
                               ("startup", "startup_s"), ("diu", "diu")):
                if m.get(field) is not None:
                    s[key].append(m[field])
            if m.get("startup_s") is not None and a["duration_s"]:
                s["share"].append(m["startup_s"] / a["duration_s"])
            if m.get("integration_runtime"):
                s["ir"][m["integration_runtime"]] = s["ir"].get(m["integration_runtime"], 0) + 1
            if m.get("bound"):
                s["bound"][m["bound"]] = s["bound"].get(m["bound"], 0) + 1
            if a["error"]:
                s["errors"][a["error"]["message"]] = s["errors"].get(a["error"]["message"], 0) + 1
        for name, n in per_run.items():
            acts[(items[0]["pipeline"], name)]["per_run"].append(n)
    activities = []
    for s in acts.values():
        row = {"pipeline": s["pipeline"], "activity": s["activity"], "type": s["type"], "runs": s["runs"],
               "status": s["status"], "p50_s": percentile(s["d"], .5), "p95_s": percentile(s["d"], .95),
               "total_s": sum(s["d"]), "per_pipeline_run": percentile(s["per_run"], .5)}
        if s["q"]:
            row.update({"queue_p50_s": percentile(s["q"], .5), "queue_p95_s": percentile(s["q"], .95)})
        if s["thr"]:
            row["throughput_p50_kbps"] = percentile(s["thr"], .5)
        if s["read"]:
            row["data_read_p50"] = percentile(s["read"], .5)
        if s["diu"]:
            row["diu"] = max(s["diu"])
        if s["startup"]:
            row.update({"startup_p50_s": percentile(s["startup"], .5), "startup_share_p50": percentile(s["share"], .5)})
        if s["ir"]:
            row["integration_runtime"] = max(s["ir"], key=s["ir"].get)
        if s["bound"]:
            row["bound"] = max(s["bound"], key=s["bound"].get)
        if s["errors"]:
            row["errors"] = [{"message": k, "count": v} for k, v in s["errors"].items()]
        activities.append(row)
    activities.sort(key=lambda r: -(r["total_s"] or 0))
    irs: dict[str, dict] = {}
    for items in tracer.by_run.values():
        for a in items:
            ir = a["metrics"].get("integration_runtime")
            if ir and a["metrics"].get("queue_s") is not None:
                irs.setdefault(ir, []).append(a["metrics"]["queue_s"])
    runtimes = {k: {"activities": len(v), "queue_p50_s": percentile(v, .5), "queue_p95_s": percentile(v, .95)}
                for k, v in sorted(irs.items())}
    return pipelines, activities, runtimes


def _map_issue(pmap, pipeline=None, activity=None, codes=None):
    for i in (pmap or {}).get("issues", []):
        if codes and i.get("code") not in codes:
            continue
        if pipeline and i.get("pipeline") != pipeline:
            continue
        if activity and (i.get("activity") or "").split("/")[-1] != activity:
            continue
        return i
    return None


def _expected_runs(trigger: dict, days: float) -> float | None:
    sched = trigger.get("schedule") or {}
    freq, interval = sched.get("frequency"), sched.get("interval") or 1
    per_day = {"Minute": 1440, "Hour": 24, "Day": 1, "Week": 1 / 7, "Month": 1 / 30}.get(freq)
    if per_day is None:
        return None
    inner = sched.get("schedule") or {}
    times = max(len(inner.get("hours") or [0]), 1) * max(len(inner.get("minutes") or [0]), 1)
    if freq == "Week" and inner.get("weekDays"):
        times *= len(inner["weekDays"])
    return per_day / interval * times * days


def build_insights(tracer: Tracer, traces: list[dict], pipelines: dict, activities: list[dict]) -> list[dict]:
    pmap = tracer.pmap
    out: list[dict] = []

    def add(severity, code, message, **where):
        out.append({"severity": severity, "code": code, "message": message, **where})

    roots_by_pipe: dict[str, list[dict]] = {}
    for t in traces:
        roots_by_pipe.setdefault(t["pipeline"], []).append(t)

    # Failures, with what they held back, newest pattern first.
    for s in activities:
        failed = s["status"].get("Failed", 0)
        if not failed:
            continue
        runs = [a for a in tracer.by_run_flat() if a["pipeline"] == s["pipeline"] and a["name"] == s["activity"]]
        runs.sort(key=lambda a: a["start"])
        fails = [a for a in runs if a["status"] == "Failed"]
        streak = 0
        for a in reversed(runs):
            if a["status"] != "Failed":
                break
            streak += 1
        msg = fails[-1]["error"]["message"] if fails[-1]["error"] else "no error message"
        hidden = [a for a in fails if tracer.runs.get(a["run_id"], {}).get("status") == "Succeeded"]
        when = (f"every run since {_day(runs[-streak]['start'])}" if streak == len(fails) and streak < len(runs)
                else f"{failed} of {s['runs']} runs")
        text = f"{s['activity']} failed in {when}. The log says: \u201c{msg}\u201d"
        issue = _map_issue(pmap, s["pipeline"], s["activity"], {"missing-parameter", "unknown-parameter",
                                                                  "undeclared-parameter", "missing-pipeline"})
        if issue:
            text += f" The map reports the same cause: {issue['message']}."
        if hidden:
            text += (f" The pipeline run still shows Succeeded in {len(hidden)} of these, because a later activity "
                     f"handled the failure, so the monitor's run list hides it.")
        add("error" if not hidden else "warning", "activity-failing", text, pipeline=s["pipeline"], activity=s["activity"])

    # Activities that never ran because of an unmet dependency, and alerts that cannot fire.
    held: dict[tuple, dict] = {}
    for t in traces:
        for r in t["rows"]:
            if r["kind"] != "not_run":
                continue
            h = held.setdefault((r["pipeline"], r["name"]), {"count": 0, "unmet": {}, "runs": 0, "failed_runs": 0})
            h["count"] += 1
            for u in r["unmet"]:
                key = (u["activity"], u["was"], tuple(u["needed"]))
                h["unmet"][key] = h["unmet"].get(key, 0) + 1
    pending: dict[tuple, dict] = {}
    for (pipe, name), h in held.items():
        defs = map_activities(pmap, pipe)
        d = defs.get(name) or {}
        deps = d.get("depends_on", [])
        all_failed = len(deps) >= 2 and all(x["conditions"] == ["Failed"] for x in deps)
        failed_runs = sum(1 for r in tracer.runs.values() if r["pipeline"] == pipe and r["status"] == "Failed")
        if all_failed and failed_runs:
            names = ", ".join(x["activity"] for x in deps)
            add("error", "alert-needs-all-failed",
                f"{name} did not run in any of the {failed_runs} failed runs of {pipe}. It runs only when all of "
                f"{names} fail, because ADF joins several dependencies with AND. One failure, as in these runs, never "
                f"reaches it.", pipeline=pipe, activity=name)
            continue
        if not h["unmet"]:
            continue
        (blocker, was, needed), n = max(h["unmet"].items(), key=lambda kv: kv[1])
        if not set(needed) & {"Succeeded", "Completed"}:
            continue  # an error handler that had nothing to handle
        pending[(pipe, name)] = {"blocker": blocker, "was": was, "needed": needed, "count": h["count"], "also": []}
    for (pipe, name), p in list(pending.items()):
        up = pending.get((pipe, p["blocker"]))
        if p["was"] == "Skipped" and up is not None:
            up["also"].append(name)
            p["folded"] = True
    for (pipe, name), p in pending.items():
        if p.get("folded"):
            continue
        reason = "did not run" if p["was"] == "Skipped" else p["was"].lower()
        text = (f"{name} did not run in {_plural(p['count'], 'run')} of {pipe}: it needs {p['blocker']} to be "
                f"{' or '.join(p['needed'])}, and {p['blocker']} {reason}.")
        if p["also"]:
            text += f" {', '.join(p['also'])}, which {'wait' if len(p['also']) > 1 else 'waits'} on it, did not run either."
        add("warning", "held-back", text, pipeline=pipe, activity=name)

    # Where the time goes in each root pipeline: the step on the critical path that takes longest.
    for pipe, ts in roots_by_pipe.items():
        ok = [t for t in ts if t["status"] == "Succeeded"]
        if len(ok) < 2:
            continue
        counts: dict[tuple, list] = {}
        for t in ok:
            leaf = _slowest_leaf(t["rows"])
            if leaf:
                counts.setdefault((leaf["pipeline"], leaf["name"]), []).append((leaf["duration"], t["duration"]))
        if not counts:
            continue
        (lp, ln), vals = max(counts.items(), key=lambda kv: len(kv[1]))
        d50 = percentile([v[0] for v in vals], .5)
        r50 = percentile([v[1] for v in vals], .5)
        if r50 and r50 >= 120 and d50 / r50 >= 0.15:
            where = ln if lp == pipe else f"{ln} in {lp}"
            add("info", "slowest-step",
                f"The slowest step of {pipe} is {where}: {fmt_s(d50)} of a {fmt_s(r50)} run (median of "
                f"{_plural(len(vals), 'successful run')}), and it sits on the critical path, so speeding it up "
                f"shortens the whole run.", pipeline=lp, activity=ln, root=pipe)

    for s in activities:
        p50 = s["p50_s"] or 0
        if s.get("startup_share_p50") and s["startup_share_p50"] >= 0.5:
            add("warning", "dataflow-startup",
                f"{s['activity']} spends {s['startup_share_p50']:.0%} of its time starting a Spark cluster "
                f"({fmt_s(s['startup_p50_s'])} of {fmt_s(p50)}, median). A time to live on its integration runtime "
                f"keeps a warm cluster for data flows that run close together.", pipeline=s["pipeline"],
                activity=s["activity"])
        q = s.get("queue_p50_s")
        if s["type"] == "Copy" and q and q >= 20 and p50 and q / p50 >= 0.3:
            add("warning", "copy-queue",
                f"{s['activity']} waits {fmt_s(q)} in the {s.get('integration_runtime', 'integration runtime')} queue "
                f"before it moves a byte, {q / p50:.0%} of its median {fmt_s(p50)}"
                + (f", {s['per_pipeline_run']:.0f} times per run" if (s.get("per_pipeline_run") or 1) > 1 else "")
                + ".", pipeline=s["pipeline"], activity=s["activity"])
        thr = s.get("throughput_p50_kbps")
        if s["type"] == "Copy" and thr is not None and thr < 1024 and (s.get("data_read_p50") or 0) > 50 * 1048576:
            bound = s.get("bound")
            add("warning", "copy-slow",
                f"{s['activity']} moves {fmt_bytes(s.get('data_read_p50'))} at {fmt_rate(thr)}"
                + (f" through {s['integration_runtime']}" if s.get("integration_runtime") else "")
                + (", and most of that time is spent reading from the source" if bound == "source" else "")
                + (", and most of that time is spent writing to the sink" if bound == "sink" else "")
                + ".", pipeline=s["pipeline"], activity=s["activity"])
    # Polling loops.
    for s in activities:
        if s["type"] != "Until":
            continue
        inner = [x for x in activities if x["pipeline"] == s["pipeline"] and x["type"] == "Wait"]
        waits = inner[0] if inner else None
        if waits and waits.get("per_pipeline_run"):
            add("info", "polling-loop",
                f"{s['activity']} polls {waits['per_pipeline_run']:.0f} times per run (median), and waiting accounts for "
                f"{fmt_s(waits['per_pipeline_run'] * (waits['p50_s'] or 0))} of each run. Each poll is two activity "
                f"runs, which count towards orchestration.", pipeline=s["pipeline"], activity=s["activity"])
    # Retry loops that re-run a whole pipeline.
    recursive: dict[tuple, int] = {}
    for cid, (parent_run, act) in tracer.child_of.items():
        child = tracer.runs.get(cid)
        if not child:
            continue
        root = tracer.runs.get(tracer.root_of(cid))
        if root and root["pipeline"] == child["pipeline"] and root["run_id"] != cid:
            recursive[(act["pipeline"], act["name"], child["pipeline"])] = recursive.get(
                (act["pipeline"], act["name"], child["pipeline"]), 0) + 1
    for (pipe, name, child), n in recursive.items():
        add("info", "rerun-loop",
            f"{name} in {pipe} started {child} again {_plural(n, 'time')}, from inside a run of {child}. Each re-run "
            f"repeats every step of {child}, not only the one that failed.", pipeline=pipe, activity=name)
    # Pipelines a started trigger should have run, with no run in the window.
    if pmap and tracer.runs:
        t_min = min(r["start"] for r in tracer.runs.values())
        t_max = max((r["end"] or r["start"]) for r in tracer.runs.values())
        days = max((t_max - t_min).total_seconds() / 86400, 1)
        for tname, trig in (pmap.get("triggers") or {}).items():
            if trig.get("runtime_state") != "Started":
                continue
            exp = _expected_runs(trig, days)
            for tp in trig.get("pipelines", []):
                pipe = tp["pipeline"]
                if exp and exp >= 1 and pipe not in pipelines:
                    issue = _map_issue(pmap, pipe, None, {"missing-parameter", "unknown-parameter"})
                    add("error", "no-runs",
                        f"{pipe} has no runs in the log, though {tname} should have started it about "
                        f"{exp:.0f} times between {_day(t_min)} and {_day(t_max)}."
                        + (f" The map explains why: {issue['message']}." if issue else ""), pipeline=pipe, trigger=tname)
    order = {"error": 0, "warning": 1, "info": 2}
    out.sort(key=lambda i: order.get(i["severity"], 3))
    return out


# --------------------------------------------------------------------------- result

def build_trace(paths: list[Path], pmap: dict | None = None, pipelines_filter: list[str] | None = None) -> dict:
    runs = load_runs(paths)
    tracer = Tracer(runs, pmap)
    roots = tracer.roots()
    if pipelines_filter:
        roots = [r for r in roots if r["pipeline"] in pipelines_filter]
    traces = [tracer.trace(r) for r in roots]
    pipelines, activities, runtimes = build_stats(tracer, traces)
    insights = build_insights(tracer, traces, pipelines, activities)
    starts = [r["start"] for r in tracer.runs.values()]
    ends = [r["end"] or r["start"] for r in tracer.runs.values()]
    summary = {"from": min(starts).isoformat(), "to": max(ends).isoformat(),
               "pipeline_runs": len(tracer.runs), "activity_runs": sum(len(v) for v in tracer.by_run.values()),
               "root_runs": len(traces), "failed_root_runs": sum(1 for t in traces if t["status"] == "Failed"),
               "pipelines": len(pipelines), "mapped": bool(pmap),
               "factory": (pmap or {}).get("summary", {}).get("factory")}
    return {"tool": "adf-run-trace", "version": TOOL_VERSION, "summary": summary, "sources": runs["sources"],
            "insights": insights, "pipelines": pipelines, "activities": activities, "integration_runtimes": runtimes,
            "traces": traces, "_tracer": tracer}


def rounded(obj, digits: int = 3):
    """Round every float, so output does not change with how a Python version adds floats."""
    if isinstance(obj, float):
        return round(obj, digits)
    if isinstance(obj, dict):
        return {k: rounded(v, digits) for k, v in obj.items()}
    if isinstance(obj, list):
        return [rounded(v, digits) for v in obj]
    return obj


def public(result: dict) -> dict:
    return rounded({k: v for k, v in result.items() if not k.startswith("_")})


# --------------------------------------------------------------------------- Markdown

def _md(text) -> str:
    return str(text if text is not None else "").replace("|", "\\|").replace("\n", " ")


def pick_trace(result: dict, run_id: str | None = None) -> dict | None:
    traces = result["traces"]
    if run_id:
        for t in traces:
            if t["run_id"] == run_id or any(r.get("run_id") == run_id for r in t["rows"]):
                return t
        return None
    if not traces:
        return None
    ok = [t for t in traces if t["status"] == "Succeeded"] or traces
    return max(ok, key=lambda t: (t["activities"] > 3, t["duration"] or 0))


def text_waterfall(trace: dict, width: int = 48) -> str:
    total = max(trace["duration"] or 1, 1)
    lines = []
    for r in folded_rows(trace):
        name = r["name"] + (f" x{r['n']}" if r.get("n", 1) > 1 else "")
        label = ("  " * r["depth"] + name)[:36].ljust(36)
        if r["kind"] == "not_run":
            lines.append(f"{label} {'':{width}}  did not run")
            continue
        s = int((r["start"] or 0) / total * width)
        n = max(1, int(round((r["duration"] or 0) / total * width)))
        bar = (" " * s + ("#" if r.get("critical") else "=") * n)[:width].ljust(width)
        lines.append(f"{label} {bar}  {_dur_label(r)}{'  ' + r['status'] if r['status'] != 'Succeeded' else ''}")
    return "\n".join(lines)


def _dur_label(r: dict) -> str:
    if r.get("n", 1) > 1:
        return f"{r['n']} runs over {fmt_s(r['duration'])}, {fmt_s(r['busy'] / r['n'])} each"
    return fmt_s(r["duration"])


def render_markdown(result: dict) -> str:
    s = result["summary"]
    lines = [f"# Run traces: {s['factory'] or 'factory'}", "",
             f"Generated by [adf-run-trace]({REPO_URL}) {result['version']} from {s['pipeline_runs']} pipeline runs and "
             f"{s['activity_runs']} activity runs, {s['from'][:16].replace('T', ' ')} to {s['to'][:16].replace('T', ' ')} UTC. "
             f"{s['root_runs']} top-level runs, {s['failed_root_runs']} failed.", ""]
    lines += ["## What stands out", ""]
    for i in result["insights"]:
        lines.append(f"- **{i['severity']}** `{i['code']}`: {_md(i['message'])}")
    if not result["insights"]:
        lines.append("Nothing unusual.")
    lines += ["", "## Pipelines", "", "| Pipeline | Runs | Status | p50 | p95 | Started by |", "|---|---|---|---|---|---|"]
    for name, p in result["pipelines"].items():
        status = ", ".join(f"{v} {k.lower()}" for k, v in sorted(p["status"].items()))
        who = ", ".join(f"{k} ({v})" for k, v in sorted(p["started_by"].items(), key=lambda kv: -kv[1]))
        lines.append(f"| {_md(name)} | {p['runs']} | {status} | {fmt_s(p['p50_s'])} | {fmt_s(p['p95_s'])} | {_md(who)} |")
    lines += ["", "## Where the time goes", "",
              "Activities by total time across all runs, leaving out loops, branches and Execute Pipeline calls, "
              "which only wrap the activities they run.", "",
              "| Pipeline | Activity | Type | Runs | p50 | p95 | Queue p50 | Notes |", "|---|---|---|---|---|---|---|---|"]
    for a in [x for x in result["activities"] if x["type"] not in CONTAINERS and x["type"] != "ExecutePipeline"][:20]:
        notes = []
        if a.get("throughput_p50_kbps") is not None:
            notes.append(f"{fmt_bytes(a.get('data_read_p50'))} at {fmt_rate(a['throughput_p50_kbps'])}")
        if a.get("diu"):
            notes.append(f"{a['diu']:.0f} DIU")
        if a.get("bound") in ("source", "sink"):
            notes.append(f"{a['bound']}-bound")
        if a.get("startup_p50_s") is not None:
            notes.append(f"cluster start {fmt_s(a['startup_p50_s'])}")
        if a["status"].get("Failed"):
            notes.append(f"{a['status']['Failed']} failed")
        lines.append(f"| {_md(a['pipeline'])} | {_md(a['activity'])} | {type_label(a['type'])} | {a['runs']} | "
                     f"{fmt_s(a['p50_s'])} | {fmt_s(a['p95_s'])} | {fmt_s(a.get('queue_p50_s'))} | {_md('; '.join(notes))} |")
    if result["integration_runtimes"]:
        lines += ["", "## Integration runtime queues", "", "| Runtime | Activities | Queue p50 | Queue p95 |", "|---|---|---|---|"]
        for k, v in result["integration_runtimes"].items():
            lines.append(f"| {_md(k)} | {v['activities']} | {fmt_s(v['queue_p50_s'])} | {fmt_s(v['queue_p95_s'])} |")
    t = pick_trace(result)
    if t:
        lines += ["", f"## Waterfall: {t['pipeline']}, {t['start'][:16].replace('T', ' ')} UTC", "",
                  f"{fmt_s(t['duration'])}, {t['status'].lower()}, {t['runs']} pipeline runs and {t['activities']} activity "
                  "runs. `#` marks the critical path, and `x16` folds the iterations of a loop into one row.", "", "```",
                  text_waterfall(t), "```"]
    lines.append("")
    return "\n".join(lines)


# --------------------------------------------------------------------------- SVG

def _h(text) -> str:
    return html.escape("" if text is None else str(text), quote=True)


def _cat(t) -> str:
    return CATEGORY.get(t, "other")


def folded_rows(trace: dict) -> list[dict]:
    """Rows with the iterations of each ForEach and Until folded into one row per activity, spanning them all."""
    rows = []
    folded: dict[tuple, dict] = {}
    skip: set[int] = set()
    for i, r in enumerate(trace["rows"]):
        if r["parent"] in skip:
            skip.add(i)
            continue
        parent = trace["rows"][r["parent"]] if r["parent"] is not None else None
        if r["kind"] == "activity" and parent and parent["type"] in ("ForEach", "Until"):
            key = (r["parent"], r["name"])
            if key in folded:
                f = folded[key]
                f["n"] += 1
                f["busy"] += r["duration"] or 0
                end = max(f["start"] + f["duration"], r["start"] + (r["duration"] or 0))
                f["start"] = min(f["start"], r["start"])
                f["duration"] = end - f["start"]
                f["critical"] = f.get("critical") or r.get("critical")
                if r["status"] == "Failed":
                    f["status"] = "Failed"
                skip.add(i)
                continue
            folded[key] = dict(r, n=1, duration=r["duration"] or 0, busy=r["duration"] or 0)
            rows.append(folded[key])
            continue
        rows.append(r)
    return rows


def render_svg(trace: dict, title: str | None = None) -> str:
    """One trace as a waterfall picture: a row per pipeline and activity run, loop iterations folded."""
    rows = folded_rows(trace)
    label_w, bar_w, row_h, top = 300, 640, 22, 84
    total = max(trace["duration"] or 1, 1)
    h = top + row_h * len(rows) + 46
    w = label_w + bar_w + 120
    scale = bar_w / total
    step = next(s for s in (5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200) if total / s <= 10)
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" '
             f'font-family="system-ui,-apple-system,Segoe UI,Roboto,sans-serif" role="img" '
             f'aria-label="{_h(title or trace["pipeline"])}">',
             f'<rect width="{w}" height="{h}" fill="#fff"/>',
             f'<text x="16" y="26" font-size="16" font-weight="700" fill="#1b2533">{_h(title or trace["pipeline"])}</text>',
             f'<text x="16" y="46" font-size="12" fill="#5b6b82">{_h(trace["start"][:16].replace("T", " "))} UTC \u00b7 '
             f'{_h(fmt_s(trace["duration"]))} \u00b7 {_h(trace["status"])} \u00b7 {trace["runs"]} pipeline runs, '
             f'{trace["activities"]} activity runs \u00b7 bold outline: critical path; light part of a bar: queue or cluster start</text>']
    t = 0
    while t <= total:
        x = label_w + t * scale
        parts.append(f'<line x1="{x:.1f}" y1="{top - 6}" x2="{x:.1f}" y2="{h - 40}" stroke="#eef1f5"/>'
                     f'<text x="{x:.1f}" y="{top - 9}" font-size="10" fill="#8a97a8" text-anchor="middle">{_h(fmt_s(t))}</text>')
        t += step
    for i, r in enumerate(rows):
        y = top + i * row_h
        if i % 2:
            parts.append(f'<rect x="0" y="{y}" width="{w}" height="{row_h}" fill="#f7f9fc"/>')
        name = r["name"] + (f" \u00d7{r['n']}" if r.get("n", 1) > 1 else "")
        weight = "700" if r["kind"] == "pipeline" else "400"
        color = "#8a97a8" if r["kind"] == "not_run" else "#1b2533"
        parts.append(f'<text x="{12 + r["depth"] * 14}" y="{y + 15}" font-size="12" font-weight="{weight}" '
                     f'fill="{color}">{_h(name[:40])}</text>')
        if r["kind"] == "not_run":
            parts.append(f'<text x="{label_w + 4}" y="{y + 15}" font-size="11" fill="#8a97a8">did not run</text>')
            continue
        x = label_w + (r["start"] or 0) * scale
        bw = max((r["duration"] or 0) * scale, 1.5)
        col = "#c62828" if r["status"] == "Failed" else CAT_COLOR[_cat(r["type"])]
        stroke = ' stroke="#1b2533" stroke-width="1.6"' if r.get("critical") else ""
        parts.append(f'<rect x="{x:.1f}" y="{y + 4}" width="{bw:.1f}" height="{row_h - 8}" rx="2" fill="{col}"{stroke}/>')
        pre = (r.get("metrics") or {}).get("queue_s") or (r.get("metrics") or {}).get("startup_s")
        if pre and r.get("n", 1) == 1:
            parts.append(f'<rect x="{x:.1f}" y="{y + 4}" width="{min(pre * scale, bw):.1f}" height="{row_h - 8}" rx="2" '
                         f'fill="#fff" fill-opacity="0.55"/>')
        parts.append(f'<text x="{x + bw + 5:.1f}" y="{y + 15}" font-size="11" fill="#5b6b82">{_h(_dur_label(r))}</text>')
    ly = h - 22
    lx = 16
    for cat in ("pipeline", "call", "move", "flow", "sql", "control", "wait"):
        parts.append(f'<rect x="{lx}" y="{ly - 9}" width="11" height="11" rx="2" fill="{CAT_COLOR[cat]}"/>'
                     f'<text x="{lx + 15}" y="{ly}" font-size="11" fill="#5b6b82">{_h("pipeline run" if cat == "pipeline" else CAT_LABEL[cat])}</text>')
        lx += 30 + 6.4 * len("pipeline run" if cat == "pipeline" else CAT_LABEL[cat])
    parts.append(f'<rect x="{lx}" y="{ly - 9}" width="11" height="11" rx="2" fill="#c62828"/>'
                 f'<text x="{lx + 15}" y="{ly}" font-size="11" fill="#5b6b82">failed</text>')
    parts.append("</svg>")
    return "\n".join(parts) + "\n"


# --------------------------------------------------------------------------- HTML

def _safe_url(url: str) -> bool:
    u = (url or "").strip()
    if re.match(r"(?i)^[a-z][a-z0-9+.-]*:", u):
        return bool(re.match(r"(?i)^https?://", u))
    return bool(u)


def embed_json(obj) -> str:
    return (json.dumps(obj, separators=(",", ":"), default=str)
            .replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026"))


def page_style() -> str:
    sys.path.insert(0, str(MAPPER))
    try:
        import adf_graph  # noqa: E402
        base = adf_graph.HTML_STYLE
    except ImportError:
        base = ""
    return base + PAGE_STYLE


PAGE_STYLE = """
.wrap{max-width:1500px;margin:0 auto;padding:14px 18px}
.insights{list-style:none;padding:0;margin:8px 0 14px}
.insights li{padding:7px 10px;border-radius:6px;margin-bottom:6px;background:#fff;border-left:4px solid #8aa0bd;font-size:13.5px}
.insights li.error{border-color:#c62828;background:#fff4f4}
.insights li.warning{border-color:#d98200;background:#fff8ec}
.insights li .sev{font-size:11px;text-transform:uppercase;font-weight:700;margin-right:6px;color:#5b6b82}
.insights li.error .sev{color:#c62828}.insights li.warning .sev{color:#a86500}
.grid{display:grid;grid-template-columns:250px 1fr 380px;gap:12px;align-items:start}
.box{background:#fff;border:1px solid #d8dee8;border-radius:8px;padding:10px}
#runs{max-height:calc(100vh - 120px);overflow:auto;position:sticky;top:10px}
#runs h3{font-size:13px;margin:10px 0 4px;color:#37474f}
#runs button{display:flex;justify-content:space-between;width:100%;border:1px solid transparent;background:none;text-align:left;
  padding:3px 6px;border-radius:5px;cursor:pointer;font:12.5px system-ui,sans-serif;color:#1b2533}
#runs button:hover{background:#eef3fb}#runs button.on{background:#1b2533;color:#fff}
#runs button .st{font-size:11px;border-radius:3px;padding:0 4px;color:#fff;background:#2e7d32}
#runs button .st.Failed{background:#c62828}#runs button .st.Unknown{background:#757575}
#wf .head{display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap;margin-bottom:6px}
#wf .head h2{font-size:16px;margin:0}
.axis{position:relative;height:18px;margin-left:var(--lw);border-bottom:1px solid #d8dee8;font-size:10.5px;color:#8a97a8}
.axis span{position:absolute;transform:translateX(-50%)}
.row{display:flex;align-items:center;height:22px;font-size:12.5px;cursor:pointer;border-radius:3px}
.row:nth-child(even){background:#f7f9fc}.row:hover{background:#eef3fb}.row.sel{background:#fff3cd}
.row .lab{width:var(--lw);flex:none;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;padding-right:6px}
.row .lab .tw{display:inline-block;width:14px;color:#5b6b82}
.row.pipe .lab{font-weight:700}.row.notrun .lab{color:#8a97a8;font-style:italic}
.row .track{position:relative;flex:1;height:100%}
.row .bar{position:absolute;top:5px;height:12px;border-radius:2px;min-width:2px}
.row .bar.crit{outline:2px solid #1b2533;outline-offset:0}
.row .bar .pre{position:absolute;left:0;top:0;bottom:0;background:rgba(255,255,255,.55)}
.row .dur{position:absolute;top:3px;font-size:11px;color:#5b6b82;white-space:nowrap}
#detail h2{font-size:16px;margin:0 0 4px;overflow-wrap:anywhere}
#detail dl{display:grid;grid-template-columns:auto 1fr;gap:3px 10px;font-size:12.5px;margin:8px 0}
#detail dt{color:#5b6b82}#detail dd{margin:0;overflow-wrap:anywhere}
.errmsg{color:#c62828}
.tabs{display:flex;gap:6px;margin:10px 0 6px}.tabs button{border:1px solid #c9d3e0;background:#fff;border-radius:6px;padding:3px 10px;cursor:pointer}
.tabs button.on{background:#1b2533;color:#fff}
@media (max-width:1100px){.grid{grid-template-columns:1fr}#runs{position:static;max-height:260px}}
"""

PAGE_SCRIPT = r"""
(function(){
  var D=JSON.parse(document.getElementById('data').textContent);
  var list=document.getElementById('runs'), wf=document.getElementById('wf'), det=document.getElementById('detail');
  var cat=D.categories, colors=D.colors, mapUrl=D.map_url;
  function el(tag,cls,text){var e=document.createElement(tag);if(cls)e.className=cls;if(text!=null)e.textContent=text;return e;}
  function fmt(s){if(s==null)return '-';if(s<1)return Math.round(s*1000)+' ms';if(s<10)return s.toFixed(1)+' s';if(s<60)return Math.round(s)+' s';
    var m=Math.floor(Math.round(s)/60),x=Math.round(s)%60;if(m<60)return m+'m '+(x<10?'0':'')+x+'s';var h=Math.floor(m/60);m=m%60;return h+'h '+(m<10?'0':'')+m+'m';}
  function bytes(n){if(n==null)return '-';var u=['B','KB','MB','GB','TB'],i=0;while(n>=1024&&i<4){n/=1024;i++;}return i?n.toFixed(1)+' '+u[i]:n+' B';}
  function rate(k){if(k==null)return '-';return k>=1024?(k/1024).toFixed(2)+' MB/s':Math.round(k)+' KB/s';}
  function when(iso){return iso.slice(0,16).replace('T',' ')+' UTC';}
  var groups={},size={};D.traces.forEach(function(t,i){(groups[t.pipeline]=groups[t.pipeline]||[]).push(i);size[t.pipeline]=Math.max(size[t.pipeline]||0,t.activities);});
  Object.keys(groups).sort(function(a,b){return size[b]-size[a]||(a<b?-1:1);}).forEach(function(p){
    list.appendChild(el('h3',null,p));
    groups[p].slice().reverse().forEach(function(i){var t=D.traces[i];
      var b=el('button');b.type='button';b.setAttribute('data-i',i);b.id='r-'+t.run_id;
      b.appendChild(el('span',null,t.start.slice(5,16).replace('T',' ')+'  '+fmt(t.duration)));
      b.appendChild(el('span','st '+t.status,t.status==='Succeeded'?'ok':t.status));
      b.addEventListener('click',function(){show(i,true);});list.appendChild(b);});
  });
  var collapsed={}, current=-1;
  function add(dl,k,v){if(v==null||v==='')return;dl.appendChild(el('dt',null,k));var d=el('dd');if(v instanceof Node)d.appendChild(v);else d.textContent=v;dl.appendChild(d);}
  function detail(t,r){
    det.textContent='';det.appendChild(el('h2',null,r.name));
    det.appendChild(el('div','muted',(r.kind==='pipeline'?'Pipeline run':r.kind==='not_run'?'Did not run':D.labels[r.type]||r.type)+(r.kind!=='pipeline'?' in '+r.pipeline:'')));
    var dl=el('dl');det.appendChild(dl);
    if(r.kind==='not_run'){
      if(r.unmet&&r.unmet.length){r.unmet.forEach(function(u){add(dl,'Needs',u.activity+' to be '+u.needed.join(' or ')+', but it '+(u.was==='Skipped'?'did not run':u.was.toLowerCase()));});}
      else add(dl,'Why','Its dependencies were met, but the log has no run for it.');
      return;}
    add(dl,'Status',r.status);add(dl,'Starts at','+'+fmt(r.start));add(dl,'Duration',fmt(r.duration));
    if(r.critical)add(dl,'Critical path','yes: it decided when its run finished');
    var m=r.metrics||{};
    add(dl,'Runtime',m.integration_runtime);add(dl,'Queue',m.queue_s!=null?fmt(m.queue_s):null);
    add(dl,'Cluster start',m.startup_s!=null?fmt(m.startup_s):null);
    if(m.cores)add(dl,'Cluster',m.cores+' cores, '+(m.compute_type||''));
    if(m.data_read!=null)add(dl,'Data read',bytes(m.data_read));
    if(m.rows!=null)add(dl,'Rows',String(m.rows));
    if(m.throughput_kbps!=null)add(dl,'Throughput',rate(m.throughput_kbps));
    if(m.diu!=null)add(dl,'DIU used',String(m.diu));
    if(m.read_s!=null)add(dl,'Reading / writing',fmt(m.read_s)+' / '+fmt(m.write_s)+(m.bound&&m.bound!=='balanced'?' ('+m.bound+'-bound)':''));
    if(m.billing)m.billing.forEach(function(b){add(dl,'Billed',b.quantity+' '+b.unit+' ('+b.meter+')');});
    if(m.wait_on_completion===false)add(dl,'Waits for child','no');
    if(r.kind==='pipeline'){add(dl,'Run ID',r.run_id);
      if(r.invoked_by)add(dl,'Started by',(r.invoked_by.name||'')+(r.invoked_by.type?' ('+r.invoked_by.type+')':''));
      var ps=Object.keys(r.parameters||{});if(ps.length)add(dl,'Parameters',ps.map(function(k){return k+' = '+r.parameters[k];}).join(', '));
      if(r.message)add(dl,'Message',r.message);
      if(mapUrl){var a=el('a',null,'Open '+r.pipeline+' in the pipeline map');a.href=mapUrl+'#'+encodeURIComponent(r.pipeline);det.appendChild(a);}}
    if(r.error&&r.error.message){var e=el('p','errmsg');e.textContent=(r.error.code?r.error.code+': ':'')+r.error.message;det.appendChild(e);}
  }
  var folded={};
  function show(i,push){
    current=i;var t=D.traces[i];
    if(!folded[i]){folded[i]=true;t.rows.forEach(function(r,j){if(r.type==='ForEach'||r.type==='Until'){
      var n=t.rows.filter(function(c){return c.parent===j;}).length;if(n>6)collapsed[i+':'+j]=true;}});}
    list.querySelectorAll('button').forEach(function(b){b.classList.toggle('on',+b.getAttribute('data-i')===i);});
    wf.textContent='';var head=el('div','head');head.appendChild(el('h2',null,t.pipeline+' \u00b7 '+when(t.start)));
    head.appendChild(el('span','muted',fmt(t.duration)+' \u00b7 '+t.status+' \u00b7 '+t.runs+' pipeline runs, '+t.activities+' activity runs'+(t.trigger?' \u00b7 '+t.trigger:'')));
    wf.appendChild(head);
    var total=Math.max(t.duration||1,1), axis=el('div','axis'), step=[5,10,15,30,60,120,300,600,900,1800,3600,7200].filter(function(s){return total/s<=10;})[0]||7200;
    for(var x=0;x<=total;x+=step){var s=el('span',null,fmt(x));s.style.left=(x/total*100)+'%';axis.appendChild(s);}
    wf.appendChild(axis);
    var hidden={};
    t.rows.forEach(function(r,j){
      var p=r.parent;if(p!=null&&(hidden[p]||collapsed[i+':'+p])){hidden[j]=true;return;}
      var row=el('div','row'+(r.kind==='pipeline'?' pipe':'')+(r.kind==='not_run'?' notrun':''));
      var lab=el('div','lab');lab.style.paddingLeft=(r.depth*14)+'px';
      var hasKids=t.rows.some(function(c){return c.parent===j;});
      var tw=el('span','tw',hasKids?(collapsed[i+':'+j]?'\u25b8':'\u25be'):'');
      if(hasKids){tw.addEventListener('click',function(ev){ev.stopPropagation();collapsed[i+':'+j]=!collapsed[i+':'+j];show(i,false);});}
      lab.appendChild(tw);lab.appendChild(document.createTextNode(r.name));lab.title=r.name;row.appendChild(lab);
      var tr=el('div','track');row.appendChild(tr);
      if(r.kind==='not_run'){var n=el('span','dur','did not run');n.style.left='4px';tr.appendChild(n);}
      else{var b=el('div','bar'+(r.critical?' crit':''));b.style.left=((r.start||0)/total*100)+'%';
        b.style.width=Math.max((r.duration||0)/total*100,0.2)+'%';b.style.background=r.status==='Failed'?'#c62828':colors[cat[r.type]||'other'];
        var m=r.metrics||{},pre=m.queue_s||m.startup_s;if(pre&&r.duration){var q=el('div','pre');q.style.width=Math.min(pre/r.duration*100,100)+'%';b.appendChild(q);}
        tr.appendChild(b);var d=el('span','dur',fmt(r.duration)+(r.status!=='Succeeded'?' '+r.status:''));
        d.style.left='calc('+(((r.start||0)+(r.duration||0))/total*100)+'% + 4px)';if(((r.start||0)+(r.duration||0))/total>0.85){d.style.left='auto';d.style.right='calc('+(100-((r.start||0)/total*100))+'% + 4px)';}
        tr.appendChild(d);}
      row.addEventListener('click',function(){wf.querySelectorAll('.row.sel').forEach(function(x){x.classList.remove('sel');});row.classList.add('sel');detail(t,r);});
      wf.appendChild(row);
    });
    detail(t,t.rows[0]);
    if(push)history.replaceState(null,'','#'+t.run_id);
  }
  function fromHash(){var h=decodeURIComponent(location.hash.slice(1)),i=D.pick;
    D.traces.forEach(function(t,k){if(t.run_id===h)i=k;});show(i,false);}
  window.addEventListener('hashchange',fromHash);fromHash();
})();
"""


def _trace_for_page(t: dict) -> dict:
    keep = ("kind", "name", "type", "pipeline", "run_id", "start", "duration", "status", "depth", "parent", "critical",
            "metrics", "error", "unmet", "message", "parameters", "invoked_by")
    return dict({k: t[k] for k in ("run_id", "pipeline", "start", "duration", "status", "trigger", "runs", "activities")},
                rows=[{k: r[k] for k in keep if k in r} for r in t["rows"]])


def render_html(result: dict, title: str = "Run traces", links: list | None = None, map_url: str | None = None) -> str:
    s = result["summary"]
    pick = result["traces"].index(pick_trace(result)) if result["traces"] else 0
    data = {"traces": rounded([_trace_for_page(t) for t in result["traces"]]), "pick": pick, "categories": CATEGORY,
            "colors": CAT_COLOR, "labels": TYPE_LABEL, "map_url": map_url if map_url and _safe_url(map_url) else None}
    stats = [(s["root_runs"], "top-level runs", ""), (s["pipeline_runs"], "pipeline runs", ""),
             (s["activity_runs"], "activity runs", ""), (s["failed_root_runs"], "failed", "err" if s["failed_root_runs"] else ""),
             (sum(1 for i in result["insights"] if i["severity"] != "info"), "findings", "warn")]
    stat_html = "".join(f'<span class="stat {c}"><b>{n}</b> {_h(w)}</span>' for n, w, c in stats)
    head_links = "".join(f' \u00b7 <a href="{_h(u)}">{_h(lbl)}</a>' for lbl, u in (links or []) if _safe_url(u))
    if map_url and _safe_url(map_url):
        head_links = f' \u00b7 <a href="{_h(map_url)}">Pipeline map</a>' + head_links
    ins = "".join(f'<li class="{_h(i["severity"])}"><span class="sev">{_h(i["severity"])}</span>{_h(i["message"])}</li>'
                  for i in result["insights"]) or "<li>Nothing unusual.</li>"
    prow = "".join(f"<tr><td>{_h(n)}</td><td>{p['runs']}</td><td>{_h(', '.join(f'{v} {k.lower()}' for k, v in sorted(p['status'].items())))}</td>"
                   f"<td>{_h(fmt_s(p['p50_s']))}</td><td>{_h(fmt_s(p['p95_s']))}</td></tr>"
                   for n, p in result["pipelines"].items())
    legend = "".join(f'<span class="key"><i style="background:{CAT_COLOR[c]}"></i>{_h("pipeline run" if c == "pipeline" else CAT_LABEL[c])}</span>'
                     for c in ("pipeline", "call", "move", "flow", "sql", "control", "wait"))
    legend += ('<span class="key"><i style="background:#c62828"></i>failed</span>'
               '<span class="key"><i style="outline:2px solid #1b2533;background:#fff"></i>critical path</span>'
               '<span class="key"><i style="background:#90a4ae"></i>light part: queue or cluster start</span>')
    return ("<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n"
            "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n"
            f"<title>{_h(title)}</title>\n<style>{page_style()}</style>\n</head>\n<body>\n"
            f"<header><h1>{_h(title)}</h1><p>Generated by <a href=\"{REPO_URL}\">adf-run-trace</a> {_h(result['version'])} from "
            f"{_h(s['from'][:10])} to {_h(s['to'][:10])}.{head_links}</p><div class=\"stats\">{stat_html}</div></header>\n"
            f"<div class=\"wrap\"><h2 style=\"font-size:16px;margin:6px 0\">What stands out</h2><ul class=\"insights\">{ins}</ul>"
            f"<details><summary>Pipelines</summary><table><tr><th>Pipeline</th><th>Runs</th><th>Status</th><th>p50</th><th>p95</th></tr>{prow}</table></details>"
            f"<div class=\"legend\">{legend}</div>"
            "<div class=\"grid\" style=\"--lw:260px\"><nav class=\"box\" id=\"runs\" aria-label=\"Runs\"></nav>"
            "<div class=\"box\" id=\"wf\" style=\"--lw:260px\"></div><aside class=\"box\" id=\"detail\"></aside></div>"
            "<p class=\"hint\">Click a run on the left, then any row for its details. \u25be folds a loop or a child pipeline. "
            "Times are offsets from the start of the top-level run.</p></div>\n"
            f"<script type=\"application/json\" id=\"data\">{embed_json(data)}</script>\n"
            f"<script>{PAGE_SCRIPT}</script>\n</body>\n</html>\n")


# --------------------------------------------------------------------------- CLI

def write_outputs(result: dict, out: Path, title: str, links: list, map_url: str | None, trace_id: str | None) -> list[Path]:
    out.mkdir(parents=True, exist_ok=True)
    written = []
    files = {"run-trace.json": json.dumps(public(result), indent=2, default=str) + "\n",
             "run-trace.md": render_markdown(result),
             "run-trace.html": render_html(result, title, links, map_url)}
    t = pick_trace(result, trace_id)
    if t:
        files["run-trace.svg"] = render_svg(t, f"{t['pipeline']}: one run, traced")
    for name, text in files.items():
        (out / name).write_text(text, encoding="utf-8")
        written.append(out / name)
    return written


def _links(items):
    out = []
    for item in items:
        label, _, url = item.partition("=")
        if label and url:
            out.append((label, url))
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Trace Azure Data Factory and Synapse pipeline runs.")
    ap.add_argument("paths", nargs="+", type=Path, help="pipeline-run and activity-run exports (JSON or CSV), or folders")
    ap.add_argument("--map", type=Path, help="pipeline-map.json from adf-pipeline-mapper")
    ap.add_argument("--factory", type=Path, action="append", help="map this factory folder or ARM export on the fly")
    ap.add_argument("--pipeline", action="append", help="only trace runs of this top-level pipeline (repeatable)")
    ap.add_argument("--out", type=Path, help="write run-trace.json/.md/.svg/.html here")
    ap.add_argument("--format", choices=["json", "md", "svg", "html"], default="json")
    ap.add_argument("--trace", help="run ID to draw in the SVG (default: the slowest successful run)")
    ap.add_argument("--title", default=None)
    ap.add_argument("--map-url", help="link the page to the interactive pipeline map at this URL")
    ap.add_argument("--link", action="append", default=[], metavar="LABEL=URL")
    args = ap.parse_args(argv)
    try:
        pmap = load_map(args.map, args.factory)
        result = build_trace(args.paths, pmap, args.pipeline)
    except TraceError as exc:
        print(f"run_trace: {exc}", file=sys.stderr)
        return 2
    title = args.title or f"Run traces: {result['summary']['factory'] or 'factory'}"
    links = _links(args.link)
    if args.out:
        written = write_outputs(result, args.out, title, links, args.map_url, args.trace)
        s = result["summary"]
        print(f"Traced {s['root_runs']} top-level runs ({s['pipeline_runs']} pipeline runs, {s['activity_runs']} activity "
              f"runs): {len(result['insights'])} findings. Wrote {len(written)} files to {args.out}.", file=sys.stderr)
    elif args.format == "json":
        print(json.dumps(public(result), indent=2, default=str))
    elif args.format == "md":
        print(render_markdown(result), end="")
    elif args.format == "svg":
        t = pick_trace(result, args.trace)
        if not t:
            print("No such run", file=sys.stderr)
            return 2
        print(render_svg(t), end="")
    else:
        print(render_html(result, title, links, args.map_url), end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
