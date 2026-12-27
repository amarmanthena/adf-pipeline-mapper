#!/usr/bin/env python3
"""Estimate what Azure Data Factory and Synapse pipelines cost to run, from their run history, and point out
what is oversized.

Every activity run is turned into billable usage on Data Factory's meters (orchestration runs, DIU-hours of
data movement, pipeline and external activity hours, data flow vCore-hours), taken from the billing figures ADF
writes into each activity's output where they exist. Usage per top-level run is projected to a month from the
trigger schedules in the pipeline map, then priced. Prices are illustrative sample rates with a date, never a
quote: pass --rates with your own.

Standard library only:

    python cost_estimate.py runs/ --map map/pipeline-map.json --out cost/
"""
from __future__ import annotations

import argparse
import html
import json
import math
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "adf-run-trace" / "scripts"))
import run_trace as rt  # noqa: E402

TOOL_VERSION = rt.TOOL_VERSION
REPO_URL = rt.REPO_URL

# Illustrative sample rates in USD, rounded from published pay-as-you-go list prices for Data Factory in a US
# region. They are here so the sample has numbers to show. They are not a quote and they will go out of date.
SAMPLE_RATES = {
    "as_of": "2026-12-27",
    "currency": "USD",
    "label": "Illustrative sample rates",
    "rates": {
        "orch_azure": 1.00, "orch_shir": 1.50,
        "move_azure": 0.25, "move_shir": 0.10,
        "pipe_azure": 0.005, "pipe_shir": 0.002,
        "ext_azure": 0.00025, "ext_shir": 0.0001,
        "df_general": 0.274, "df_memory": 0.343,
    },
}
METERS = {
    "orch_azure": ("Orchestration, Azure runtime", "1,000 activity runs"),
    "orch_shir": ("Orchestration, self-hosted runtime", "1,000 activity runs"),
    "move_azure": ("Data movement, Azure runtime", "DIU-hours"),
    "move_shir": ("Data movement, self-hosted runtime", "hours"),
    "pipe_azure": ("Pipeline activities, Azure runtime", "hours"),
    "pipe_shir": ("Pipeline activities, self-hosted runtime", "hours"),
    "ext_azure": ("External activities, Azure runtime", "hours"),
    "ext_shir": ("External activities, self-hosted runtime", "hours"),
    "df_general": ("Data flow, general purpose", "vCore-hours"),
    "df_memory": ("Data flow, memory optimized", "vCore-hours"),
}
GROUP = {"orch_azure": "orchestration", "orch_shir": "orchestration", "move_azure": "data movement",
         "move_shir": "data movement", "pipe_azure": "activities", "pipe_shir": "activities", "ext_azure": "activities",
         "ext_shir": "activities", "df_general": "data flow", "df_memory": "data flow"}
GROUP_COLOR = {"data flow": "#00838f", "data movement": "#1565c0", "activities": "#ef6c00", "orchestration": "#6a1b9a"}
PIPELINE_ACTIVITIES = {"Lookup", "GetMetadata", "Delete", "Validation"}
EXTERNAL_ACTIVITIES = {"SqlServerStoredProcedure", "SqlPoolStoredProcedure", "Script", "WebActivity", "WebHook",
                       "AzureFunctionActivity", "DatabricksNotebook", "DatabricksSparkJar", "DatabricksSparkPython",
                       "HDInsightHive", "HDInsightSpark", "HDInsightPig", "HDInsightMapReduce", "HDInsightStreaming",
                       "AzureMLExecutePipeline", "AzureMLBatchExecution", "Custom", "SynapseNotebook",
                       "SparkJob", "AzureDataExplorerCommand"}
SMALL_DATA = 100 * 1048576
DF_SMALL_ROWS = 1_000_000


class CostError(Exception):
    pass


def minutes_up(seconds) -> float:
    return math.ceil(max(seconds or 0, 1) / 60)


def add_usage(into: dict, usage: dict, factor: float = 1.0) -> dict:
    for k, v in usage.items():
        into[k] = into.get(k, 0.0) + v * factor
    return into


def price(usage: dict, rates: dict) -> float:
    return sum(v * rates.get(k, 0.0) for k, v in usage.items())


def load_rates(path: Path | None) -> dict:
    rates = json.loads(json.dumps(SAMPLE_RATES))
    if not path:
        return rates
    try:
        given = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise CostError(f"could not read rates from {path}: {exc}") from exc
    for k, v in (given.get("rates") or given).items():
        if k in METERS and isinstance(v, (int, float)):
            rates["rates"][k] = float(v)
    rates["as_of"] = given.get("as_of", "your rates")
    rates["currency"] = given.get("currency", rates["currency"])
    rates["label"] = given.get("label", "Rates from " + path.name)
    return rates


# --------------------------------------------------------------------------- usage per activity run

def _bill_key(item: dict, self_hosted: bool) -> str | None:
    kind = str(item.get("activity_type") or "").lower()
    meter = str(item.get("meter") or "").lower()
    shir = "selfhosted" in meter or (meter not in ("azureir",) and self_hosted and "ir" in meter)
    if kind == "datamovement":
        return "move_shir" if shir else "move_azure"
    if kind == "pipelineactivity":
        return "pipe_shir" if shir else "pipe_azure"
    if kind == "externalactivity":
        return "ext_shir" if shir else "ext_azure"
    if kind == "executedataflow" or "coreHour".lower() in str(item.get("unit") or "").lower():
        return "df_memory" if "memory" in meter else "df_general"
    return None


def usage_of(a: dict, compute: dict | None = None) -> tuple[dict, str]:
    """Billable usage of one activity run, and whether it came from ADF's own billing figures or was estimated."""
    m = a.get("metrics") or {}
    shir = bool(m.get("self_hosted"))
    usage = {("orch_shir" if shir else "orch_azure"): 1 / 1000}
    items = m.get("billing") or []
    known = [(it, _bill_key(it, shir)) for it in items]
    if items and all(k for _, k in known):
        for it, key in known:
            add_usage(usage, {key: it["quantity"]})
        return usage, "billed"
    dur = a.get("duration_s") or 0
    t = a.get("type")
    if t == "Copy":
        if shir:
            usage["move_shir"] = minutes_up(dur) / 60
        else:
            usage["move_azure"] = (m.get("diu") or 4) * minutes_up(m.get("copy_s") or dur) / 60
    elif t == "ExecuteDataFlow":
        cores = m.get("cores") or (compute or {}).get("core_count") or 8
        ctype = m.get("compute_type") or (compute or {}).get("compute_type") or "General"
        usage["df_memory" if "memory" in str(ctype).lower() else "df_general"] = cores * minutes_up(dur) / 60
    elif t in PIPELINE_ACTIVITIES:
        usage["pipe_shir" if shir else "pipe_azure"] = minutes_up(dur) / 60
    elif t in EXTERNAL_ACTIVITIES:
        usage["ext_shir" if shir else "ext_azure"] = minutes_up(dur) / 60
    return usage, "estimated"


# --------------------------------------------------------------------------- roll-up

def _group_rate(starts: list, window_days: float) -> float:
    """Observed runs per day for one schedule: runs over their own span, plus one typical gap."""
    if len(starts) < 2:
        return len(starts) / max(window_days, 1)
    starts = sorted(starts)
    gaps = [(b - a).total_seconds() for a, b in zip(starts, starts[1:])]
    span = (starts[-1] - starts[0]).total_seconds() + (rt.percentile(gaps, .5) or 0)
    return len(starts) / max(span / 86400, 1 / 24)


def build_estimate(paths: list[Path], pmap: dict | None = None, rates: dict | None = None, days: int = 30) -> dict:
    rates = rates or load_rates(None)
    runs = rt.load_runs(paths)
    tracer = rt.Tracer(runs, pmap)
    roots = tracer.roots()
    if not roots:
        raise CostError("no top-level pipeline runs found")
    window_days = max((max((r["end"] or r["start"]) for r in tracer.runs.values())
                       - min(r["start"] for r in tracer.runs.values())).total_seconds() / 86400, 1)
    triggers = (pmap or {}).get("triggers") or {}

    def compute_of(pipeline, name):
        d = rt.map_activities(pmap, pipeline).get(name) or {}
        return d.get("compute")

    # Usage of every activity run, and which top-level run it belongs to.
    acts = []
    sources = {"billed": 0, "estimated": 0}
    for a in tracer.by_run_flat():
        u, src = usage_of(a, compute_of(a["pipeline"], a["name"]))
        sources[src] += 1
        acts.append((a, u, tracer.root_of(a["run_id"])))
    root_usage: dict[str, dict] = {r["run_id"]: {} for r in roots}
    for r in roots:
        if r["invoked_by"].get("type") and r["invoked_by"]["type"] != "Manual":
            add_usage(root_usage[r["run_id"]], {"orch_azure": 1 / 1000})  # the trigger run itself
    for a, u, root in acts:
        if root in root_usage:
            add_usage(root_usage[root], u)

    # Group top-level runs by pipeline and what starts them, and project each group to a month.
    groups: dict[tuple, dict] = {}
    for r in roots:
        key = (r["pipeline"], r["invoked_by"].get("name") or "manual")
        g = groups.setdefault(key, {"pipeline": r["pipeline"], "started_by": key[1],
                                    "trigger_type": r["invoked_by"].get("type"), "runs": [], "failed": 0})
        g["runs"].append(r)
        g["failed"] += r["status"] == "Failed"
    pipelines = []
    group_of_root = {}
    for key, g in groups.items():
        trig = triggers.get(g["started_by"])
        per_month, basis = None, "observed"
        if trig:
            if trig.get("runtime_state") != "Started":
                per_month, basis = 0.0, f"trigger {g['started_by']} is stopped"
            else:
                exp = rt._expected_runs(trig, days)
                if exp is not None:
                    per_month, basis = exp, f"{g['started_by']} schedule"
        if per_month is None:
            per_month = _group_rate([r["start"] for r in g["runs"]], window_days) * days
            basis = f"{len(g['runs'])} observed {'run' if len(g['runs']) == 1 else 'runs'}, projected"
        per_run: dict = {}
        for r in g["runs"]:
            add_usage(per_run, root_usage[r["run_id"]], 1 / len(g["runs"]))
            group_of_root[r["run_id"]] = key
        monthly = add_usage({}, per_run, per_month)
        failed_usage: dict = {}
        for r in g["runs"]:
            if r["status"] == "Failed":
                add_usage(failed_usage, root_usage[r["run_id"]])
        pipelines.append({"pipeline": g["pipeline"], "started_by": g["started_by"], "trigger_type": g["trigger_type"],
                          "observed_runs": len(g["runs"]), "failed_runs": g["failed"], "runs_per_month": per_month,
                          "basis": basis, "per_run_usage": per_run, "monthly_usage": monthly,
                          "failed_usage": failed_usage})
    factor = {key: next(p for p in pipelines if (p["pipeline"], p["started_by"]) == key)["runs_per_month"] / len(g["runs"])
              for key, g in groups.items()}

    # Monthly usage per activity, through the group its top-level run belongs to.
    act_rows: dict[tuple, dict] = {}
    for a, u, root in acts:
        key = group_of_root.get(root)
        if key is None:
            continue
        row = act_rows.setdefault((a["pipeline"], a["name"]), {
            "pipeline": a["pipeline"], "activity": a["name"], "type": a["type"], "runs": 0, "monthly_usage": {},
            "integration_runtime": (a.get("metrics") or {}).get("integration_runtime")})
        row["runs"] += 1
        add_usage(row["monthly_usage"], u, factor[key])
    activities = sorted(act_rows.values(), key=lambda r: -price(r["monthly_usage"], rates["rates"]))

    findings = build_findings(tracer, acts, group_of_root, factor, rates, pmap)
    monthly: dict = {}
    for p in pipelines:
        add_usage(monthly, p["monthly_usage"])
    pipelines.sort(key=lambda p: -price(p["monthly_usage"], rates["rates"]))
    summary = {"factory": (pmap or {}).get("summary", {}).get("factory"), "days": days,
               "from": min(r["start"] for r in tracer.runs.values()).isoformat(),
               "to": max((r["end"] or r["start"]) for r in tracer.runs.values()).isoformat(),
               "top_level_runs": len(roots), "activity_runs": len(acts), "usage_from_billing": sources["billed"],
               "usage_estimated": sources["estimated"], "monthly_usage": monthly,
               "monthly_cost": price(monthly, rates["rates"]),
               "possible_saving": sum(-price(f["delta_usage"], rates["rates"]) for f in findings
                                      if f.get("delta_usage") and not f.get("overlaps"))}
    return {"tool": "adf-cost-estimator", "version": TOOL_VERSION, "rates": rates, "meters": METERS,
            "summary": summary, "pipelines": pipelines, "activities": activities, "findings": findings}


# --------------------------------------------------------------------------- findings

def build_findings(tracer, acts, group_of_root, factor, rates, pmap) -> list[dict]:
    R = rates["rates"]
    out: list[dict] = []
    by_act: dict[tuple, list] = {}
    for a, u, root in acts:
        if root in group_of_root:
            by_act.setdefault((a["pipeline"], a["name"]), []).append((a, u, root))

    def monthly_of(items, fn):
        total: dict = {}
        for a, u, root in items:
            add_usage(total, fn(a, u), factor[group_of_root[root]])
        return total

    def money(usage):
        return price(usage, R)

    def add(code, severity, message, delta=None, **where):
        f = {"code": code, "severity": severity, "message": message, **where}
        if delta is not None:
            f["delta_usage"] = {k: v for k, v in delta.items() if abs(v) > 1e-12}
        out.append(f)

    # 1. Copies with far more DIU than their data needs.
    for (pipe, name), items in by_act.items():
        a0 = items[0][0]
        if a0["type"] != "Copy" or (a0.get("metrics") or {}).get("self_hosted"):
            continue
        dius = [(a.get("metrics") or {}).get("diu") for a, _, _ in items]
        dius = [d for d in dius if d]
        reads = [(a.get("metrics") or {}).get("data_read") for a, _, _ in items]
        if not dius or max(dius) < 8:
            continue
        read50 = rt.percentile(reads, .5)
        if read50 is None or read50 >= SMALL_DATA:
            continue
        diu = max(dius)
        delta = monthly_of(items, lambda a, u: {"move_azure": -u.get("move_azure", 0) * (1 - 4 / diu)})
        bound = rt.percentile([1 if (a.get("metrics") or {}).get("bound") == "source" else 0 for a, _, _ in items], .5)
        add("oversized-diu", "warning",
            f"{name} in {pipe} runs with {diu:.0f} DIU to copy a median of {rt.fmt_bytes(read50)}, and every run is "
            f"billed at least one minute at {diu:.0f} DIU. Setting dataIntegrationUnits to 4 would cut its data movement "
            f"cost by {1 - 4 / diu:.0%}" + (", and it would barely slow down, because the copy waits on the source, not on DIUs"
                                              if bound else "") + ".", delta, pipeline=pipe, activity=name)

    # 2. Many tiny copies in a loop, each billed a full minute.
    for (pipe, name), items in by_act.items():
        a0 = items[0][0]
        d = rt.map_activities(pmap, pipe).get(name) or {}
        container = (d.get("container") or "").split("/")[-1]
        cdef = rt.map_activities(pmap, pipe).get(container) or {}
        if a0["type"] != "Copy" or cdef.get("type") != "ForEach":
            continue
        per_run: dict[str, list] = {}
        for a, u, root in items:
            per_run.setdefault(a["run_id"], []).append((a, u, root))
        counts = [len(v) for v in per_run.values()]
        copy_s = [(a.get("metrics") or {}).get("copy_s") or a.get("duration_s") for a, _, _ in items]
        if rt.percentile(counts, .5) < 5 or rt.percentile(copy_s, .5) >= 40:
            continue
        delta: dict = {}
        for run_items in per_run.values():
            key = "move_shir" if (run_items[0][0].get("metrics") or {}).get("self_hosted") else "move_azure"
            now = sum(u.get(key, 0) for _, u, _ in run_items)
            diu = max(((a.get("metrics") or {}).get("diu") or 4) for a, _, _ in run_items) if key == "move_azure" else 1
            together = diu * minutes_up(sum(((a.get("metrics") or {}).get("copy_s") or 0) for a, _, _ in run_items) + 5) / 60
            f = factor[group_of_root[run_items[0][2]]]
            add_usage(delta, {key: (together - now) * f, "orch_azure": -(len(run_items) - 1) * 2 / 1000 * f})
        add("copies-in-loop", "info",
            f"{container} in {pipe} copies {rt.percentile(counts, .5):.0f} files a run one by one, and each {name} is billed "
            f"at least a full minute though it moves data for a median of {rt.fmt_s(rt.percentile(copy_s, .5))}. One Copy "
            f"activity with a wildcard file path, or a file list, would be billed for the time it actually takes.",
            delta, pipeline=pipe, activity=name)

    # 3. Data flow clusters far bigger than the data, and 4. back-to-back flows that could share a warm cluster.
    for (pipe, name), items in by_act.items():
        a0 = items[0][0]
        if a0["type"] != "ExecuteDataFlow":
            continue
        ms = [(a.get("metrics") or {}) for a, _, _ in items]
        cores = max((m.get("cores") or 0) for m in ms) or (((rt.map_activities(pmap, pipe).get(name) or {}).get("compute") or {}).get("core_count") or 8)
        ctype = next((m.get("compute_type") for m in ms if m.get("compute_type")), None) or \
            (((rt.map_activities(pmap, pipe).get(name) or {}).get("compute") or {}).get("compute_type")) or "General"
        rows = rt.percentile([m.get("rows") for m in ms], .5)
        startup = rt.percentile([m.get("startup_s") for m in ms], .5)
        dur = rt.percentile([a.get("duration_s") for a, _, _ in items], .5)
        work = (dur or 0) - (startup or 0)
        if (cores > 8 or "memory" in str(ctype).lower()) and rows is not None and rows < DF_SMALL_ROWS and work < 600:
            def resize(a, u):
                now_key = "df_memory" if "memory" in str(ctype).lower() else "df_general"
                q = u.get(now_key, 0)
                d = {now_key: -q}
                d["df_general"] = d.get("df_general", 0) + q * 8 / cores
                return d
            delta = monthly_of(items, resize)
            add("oversized-dataflow", "warning",
                f"{name} in {pipe} runs on {cores} {'memory optimized' if 'memory' in str(ctype).lower() else 'general purpose'} "
                f"cores to write a median of {rows:,.0f} rows, in {rt.fmt_s(work)} of work after {rt.fmt_s(startup)} of cluster "
                f"start. An 8-core general purpose cluster is the smallest size and is plenty for that much data.",
                delta, pipeline=pipe, activity=name)
    flows = sorted(((a, u, root) for a, u, root in acts if a["type"] == "ExecuteDataFlow" and root in group_of_root
                    and not (a.get("metrics") or {}).get("self_hosted")), key=lambda x: x[0]["start"])
    pairs: dict[tuple, list] = {}
    for i, (a, u, root) in enumerate(flows):
        for b, ub, rootb in flows[i + 1:]:
            if rootb != root or not a["end"]:
                continue
            gap = (b["start"] - a["end"]).total_seconds()
            if 0 <= gap <= 600 and (b.get("metrics") or {}).get("startup_s"):
                pairs.setdefault((a["pipeline"], a["name"], b["pipeline"], b["name"]), []).append((gap, b, root))
                break
    for (pa, na, pb, nb), items in pairs.items():
        gap = rt.percentile([g for g, _, _ in items], .5)
        startup = rt.percentile([(b.get("metrics") or {}).get("startup_s") for _, b, _ in items], .5)
        saved_s = max(startup - gap, 0)
        if saved_s < 60:
            continue
        delta: dict = {}
        for g, b, root in items:
            add_usage(delta, {"df_general": -max(((b.get("metrics") or {}).get("startup_s") or 0) - g, 0) / 3600 * 8},
                      factor[group_of_root[root]])
        add("reuse-cluster", "info",
            f"{nb} starts {rt.fmt_s(gap)} after {na} finishes, in the same run, and then waits {rt.fmt_s(startup)} for a "
            f"cluster of its own. Run both on one Azure integration runtime of the same size with a time to live of 10 "
            f"minutes, and {nb} picks up the warm cluster instead. The saving here assumes both on 8 general purpose cores.",
            delta, pipeline=pb, activity=nb, overlaps=True)

    # 5. Retry loops that re-run a whole pipeline.
    reruns: dict[tuple, dict] = {}
    for cid, (parent_run, act) in tracer.child_of.items():
        child = tracer.runs.get(cid)
        root = tracer.root_of(cid)
        rootrun = tracer.runs.get(root)
        if not child or not rootrun or rootrun["pipeline"] != child["pipeline"] or root not in group_of_root:
            continue
        sub: set[str] = {cid}
        changed = True
        while changed:
            changed = False
            for rid_, pid in tracer.parent.items():
                if pid in sub and rid_ not in sub:
                    sub.add(rid_)
                    changed = True
        usage: dict = {}
        for a, u, r in acts:
            if a["run_id"] in sub:
                add_usage(usage, u, factor[group_of_root[root]])
        e = reruns.setdefault((act["pipeline"], act["name"], child["pipeline"]), {"n": 0, "usage": {}})
        e["n"] += 1
        add_usage(e["usage"], usage)
    for (pipe, name, child), e in reruns.items():
        add("rerun-on-failure", "info",
            f"{name} in {pipe} re-runs all of {child} when one step fails ({e['n']} times in the log). A retry policy on "
            f"the activity that fails would retry only that step, without copying the data again.",
            {k: -v for k, v in e["usage"].items()}, pipeline=pipe, activity=name, overlaps=True)

    # 6. Spend on runs that failed.
    failed: dict[str, list] = {}
    for r in tracer.roots():
        if r["status"] == "Failed" and r["run_id"] in group_of_root:
            failed.setdefault(r["pipeline"], []).append(r)
    for pipe, rs in failed.items():
        usage: dict = {}
        for a, u, root in acts:
            if root in {r["run_id"] for r in rs}:
                add_usage(usage, u)
        add("failed-run-spend", "info",
            f"{len(rs)} {'run' if len(rs) == 1 else 'runs'} of {pipe} in the log failed after doing most of "
            f"{'its' if len(rs) == 1 else 'their'} work, which then has to run again.", None, pipeline=pipe,
            spent_usage=usage)
    order = {"warning": 0, "info": 1}
    out.sort(key=lambda f: (order.get(f["severity"], 2), price(f.get("delta_usage") or {}, R)))
    return out


# --------------------------------------------------------------------------- output

def money(v: float, cur: str = "USD") -> str:
    sym = "$" if cur == "USD" else ""
    suffix = "" if sym else f" {cur}"
    if abs(v) >= 100:
        return f"{sym}{v:,.0f}{suffix}"
    if abs(v) >= 1:
        return f"{sym}{v:,.2f}{suffix}"
    return f"{sym}{v:.3f}{suffix}"


def _usage_text(k: str, q: float) -> str:
    return f"{q * 1000:,.0f} runs" if k.startswith("orch") else f"{q:,.2f}"


def rate_text(v: float, cur: str = "USD") -> str:
    sym = "$" if cur == "USD" else ""
    text = f"{v:.5f}".rstrip("0")
    text = text + "00" if text.endswith(".") else (text + "0" if len(text.split(".")[1]) == 1 else text)
    return f"{sym}{text}" + ("" if sym else f" {cur}")


def _groups(usage: dict, R: dict) -> dict:
    out: dict = {}
    for k, v in usage.items():
        out[GROUP.get(k, "other")] = out.get(GROUP.get(k, "other"), 0) + v * R.get(k, 0)
    return out


def render_markdown(result: dict) -> str:
    s, r = result["summary"], result["rates"]
    R, cur = r["rates"], r["currency"]
    lines = [f"# Cost estimate: {s['factory'] or 'factory'}", "",
             f"About **{money(s['monthly_cost'], cur)} a month** at {r['label'].lower()} dated {r['as_of']} (not a quote), from "
             f"{s['top_level_runs']} top-level runs between {s['from'][:10]} and {s['to'][:10]}, projected to "
             f"{s['days']} days. The findings below could save about {money(s['possible_saving'], cur)} of that; the ones marked "
             "*overlaps* would save more, but part of what they save is already counted in another finding.", "",
             f"Generated by [adf-cost-estimator]({REPO_URL}) {result['version']}. {s['usage_from_billing']} of "
             f"{s['activity_runs']} activity runs carried ADF's own billing figures; the rest were estimated from their "
             "duration. Prices change and differ by region and agreement, so pass `--rates` with yours.", "",
             "## What to change", ""]
    for f in result["findings"]:
        save = -price(f.get("delta_usage") or {}, R)
        tail = f" Saves about {money(save, cur)} a month." if save > 0.005 else ""
        if f.get("spent_usage"):
            tail += f" They cost about {money(price(f['spent_usage'], R), cur)}."
        lines.append(f"- **{f['code']}**{' (overlaps)' if f.get('overlaps') else ''}: {f['message']}{tail}")
    lines += ["", "## By pipeline", "", "| Pipeline | Started by | Runs a month | Per run | A month | Basis |",
              "|---|---|---|---|---|---|"]
    for p in result["pipelines"]:
        lines.append(f"| {rt._md(p['pipeline'])} | {rt._md(p['started_by'])} | {p['runs_per_month']:.0f} | "
                     f"{money(price(p['per_run_usage'], R), cur)} | {money(price(p['monthly_usage'], R), cur)} | {rt._md(p['basis'])} |")
    lines += ["", "## Most expensive activities", "", "| Pipeline | Activity | Type | A month | Mostly |", "|---|---|---|---|---|"]
    for a in result["activities"][:12]:
        g = _groups(a["monthly_usage"], R)
        top = max(g, key=g.get) if g else "-"
        lines.append(f"| {rt._md(a['pipeline'])} | {rt._md(a['activity'])} | {rt.type_label(a['type'])} | "
                     f"{money(price(a['monthly_usage'], R), cur)} | {top} |")
    lines += ["", "## Usage a month and the rates used", "", "| Meter | Usage | Rate | Cost |", "|---|---|---|---|"]
    for k, (label, unit) in METERS.items():
        q = s["monthly_usage"].get(k, 0)
        if q:
            per = {"1,000 activity runs": "1,000 runs", "DIU-hours": "DIU-hour", "hours": "hour",
                   "vCore-hours": "vCore-hour"}[unit]
            amount = f"{q * 1000:,.0f} activity runs" if k.startswith("orch") else f"{q:,.2f} {unit}"
            lines.append(f"| {label} | {amount} | {rate_text(R[k], cur)} per {per} | {money(q * R[k], cur)} |")
    lines.append("")
    return "\n".join(lines)


def render_svg(result: dict) -> str:
    R, cur = result["rates"]["rates"], result["rates"]["currency"]
    rows = [p for p in result["pipelines"] if price(p["monthly_usage"], R) > 0]
    groups = ["data flow", "data movement", "activities", "orchestration"]
    label_w, bar_w, row_h, top = 300, 520, 30, 76
    w, h = label_w + bar_w + 120, top + row_h * len(rows) + 50
    biggest = max((price(p["monthly_usage"], R) for p in rows), default=1) or 1
    s = result["summary"]
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" '
             f'font-family="system-ui,-apple-system,Segoe UI,Roboto,sans-serif" role="img" aria-label="Monthly cost by pipeline">',
             f'<rect width="{w}" height="{h}" fill="#fff"/>',
             f'<text x="16" y="28" font-size="16" font-weight="700" fill="#1b2533">About {rt._h(money(s["monthly_cost"], cur))} a month, '
             f'up to {rt._h(money(s["possible_saving"], cur))} of it avoidable</text>',
             f'<text x="16" y="48" font-size="12" fill="#5b6b82">{rt._h(result["rates"]["label"])}, dated '
             f'{rt._h(result["rates"]["as_of"])}. Monthly cost by top-level pipeline, including the child pipelines it runs.</text>']
    for i, p in enumerate(rows):
        y = top + i * row_h
        g = _groups(p["monthly_usage"], R)
        parts.append(f'<text x="16" y="{y + 19}" font-size="12.5" fill="#1b2533">{rt._h(p["pipeline"])}</text>'
                     f'<text x="{label_w - 10}" y="{y + 19}" font-size="11" fill="#5b6b82" text-anchor="end">'
                     f'{p["runs_per_month"]:.0f} runs</text>')
        x = label_w
        for grp in groups:
            v = g.get(grp, 0)
            bw = v / biggest * bar_w
            if bw > 0.3:
                parts.append(f'<rect x="{x:.1f}" y="{y + 6}" width="{bw:.1f}" height="{row_h - 12}" fill="{GROUP_COLOR[grp]}"/>')
                x += bw
        parts.append(f'<text x="{x + 6:.1f}" y="{y + 19}" font-size="12" fill="#1b2533">{rt._h(money(price(p["monthly_usage"], R), cur))}</text>')
    lx, ly = 16, h - 18
    for grp in groups:
        parts.append(f'<rect x="{lx}" y="{ly - 10}" width="11" height="11" fill="{GROUP_COLOR[grp]}"/>'
                     f'<text x="{lx + 15}" y="{ly}" font-size="11" fill="#5b6b82">{grp}</text>')
        lx += 30 + 6.2 * len(grp)
    parts.append("</svg>")
    return "\n".join(parts) + "\n"


PAGE_STYLE = """
.tiles{display:flex;flex-wrap:wrap;gap:10px;margin:12px 0}
.tile{background:#fff;border:1px solid #d8dee8;border-radius:8px;padding:10px 14px;min-width:190px}
.tile b{display:block;font-size:22px}.tile span{font-size:12.5px;color:#5b6b82}
.tile.save b{color:#2e7d32}
.cols{display:grid;grid-template-columns:minmax(0,1fr) 420px;gap:14px;align-items:start}
.box{background:#fff;border:1px solid #d8dee8;border-radius:8px;padding:12px}
.chart svg{max-width:100%;height:auto}
.findings{list-style:none;padding:0;margin:6px 0}
.findings li{padding:8px 10px;border-radius:6px;margin-bottom:8px;border-left:4px solid #8aa0bd;background:#fff;font-size:13.5px}
.findings li.warning{border-color:#d98200;background:#fff8ec}
.findings .save{float:right;font-weight:700;color:#2e7d32;margin-left:10px}
.rates input{width:78px;font:13px system-ui,sans-serif;padding:2px 4px;border:1px solid #c9d3e0;border-radius:4px}
.rates td,.rates th{font-size:12.5px;overflow-wrap:normal;word-break:normal}
.rates .unit{display:block;font-size:11.5px;color:#5b6b82}
td.num,th.num{text-align:right;white-space:nowrap}
.note{font-size:12.5px;color:#5b6b82;background:#fffbe6;border:1px solid #f0e2a8;border-radius:6px;padding:8px 10px;margin:8px 0}
@media (max-width:1000px){.cols{grid-template-columns:1fr}}
"""

PAGE_SCRIPT = r"""
(function(){
  var D=JSON.parse(document.getElementById('data').textContent), R={};
  Object.keys(D.rates).forEach(function(k){R[k]=D.rates[k];});
  function cost(u){var t=0;Object.keys(u||{}).forEach(function(k){t+=(u[k]||0)*(R[k]||0);});return t;}
  function money(v){var a=Math.abs(v),s=D.currency==='USD'?'$':'',x=s?'':' '+D.currency;
    if(a>=100)return s+Math.round(v).toLocaleString('en-US')+x;if(a>=1)return s+v.toFixed(2)+x;return s+v.toFixed(3)+x;}
  function update(){
    document.querySelectorAll('[data-usage]').forEach(function(el){var u=D.usage[el.getAttribute('data-usage')];
      var v=cost(u);if(el.hasAttribute('data-neg'))v=-v;el.textContent=money(v);});
    var total=cost(D.usage.total),save=0;D.findings.forEach(function(k){var v=-cost(D.usage[k]);if(v>0)save+=v;});
    document.getElementById('t-total').textContent=money(total);document.getElementById('t-save').textContent=money(save);
    document.getElementById('t-year').textContent=money(total*12);
  }
  document.querySelectorAll('.rates input').forEach(function(inp){inp.addEventListener('input',function(){
    var v=parseFloat(inp.value);if(!isNaN(v)&&v>=0){R[inp.getAttribute('data-rate')]=v;update();}});});
  var reset=document.getElementById('reset');if(reset)reset.addEventListener('click',function(){
    document.querySelectorAll('.rates input').forEach(function(inp){var k=inp.getAttribute('data-rate');inp.value=D.rates[k];R[k]=D.rates[k];});update();});
  update();
})();
"""


def render_html(result: dict, title: str, links: list | None = None) -> str:
    h = rt._h
    s, rates = result["summary"], result["rates"]
    R, cur = rates["rates"], rates["currency"]
    usage = {"total": s["monthly_usage"]}
    for i, p in enumerate(result["pipelines"]):
        usage[f"p{i}"] = p["monthly_usage"]
        usage[f"pr{i}"] = p["per_run_usage"]
    for i, a in enumerate(result["activities"]):
        usage[f"a{i}"] = a["monthly_usage"]
    fkeys = []
    for i, f in enumerate(result["findings"]):
        if f.get("delta_usage"):
            usage[f"f{i}"] = f["delta_usage"]
            fkeys.append(f"f{i}")
        if f.get("spent_usage"):
            usage[f"s{i}"] = f["spent_usage"]
    data = {"rates": R, "currency": cur, "usage": rt.rounded(usage, 6),
            "findings": [k for k in fkeys if not result["findings"][int(k[1:])].get("overlaps")]}
    head_links = "".join(f' \u00b7 <a href="{h(u)}">{h(lbl)}</a>' for lbl, u in (links or []) if rt._safe_url(u))
    fl = []
    for i, f in enumerate(result["findings"]):
        save = (f'<span class="save">saves <span data-usage="f{i}" data-neg>{h(money(-price(f["delta_usage"], R), cur))}</span> a month</span>'
                if f.get("delta_usage") and -price(f["delta_usage"], R) > 0.005 else "")
        spent = (f' <span class="muted">Spent: <span data-usage="s{i}">{h(money(price(f["spent_usage"], R), cur))}</span>.</span>'
                 if f.get("spent_usage") else "")
        if f.get("overlaps"):
            save = save.replace("</span> a month</span>", "</span> a month, partly counted above</span>")
        fl.append(f'<li class="{h(f["severity"])}">{save}<b>{h(f.get("activity") or f.get("pipeline"))}</b> \u00b7 '
                  f'{h(f["message"])}{spent}</li>')
    prows = "".join(
        f'<tr><td>{h(p["pipeline"])}</td><td>{h(p["started_by"])}</td><td class="num">{p["runs_per_month"]:.0f}</td>'
        f'<td class="num"><span data-usage="pr{i}">{h(money(price(p["per_run_usage"], R), cur))}</span></td>'
        f'<td class="num"><b data-usage="p{i}">{h(money(price(p["monthly_usage"], R), cur))}</b></td><td class="muted">{h(p["basis"])}</td></tr>'
        for i, p in enumerate(result["pipelines"]))
    arows = "".join(
        f'<tr><td>{h(a["pipeline"])}</td><td>{h(a["activity"])}</td><td>{h(rt.type_label(a["type"]))}</td>'
        f'<td class="num"><span data-usage="a{i}">{h(money(price(a["monthly_usage"], R), cur))}</span></td></tr>'
        for i, a in enumerate(result["activities"][:15]))
    rrows = "".join(
        f'<tr><td>{h(label)}<span class="unit">per {h(unit.replace("hours", "hour").replace("1,000 activity runs", "1,000 runs"))}</span></td><td><input type="number" min="0" step="any" data-rate="{k}" value="{R[k]}" '
        f'aria-label="{h(label)} rate"></td><td class="num">{_usage_text(k, s["monthly_usage"].get(k, 0))}</td></tr>'
        for k, (label, unit) in METERS.items())
    return ("<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n"
            "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n"
            f"<title>{h(title)}</title>\n<style>{rt.page_style()}{PAGE_STYLE}</style>\n</head>\n<body>\n"
            f"<header><h1>{h(title)}</h1><p>Generated by <a href=\"{REPO_URL}\">adf-cost-estimator</a> {h(result['version'])} "
            f"from {s['top_level_runs']} top-level runs, {h(s['from'][:10])} to {h(s['to'][:10])}.{head_links}</p></header>\n"
            "<div class=\"wrap\">"
            f"<div class=\"note\"><b>{h(rates['label'])}, dated {h(rates['as_of'])}.</b> The rates are rounded pay-as-you-go list "
            "prices for one US region, there so the sample has numbers. Real prices change and depend on region and agreement: "
            "type yours into the table on the right and every figure on this page updates.</div>"
            "<div class=\"tiles\">"
            f"<div class=\"tile\"><b id=\"t-total\">{h(money(s['monthly_cost'], cur))}</b><span>a month, projected over {s['days']} days</span></div>"
            f"<div class=\"tile\"><b id=\"t-year\">{h(money(s['monthly_cost'] * 12, cur))}</b><span>a year at this pace</span></div>"
            f"<div class=\"tile save\"><b id=\"t-save\">{h(money(s['possible_saving'], cur))}</b><span>a month the findings could save</span></div>"
            "</div><div class=\"cols\"><div>"
            f"<div class=\"box\"><h2 style=\"font-size:16px;margin:0 0 6px\">What to change</h2><ul class=\"findings\">{''.join(fl)}</ul></div>"
            f"<div class=\"box chart\" style=\"margin-top:12px\">{render_svg(result)}</div>"
            "<div class=\"box\" style=\"margin-top:12px\"><h2 style=\"font-size:16px;margin:0 0 6px\">By pipeline</h2>"
            "<table><tr><th>Pipeline</th><th>Started by</th><th class=\"num\">Runs a month</th><th class=\"num\">Per run</th>"
            f"<th class=\"num\">A month</th><th>Basis</th></tr>{prows}</table>"
            "<h2 style=\"font-size:16px;margin:14px 0 6px\">Most expensive activities</h2>"
            f"<table><tr><th>Pipeline</th><th>Activity</th><th>Type</th><th class=\"num\">A month</th></tr>{arows}</table></div>"
            "</div><aside class=\"box rates\"><h2 style=\"font-size:16px;margin:0 0 6px\">Rates</h2>"
            f"<table><tr><th>Meter</th><th>{h(cur)}</th><th class=\"num\">Usage a month</th></tr>{rrows}</table>"
            "<button type=\"button\" id=\"reset\" class=\"back\">Reset to sample rates</button>"
            f"<p class=\"hint\">{s['usage_from_billing']} of {s['activity_runs']} activity runs carried ADF's own billing figures; "
            "the rest were estimated from their duration, rounded up to the minute the way ADF bills.</p></aside></div></div>\n"
            f"<script type=\"application/json\" id=\"data\">{rt.embed_json(data)}</script>\n"
            f"<script>{PAGE_SCRIPT}</script>\n</body>\n</html>\n")


def public(result: dict) -> dict:
    out = rt.rounded(json.loads(json.dumps(result, default=str)), 6)
    R = result["rates"]["rates"]
    out["summary"]["monthly_cost"] = round(result["summary"]["monthly_cost"], 4)
    for p, src in zip(out["pipelines"], result["pipelines"]):
        p["per_run_cost"] = round(price(src["per_run_usage"], R), 4)
        p["monthly_cost"] = round(price(src["monthly_usage"], R), 4)
    for a, src in zip(out["activities"], result["activities"]):
        a["monthly_cost"] = round(price(src["monthly_usage"], R), 4)
    for f, src in zip(out["findings"], result["findings"]):
        if src.get("delta_usage"):
            f["monthly_saving"] = round(-price(src["delta_usage"], R), 4)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Estimate Azure Data Factory and Synapse pipeline costs from run history.")
    ap.add_argument("paths", nargs="+", type=Path, help="pipeline-run and activity-run exports (JSON or CSV), or folders")
    ap.add_argument("--map", type=Path, help="pipeline-map.json from adf-pipeline-mapper (for trigger schedules)")
    ap.add_argument("--factory", type=Path, action="append", help="map this factory folder or ARM export on the fly")
    ap.add_argument("--rates", type=Path, help="JSON with your rates, keyed like the sample rates")
    ap.add_argument("--days", type=int, default=30, help="project to this many days (default 30)")
    ap.add_argument("--out", type=Path, help="write cost-estimate.json/.md/.svg/.html here")
    ap.add_argument("--format", choices=["json", "md", "svg", "html"], default="json")
    ap.add_argument("--title", default=None)
    ap.add_argument("--link", action="append", default=[], metavar="LABEL=URL")
    args = ap.parse_args(argv)
    try:
        pmap = rt.load_map(args.map, args.factory)
        result = build_estimate(args.paths, pmap, load_rates(args.rates), args.days)
    except (CostError, rt.TraceError) as exc:
        print(f"cost_estimate: {exc}", file=sys.stderr)
        return 2
    title = args.title or f"Cost estimate: {result['summary']['factory'] or 'factory'}"
    links = rt._links(args.link)
    files = {"json": lambda: json.dumps(public(result), indent=2) + "\n", "md": lambda: render_markdown(result),
             "svg": lambda: render_svg(result), "html": lambda: render_html(result, title, links)}
    if args.out:
        args.out.mkdir(parents=True, exist_ok=True)
        for ext, fn in files.items():
            (args.out / f"cost-estimate.{ext}").write_text(fn(), encoding="utf-8")
        s = result["summary"]
        print(f"About {money(s['monthly_cost'], result['rates']['currency'])} a month at {result['rates']['label'].lower()}; "
              f"{len(result['findings'])} findings, up to {money(s['possible_saving'], result['rates']['currency'])} a month to "
              f"save. Wrote 4 files to {args.out}.", file=sys.stderr)
    else:
        print(files[args.format](), end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
