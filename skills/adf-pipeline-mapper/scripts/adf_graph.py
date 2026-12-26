"""Layout, SVG and interactive HTML for an adf_map result.

Three views of the same map:
- factory: triggers and pipelines, with Execute Pipeline calls between them,
- pipeline: one pipeline's activities, laid out left to right like the ADF canvas, with
  ForEach, Until, If Condition and Switch drawn as boxes around what they contain,
- lineage: tables and files, and the activities that read and write them.

Standard library only. Every name and value from the factory is escaped before it is written.
"""
from __future__ import annotations

import html
import json
import re

from adf_map import REPO_URL, describe, object_key

NODE_W, NODE_H = 236, 62
PAD, HEADER, BRANCH_LABEL = 12, 40, 20
GAP_X, GAP_Y = 56, 18

COND_COLOR = {"Succeeded": "#2e7d32", "Failed": "#c62828", "Completed": "#1565c0", "Skipped": "#757575"}
CATEGORY = {
    "Copy": "move", "ExecuteDataFlow": "move", "Lookup": "move", "GetMetadata": "move", "Delete": "move", "Validation": "move",
    "SqlServerStoredProcedure": "sql", "SqlPoolStoredProcedure": "sql", "Script": "sql",
    "ExecutePipeline": "call",
    "ForEach": "control", "Until": "control", "IfCondition": "control", "Switch": "control", "Filter": "control",
    "Wait": "control", "SetVariable": "control", "AppendVariable": "control", "Fail": "control",
}
CAT_COLOR = {"move": "#1565c0", "sql": "#ef6c00", "call": "#00796b", "control": "#6a1b9a", "other": "#546e7a"}
CAT_LABEL = {"move": "data movement", "sql": "SQL", "call": "runs a pipeline", "control": "control flow", "other": "external"}
TYPE_LABEL = {"SqlServerStoredProcedure": "Stored procedure", "SqlPoolStoredProcedure": "SQL pool procedure",
              "ExecuteDataFlow": "Data flow", "ExecutePipeline": "Execute Pipeline", "IfCondition": "If Condition",
              "WebActivity": "Web", "GetMetadata": "Get Metadata", "SetVariable": "Set variable",
              "AppendVariable": "Append variable"}
FONT = "system-ui,-apple-system,Segoe UI,Roboto,sans-serif"


def _h(text) -> str:
    return html.escape("" if text is None else str(text), quote=True)


def _clip(text, n) -> str:
    text = "" if text is None else str(text)
    return text if len(text) <= n else text[: n - 1] + "\u2026"


def _plural(n, word) -> str:
    if n == 1:
        return f"1 {word}"
    if word.endswith("y") and not word.endswith("ay"):
        return f"{n} {word[:-1]}ies"
    return f"{n} {word}s"


def type_label(t) -> str:
    return TYPE_LABEL.get(t, t or "")


# --------------------------------------------------------------------------- generic layered layout

def layered(ids: list, sizes: dict, edges: list, gap_x=GAP_X, gap_y=GAP_Y) -> tuple[dict, float, float]:
    """Left-to-right layered layout. Returns {id: (x, y)}, width, height."""
    if not ids:
        return {}, 0, 0
    index = {i: k for k, i in enumerate(ids)}
    adj = {i: [] for i in ids}
    for a, b in edges:
        if a in adj and b in adj and a != b and b not in adj[a]:
            adj[a].append(b)
    # keep only edges that do not close a cycle, so layering terminates
    state: dict = {}
    keep = []

    def dfs(n):
        state[n] = 1
        for m in adj[n]:
            if state.get(m) == 1:
                continue
            keep.append((n, m))
            if m not in state:
                dfs(m)
        state[n] = 2
    for i in ids:
        if i not in state:
            dfs(i)
    succ = {i: [] for i in ids}
    pred = {i: [] for i in ids}
    for a, b in dict.fromkeys(keep):
        succ[a].append(b)
        pred[b].append(a)
    indeg = {i: len(pred[i]) for i in ids}
    ready = [i for i in ids if indeg[i] == 0]
    order = []
    while ready:
        n = ready.pop(0)
        order.append(n)
        for m in succ[n]:
            indeg[m] -= 1
            if indeg[m] == 0:
                ready.append(m)
    layer = {}
    for n in order:
        layer[n] = max([layer[p] + 1 for p in pred[n]] or [0])
    ncols = max(layer.values()) + 1
    cols = [[i for i in ids if layer[i] == c] for c in range(ncols)]
    pos_in = {}
    for c in range(ncols):
        for k, n in enumerate(cols[c]):
            pos_in[n] = k
    for _ in range(4):
        for c in range(1, ncols):
            cols[c].sort(key=lambda n: (sum(pos_in[p] for p in pred[n]) / len(pred[n]) if pred[n] else pos_in[n], index[n]))
            for k, n in enumerate(cols[c]):
                pos_in[n] = k
        for c in range(ncols - 2, -1, -1):
            cols[c].sort(key=lambda n: (sum(pos_in[s] for s in succ[n]) / len(succ[n]) if succ[n] else pos_in[n], index[n]))
            for k, n in enumerate(cols[c]):
                pos_in[n] = k
    col_w = [max(sizes[n][0] for n in col) for col in cols]
    xs, x = [], 0.0
    for w in col_w:
        xs.append(x)
        x += w + gap_x
    width = x - gap_x
    pos = {}
    for c, col in enumerate(cols):
        bottom = None
        for n in col:
            h = sizes[n][1]
            preds = [p for p in pred[n] if p in pos]
            want = (sum(pos[p][1] + sizes[p][1] / 2 for p in preds) / len(preds) - h / 2) if preds else (bottom or 0)
            y = want if bottom is None else max(want, bottom)
            pos[n] = (xs[c], y)
            bottom = y + h + gap_y
    top = min(y for _, y in pos.values())
    pos = {n: (x, y - top) for n, (x, y) in pos.items()}
    height = max(y + sizes[n][1] for n, (x, y) in pos.items())
    return pos, width, height


# --------------------------------------------------------------------------- pipeline view layout

def layout_pipeline(pipe: dict) -> dict:
    """Nested layout: each container is sized from the layout of what it holds."""
    by_path = {a["path"]: a for a in pipe["activities"]}

    def group(paths):
        boxes = {}
        for p in paths:
            boxes[p] = container(by_path[p]) if by_path[p].get("children") is not None else {"w": NODE_W, "h": NODE_H}
        names = {by_path[p]["name"]: p for p in paths}
        edges = []
        for p in paths:
            for d in by_path[p]["depends_on"]:
                if d["activity"] in names:
                    edges.append((names[d["activity"]], p, d["conditions"]))
        pos, w, h = layered(list(paths), {p: (b["w"], b["h"]) for p, b in boxes.items()}, [(a, b) for a, b, _ in edges])
        items = [dict(boxes[p], path=p, x=pos[p][0], y=pos[p][1]) for p in paths]
        return {"w": w, "h": h, "items": items, "edges": edges}

    def container(a):
        branches = []
        for key, kids in a["children"].items():
            g = group(kids) if kids else {"w": NODE_W - 40, "h": 26, "items": [], "edges": [], "empty": True}
            branches.append({"key": key, "group": g})
        inner_w = max([b["group"]["w"] for b in branches] or [NODE_W - 40])
        y = HEADER
        for b in branches:
            b["y"] = y
            y += BRANCH_LABEL + b["group"]["h"] + PAD
        return {"w": max(NODE_W, inner_w + 2 * PAD), "h": max(y, NODE_H), "branches": branches}

    return group(pipe["top_level"])


def _branch_label(a, key) -> str:
    if a["type"] == "ForEach":
        return "for each item" + (", one at a time" if a.get("is_sequential") else f", up to {a.get('batch_count') or 20} at once")
    if a["type"] == "Until":
        return "repeat until the condition is true"
    if key == "true":
        return "if true"
    if key == "false":
        return "if false"
    if key.startswith("case:"):
        return "case " + key[5:]
    return key


# --------------------------------------------------------------------------- SVG pieces

MARKERS = dict(COND_COLOR, call="#00796b", trigger="#b08900", stopped="#9e9e9e", read="#5b7aa6", write="#2e7d32", delete="#c62828",
               bad="#c62828", grey="#8aa0bd")


def _marker_defs() -> str:
    out = ["<defs>"]
    for key, color in MARKERS.items():
        out.append(f'<marker id="m-{key}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" '
                   f'orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="{color}"/></marker>')
    out.append("</defs>")
    return "".join(out)


def _curve(x1, y1, x2, y2, t=0.5) -> tuple[str, float, float]:
    if x2 > x1 + 10:
        dx = max(24, (x2 - x1) / 2)
        pts = [(x1, y1), (x1 + dx, y1), (x2 - dx, y2), (x2, y2)]
        u = 1 - t
        mx = u ** 3 * pts[0][0] + 3 * u * u * t * pts[1][0] + 3 * u * t * t * pts[2][0] + t ** 3 * pts[3][0]
        my = u ** 3 * pts[0][1] + 3 * u * u * t * pts[1][1] + 3 * u * t * t * pts[2][1] + t ** 3 * pts[3][1]
        return f"M{x1:.1f},{y1:.1f} C{x1 + dx:.1f},{y1:.1f} {x2 - dx:.1f},{y2:.1f} {x2:.1f},{y2:.1f}", mx, my
    low = max(y1, y2) + 46
    mid = (x1 + x2) / 2
    return (f"M{x1:.1f},{y1:.1f} C{x1 + 60:.1f},{y1:.1f} {x1 + 60:.1f},{low:.1f} {mid:.1f},{low:.1f} "
            f"S{x2 - 60:.1f},{y2:.1f} {x2:.1f},{y2:.1f}", mid, low)


def _edge(x1, y1, x2, y2, key, label=None, dashed=False, attrs="", width=1.6, t=0.5) -> str:
    color = MARKERS[key]
    d, mx, my = _curve(x1, y1, x2, y2, t)
    dash = ' stroke-dasharray="5 4"' if dashed else ""
    out = [f'<g class="edge"{attrs}><path class="hit" d="{d}" fill="none" stroke="transparent" stroke-width="10"/>'
           f'<path class="line" d="{d}" fill="none" stroke="{color}" stroke-width="{width}"{dash} marker-end="url(#m-{key})"/>']
    if label:
        tw = 6.1 * len(label) + 10
        out.append(f'<rect x="{mx - tw / 2:.1f}" y="{my - 9:.1f}" width="{tw:.1f}" height="16" rx="4" fill="#fff" '
                   f'stroke="{color}" stroke-width="0.8"/><text x="{mx:.1f}" y="{my + 3:.1f}" text-anchor="middle" '
                   f'font-size="10.5" fill="{color}">{_h(label)}</text>')
    out.append("</g>")
    return "".join(out)


def _badge(x, y, issues) -> str:
    errors = sum(1 for i in issues if i["severity"] == "error")
    warns = sum(1 for i in issues if i["severity"] == "warning")
    if not errors and not warns:
        return ""
    color = "#c62828" if errors else "#d98200"
    n = errors or warns
    return (f'<g class="badge"><circle cx="{x:.1f}" cy="{y:.1f}" r="9" fill="{color}"/>'
            f'<text x="{x:.1f}" y="{y + 3.5:.1f}" text-anchor="middle" font-size="10.5" font-weight="700" fill="#fff">{n}</text>'
            f'<title>{_h(_plural(errors, "error"))}, {_h(_plural(warns, "warning"))}</title></g>')


def _node_attrs(node_id, detail, label, interactive) -> str:
    if not interactive:
        return ""
    return f' id="{node_id}" data-detail="{detail}" tabindex="0" role="button" aria-label="{_h(label)}"'


def _card(x, y, w, h, title, sub, color, issues, attrs="", sub2=None, dashed=False, fill="#fff") -> str:
    dash = ' stroke-dasharray="5 4"' if dashed else ""
    out = [f'<g class="card"{attrs}>',
           f'<rect class="body" x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="7" fill="{fill}" stroke="{color}" stroke-width="1.3"{dash}/>',
           f'<rect x="{x:.1f}" y="{y:.1f}" width="5" height="{h:.1f}" rx="2" fill="{color}"/>',
           f'<text x="{x + 14:.1f}" y="{y + 20:.1f}" font-size="12.5" font-weight="600" fill="#1b2533">{_h(_clip(title, int((w - 40) / 7.2)))}</text>',
           f'<text x="{x + 14:.1f}" y="{y + 37:.1f}" font-size="11" fill="#5b6b82">{_h(_clip(sub, int((w - 24) / 6.1)))}</text>']
    if sub2:
        out.append(f'<text x="{x + 14:.1f}" y="{y + 52:.1f}" font-size="10.5" fill="#5b6b82">{_h(_clip(sub2, int((w - 24) / 5.9)))}</text>')
    out.append(f"<title>{_h(title)}</title>")
    out.append(_badge(x + w - 12, y + 12, issues))
    out.append("</g>")
    return "".join(out)


def _svg_open(w, h, title, interactive) -> str:
    cls = ' class="graph"' if interactive else ""
    return (f'<svg xmlns="http://www.w3.org/2000/svg"{cls} viewBox="0 0 {w:.0f} {h:.0f}" width="{w:.0f}" height="{h:.0f}" '
            f'font-family="{FONT}" role="img" aria-label="{_h(title)}"><title>{_h(title)}</title>'
            f'<rect x="0" y="0" width="{w:.0f}" height="{h:.0f}" fill="#ffffff"/>{_marker_defs()}')


def _legend(items, x, y) -> str:
    """items: (kind line|box, color, text, dashed)."""
    out = []
    for kind, color, text, dashed in items:
        dash = ' stroke-dasharray="5 4"' if dashed else ""
        if kind == "line":
            out.append(f'<line x1="{x}" y1="{y}" x2="{x + 26}" y2="{y}" stroke="{color}" stroke-width="2"{dash}/>')
        else:
            out.append(f'<rect x="{x}" y="{y - 7}" width="26" height="14" rx="3" fill="none" stroke="{color}"{dash}/>')
        out.append(f'<text x="{x + 32}" y="{y + 4}" font-size="11" fill="#5b6b82">{_h(text)}</text>')
        x += 32 + 6.3 * len(text) + 22
    return "".join(out)


def _issues_for(result, **keys) -> list:
    return [i for i in result["issues"] if all(i.get(k) == v for k, v in keys.items())]


# --------------------------------------------------------------------------- ids shared by the SVG views and the HTML panel

class Ids:
    def __init__(self, result):
        self.pipes = {n: f"p{k}" for k, n in enumerate(result["pipelines"])}
        self.trigs = {n: f"t{k}" for k, n in enumerate(result["triggers"])}
        self.acts = {(p, a["path"]): f"{self.pipes[p]}a{k}" for p in result["pipelines"]
                     for k, a in enumerate(result["pipelines"][p]["activities"])}
        self.objs = {key: f"o{k}" for k, key in enumerate(result["objects"])}
        self.missing: dict = {}

    def pipe(self, name):
        if name in self.pipes:
            return self.pipes[name]
        return self.missing.setdefault(name, f"x{len(self.missing)}")


# --------------------------------------------------------------------------- factory view

def _trigger_type(t) -> str:
    sched = t.get("schedule") or {}
    if t.get("type") == "ScheduleTrigger" and sched.get("frequency"):
        n = sched.get("interval", 1)
        unit = str(sched["frequency"]).lower()
        return f"schedule, every {unit}" if n == 1 else f"schedule, every {n} {unit}s"
    if t.get("type") == "TumblingWindowTrigger" and sched.get("frequency"):
        return f"tumbling window, {sched.get('interval', 1)} {str(sched['frequency']).lower()}s"
    if t.get("type") in ("BlobEventsTrigger", "CustomEventsTrigger"):
        return "storage event" if t["type"] == "BlobEventsTrigger" else "custom event"
    return (t.get("type") or "").replace("Trigger", "")


def _cycle_calls(result) -> set:
    out = set()
    for i in result["issues"]:
        if i["code"] == "pipeline-cycle":
            chain = i["message"].split(": ", 1)[1].split(" -> ")
            for a, b in zip(chain, chain[1:]):
                for act in result["pipelines"].get(a, {}).get("activities", []):
                    if act["type"] == "ExecutePipeline" and act.get("pipeline") == b:
                        out.add((a, act["path"]))
    return out


def svg_factory(result, ids: Ids, interactive=False) -> str:
    sizes, edges, kinds = {}, [], {}
    for t in result["triggers"]:
        sizes["T:" + t], kinds["T:" + t] = (230, 50), ("trigger", t)
    for p in result["pipelines"]:
        sizes["P:" + p], kinds["P:" + p] = (240, 64), ("pipeline", p)
    calls, trig_edges = [], []
    for p, pipe in result["pipelines"].items():
        for a in pipe["activities"]:
            if a["type"] == "ExecutePipeline":
                target = "P:" + (a.get("pipeline") or "?")
                if target not in sizes:
                    sizes[target], kinds[target] = (240, 64), ("missing", a.get("pipeline") or "?")
                edges.append(("P:" + p, target))
                calls.append(("P:" + p, target, a))
    for t, trig in result["triggers"].items():
        for tp in trig["pipelines"]:
            target = "P:" + (tp["pipeline"] or "?")
            if target not in sizes:
                sizes[target], kinds[target] = (240, 64), ("missing", tp["pipeline"] or "?")
            edges.append(("T:" + t, target))
            trig_edges.append(("T:" + t, target, trig))
    order = list(sizes)
    pos, w, h = layered(order, sizes, edges, gap_x=190, gap_y=22)
    W, H, off = w + 48, h + 70, 24
    cyc = _cycle_calls(result)
    out = [_svg_open(W, H, f"Factory {result['summary']['factory'] or ''}: triggers and pipelines", interactive)]

    def box(n):
        x, y = pos[n]
        return x + off, y + off, sizes[n][0], sizes[n][1]
    for a, b, trig in trig_edges:
        x1, y1, w1, h1 = box(a)
        x2, y2, w2, h2 = box(b)
        stopped = trig["runtime_state"] == "Stopped"
        attrs = f' data-ends="f-{ids.trigs[a[2:]]} f-{ids.pipe(b[2:])}"' if interactive else ""
        out.append(_edge(x1 + w1, y1 + h1 / 2, x2, y2 + h2 / 2, "stopped" if stopped else "trigger", dashed=True, attrs=attrs))
    for k, (a, b, act) in enumerate(calls):
        x1, y1, w1, h1 = box(a)
        x2, y2, w2, h2 = box(b)
        bad = kinds[b][0] == "missing" or (a[2:], act["path"]) in cyc or any(
            i["severity"] == "error" for i in _issues_for(result, pipeline=a[2:], activity=act["path"]))
        attrs = ""
        if interactive:
            attrs = (f' id="f-c{k}" data-detail="d-{ids.acts[(a[2:], act["path"])]}" tabindex="0" role="button" '
                     f'aria-label="{_h(act["name"])} runs {_h(act.get("pipeline"))}" data-ends="f-{ids.pipe(a[2:])} f-{ids.pipe(b[2:])}"')
        label = act["name"] + ("" if act.get("wait_on_completion") else " (no wait)")
        fan_out = sum(1 for c in calls if c[0] == a)
        out.append(_edge(x1 + w1, y1 + h1 / 2, x2, y2 + h2 / 2, "bad" if bad else "call", label=label, attrs=attrs, width=2,
                         t=0.62 if fan_out > 1 else 0.5))
    for n in order:
        x, y, bw, bh = box(n)
        kind, name = kinds[n]
        if kind == "trigger":
            t = result["triggers"][name]
            stopped = t["runtime_state"] == "Stopped"
            attrs = _node_attrs(f"f-{ids.trigs[name]}", f"d-{ids.trigs[name]}", f"trigger {name}", interactive)
            out.append(_card(x, y, bw, bh, name, _trigger_type(t) + (" · stopped" if stopped else ""),
                             MARKERS["stopped" if stopped else "trigger"], _issues_for(result, trigger=name), attrs,
                             fill="#f4f4f4" if stopped else "#fffbea"))
        elif kind == "pipeline":
            p = result["pipelines"][name]
            params = ", ".join(n + ("*" if s["required"] else "") for n, s in p["parameters"].items()) or "no parameters"
            attrs = _node_attrs(f"f-{ids.pipes[name]}", f"d-{ids.pipes[name]}", f"pipeline {name}", interactive)
            out.append(_card(x, y, bw, bh, name, _plural(len(p["activities"]), "activity") + (f" · {p['folder']}" if p["folder"] else ""),
                             "#1b2533", _issues_for(result, pipeline=name), attrs, sub2=params))
        else:
            attrs = _node_attrs(f"f-{ids.pipe(name)}", "overview", f"missing pipeline {name}", interactive)
            out.append(_card(x, y, bw, bh, name, "not found in the scanned files", "#c62828", [], attrs, dashed=True, fill="#fff4f4"))
    out.append(_legend([("line", MARKERS["trigger"], "a trigger starts it", True), ("line", MARKERS["call"], "Execute Pipeline", False),
                        ("line", MARKERS["bad"], "broken, or loops back", False)], 24, H - 22))
    out.append(f'<text x="{W - 24:.0f}" y="{H - 18:.0f}" text-anchor="end" font-size="11" fill="#5b6b82">* required parameter</text>')
    out.append("</svg>")
    return "".join(out)


# --------------------------------------------------------------------------- pipeline view

def _activity_line(a) -> str:
    t = a["type"]
    if t == "ExecutePipeline":
        return f"\u2192 {a.get('pipeline')}" + ("" if a.get("wait_on_completion") else " (no wait)")
    if t == "Copy":
        i = (a.get("inputs") or [{}])[0].get("dataset") or "?"
        o = (a.get("outputs") or [{}])[0].get("dataset") or "?"
        return f"{i} \u2192 {o}"
    if t == "ExecuteDataFlow":
        return a.get("dataflow") or ""
    if t in ("SqlServerStoredProcedure", "SqlPoolStoredProcedure"):
        return a.get("procedure") or ""
    if t in ("SetVariable", "AppendVariable"):
        return a.get("variable") or ""
    if t in ("Lookup", "GetMetadata", "Delete"):
        return (a.get("dataset") or {}).get("dataset") or ""
    if t in ("WebActivity", "WebHook"):
        return a.get("method") or ""
    if t == "Wait":
        return f"{a.get('wait_seconds')} s"
    return ""


def svg_pipeline(result, name, ids: Ids, interactive=False) -> str:
    pipe = result["pipelines"][name]
    lay = layout_pipeline(pipe)
    by_path = {a["path"]: a for a in pipe["activities"]}
    off_x, off_y = 24, 70
    W = max(lay["w"] + 48, 660)
    H = lay["h"] + off_y + 54
    out = [_svg_open(W, H, f"Pipeline {name}", interactive)]
    params = ", ".join(n + ("*" if s["required"] else "") for n, s in pipe["parameters"].items())
    out.append(f'<text x="24" y="30" font-size="16" font-weight="700" fill="#1b2533">{_h(name)}</text>'
               f'<text x="24" y="50" font-size="11.5" fill="#5b6b82">{_h(_clip(pipe.get("description") or "", 110))}</text>')
    if params:
        out.append(f'<text x="{W - 24:.0f}" y="30" text-anchor="end" font-size="11.5" fill="#5b6b82">parameters: {_h(_clip(params, 80))}</text>')
    edges_svg, nodes_svg = [], []

    def draw_group(g, ox, oy):
        boxes = {it["path"]: (it["x"] + ox, it["y"] + oy, it["w"], it["h"]) for it in g["items"]}
        fan_out = {}
        fan_in = {}
        for src, dst, _ in g["edges"]:
            fan_out[src] = fan_out.get(src, 0) + 1
            fan_in[dst] = fan_in.get(dst, 0) + 1
        for src, dst, conds in g["edges"]:
            x1, y1, w1, h1 = boxes[src]
            x2, y2, w2, h2 = boxes[dst]
            first = conds[0] if conds and conds[0] in COND_COLOR else "grey"
            label = None if conds == ["Succeeded"] else (", ".join(conds) or "no condition")
            attrs = f' data-ends="v-{ids.acts[(name, src)]} v-{ids.acts[(name, dst)]}"' if interactive else ""
            t = 0.68 if fan_out[src] > fan_in[dst] else 0.32 if fan_in[dst] > fan_out[src] else 0.5
            edges_svg.append(_edge(x1 + w1, y1 + h1 / 2, x2, y2 + h2 / 2, first, label=label, attrs=attrs, t=t))
        for it in g["items"]:
            a = by_path[it["path"]]
            x, y, w, h = boxes[it["path"]]
            color = CAT_COLOR[CATEGORY.get(a["type"], "other")]
            issues = _issues_for(result, pipeline=name, activity=a["path"])
            aid = ids.acts[(name, a["path"])]
            attrs = _node_attrs(f"v-{aid}", f"d-{aid}", f"{type_label(a['type'])} {a['name']}", interactive)
            if it.get("branches") is None:
                nodes_svg.append(_card(x, y, w, h, a["name"], type_label(a["type"]) + (" (deactivated)" if a["state"] == "Inactive" else ""),
                                       color, issues, attrs, sub2=_activity_line(a) or None, dashed=a["state"] == "Inactive"))
                continue
            detail = a.get("expression") or a.get("items") or ""
            nodes_svg.append(f'<g class="card container"{attrs}>'
                             f'<rect class="body" x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="9" fill="#f7f5fb" stroke="{color}" stroke-width="1.3"/>'
                             f'<rect x="{x:.1f}" y="{y:.1f}" width="5" height="{h:.1f}" rx="2" fill="{color}"/>'
                             f'<text x="{x + 14:.1f}" y="{y + 18:.1f}" font-size="12.5" font-weight="600" fill="#1b2533">{_h(_clip(a["name"], int((w - 40) / 7.2)))}</text>'
                             f'<text x="{x + 14:.1f}" y="{y + 33:.1f}" font-size="11" fill="#5b6b82">{_h(_clip(type_label(a["type"]) + " · " + detail, int((w - 24) / 6.1)))}</text>'
                             f'<title>{_h(a["name"])}</title>{_badge(x + w - 12, y + 12, issues)}</g>')
            for b in it["branches"]:
                by = y + b["y"]
                nodes_svg.append(f'<text x="{x + PAD:.1f}" y="{by + 13:.1f}" font-size="10.5" font-style="italic" fill="{color}">'
                                 f'{_h(_branch_label(a, b["key"]))}</text>')
                gy = by + BRANCH_LABEL
                if b["group"].get("empty"):
                    nodes_svg.append(f'<rect x="{x + PAD:.1f}" y="{gy:.1f}" width="{b["group"]["w"]:.1f}" height="26" rx="5" fill="none" '
                                     f'stroke="#c9d3e0" stroke-dasharray="4 3"/><text x="{x + PAD + 10:.1f}" y="{gy + 17:.1f}" '
                                     f'font-size="10.5" fill="#8aa0bd">no activities</text>')
                else:
                    draw_group(b["group"], x + PAD, gy)

    draw_group(lay, off_x, off_y)
    out += nodes_svg + edges_svg
    out.append(_legend([("line", c, f"runs on {k.lower()}", False) for k, c in COND_COLOR.items()], 24, H - 22))
    out.append("</svg>")
    return "".join(out)


# --------------------------------------------------------------------------- lineage view

OBJ_COLOR = {"table": "#37474f", "file": "#1565c0", "procedure": "#ef6c00", "api": "#6a1b9a"}


def lineage_graph(result) -> tuple[dict, list]:
    """Nodes and edges of the lineage view. An activity that reads and writes the same object keeps only the write,
    and a delete is drawn from the object to the activity, like a read, so it sits after the files it removes."""
    nodes, edges = {}, []
    for key, o in result["objects"].items():
        nodes["O:" + key] = ("object", key)
    for k, e in enumerate(result["lineage"]):
        n = f"A:{k}"
        nodes[n] = ("activity", e)
        written = {object_key(ep) for ep in e["sinks"]}
        for ep in e["sources"]:
            if object_key(ep) not in written:
                edges.append(("O:" + object_key(ep), n, "read"))
        for ep in e["sinks"]:
            if ep.get("via") == "delete":
                edges.append(("O:" + object_key(ep), n, "delete"))
            else:
                edges.append((n, "O:" + object_key(ep), "write"))
    return nodes, list(dict.fromkeys(edges))


def _components(nodes, edges) -> list[list]:
    parent = {n: n for n in nodes}

    def find(n):
        while parent[n] != n:
            parent[n] = parent[parent[n]]
            n = parent[n]
        return n
    for a, b, _ in edges:
        parent[find(a)] = find(b)
    groups: dict = {}
    for n in nodes:
        groups.setdefault(find(n), []).append(n)
    return sorted(groups.values(), key=lambda g: (-len(g), list(nodes).index(g[0])))


def svg_lineage(result, ids: Ids, interactive=False) -> str:
    nodes, edges = lineage_graph(result)
    sizes = {n: (250, 50) if kind == "object" else (236, 50) for n, (kind, _) in nodes.items()}
    laid = []
    for comp in _components(nodes, edges):
        cset = set(comp)
        p, w, h = layered(comp, sizes, [(a, b) for a, b, _ in edges if a in cset], gap_x=70, gap_y=14)
        laid.append((p, w, h))
    # shelf packing: small flows sit side by side under the big ones
    limit = max([1500] + [w for _, w, _ in laid])
    pos, x0, y0, shelf_h, W = {}, 24.0, 24.0, 0.0, 560.0
    for p, w, h in laid:
        if x0 > 24 and x0 + w > limit + 24:
            x0, y0, shelf_h = 24.0, y0 + shelf_h + 34, 0.0
        for n, (x, y) in p.items():
            pos[n] = (x + x0, y + y0)
        x0 += w + 70
        shelf_h = max(shelf_h, h)
        W = max(W, x0 - 70 + 24)
    H = y0 + shelf_h + 70
    out = [_svg_open(W, H, f"Table and file lineage: {result['summary']['factory'] or ''}", interactive)]

    def box(n):
        return pos[n][0], pos[n][1], sizes[n][0], sizes[n][1]

    def dom(n):
        kind, v = nodes[n]
        return f"l-{ids.objs[v]}" if kind == "object" else f"l-a{n[2:]}"
    for a, b, role in edges:
        x1, y1, w1, h1 = box(a)
        x2, y2, w2, h2 = box(b)
        attrs = f' data-ends="{dom(a)} {dom(b)}"' if interactive else ""
        out.append(_edge(x1 + w1, y1 + h1 / 2, x2, y2 + h2 / 2, role, attrs=attrs, dashed=role == "delete",
                         label="deletes" if role == "delete" else None))
    for n in nodes:
        x, y, bw, bh = box(n)
        kind, v = nodes[n]
        if kind == "object":
            o = result["objects"][v]
            attrs = _node_attrs(dom(n), f"d-{ids.objs[v]}", f"{o['kind']} {o['object']}", interactive)
            out.append(_card(x, y, bw, bh, o["object"], f"{o['kind'] or ''} · {o['linked_service'] or '?'}",
                             OBJ_COLOR.get(o["kind"], "#546e7a"), [], attrs, dashed=not o["resolved"], fill="#fafbfd"))
        else:
            e = v
            aid = ids.acts[(e["pipeline"], e["activity"])]
            attrs = _node_attrs(dom(n), f"d-{aid}", f"{e['pipeline']} {e['activity']}", interactive)
            out.append(_card(x, y, bw, bh, e["activity"].rsplit("/", 1)[-1], f"{e['pipeline']} · {type_label(e['type'])}",
                             CAT_COLOR[CATEGORY.get(e["type"], "other")], _issues_for(result, pipeline=e["pipeline"], activity=e["activity"]),
                             attrs))
    out.append(_legend([("line", MARKERS["read"], "reads", False), ("line", MARKERS["write"], "writes", False),
                        ("line", MARKERS["delete"], "deletes", True), ("box", "#37474f", "name depends on run-time values", True)],
                       24, H - 22))
    out.append("</svg>")
    return "".join(out)


def render_svg(result: dict, view: str = "factory", interactive: bool = False, ids: Ids | None = None) -> str:
    ids = ids or Ids(result)
    if view == "factory":
        return svg_factory(result, ids, interactive) + "\n"
    if view == "lineage":
        return svg_lineage(result, ids, interactive) + "\n"
    return svg_pipeline(result, view, ids, interactive) + "\n"


# --------------------------------------------------------------------------- HTML detail panel

def _table(headers, rows) -> str:
    if not rows:
        return ""
    head = "".join(f"<th>{_h(x)}</th>" for x in headers)
    body = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows)
    return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"


def _code(text) -> str:
    return f"<code>{_h(text)}</code>"


def _pre(text) -> str:
    return f'<pre class="code">{_h(text)}</pre>'


def _go(detail, label) -> str:
    return f'<a href="#" data-go="{detail}">{_h(label)}</a>'


def _issue_list(issues, ids: Ids) -> str:
    if not issues:
        return '<p class="ok">No issues.</p>'
    items = []
    for i in issues:
        where = " / ".join(str(i[k]) for k in ("trigger", "pipeline", "activity", "dataset", "linked_service", "dataflow") if i.get(k))
        target = None
        if i.get("pipeline") and i.get("activity") and (i["pipeline"], i["activity"]) in ids.acts:
            target = f"d-{ids.acts[(i['pipeline'], i['activity'])]}"
        elif i.get("trigger") in ids.trigs:
            target = f"d-{ids.trigs[i['trigger']]}"
        elif i.get("pipeline") in ids.pipes:
            target = f"d-{ids.pipes[i['pipeline']]}"
        link = (_go(target, where) if target else _h(where)) + ": " if where else ""
        items.append(f'<li class="{_h(i["severity"])}"><span class="sev">{_h(i["severity"])}</span>{link}{_h(i["message"])}</li>')
    return '<ul class="issues">' + "".join(items) + "</ul>"


def _from_html(src) -> str:
    k = src["kind"]
    if k == "missing":
        return '<span class="bad">missing: required, no default</span>'
    if k == "default":
        return f'<span class="muted">not passed, so the default {_code(src.get("value"))} is used</span>'
    if k == "constant":
        return _code(src["value"])
    expr = src.get("expression")
    return f'<span title="{_h(expr)}">{_h(describe(src))}</span>' + (f"<br>{_code(_clip(expr, 160))}" if k == "expression" else "")


def _param_rows(params, declared=None) -> list:
    rows = []
    for p in params:
        name = _h(p["name"]) + ("" if declared is None or p["name"] in declared else ' <span class="bad">(not declared)</span>')
        rows.append([name, _from_html(p["from"])])
    if declared is not None:
        passed = {p["name"] for p in params}
        for n, spec in declared.items():
            if n not in passed:
                src = {"kind": "default", "value": spec["default"]} if spec["has_default"] else {"kind": "missing"}
                rows.append([_h(n), _from_html(src)])
    return rows


def _pipeline_detail(result, name, ids: Ids) -> str:
    p = result["pipelines"][name]
    pid = ids.pipes[name]
    parts = [f"<h2>{_h(name)}</h2>", '<p class="muted">Pipeline' + (f" in folder {_code(p['folder'])}" if p["folder"] else "") + "</p>"]
    if p["description"]:
        parts.append(f"<p>{_h(p['description'])}</p>")
    parts.append(f'<p><button type="button" class="open" data-view="{pid}">Open the activity graph \u2192</button></p>')
    who = []
    if p["triggered_by"]:
        who.append("Started by " + ", ".join(_go(f"d-{ids.trigs[t]}", t) for t in p["triggered_by"] if t in ids.trigs))
    if p["called_by"]:
        who.append("Run by " + ", ".join(_go(f"d-{ids.acts[(c['pipeline'], c['activity'])]}", f"{c['pipeline']} / {c['activity']}")
                                         for c in p["called_by"]))
    if p["calls"]:
        who.append("Runs " + ", ".join(_go(f"d-{ids.pipes[c]}", c) if c in ids.pipes else f'<span class="bad">{_h(c)} (not found)</span>'
                                       for c in p["calls"]))
    if who:
        parts.append("<p>" + "<br>".join(who) + "</p>")
    if p["parameters"]:
        rows = [[_h(n), _h(s["type"]), '<span class="bad">required</span>' if s["required"] else _code(s["default"]),
                 _h("; ".join(s["used_in"]) or "not used")] for n, s in p["parameters"].items()]
        parts += ["<h3>Parameters</h3>", _table(["Name", "Type", "Default", "Used in"], rows)]
    if p["variables"]:
        parts += ["<h3>Variables</h3>", _table(["Name", "Type"], [[_h(n), _h(v["type"])] for n, v in p["variables"].items()])]
    parts += ["<h3>Issues</h3>", _issue_list(_issues_for(result, pipeline=name), ids)]
    return "".join(parts)


def _endpoint_html(ep, ids) -> str:
    key = object_key(ep)
    label = ep["object"] + ("" if ep.get("resolved") else " (pattern)")
    via = ep.get("dataset") or ep.get("via")
    return (_go(f"d-{ids.objs[key]}", label) if key in ids.objs else _h(label)) + (f' <span class="muted">via {_h(via)}</span>' if via else "")


def _activity_detail(result, pname, a, ids: Ids) -> str:
    pid = ids.pipes[pname]
    aid = ids.acts[(pname, a["path"])]
    inside = f", inside {_code(a['container'])} ({_h(a['branch'])})" if a["container"] else ""
    parts = [f"<h2>{_h(a['name'])}</h2>",
             f'<p class="muted">{_h(type_label(a["type"]))} in {_go(f"d-{pid}", pname)}{inside}</p>',
             f'<p><button type="button" class="open" data-view="{pid}" data-go="d-{aid}">Show in the activity graph \u2192</button></p>']
    if a.get("description"):
        parts.append(f"<p>{_h(a['description'])}</p>")
    if a["state"] == "Inactive":
        parts.append('<p class="bad">Deactivated: skipped when the pipeline runs.</p>')
    if a["depends_on"]:
        rows = [[_h(d["activity"]), " ".join(f'<span class="cond c-{_h(c.lower())}">{_h(c)}</span>' for c in d["conditions"])]
                for d in a["depends_on"]]
        parts += ["<h3>Runs after</h3>", _table(["Activity", "When it has"], rows)]
    t = a["type"]
    if t == "ExecutePipeline":
        target = result["pipelines"].get(a.get("pipeline") or "")
        tlink = _go(f"d-{ids.pipes[a['pipeline']]}", a["pipeline"]) if target else f'<span class="bad">{_h(a.get("pipeline"))} (not found)</span>'
        parts.append(f"<p>Runs {tlink}" + ("" if a["wait_on_completion"] else " and <b>does not wait</b> for it to finish") + ".</p>")
        flow = next((f for f in result["parameter_flow"] if f["from"].get("activity") == a["path"] and f["from"]["name"] == pname), None)
        if flow and flow["parameters"]:
            rows = []
            for r in flow["parameters"]:
                pn = _h(r["parameter"]) + ("" if r["declared"] else ' <span class="bad">(not declared)</span>')
                rows.append([pn, _from_html(r["from"]), _h("; ".join(r["lands_in"]) or "-")])
            parts += ["<h3>Parameters passed</h3>", _table(["Child parameter", "Comes from", "Child uses it in"], rows)]
    refs = [("Reads dataset", r) for r in a.get("inputs") or []] + [("Writes dataset", r) for r in a.get("outputs") or []]
    if a.get("dataset"):
        refs.append(("Dataset", a["dataset"]))
    for label, r in refs:
        ds = result["datasets"].get(r["dataset"])
        parts.append(f"<h3>{label} {_h(r['dataset'])}</h3>" + ("" if ds else '<p class="bad">This dataset was not found.</p>'))
        parts.append(_table(["Dataset parameter", "Comes from"], _param_rows(r["parameters"], ds["parameters"] if ds else None)))
    if t == "ExecuteDataFlow":
        parts.append(f"<h3>Data flow {_h(a.get('dataflow'))}</h3>")
        comp = a.get("compute") or {}
        if comp.get("core_count"):
            parts.append(f"<p>{_h(comp['core_count'])} cores, {_h(comp.get('compute_type'))} compute</p>")
        for stream, ps in (a.get("dataset_parameters") or {}).items():
            parts.append(f'<p class="muted">Stream {_code(stream)}</p>' + _table(["Dataset parameter", "Comes from"], _param_rows(ps)))
    if a.get("procedure"):
        parts.append(f"<h3>Stored procedure</h3><p>{_code(a['procedure'])} on {_h(a.get('linked_service'))}</p>")
        if a.get("procedure_parameters"):
            parts.append(_table(["Parameter", "Comes from"], _param_rows(a["procedure_parameters"])))
    if (a.get("source") or {}).get("query"):
        parts += ["<h3>Source query</h3>", _pre(a["source"]["query"])]
    if (a.get("sink") or {}).get("pre_copy_script"):
        parts += ["<h3>Pre-copy script</h3>", _pre(a["sink"]["pre_copy_script"])]
    for s in a.get("scripts") or []:
        parts += [f"<h3>Script ({_h(s.get('type'))})</h3>", _pre(s.get("text"))]
    for key, label in (("expression", "Expression"), ("items", "Items"), ("condition", "Condition"), ("value", "Value"), ("url", "URL")):
        if a.get(key):
            parts += [f"<h3>{label}</h3>", _pre(a[key])]
    if t == "ForEach":
        parts.append("<p>" + ("Runs one item at a time." if a.get("is_sequential") else f"Runs up to {_h(a.get('batch_count'))} items at once.") + "</p>")
    if t == "Switch" and a.get("cases"):
        parts.append("<p>Cases: " + ", ".join(_code(c) for c in a["cases"]) + ", and a default.</p>")
    if a.get("variable"):
        parts.append(f"<p>Sets variable {_code(a['variable'])}.</p>")
    for e in result["lineage"]:
        if e["pipeline"] == pname and e["activity"] == a["path"]:
            if e["sources"]:
                parts.append("<h3>Reads</h3><ul>" + "".join(f"<li>{_endpoint_html(x, ids)}</li>" for x in e["sources"]) + "</ul>")
            if e["sinks"]:
                parts.append("<h3>Writes</h3><ul>" + "".join(f"<li>{_endpoint_html(x, ids)}</li>" for x in e["sinks"]) + "</ul>")
    pol = a.get("policy")
    if pol:
        parts.append(f'<p class="muted">Timeout {_h(pol.get("timeout"))}, retries {_h(pol.get("retry"))}'
                     + (", secure input" if pol.get("secure_input") else "") + (", secure output" if pol.get("secure_output") else "") + "</p>")
    parts += ["<h3>Issues</h3>", _issue_list(_issues_for(result, pipeline=pname, activity=a["path"]), ids)]
    return "".join(parts)


def _trigger_detail(result, name, ids: Ids) -> str:
    t = result["triggers"][name]
    parts = [f"<h2>{_h(name)}</h2>", f'<p class="muted">{_h(_trigger_type(t))}, {_h((t["runtime_state"] or "").lower())}</p>']
    if t.get("schedule"):
        parts += ["<h3>Schedule</h3>", _pre(json.dumps(t["schedule"], indent=2))]
    for tp in t["pipelines"]:
        target = result["pipelines"].get(tp["pipeline"] or "")
        link = _go(f"d-{ids.pipes[tp['pipeline']]}", tp["pipeline"]) if target else f'<span class="bad">{_h(tp["pipeline"])} (not found)</span>'
        parts.append(f"<h3>Starts {link}</h3>")
        parts.append(_table(["Pipeline parameter", "Comes from"], _param_rows(tp["parameters"], target["parameters"] if target else None))
                     or "<p>No parameters.</p>")
    parts += ["<h3>Issues</h3>", _issue_list(_issues_for(result, trigger=name), ids)]
    return "".join(parts)


def _object_detail(result, key, ids: Ids) -> str:
    o = result["objects"][key]
    parts = [f"<h2>{_h(o['object'])}</h2>", f'<p class="muted">{_h(o["kind"])} on {_h(o["linked_service"])} ({_h(o["store"])})</p>']
    if not o["resolved"]:
        parts.append("<p>This name depends on run-time values. The parts in braces come from parameters, loop items or expressions.</p>")
    for label, role in (("Read by", "read_by"), ("Written by", "written_by")):
        if o[role]:
            items = []
            for who in o[role]:
                p, path = who.split("/", 1)
                items.append(f"<li>{_go(f'd-{ids.acts[(p, path)]}', who)}</li>")
            parts.append(f"<h3>{label}</h3><ul>{''.join(items)}</ul>")
    return "".join(parts)


def _overview(result, ids: Ids) -> str:
    def tree(n):
        if n.get("missing"):
            label = f'<span class="bad">{_h(n["pipeline"])} (not found)</span>'
        else:
            label = _go(f"d-{ids.pipes[n['pipeline']]}", n["pipeline"]) + (' <span class="bad">(loops back)</span>' if n.get("cycle") else "")
        trig = f' <span class="muted">\u2190 {_h(", ".join(n["triggers"]))}</span>' if n.get("triggers") else ""
        kids = "".join(tree(c) for c in n.get("children") or [])
        return f"<li>{label}{trig}" + (f"<ul>{kids}</ul>" if kids else "") + "</li>"
    legend = "".join(f'<span class="key"><i style="background:{CAT_COLOR[k]}"></i>{_h(v)}</span>' for k, v in CAT_LABEL.items())
    conds = "".join(f'<span class="key"><i style="background:{c}"></i>{_h(k.lower())}</span>' for k, c in COND_COLOR.items())
    return ("<h2>Overview</h2>"
            '<p class="hint">Click a pipeline, trigger or arrow for details. Open a pipeline to see its activities laid out '
            "the way the ADF canvas shows them, with loops and branches drawn as boxes around what they run. The Lineage view "
            "shows which tables and files each activity reads and writes. A number on a card counts its errors (red) or "
            "warnings (amber).</p>"
            f'<p class="legend"><b>Activities:</b> {legend}</p><p class="legend"><b>Runs on:</b> {conds}</p>'
            f"<h3>Issues</h3>{_issue_list(result['issues'], ids)}"
            f'<h3>Run hierarchy</h3><ul class="tree">{"".join(tree(n) for n in result["hierarchy"])}</ul>')


HTML_STYLE = """
*{box-sizing:border-box}
body{margin:0;font:14px/1.45 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;color:#1b2533;background:#f5f7fa}
header{padding:16px 24px;background:#1b2533;color:#fff}
header h1{margin:0;font-size:20px}
header p{margin:4px 0 0;color:#c6d0dd}
header a{color:#9cc3ff}
.stats{display:flex;flex-wrap:wrap;gap:8px;margin-top:10px}
.stat{background:#2b3a4f;border-radius:6px;padding:4px 10px;font-size:13px}
.stat b{font-size:15px}
.stat.err{background:#8e1f1f}
.stat.warn{background:#7a5200}
nav{display:flex;flex-wrap:wrap;gap:6px;align-items:center;padding:8px 12px;background:#fff;border-bottom:1px solid #d8dee8;position:sticky;top:0;z-index:3}
nav button,nav select{border:1px solid #c9d3e0;background:#fff;border-radius:6px;padding:4px 10px;cursor:pointer;font:13px system-ui,sans-serif;color:#1b2533}
nav button.on{background:#1b2533;color:#fff;border-color:#1b2533}
nav .sep{flex:1}
main{display:flex;min-height:calc(100vh - 160px)}
#map{flex:1;overflow:auto;padding:12px;background:#fff;border-right:1px solid #d8dee8}
#map svg{display:block;height:auto}
#panel{width:460px;max-width:100%;overflow:auto;padding:16px 20px;max-height:calc(100vh - 50px);position:sticky;top:46px}
#panel h2{margin:0 0 4px;font-size:18px;overflow-wrap:anywhere}
#panel h3{margin:18px 0 6px;font-size:14px}
table{border-collapse:collapse;width:100%;font-size:12.5px;margin:6px 0;background:#fff}
th,td{border:1px solid #d8dee8;padding:4px 6px;text-align:left;vertical-align:top;overflow-wrap:anywhere}
th{background:#eef3fb}
code{font:12px ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;background:#eef1f5;padding:1px 4px;border-radius:3px;overflow-wrap:anywhere}
pre.code{font:12px ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;background:#1b2533;color:#e6edf3;padding:10px;border-radius:6px;overflow:auto;white-space:pre-wrap;overflow-wrap:anywhere}
.bad{color:#c62828}
.muted{color:#5b6b82}
.ok{color:#2e7d32}
.hint{font-size:12.5px;color:#5b6b82}
.legend{font-size:12.5px;margin:4px 0}
.key{display:inline-flex;align-items:center;gap:4px;margin-right:10px}
.key i{display:inline-block;width:12px;height:12px;border-radius:3px}
.cond{display:inline-block;border-radius:4px;padding:0 6px;font-size:11.5px;color:#fff;margin-right:4px}
.c-succeeded{background:#2e7d32}.c-failed{background:#c62828}.c-completed{background:#1565c0}.c-skipped{background:#757575}
ul.issues{list-style:none;padding:0;margin:8px 0}
ul.issues li{padding:6px 8px;border-radius:6px;margin-bottom:6px;background:#fff;border-left:4px solid #8aa0bd;font-size:13px}
ul.issues li.error{border-color:#c62828;background:#fff4f4}
ul.issues li.warning{border-color:#d98200;background:#fff8ec}
.sev{font-size:11px;text-transform:uppercase;font-weight:700;color:#5b6b82;margin-right:4px}
li.error .sev{color:#c62828}
li.warning .sev{color:#a86500}
.tree{padding-left:18px}.tree ul{padding-left:18px}
button.back,button.open{border:1px solid #c9d3e0;background:#fff;border-radius:6px;padding:3px 10px;cursor:pointer}
button.back{margin-bottom:10px}
[data-detail]{cursor:pointer}
[data-detail]:focus{outline:none}
.card:hover>rect.body,.card:focus>rect.body{stroke-width:2.4}
.edge:hover path.line,.edge:focus path.line{stroke-width:3}
svg.focus .card,svg.focus .edge{opacity:.25}
svg.focus .on{opacity:1}
.card.selected>rect.body{stroke:#f0a000;stroke-width:3}
@media (max-width:900px){main{flex-direction:column}#panel{width:auto;max-height:none;position:static}}
"""

HTML_SCRIPT = """
(function(){
  var panel=document.getElementById('panel'), map=document.getElementById('map');
  var views=Array.prototype.slice.call(document.querySelectorAll('.view')), pick=document.getElementById('pick');
  var zoom=1, current=views[0];
  function svgOf(v){return v.querySelector('svg');}
  function setZoom(z){zoom=Math.max(0.25,Math.min(2.5,z));var s=svgOf(current);s.removeAttribute('height');s.style.width=(s.viewBox.baseVal.width*zoom)+'px';}
  function fit(){var s=svgOf(current);setZoom(Math.min(1,(map.clientWidth-24)/s.viewBox.baseVal.width));}
  function clear(){views.forEach(function(v){var s=svgOf(v);s.classList.remove('focus');
    s.querySelectorAll('.on,.selected').forEach(function(n){n.classList.remove('on','selected');});});}
  function showView(id, keepHash){
    var next=document.getElementById('view-'+id)||views[0];
    views.forEach(function(v){v.hidden=v!==next;}); current=next;
    var isPipe=current.id.indexOf('view-p')===0;
    document.querySelectorAll('nav [data-tab]').forEach(function(b){b.classList.toggle('on',b.getAttribute('data-tab')===(isPipe?'pipeline':current.id.slice(5)));});
    if(isPipe){pick.value=current.id.slice(5);}
    clear(); fit(); map.scrollTop=0; map.scrollLeft=0;
    if(!keepHash){history.replaceState(null,'','#'+encodeURIComponent(current.getAttribute('data-name')));}
  }
  function mark(el){
    var s=el.closest('svg'); s.classList.add('focus'); el.classList.add('on','selected');
    var p=el.parentNode; while(p&&p!==s){if(p.classList&&p.classList.contains('card')){p.classList.add('on');} p=p.parentNode;}
    el.querySelectorAll('.card,.edge').forEach(function(c){c.classList.add('on');});
    if(el.hasAttribute('data-ends')){el.getAttribute('data-ends').split(' ').forEach(function(x){var n=document.getElementById(x);if(n){n.classList.add('on');}});}
    else{s.querySelectorAll('.edge[data-ends]').forEach(function(e){var ends=e.getAttribute('data-ends').split(' ');
      if(ends.indexOf(el.id)>=0){e.classList.add('on');ends.forEach(function(x){var n=document.getElementById(x);if(n){n.classList.add('on');}});}});}
  }
  function showDetail(id, el){
    var found=false;
    panel.querySelectorAll('section').forEach(function(s){s.hidden=s.id!==id; if(s.id===id){found=true;}});
    if(!found){panel.querySelector('#overview').hidden=false;}
    clear(); if(el){mark(el);}
    panel.scrollTop=0;
    if(el&&window.innerWidth<900){panel.scrollIntoView({block:'start'});}
  }
  function go(detail){
    var el=current.querySelector('[data-detail="'+detail+'"]');
    showDetail(detail, el); if(el){el.scrollIntoView({block:'nearest',inline:'nearest'});}
  }
  document.querySelectorAll('svg [data-detail]').forEach(function(el){
    el.addEventListener('click',function(ev){ev.stopPropagation();showDetail(el.getAttribute('data-detail'),el);});
    el.addEventListener('keydown',function(ev){if(ev.key==='Enter'||ev.key===' '){ev.preventDefault();ev.stopPropagation();showDetail(el.getAttribute('data-detail'),el);}});
  });
  views.forEach(function(v){svgOf(v).addEventListener('click',function(){showDetail(v.id.indexOf('view-p')===0?'d-'+v.id.slice(5):'overview',null);});});
  document.querySelectorAll('nav [data-tab]').forEach(function(b){b.addEventListener('click',function(){
    var t=b.getAttribute('data-tab'); if(t==='pipeline'){showView(pick.value);showDetail('d-'+pick.value,null);}else{showView(t);showDetail('overview',null);}});});
  pick.addEventListener('change',function(){showView(pick.value);showDetail('d-'+pick.value,null);});
  document.querySelectorAll('nav [data-zoom]').forEach(function(b){b.addEventListener('click',function(){var a=b.getAttribute('data-zoom');
    if(a==='in')setZoom(zoom*1.2);else if(a==='out')setZoom(zoom/1.2);else if(a==='fit')fit();else setZoom(1);});});
  panel.addEventListener('click',function(ev){
    var v=ev.target.closest('[data-view]'), t=ev.target.closest('[data-go]');
    if(v){ev.preventDefault();showView(v.getAttribute('data-view'));go(v.getAttribute('data-go')||('d-'+v.getAttribute('data-view')));return;}
    if(t){ev.preventDefault();go(t.getAttribute('data-go'));return;}
    if(ev.target.closest('button.back')){showDetail('overview',null);}
  });
  function fromHash(){
    var h=decodeURIComponent(location.hash.slice(1)), id='factory';
    views.forEach(function(v){if(v.getAttribute('data-name')===h){id=v.id.slice(5);}});
    showView(id,true); showDetail(id.charAt(0)==='p'?'d-'+id:'overview',null);
  }
  window.addEventListener('hashchange',fromHash);
  fromHash();
})();
"""


def _safe_url(url: str) -> bool:
    u = (url or "").strip()
    if re.match(r"(?i)^[a-z][a-z0-9+.-]*:", u):
        return bool(re.match(r"(?i)^https?://", u))
    return bool(u)


def render_html(result: dict, title: str = "Pipeline map", links: list | None = None) -> str:
    """One self-contained page: factory, pipeline and lineage views, with a detail panel for every item."""
    ids = Ids(result)
    s = result["summary"]
    stats = [("pipeline", s["pipelines"], ""), ("activity", s["activities"], ""), ("trigger", s["triggers"], ""),
             ("dataset", s["datasets"], ""), ("table or file", s["objects"], ""),
             ("error", s["errors"], "err" if s["errors"] else ""), ("warning", s["warnings"], "warn" if s["warnings"] else "")]
    stat_html = "".join(f'<span class="stat {c}"><b>{n}</b> {_h(_plural(n, w).split(" ", 1)[1].replace("table or files", "tables and files"))}</span>'
                        for w, n, c in stats)
    views = [f'<div class="view" id="view-factory" data-name="factory">{svg_factory(result, ids, True)}</div>',
             f'<div class="view" id="view-lineage" data-name="lineage" hidden>{svg_lineage(result, ids, True)}</div>']
    options = []
    for name, pid in ids.pipes.items():
        views.append(f'<div class="view" id="view-{pid}" data-name="{_h(name)}" hidden>{svg_pipeline(result, name, ids, True)}</div>')
        options.append(f'<option value="{pid}">{_h(name)}</option>')
    back = '<button class="back" type="button">\u2190 Overview</button>'
    sections = [f'<section id="overview">{_overview(result, ids)}</section>']
    for name, pid in ids.pipes.items():
        sections.append(f'<section id="d-{pid}" hidden>{back}{_pipeline_detail(result, name, ids)}</section>')
        for a in result["pipelines"][name]["activities"]:
            sections.append(f'<section id="d-{ids.acts[(name, a["path"])]}" hidden>{back}{_activity_detail(result, name, a, ids)}</section>')
    for name, tid in ids.trigs.items():
        sections.append(f'<section id="d-{tid}" hidden>{back}{_trigger_detail(result, name, ids)}</section>')
    for key, oid in ids.objs.items():
        sections.append(f'<section id="d-{oid}" hidden>{back}{_object_detail(result, key, ids)}</section>')
    nav = ('<nav aria-label="Views"><button type="button" data-tab="factory">Factory</button>'
           '<button type="button" data-tab="pipeline">Pipeline</button>'
           f'<select id="pick" aria-label="Pipeline">{"".join(options)}</select>'
           '<button type="button" data-tab="lineage">Lineage</button><span class="sep"></span>'
           '<button type="button" data-zoom="out" aria-label="Zoom out">\u2212</button>'
           '<button type="button" data-zoom="in" aria-label="Zoom in">+</button>'
           '<button type="button" data-zoom="fit">Fit</button><button type="button" data-zoom="reset">100%</button></nav>')
    head_links = "".join(f' \u00b7 <a href="{_h(url)}">{_h(label)}</a>' for label, url in (links or []) if _safe_url(url))
    return ("<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n"
            "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n"
            f"<title>{_h(title)}</title>\n<style>{HTML_STYLE}</style>\n</head>\n<body>\n"
            f"<header><h1>{_h(title)}</h1><p>Generated by <a href=\"{REPO_URL}\">adf-pipeline-mapper</a> {_h(result['version'])}"
            f" from {_h(s['input'] or 'no')} input.{head_links}</p><div class=\"stats\">{stat_html}</div></header>\n"
            f"{nav}\n<main><div id=\"map\">{''.join(views)}</div>\n<aside id=\"panel\">\n" + "\n".join(sections) +
            f"\n</aside></main>\n<script>{HTML_SCRIPT}</script>\n</body>\n</html>\n")
