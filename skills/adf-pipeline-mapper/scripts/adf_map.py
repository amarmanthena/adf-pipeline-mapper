#!/usr/bin/env python3
"""Map Azure Data Factory and Synapse pipelines: activity graph, parameter flow and table lineage.

Reads the JSON that a factory keeps in git (pipeline/, dataset/, linkedService/, trigger/,
dataflow/, integrationRuntime/ and factory/ folders) or an ARM template export
(ARMTemplateForFactory.json, or a Synapse workspace template), and builds one map of:

- every pipeline's activities, their dependency conditions and their nesting inside
  ForEach, Until, If Condition and Switch,
- Execute Pipeline chains and the triggers that start them,
- how trigger, global, pipeline and dataset parameters pass down each chain, with
  missing and misspelt parameters flagged,
- which tables and files each Copy, Data Flow, Lookup, Script and stored procedure
  activity reads and writes.

The result is written as JSON, Markdown, a Mermaid diagram, SVG pictures and one
self-contained interactive HTML page. Standard library only, Python 3.11 or newer.

Usage:
    python adf_map.py PATH [PATH ...] [--out DIR] [--format all|json|md|mermaid|svg|html]
                      [--view factory|lineage|PIPELINE] [--title TEXT] [--link LABEL=URL] [--strict]
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

TOOL_VERSION = "0.2.0"
REPO_URL = "https://github.com/amarmanthena/adf-pipeline-mapper"
MAX_FILE_BYTES = 20 * 1024 * 1024

# Folder names used by ADF and Synapse git integration, mapped to the map's sections.
FOLDERS = {
    "pipeline": "pipelines", "dataset": "datasets", "linkedservice": "linked_services",
    "trigger": "triggers", "dataflow": "dataflows", "integrationruntime": "integration_runtimes",
    "factory": "factory", "credential": "credentials",
}
# ARM resource types (Data Factory and Synapse), mapped the same way.
ARM_TYPES = {
    "pipelines": "pipelines", "datasets": "datasets", "linkedservices": "linked_services",
    "triggers": "triggers", "dataflows": "dataflows", "integrationruntimes": "integration_runtimes",
    "globalparameters": "global_parameters", "credentials": "credentials",
}
CONTAINERS = {"ForEach", "Until", "IfCondition", "Switch"}
CONDITION_ORDER = ["Succeeded", "Failed", "Completed", "Skipped"]

# --------------------------------------------------------------------------- expression patterns
PARAM_RE = re.compile(r"pipeline\(\)\s*\.\s*parameters\s*(?:\.\s*([A-Za-z_]\w*)|\[\s*'([^']+)'\s*\])")
GLOBAL_RE = re.compile(r"pipeline\(\)\s*\.\s*globalParameters\s*(?:\.\s*([A-Za-z_]\w*)|\[\s*'([^']+)'\s*\])")
VAR_RE = re.compile(r"\bvariables\(\s*'([^']+)'\s*\)")
ACT_RE = re.compile(r"\bactivity\(\s*'([^']+)'\s*\)")
ITEM_RE = re.compile(r"\bitem\(\)")
DSPARAM_RE = re.compile(r"\bdataset\(\)\s*\.\s*([A-Za-z_]\w*)")
LSPARAM_RE = re.compile(r"\blinkedService\(\)\s*\.\s*([A-Za-z_]\w*)")
TRIGGER_RE = re.compile(r"\btrigger\(\)\s*\.\s*((?:outputs\s*\.\s*)?[A-Za-z_]\w*(?:\s*\.\s*[A-Za-z_]\w*)*)")
SYSTEM_RE = re.compile(r"pipeline\(\)\s*\.\s*(RunId|TriggerTime|TriggerName|TriggerId|TriggerType|Pipeline|DataFactory|"
                       r"GroupId|TriggeredByPipelineName|TriggeredByPipelineRunId)\b")
ARM_PARAM_RE = re.compile(r"^\[parameters\('([^']+)'\)\]$")
ARM_NAME_RE = re.compile(r"'/([^']+)'\s*\)\s*\]$")
SECRET_CS_RE = re.compile(r"(?i)\b(password|pwd|accountkey|sharedaccesskey|sharedaccesssignature|sig|client_secret)\s*=\s*[^;]*")
SQL_COMMENT_RE = re.compile(r"--[^\n]*|/\*.*?\*/", re.S)
_NAME = r"((?:\[[^\]]+\]|\"[^\"]+\"|[A-Za-z_#][\w$#]*)(?:\.(?:\[[^\]]+\]|\"[^\"]+\"|[A-Za-z_#][\w$#]*)){0,3})"
SQL_READ_RE = re.compile(r"(?i)\b(?:from|join|using)\s+" + _NAME)
SQL_WRITE_RE = re.compile(r"(?i)\b(?:insert\s+into|insert|merge\s+into|merge|update|truncate\s+table|delete\s+from|into)\s+" + _NAME)
SQL_EXEC_RE = re.compile(r"(?i)\bexec(?:ute)?\s+" + _NAME)
SQL_NOT_TABLES = {"select", "where", "set", "values", "with", "as", "on", "table", "into", "from", "top", "statistics",
                  "dbo", "openjson", "string_split", "(select", "lateral"}


class MapError(Exception):
    """Raised for files that cannot be read as factory JSON."""


# --------------------------------------------------------------------------- expression helpers

def raw_text(value) -> str | None:
    """The text of a value as written: unwraps {"value": ..., "type": "Expression"}."""
    if isinstance(value, dict) and "value" in value and set(value) <= {"value", "type"}:
        inner = value["value"]
        if isinstance(inner, dict):
            return raw_text(inner)
        return inner if isinstance(inner, str) else json.dumps(inner)
    if isinstance(value, str):
        return value
    if value is None:
        return None
    return json.dumps(value)


def is_expression(text: str | None) -> bool:
    if not isinstance(text, str):
        return False
    if text.startswith("@@"):
        return "@{" in text
    return text.startswith("@") or "@{" in text


def _names(pattern, text: str) -> list[str]:
    out = []
    for m in pattern.finditer(text):
        name = next((g for g in m.groups() if g), None)
        if name and name not in out:
            out.append(name)
    return out


def expression_refs(text: str | None) -> dict:
    """Everything an expression refers to. Empty for a constant."""
    if not is_expression(text):
        return {}
    refs = {
        "parameters": _names(PARAM_RE, text),
        "global_parameters": _names(GLOBAL_RE, text),
        "variables": _names(VAR_RE, text),
        "activities": _names(ACT_RE, text),
        "dataset_parameters": _names(DSPARAM_RE, text),
        "linked_service_parameters": _names(LSPARAM_RE, text),
        "system": _names(SYSTEM_RE, text),
        "trigger": [re.sub(r"\s+", "", t) for t in _names(TRIGGER_RE, text)],
    }
    if ITEM_RE.search(text):
        refs["item"] = True
    return {k: v for k, v in refs.items() if v}


_EXACT = [
    ("pipeline_parameter", re.compile(r"^@\s*" + PARAM_RE.pattern + r"\s*$")),
    ("global_parameter", re.compile(r"^@\s*" + GLOBAL_RE.pattern + r"\s*$")),
    ("variable", re.compile(r"^@\s*variables\(\s*'([^']+)'\s*\)\s*$")),
    ("dataset_parameter", re.compile(r"^@\s*dataset\(\)\s*\.\s*([A-Za-z_]\w*)\s*$")),
    ("linked_service_parameter", re.compile(r"^@\s*linkedService\(\)\s*\.\s*([A-Za-z_]\w*)\s*$")),
    ("system", re.compile(r"^@\s*" + SYSTEM_RE.pattern + r"\s*$")),
    ("activity_output", re.compile(r"^@\s*activity\(\s*'([^']+)'\s*\)(?:\s*\.\s*[A-Za-z_]\w*|\[[^\]]*\])*\s*$")),
    ("trigger", re.compile(r"^@\s*trigger\(\)\s*\.\s*([\w.\s]+?)\s*$")),
    ("item", re.compile(r"^@\s*item\(\)((?:\s*\.\s*[A-Za-z_]\w*)*)\s*$")),
]


def classify(value) -> dict:
    """Says where a passed value comes from: a constant, a parameter, a variable, an activity's output..."""
    text = raw_text(value)
    if not is_expression(text):
        shown = text if isinstance(text, str) else json.dumps(value)
        return {"kind": "constant", "value": shown[1:] if isinstance(shown, str) and shown.startswith("@@") else shown}
    for kind, pattern in _EXACT:
        m = pattern.match(text)
        if m:
            name = next((g for g in m.groups() if g is not None), "")
            if kind in ("item", "trigger"):
                name = re.sub(r"\s+", "", name).lstrip(".")
            out = {"kind": kind, "expression": text}
            if kind == "item":
                out["field"] = name or None
            elif kind == "trigger":
                out["name"] = name
            else:
                out["name"] = name
            return out
    return {"kind": "expression", "expression": text, "refs": expression_refs(text)}


def describe(src: dict) -> str:
    """Short text for a classified value, as shown in the outputs."""
    k = src["kind"]
    if k == "constant":
        return repr(src["value"]) if isinstance(src["value"], str) else str(src["value"])
    if k == "pipeline_parameter":
        return f"pipeline parameter {src['name']}"
    if k == "global_parameter":
        return f"global parameter {src['name']}"
    if k == "variable":
        return f"variable {src['name']}"
    if k == "dataset_parameter":
        return f"dataset parameter {src['name']}"
    if k == "linked_service_parameter":
        return f"linked service parameter {src['name']}"
    if k == "system":
        return f"system value {src['name']}"
    if k == "activity_output":
        return f"output of {src['name']}"
    if k == "trigger":
        return f"trigger {src['name']}"
    if k == "item":
        return "current item" + (f" .{src['field']}" if src.get("field") else "")
    return "expression"


# --------------------------------------------------------------------------- template resolution

def _split_args(text: str) -> list[str]:
    args, depth, cur, quote = [], 0, [], False
    i = 0
    while i < len(text):
        c = text[i]
        if quote:
            cur.append(c)
            if c == "'":
                if i + 1 < len(text) and text[i + 1] == "'":
                    cur.append("'")
                    i += 1
                else:
                    quote = False
        elif c == "'":
            quote = True
            cur.append(c)
        elif c in "([":
            depth += 1
            cur.append(c)
        elif c in ")]":
            depth -= 1
            cur.append(c)
        elif c == "," and depth == 0:
            args.append("".join(cur).strip())
            cur = []
        else:
            cur.append(c)
        i += 1
    if cur or args:
        args.append("".join(cur).strip())
    return args


def _eval(expr: str, env) -> tuple[str, bool]:
    """Evaluate the small subset of the expression language that names tables and paths."""
    e = expr.strip()
    if len(e) >= 2 and e[0] == "'" and e[-1] == "'":
        return e[1:-1].replace("''", "'"), True
    m = re.fullmatch(r"concat\((.*)\)", e, re.S)
    if m:
        parts = [_eval(a, env) for a in _split_args(m.group(1))]
        return "".join(p for p, _ in parts), all(ok for _, ok in parts)
    for pattern in (DSPARAM_RE, PARAM_RE, LSPARAM_RE):
        m = re.fullmatch(pattern.pattern, e)
        if m:
            name = next(g for g in m.groups() if g)
            return env(pattern, name)
    m = re.fullmatch(r"item\(\)((?:\s*\.\s*[A-Za-z_]\w*)*)", e)
    if m:
        return "{item" + re.sub(r"\s+", "", m.group(1)) + "}", False
    m = re.fullmatch(r"variables\(\s*'([^']+)'\s*\)", e)
    if m:
        return "{" + m.group(1) + "}", False
    m = re.fullmatch(r"pipeline\(\)\s*\.\s*globalParameters\s*\.\s*([A-Za-z_]\w*)", e)
    if m:
        return "{" + m.group(1) + "}", False
    m = re.match(r"([A-Za-z_]\w*)\(", e)
    return "{" + (m.group(1) + "(...)" if m else e) + "}", False


def resolve_template(value, env) -> tuple[str | None, bool]:
    """Turn a dataset or query value into text, putting {placeholders} where it depends on run time."""
    text = raw_text(value)
    if text is None:
        return None, True
    if not is_expression(text):
        return (text[1:] if text.startswith("@@") else text), True
    if text.startswith("@") and not text.startswith("@{"):
        return _eval(text[1:], env)
    out, ok, pos = [], True, 0
    for m in re.finditer(r"@\{(.*?)\}", text, re.S):
        out.append(text[pos:m.start()])
        part, good = _eval(m.group(1), env)
        out.append(part)
        ok = ok and good
        pos = m.end()
    out.append(text[pos:])
    return "".join(out), ok


def _placeholder_env(pattern, name):
    return "{" + name + "}", False


# --------------------------------------------------------------------------- loading

def _read_json(path: Path):
    if path.stat().st_size > MAX_FILE_BYTES:
        raise MapError(f"{path.name} is larger than {MAX_FILE_BYTES // (1024 * 1024)} MB")
    try:
        return json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MapError(f"{path.name} is not valid JSON: {exc}") from None


def _guess_kind(obj: dict) -> str | None:
    props = obj.get("properties") if isinstance(obj, dict) else None
    if not isinstance(props, dict):
        return None
    if "activities" in props:
        return "pipelines"
    if "pipelines" in props or "pipeline" in props and str(props.get("type", "")).endswith("Trigger"):
        return "triggers"
    if props.get("type") in ("MappingDataFlow", "Flowlet", "WranglingDataFlow"):
        return "dataflows"
    if "linkedServiceName" in props:
        return "datasets"
    if props.get("type") in ("SelfHosted", "Managed"):
        return "integration_runtimes"
    if "globalParameters" in props:
        return "factory"
    if "typeProperties" in props and "type" in props:
        return "linked_services"
    return None


def _arm_unescape(obj):
    """ARM templates escape a leading [ as [[. Undo that so values read as they do in git."""
    if isinstance(obj, str):
        return obj[1:] if obj.startswith("[[") else obj
    if isinstance(obj, list):
        return [_arm_unescape(x) for x in obj]
    if isinstance(obj, dict):
        return {k: _arm_unescape(v) for k, v in obj.items()}
    return obj


def _arm_name(name: str) -> str:
    m = ARM_NAME_RE.search(name or "")
    if m:
        return m.group(1)
    return (name or "").rsplit("/", 1)[-1]


def load_inputs(paths: list[Path]) -> tuple[dict, list]:
    """Collect raw resources by section from folders, single files and ARM templates."""
    raw = {k: {} for k in ("pipelines", "datasets", "linked_services", "triggers", "dataflows",
                           "integration_runtimes", "credentials")}
    raw["factory"] = None
    raw["global_parameters"] = {}
    sources = []
    issues = []
    files: list[tuple[Path, Path]] = []
    for p in paths:
        if p.is_dir():
            files += [(f, p) for f in sorted(p.rglob("*.json")) if f.is_file()]
        elif p.is_file():
            files.append((p, p.parent))
        else:
            issues.append(_issue("error", "input-missing", f"{p} does not exist"))
    for f, base in files:
        rel = _relative(f, base)
        try:
            obj = _read_json(f)
        except MapError as exc:
            issues.append(_issue("error", "bad-file", str(exc), file=rel))
            continue
        if isinstance(obj, dict) and isinstance(obj.get("resources"), list):
            sources.append({"kind": "arm", "file": rel})
            arm_params = {k: (v or {}).get("defaultValue") for k, v in (obj.get("parameters") or {}).items() if isinstance(v, dict)}
            for res in obj["resources"]:
                if not isinstance(res, dict):
                    continue
                rtype = str(res.get("type", "")).lower()
                if not (rtype.startswith("microsoft.datafactory/factories") or rtype.startswith("microsoft.synapse/workspaces")):
                    continue
                parts = rtype.split("/")
                section = ARM_TYPES.get(parts[2]) if len(parts) > 2 else "factory"
                if section is None:
                    continue
                res = _arm_unescape(res)
                if section == "global_parameters":
                    raw["global_parameters"].update(res.get("properties") or {})
                    continue
                if section == "factory":
                    fname = res.get("name", "")
                    m = re.match(r"^\[parameters\('([^']+)'\)\]$", fname)
                    fname = (arm_params.get(m.group(1)) or m.group(1)) if m else _arm_name(fname)
                    raw["factory"] = {"name": fname,
                                      "properties": res.get("properties") or {}, "file": rel}
                    continue
                name = _arm_name(res.get("name", ""))
                raw[section].setdefault(name, {"name": name, "properties": res.get("properties") or {}, "file": rel})
            continue
        if not isinstance(obj, dict) or "name" not in obj:
            continue
        folder = f.parent.name.lower()
        section = FOLDERS.get(folder) or _guess_kind(obj)
        if section is None:
            continue
        if not any(s["kind"] == "git" for s in sources):
            sources.append({"kind": "git", "file": rel})
        if section == "factory":
            raw["factory"] = {"name": obj.get("name"), "properties": obj.get("properties") or {}, "file": rel}
            continue
        name = str(obj["name"])
        if name in raw[section]:
            issues.append(_issue("warning", "duplicate-name",
                                 f"{section[:-1].replace('_', ' ')} {name} is defined twice; kept {raw[section][name]['file']}",
                                 file=rel))
            continue
        raw[section][name] = {"name": name, "properties": obj.get("properties") or {}, "file": rel}
    return {"raw": raw, "sources": sources}, issues


def _relative(path: Path, base: Path) -> str:
    try:
        return path.relative_to(base).as_posix()
    except ValueError:
        return path.name


def _issue(severity, code, message, **where) -> dict:
    out = {"severity": severity, "code": code, "message": message}
    out.update({k: v for k, v in where.items() if v is not None})
    return out


# --------------------------------------------------------------------------- linked services, datasets, data flows

def _secret_kind(value) -> str | None:
    if isinstance(value, dict):
        t = value.get("type")
        if t == "AzureKeyVaultSecret":
            return "key_vault"
        if t == "SecureString":
            inner = value.get("value")
            if isinstance(inner, str) and ARM_PARAM_RE.match(inner):
                return "arm_parameter"
            return "inline"
    return None


SECRET_KEYS = {"password", "accountkey", "sastoken", "sasuri", "servicePrincipalKey".lower(), "clientsecret",
               "accesstoken", "apikey", "x-api-key", "secret", "accesskey", "secretaccesskey", "privatekeycontent",
               "passphrase", "encryptedcredential", "key", "token", "connectionstring"}


def redact_properties(obj, path="", found=None):
    """Copy linked service properties with every secret replaced, and note where each secret lives."""
    found = [] if found is None else found
    if isinstance(obj, dict):
        kind = _secret_kind(obj)
        if kind:
            entry = {"property": path, "kind": kind}
            if kind == "key_vault":
                entry["secret_name"] = raw_text(obj.get("secretName"))
                entry["store"] = (obj.get("store") or {}).get("referenceName")
            found.append(entry)
            if kind == "key_vault":
                return {"type": "AzureKeyVaultSecret", "store": (obj.get("store") or {}).get("referenceName"),
                        "secretName": raw_text(obj.get("secretName"))}
            return {"type": "SecureString", "value": "***"}
        return {k: redact_properties(v, f"{path}.{k}" if path else k, found) for k, v in obj.items()}
    if isinstance(obj, list):
        return [redact_properties(v, f"{path}[{i}]", found) for i, v in enumerate(obj)]
    if isinstance(obj, str):
        if ARM_PARAM_RE.match(obj) and path.rsplit(".", 1)[-1].lower() in SECRET_KEYS:
            found.append({"property": path, "kind": "arm_parameter"})
            return obj
        if SECRET_CS_RE.search(obj):
            found.append({"property": path, "kind": "inline"})
            return SECRET_CS_RE.sub(lambda m: m.group(1) + "=***", obj)
    return obj


def parse_linked_service(entry: dict) -> dict:
    props = entry["properties"]
    secrets: list = []
    type_props = redact_properties(props.get("typeProperties") or {}, found=secrets)
    tp = props.get("typeProperties") or {}
    auth = tp.get("authenticationType") or ("managed_identity" if not secrets and props.get("type") in (
        "AzureSqlDatabase", "AzureBlobFS", "AzureBlobStorage", "AzureSqlDW", "AzureKeyVault", "AzureDatabricks") else None)
    cs = raw_text(tp.get("connectionString")) or ""
    if re.search(r"(?i)user id|uid=", cs) or tp.get("userName"):
        auth = auth or "sql_login"
    return {
        "file": entry["file"], "type": props.get("type"), "description": props.get("description"),
        "connect_via": (props.get("connectVia") or {}).get("referenceName"),
        "parameters": _params(props.get("parameters")), "authentication": auth,
        "secrets": secrets, "type_properties": type_props, "annotations": props.get("annotations") or [],
    }


def _params(params) -> dict:
    out = {}
    for name, spec in (params or {}).items():
        spec = spec if isinstance(spec, dict) else {}
        has_default = "defaultValue" in spec
        out[name] = {"type": spec.get("type"), "default": spec.get("defaultValue") if has_default else None,
                     "has_default": has_default, "required": not has_default}
    return out


LOCATION_KEYS = ("container", "fileSystem", "bucketName", "folderPath", "fileName", "wildcardFolderPath")


def parse_dataset(entry: dict) -> dict:
    props = entry["properties"]
    tp = props.get("typeProperties") or {}
    lsref = props.get("linkedServiceName") or {}
    location = tp.get("location") if isinstance(tp.get("location"), dict) else {}
    fields = {}
    for key in ("schema", "table", "tableName", "relativeUrl", "collectionName", "collection", "path"):
        if key in tp and not isinstance(tp[key], list):
            fields[key] = tp[key]
    for key in LOCATION_KEYS:
        if key in location:
            fields[key] = location[key]
    return {
        "file": entry["file"], "type": props.get("type"), "description": props.get("description"),
        "folder": (props.get("folder") or {}).get("name"),
        "linked_service": lsref.get("referenceName"),
        "linked_service_parameters": {k: raw_text(v) for k, v in (lsref.get("parameters") or {}).items()},
        "parameters": _params(props.get("parameters")),
        "location_type": location.get("type"),
        "fields": {k: raw_text(v) for k, v in fields.items()},
    }


def parse_dataflow(entry: dict) -> dict:
    props = entry["properties"]
    tp = props.get("typeProperties") or {}

    def streams(key):
        out = []
        for s in tp.get(key) or []:
            dsref = s.get("dataset") or {}
            out.append({"name": s.get("name"), "dataset": dsref.get("referenceName"),
                        "linked_service": (s.get("linkedService") or {}).get("referenceName"),
                        "inline": not dsref})
        return out

    script = tp.get("scriptLines") or ([tp["script"]] if tp.get("script") else [])
    return {"file": entry["file"], "type": props.get("type"), "description": props.get("description"),
            "folder": (props.get("folder") or {}).get("name"), "sources": streams("sources"), "sinks": streams("sinks"),
            "transformations": [t.get("name") for t in tp.get("transformations") or []],
            "script_lines": len(script)}


# --------------------------------------------------------------------------- pipelines and activities

def _walk_strings(obj, path=""):
    if isinstance(obj, dict):
        if set(obj) <= {"value", "type"} and "value" in obj and not isinstance(obj["value"], (dict, list)):
            yield path, raw_text(obj)
            return
        for k, v in obj.items():
            yield from _walk_strings(v, f"{path}.{k}" if path else k)
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            yield from _walk_strings(v, f"{path}[{i}]")
    elif isinstance(obj, str):
        yield path, obj


NESTED_KEYS = {"activities", "ifTrueActivities", "ifFalseActivities", "defaultActivities"}


def _own_fields(act: dict) -> dict:
    """An activity's JSON without the activities nested in it, which are mapped on their own."""
    out = {k: v for k, v in act.items() if k not in ("name", "type", "dependsOn", "userProperties", "description")}
    tp = dict(out.get("typeProperties") or {})
    for key in NESTED_KEYS:
        tp.pop(key, None)
    if "cases" in tp:
        tp["cases"] = [{"value": c.get("value")} for c in tp["cases"]]
    out["typeProperties"] = tp
    return out


def _dsref(ref: dict | None) -> dict | None:
    if not isinstance(ref, dict) or not ref.get("referenceName"):
        return None
    params = ref.get("parameters") or {}
    return {"dataset": ref["referenceName"],
            "parameters": [{"name": k, "value": raw_text(v), "from": classify(v)} for k, v in params.items()]}


def parse_activity(act: dict, pipeline: str, container: str | None, branch: str | None, depth: int, out: list) -> dict:
    name = str(act.get("name", ""))
    path = f"{container}/{name}" if container else name
    tp = act.get("typeProperties") or {}
    typ = act.get("type")
    a = {
        "name": name, "type": typ, "path": path, "container": container, "branch": branch, "depth": depth,
        "description": act.get("description"),
        "state": act.get("state", "Active"),
        "depends_on": [{"activity": d.get("activity"), "conditions": list(d.get("dependencyConditions") or [])}
                       for d in act.get("dependsOn") or []],
    }
    if act.get("policy"):
        p = act["policy"]
        a["policy"] = {"timeout": p.get("timeout"), "retry": p.get("retry"),
                       "retry_interval_seconds": p.get("retryIntervalInSeconds"),
                       "secure_input": bool(p.get("secureInput")), "secure_output": bool(p.get("secureOutput"))}
    if act.get("linkedServiceName"):
        a["linked_service"] = act["linkedServiceName"].get("referenceName")
    if act.get("inputs"):
        a["inputs"] = [r for r in (_dsref(x) for x in act["inputs"]) if r]
    if act.get("outputs"):
        a["outputs"] = [r for r in (_dsref(x) for x in act["outputs"]) if r]
    if tp.get("dataset"):
        a["dataset"] = _dsref(tp["dataset"])
    if typ == "Copy":
        src, sink = tp.get("source") or {}, tp.get("sink") or {}
        a["source"] = {"type": src.get("type"),
                       "query": raw_text(src.get("sqlReaderQuery") or src.get("query")),
                       "procedure": raw_text(src.get("sqlReaderStoredProcedureName"))}
        a["sink"] = {"type": sink.get("type"), "write_behavior": sink.get("writeBehavior"),
                     "pre_copy_script": raw_text(sink.get("preCopyScript")),
                     "procedure": raw_text(sink.get("sqlWriterStoredProcedureName")),
                     "table_option": sink.get("tableOption")}
        a["source"] = {k: v for k, v in a["source"].items() if v is not None}
        a["sink"] = {k: v for k, v in a["sink"].items() if v is not None}
        a["staging"] = bool(tp.get("enableStaging"))
    elif typ == "Lookup":
        src = tp.get("source") or {}
        a["source"] = {k: v for k, v in {"type": src.get("type"),
                                         "query": raw_text(src.get("sqlReaderQuery") or src.get("query")),
                                         "procedure": raw_text(src.get("sqlReaderStoredProcedureName"))}.items() if v}
        a["first_row_only"] = tp.get("firstRowOnly", True)
    elif typ == "ExecutePipeline":
        a["pipeline"] = (tp.get("pipeline") or {}).get("referenceName")
        a["wait_on_completion"] = bool(tp.get("waitOnCompletion", True))
        a["parameters"] = [{"name": k, "value": raw_text(v), "from": classify(v)} for k, v in (tp.get("parameters") or {}).items()]
    elif typ == "ExecuteDataFlow":
        df = tp.get("dataflow") or {}
        a["dataflow"] = df.get("referenceName")
        a["dataflow_parameters"] = [{"name": k, "value": raw_text(v), "from": classify(v)} for k, v in (df.get("parameters") or {}).items()]
        a["dataset_parameters"] = {stream: [{"name": k, "value": raw_text(v), "from": classify(v)} for k, v in (ps or {}).items()]
                                   for stream, ps in (df.get("datasetParameters") or {}).items()}
        comp = tp.get("compute") or {}
        a["compute"] = {"core_count": comp.get("coreCount"), "compute_type": comp.get("computeType")}
        if tp.get("integrationRuntime"):
            a["integration_runtime"] = tp["integrationRuntime"].get("referenceName")
    elif typ in ("SqlServerStoredProcedure", "SqlPoolStoredProcedure"):
        a["procedure"] = raw_text(tp.get("storedProcedureName"))
        a["procedure_parameters"] = [{"name": k, "value": raw_text((v or {}).get("value")), "from": classify((v or {}).get("value"))}
                                     for k, v in (tp.get("storedProcedureParameters") or {}).items()]
    elif typ == "Script":
        a["scripts"] = [{"type": s.get("type"), "text": raw_text(s.get("text"))} for s in tp.get("scripts") or []]
    elif typ in ("SetVariable", "AppendVariable"):
        a["variable"] = tp.get("variableName")
        a["value"] = raw_text(tp.get("value"))
        a["set_pipeline_return"] = bool(tp.get("setSystemVariable"))
    elif typ == "ForEach":
        a["items"] = raw_text(tp.get("items"))
        a["is_sequential"] = bool(tp.get("isSequential", False))
        a["batch_count"] = tp.get("batchCount") or (None if a["is_sequential"] else 20)
    elif typ == "Until":
        a["expression"] = raw_text(tp.get("expression"))
        a["timeout"] = tp.get("timeout")
    elif typ == "IfCondition":
        a["expression"] = raw_text(tp.get("expression"))
    elif typ == "Switch":
        a["expression"] = raw_text(tp.get("on"))
        a["cases"] = [str(c.get("value")) for c in tp.get("cases") or []]
    elif typ == "Filter":
        a["items"] = raw_text(tp.get("items"))
        a["condition"] = raw_text(tp.get("condition"))
    elif typ in ("WebActivity", "WebHook", "AzureFunctionActivity"):
        a["method"] = tp.get("method")
        a["url"] = raw_text(tp.get("url") or tp.get("functionName"))
    elif typ == "Wait":
        a["wait_seconds"] = raw_text(tp.get("waitTimeInSeconds"))
    elif typ == "Fail":
        a["message"] = raw_text(tp.get("message"))
    elif typ in ("DatabricksNotebook", "SynapseNotebook"):
        a["notebook"] = raw_text(tp.get("notebookPath") or (tp.get("notebook") or {}).get("referenceName"))

    # every reference the activity's own expressions make, and where
    refs: dict = {}
    uses = []
    for where, text in _walk_strings(_own_fields(act)):
        r = expression_refs(text)
        if not r:
            continue
        uses.append({"where": where, "refs": r})
        for k, v in r.items():
            if k == "item":
                refs["item"] = True
                continue
            bucket = refs.setdefault(k, [])
            bucket += [x for x in v if x not in bucket]
    a["refs"] = refs
    a["_uses"] = uses
    out.append(a)

    if typ in ("ForEach", "Until"):
        a["children"] = {"loop": [parse_activity(c, pipeline, path, "loop", depth + 1, out)["path"]
                                  for c in tp.get("activities") or []]}
    elif typ == "IfCondition":
        a["children"] = {
            "true": [parse_activity(c, pipeline, path, "true", depth + 1, out)["path"] for c in tp.get("ifTrueActivities") or []],
            "false": [parse_activity(c, pipeline, path, "false", depth + 1, out)["path"] for c in tp.get("ifFalseActivities") or []],
        }
    elif typ == "Switch":
        kids = {}
        for case in tp.get("cases") or []:
            key = f"case:{case.get('value')}"
            kids[key] = [parse_activity(c, pipeline, path, key, depth + 1, out)["path"] for c in case.get("activities") or []]
        kids["default"] = [parse_activity(c, pipeline, path, "default", depth + 1, out)["path"]
                           for c in tp.get("defaultActivities") or []]
        a["children"] = kids
    return a


def parse_pipeline(name: str, entry: dict) -> dict:
    props = entry["properties"]
    activities: list = []
    top = [parse_activity(a, name, None, None, 0, activities)["path"] for a in props.get("activities") or []
           if isinstance(a, dict)]
    variables = {k: {"type": (v or {}).get("type"), "default": (v or {}).get("defaultValue")}
                 for k, v in (props.get("variables") or {}).items()}
    return {
        "file": entry["file"], "description": props.get("description"),
        "folder": (props.get("folder") or {}).get("name"), "concurrency": props.get("concurrency"),
        "annotations": props.get("annotations") or [], "parameters": _params(props.get("parameters")),
        "variables": variables, "top_level": top, "activities": activities,
    }


def parse_trigger(entry: dict) -> dict:
    props = entry["properties"]
    tp = props.get("typeProperties") or {}
    entries = props.get("pipelines") or ([props["pipeline"]] if props.get("pipeline") else [])
    pipes = []
    for e in entries:
        pref = (e or {}).get("pipelineReference") or {}
        pipes.append({"pipeline": pref.get("referenceName"),
                      "parameters": [{"name": k, "value": raw_text(v), "from": classify(v)}
                                     for k, v in ((e or {}).get("parameters") or {}).items()]})
    typ = props.get("type")
    schedule = None
    if typ == "ScheduleTrigger":
        rec = tp.get("recurrence") or {}
        schedule = {k: rec.get(k) for k in ("frequency", "interval", "startTime", "endTime", "timeZone", "schedule") if rec.get(k)}
    elif typ == "TumblingWindowTrigger":
        schedule = {k: tp.get(k) for k in ("frequency", "interval", "startTime", "endTime", "delay", "maxConcurrency") if tp.get(k)}
    elif typ in ("BlobEventsTrigger", "CustomEventsTrigger"):
        schedule = {k: tp.get(k) for k in ("blobPathBeginsWith", "blobPathEndsWith", "events", "subjectBeginsWith") if tp.get(k)}
    return {"file": entry["file"], "type": typ, "runtime_state": props.get("runtimeState"),
            "description": props.get("description"), "schedule": schedule, "pipelines": pipes}


# --------------------------------------------------------------------------- lineage

def _dataset_endpoint(ref: dict | None, model: dict, pipe: dict) -> dict | None:
    """Where a dataset reference points, with dataset parameters filled in from the activity."""
    if not ref:
        return None
    name = ref["dataset"]
    ds = model["datasets"].get(name)
    if ds is None:
        return {"dataset": name, "object": None, "resolved": False, "missing": True}
    passed = {p["name"]: p["value"] for p in ref.get("parameters") or []}

    def env(pattern, pname):
        if pattern is DSPARAM_RE:
            if pname in passed:
                return resolve_template(passed[pname], pipe_env)
            spec = ds["parameters"].get(pname)
            if spec and spec["has_default"] and isinstance(spec["default"], str):
                return resolve_template(spec["default"], pipe_env)
            return "{" + pname + "}", False
        return "{" + pname + "}", False

    def pipe_env(pattern, pname):
        return "{" + pname + "}", False

    f = ds["fields"]
    parts = {k: resolve_template(v, env) for k, v in f.items() if v is not None}
    ok = all(good for _, good in parts.values())
    val = {k: v for k, (v, _) in parts.items()}
    if "table" in val or "tableName" in val:
        table = val.get("table") or val.get("tableName")
        obj = f"{val['schema']}.{table}" if val.get("schema") else table
        kind = "table"
    elif any(k in val for k in LOCATION_KEYS):
        root = val.get("container") or val.get("fileSystem") or val.get("bucketName")
        segs = [s.strip("/") for s in (root, val.get("folderPath"), val.get("fileName")) if s]
        obj = "/".join(segs) or None
        kind = "file"
    elif "relativeUrl" in val:
        obj, kind = (val["relativeUrl"] or "").split("?", 1)[0] or val["relativeUrl"], "api"
        ok = "{" not in obj
    elif "collectionName" in val or "collection" in val:
        obj, kind = val.get("collectionName") or val.get("collection"), "collection"
    else:
        obj, kind = None, "query"
    ls = model["linked_services"].get(ds["linked_service"] or "")
    return {"dataset": name, "linked_service": ds["linked_service"], "store": ls["type"] if ls else None,
            "kind": kind, "object": obj, "resolved": ok and obj is not None}


def _clean_name(name: str) -> str:
    parts = re.findall(r"\[([^\]]+)\]|\"([^\"]+)\"|([^.\[\]\"]+)", name)
    return ".".join(a or b or c for a, b, c in parts)


def sql_objects(sql: str | None) -> dict:
    """Best-effort tables a SQL text reads and writes, from FROM/JOIN/USING and INSERT/MERGE/UPDATE/TRUNCATE."""
    if not sql:
        return {"reads": [], "writes": [], "procedures": []}
    body = SQL_COMMENT_RE.sub(" ", sql)
    body = re.sub(r"'(?:[^']|'')*'", "''", body)
    ctes = {m.lower() for m in re.findall(r"(?i)(?:with|,)\s*([A-Za-z_]\w*)\s+as\s*\(", body)}

    def collect(pattern):
        out = []
        for m in pattern.finditer(body):
            name = _clean_name(m.group(1))
            low = name.lower()
            if low in SQL_NOT_TABLES or low in ctes or low.startswith("@") or low.startswith("#"):
                continue
            if name not in out:
                out.append(name)
        return out

    writes = collect(SQL_WRITE_RE)
    reads = [r for r in collect(SQL_READ_RE) if r not in writes or re.search(
        r"(?i)\b(?:from|join|using)\s+" + re.escape(r), body)]
    reads = [r for r in reads if r not in writes]
    return {"reads": reads, "writes": writes, "procedures": collect(SQL_EXEC_RE)}


def _query_endpoints(query: str | None, base: dict | None) -> list[dict]:
    text, ok = resolve_template(query, _placeholder_env)
    objs = sql_objects(text)
    out = []
    for t in objs["reads"]:
        out.append({"dataset": base.get("dataset") if base else None, "linked_service": base.get("linked_service") if base else None,
                    "store": base.get("store") if base else None, "kind": "table", "object": t,
                    "resolved": "{" not in t, "via": "query"})
    return out


def build_lineage(model: dict) -> list[dict]:
    lineage = []
    for pname, pipe in model["pipelines"].items():
        for a in pipe["activities"]:
            typ = a["type"]
            entry = {"pipeline": pname, "activity": a["path"], "type": typ, "sources": [], "sinks": []}
            if typ == "Copy":
                src = _dataset_endpoint((a.get("inputs") or [None])[0], model, pipe)
                sink = _dataset_endpoint((a.get("outputs") or [None])[0], model, pipe)
                if a["source"].get("query"):
                    entry["sources"] = _query_endpoints(a["source"]["query"], src) or ([src] if src else [])
                elif a["source"].get("procedure"):
                    entry["sources"] = [dict(src or {}, kind="procedure", object=_clean_name(a["source"]["procedure"]),
                                             resolved=True, via="procedure")]
                elif src:
                    entry["sources"] = [src]
                if sink:
                    if a["sink"].get("procedure"):
                        sink = dict(sink, kind="procedure", object=_clean_name(a["sink"]["procedure"]), resolved=True, via="procedure")
                    entry["sinks"] = [sink]
            elif typ == "ExecuteDataFlow":
                df = model["dataflows"].get(a.get("dataflow") or "")
                if df:
                    for key, streams in (("sources", df["sources"]), ("sinks", df["sinks"])):
                        for s in streams:
                            if not s["dataset"]:
                                continue
                            ref = {"dataset": s["dataset"],
                                   "parameters": [{"name": p["name"], "value": p["value"], "from": p["from"]}
                                                  for p in a.get("dataset_parameters", {}).get(s["name"], [])]}
                            ep = _dataset_endpoint(ref, model, pipe)
                            if ep:
                                ep["stream"] = s["name"]
                                entry[key].append(ep)
            elif typ == "Lookup":
                src = _dataset_endpoint(a.get("dataset"), model, pipe)
                if a.get("source", {}).get("query"):
                    entry["sources"] = _query_endpoints(a["source"]["query"], src) or ([src] if src else [])
                elif src:
                    entry["sources"] = [src]
            elif typ in ("GetMetadata", "Validation"):
                src = _dataset_endpoint(a.get("dataset"), model, pipe)
                entry["sources"] = [src] if src else []
            elif typ == "Delete":
                src = _dataset_endpoint(a.get("dataset"), model, pipe)
                entry["sinks"] = [dict(src, via="delete")] if src else []
            elif typ in ("SqlServerStoredProcedure", "SqlPoolStoredProcedure"):
                ls = model["linked_services"].get(a.get("linked_service") or "")
                entry["sinks"] = [{"linked_service": a.get("linked_service"), "store": ls["type"] if ls else None,
                                   "kind": "procedure", "object": _clean_name(a.get("procedure") or ""), "resolved": True,
                                   "via": "procedure"}]
            elif typ == "Script":
                ls = model["linked_services"].get(a.get("linked_service") or "")
                base = {"linked_service": a.get("linked_service"), "store": ls["type"] if ls else None}
                for s in a.get("scripts") or []:
                    text, _ = resolve_template(s["text"], _placeholder_env)
                    objs = sql_objects(text)
                    entry["sources"] += [dict(base, kind="table", object=t, resolved="{" not in t, via="script") for t in objs["reads"]]
                    entry["sinks"] += [dict(base, kind="table", object=t, resolved="{" not in t, via="script") for t in objs["writes"]]
                    entry["sinks"] += [dict(base, kind="procedure", object=t, resolved=True, via="script") for t in objs["procedures"]]
            else:
                continue
            entry["sources"] = [e for e in entry["sources"] if e and e.get("object")]
            entry["sinks"] = [e for e in entry["sinks"] if e and e.get("object")]
            if entry["sources"] or entry["sinks"]:
                lineage.append(entry)
    return lineage


def object_key(ep: dict) -> str:
    return f"{ep.get('linked_service') or '?'}:{ep['object']}"


def build_objects(lineage: list[dict]) -> dict:
    objects: dict = {}
    for entry in lineage:
        who = f"{entry['pipeline']}/{entry['activity']}"
        for role, eps in (("read_by", entry["sources"]), ("written_by", entry["sinks"])):
            for ep in eps:
                key = object_key(ep)
                o = objects.setdefault(key, {"object": ep["object"], "kind": ep.get("kind"),
                                             "linked_service": ep.get("linked_service"), "store": ep.get("store"),
                                             "resolved": ep.get("resolved", False), "read_by": [], "written_by": []})
                if who not in o[role]:
                    o[role].append(who)
    return dict(sorted(objects.items()))


# --------------------------------------------------------------------------- checks

def _check_passed(params: list[dict], target: dict, where: dict, issues: list, what: str) -> list[str]:
    passed = {p["name"] for p in params}
    declared = target["parameters"]
    missing = [n for n, spec in declared.items() if spec["required"] and n not in passed]
    for n in missing:
        issues.append(_issue("error", "missing-parameter",
                             f"{what} does not pass required parameter {n}, which has no default", **where))
    for n in sorted(passed - set(declared)):
        close = [d for d in declared if d.lower() == n.lower() or _similar(d, n)]
        hint = f" (did you mean {close[0]}?)" if close else ""
        issues.append(_issue("warning", "unknown-parameter", f"{what} passes {n}, which the target does not declare{hint}", **where))
    return missing


def _similar(a: str, b: str) -> bool:
    if abs(len(a) - len(b)) > 2:
        return False
    a, b = a.lower(), b.lower()
    if sorted(a) == sorted(b):
        return True
    diff = sum(1 for x, y in zip(a, b) if x != y) + abs(len(a) - len(b))
    return diff <= 1


def _upstream(a: dict, by_path: dict, siblings: dict) -> set[str]:
    """Names of activities that are certain to have run before a (dependencies, and those of its containers)."""
    seen: set = set()
    cur = a
    while cur:
        group = siblings.get((cur["container"], cur["branch"]), {})
        stack = [d["activity"] for d in cur["depends_on"]]
        while stack:
            n = stack.pop()
            if n in seen or n not in group:
                continue
            seen.add(n)
            stack += [d["activity"] for d in group[n]["depends_on"]]
        cur = by_path.get(cur["container"]) if cur["container"] else None
        if cur:
            seen.add(cur["name"])
    return seen


def check_pipeline(pname: str, pipe: dict, model: dict, issues: list) -> None:
    by_path = {a["path"]: a for a in pipe["activities"]}
    siblings: dict = {}
    names_seen: dict = {}
    for a in pipe["activities"]:
        siblings.setdefault((a["container"], a["branch"]), {})[a["name"]] = a
        names_seen.setdefault(a["name"], []).append(a["path"])
    for n, paths in names_seen.items():
        if len(paths) > 1:
            issues.append(_issue("error", "duplicate-activity", f"activity name {n} is used {len(paths)} times; names must be unique in a pipeline",
                                 pipeline=pname))
    declared_globals = model["factory"]["global_parameters"]
    used_params: set = set()
    used_globals: set = set()
    loop_parents = {a["path"] for a in pipe["activities"] if a["type"] == "ForEach" and not a.get("is_sequential")}

    for a in pipe["activities"]:
        where = {"pipeline": pname, "activity": a["path"]}
        group = siblings[(a["container"], a["branch"])]
        for d in a["depends_on"]:
            if d["activity"] not in group:
                other = names_seen.get(d["activity"])
                msg = (f"depends on {d['activity']}, which is in a different container" if other
                       else f"depends on {d['activity']}, which does not exist")
                issues.append(_issue("error", "missing-dependency", msg, **where))
            bad = [c for c in d["conditions"] if c not in CONDITION_ORDER]
            if bad:
                issues.append(_issue("error", "bad-condition", f"unknown dependency condition {', '.join(bad)}", **where))
        refs = a["refs"]
        for n in refs.get("parameters", []):
            used_params.add(n)
            if n not in pipe["parameters"]:
                issues.append(_issue("error", "undeclared-parameter",
                                     f"uses pipeline().parameters.{n}, which this pipeline does not declare", **where))
        for n in refs.get("global_parameters", []):
            used_globals.add(n)
            if n not in declared_globals:
                issues.append(_issue("error", "undeclared-global-parameter",
                                     f"uses global parameter {n}, which the factory does not declare", **where))
        for n in refs.get("variables", []):
            if n not in pipe["variables"]:
                issues.append(_issue("error", "undeclared-variable", f"uses variable {n}, which this pipeline does not declare", **where))
        if refs.get("item") and not _inside(a, by_path, {"ForEach", "Filter"}) and a["type"] not in ("Filter",):
            issues.append(_issue("error", "item-outside-loop", "uses item() but is not inside a ForEach", **where))
        ups = _upstream(a, by_path, siblings)
        inner = {by_path[p]["name"] for kids in (a.get("children") or {}).values() for p in kids} if a["type"] == "Until" else set()
        for n in refs.get("activities", []):
            if n not in names_seen:
                issues.append(_issue("error", "missing-activity-reference", f"reads activity('{n}'), which does not exist", **where))
            elif n not in ups and n not in inner and n != a["name"]:
                issues.append(_issue("warning", "activity-not-upstream",
                                     f"reads the output of {n}, but does not run after it, so the value may not exist yet", **where))
        if a["type"] in ("SetVariable", "AppendVariable") and a.get("variable"):
            if a.get("variable") not in pipe["variables"] and not a.get("set_pipeline_return"):
                issues.append(_issue("error", "undeclared-variable",
                                     f"sets variable {a['variable']}, which this pipeline does not declare", **where))
            loop = _enclosing(a, by_path, loop_parents)
            if loop and a["type"] == "SetVariable":
                issues.append(_issue("warning", "variable-in-parallel-loop",
                                     f"sets pipeline variable {a['variable']} inside parallel ForEach {loop}; iterations overwrite each other", **where))
        if a["type"] == "ExecutePipeline":
            target = model["pipelines"].get(a.get("pipeline") or "")
            if target is None:
                issues.append(_issue("error", "missing-pipeline", f"runs pipeline {a.get('pipeline')}, which was not found", **where))
            else:
                _check_passed(a["parameters"], target, where, issues, f"Execute Pipeline to {a['pipeline']}")
            if not a["wait_on_completion"]:
                after = [b["name"] for b in group.values()
                         if any(d["activity"] == a["name"] and "Succeeded" in d["conditions"] for d in b["depends_on"])]
                if after:
                    issues.append(_issue("warning", "no-wait-before-dependents",
                                         f"does not wait for {a.get('pipeline')} to finish, but {', '.join(after)} runs on its success",
                                         **where))
        if a["type"] == "ExecuteDataFlow" and a.get("dataflow") and a["dataflow"] not in model["dataflows"]:
            issues.append(_issue("error", "missing-dataflow", f"runs data flow {a['dataflow']}, which was not found", **where))
        if a.get("linked_service") and a["linked_service"] not in model["linked_services"]:
            issues.append(_issue("error", "missing-linked-service", f"uses linked service {a['linked_service']}, which was not found", **where))
        refs_ds = list(a.get("inputs") or []) + list(a.get("outputs") or []) + ([a["dataset"]] if a.get("dataset") else [])
        for r in refs_ds:
            _check_dataset_ref(r, model, where, issues)
        if a["type"] == "ExecuteDataFlow" and a.get("dataflow") in model["dataflows"]:
            df = model["dataflows"][a["dataflow"]]
            for s in df["sources"] + df["sinks"]:
                if s["dataset"]:
                    _check_dataset_ref({"dataset": s["dataset"], "parameters": a["dataset_parameters"].get(s["name"], [])},
                                       model, where, issues, stream=s["name"])
        if a["state"] == "Inactive":
            issues.append(_issue("info", "inactive-activity", "is deactivated and is skipped when the pipeline runs", **where))
    for group_key, group in siblings.items():
        cyc = _dependency_cycle(group)
        if cyc:
            issues.append(_issue("error", "dependency-cycle", "activities depend on each other in a loop: " + " -> ".join(cyc),
                                 pipeline=pname, activity=group_key[0]))
    for n in pipe["parameters"]:
        if n not in used_params:
            issues.append(_issue("info", "unused-parameter", f"parameter {n} is declared but never used", pipeline=pname))
    pipe["_used_globals"] = sorted(used_globals)


def _inside(a, by_path, types) -> bool:
    cur = by_path.get(a["container"]) if a["container"] else None
    while cur:
        if cur["type"] in types:
            return True
        cur = by_path.get(cur["container"]) if cur["container"] else None
    return False


def _enclosing(a, by_path, loop_parents) -> str | None:
    cur = a["container"]
    while cur:
        if cur in loop_parents:
            return cur
        cur = by_path[cur]["container"] if cur in by_path else None
    return None


def _dependency_cycle(group: dict) -> list[str] | None:
    state: dict = {}
    stack: list = []

    def visit(n):
        state[n] = 1
        stack.append(n)
        for d in group[n]["depends_on"]:
            m = d["activity"]
            if m not in group:
                continue
            if state.get(m) == 1:
                return stack[stack.index(m):] + [m]
            if m not in state:
                found = visit(m)
                if found:
                    return found
        stack.pop()
        state[n] = 2
        return None

    for n in group:
        if n not in state:
            found = visit(n)
            if found:
                return list(reversed(found))
    return None


def _check_dataset_ref(r: dict, model: dict, where: dict, issues: list, stream: str | None = None) -> None:
    ds = model["datasets"].get(r["dataset"])
    label = f"dataset {r['dataset']}" + (f" (stream {stream})" if stream else "")
    if ds is None:
        issues.append(_issue("error", "missing-dataset", f"uses {label}, which was not found", **where))
        return
    _check_passed(r.get("parameters") or [], ds, where, issues, f"reference to {label}")


def check_factory(model: dict, issues: list) -> None:
    for name, ds in model["datasets"].items():
        if ds["linked_service"] and ds["linked_service"] not in model["linked_services"]:
            issues.append(_issue("error", "missing-linked-service", f"dataset {name} uses linked service {ds['linked_service']}, which was not found",
                                 dataset=name))
        used = set()
        for v in ds["fields"].values():
            used |= set(expression_refs(v).get("dataset_parameters", []))
        for v in ds["linked_service_parameters"].values():
            used |= set(expression_refs(v).get("dataset_parameters", []))
        for p in used - set(ds["parameters"]):
            issues.append(_issue("error", "undeclared-dataset-parameter", f"dataset {name} uses dataset().{p}, which it does not declare",
                                 dataset=name))
    for name, ls in model["linked_services"].items():
        if ls["connect_via"] and ls["connect_via"] != "AutoResolveIntegrationRuntime" and \
                ls["connect_via"] not in model["integration_runtimes"]:
            issues.append(_issue("warning", "missing-integration-runtime",
                                 f"linked service {name} runs on integration runtime {ls['connect_via']}, which was not found",
                                 linked_service=name))
    for name, df in model["dataflows"].items():
        for s in df["sources"] + df["sinks"]:
            if s["dataset"] and s["dataset"] not in model["datasets"]:
                issues.append(_issue("error", "missing-dataset", f"data flow {name} stream {s['name']} uses dataset {s['dataset']}, which was not found",
                                     dataflow=name))
    for name, t in model["triggers"].items():
        if t["runtime_state"] == "Stopped":
            issues.append(_issue("info", "trigger-stopped", f"trigger {name} is stopped, so it starts nothing", trigger=name))
        for tp in t["pipelines"]:
            target = model["pipelines"].get(tp["pipeline"] or "")
            if target is None:
                issues.append(_issue("error", "missing-pipeline", f"trigger {name} starts pipeline {tp['pipeline']}, which was not found",
                                     trigger=name))
                continue
            _check_passed(tp["parameters"], target, {"trigger": name, "pipeline": tp["pipeline"]}, issues, f"trigger {name}")


# --------------------------------------------------------------------------- hierarchy and parameter flow

def _calls(pipe: dict) -> list[dict]:
    return [a for a in pipe["activities"] if a["type"] == "ExecutePipeline"]


def build_hierarchy(model: dict, issues: list) -> list[dict]:
    called = {a.get("pipeline") for p in model["pipelines"].values() for a in _calls(p)}
    triggered: dict = {}
    for tname, t in model["triggers"].items():
        for tp in t["pipelines"]:
            triggered.setdefault(tp["pipeline"], []).append(tname)
    cycles_seen: set = set()

    def node(name, via=None, path=()):
        out = {"pipeline": name, "via": via}
        if name not in model["pipelines"]:
            out["missing"] = True
            return out
        if name in path:
            out["cycle"] = True
            loop = tuple(path[path.index(name):]) + (name,)
            key = frozenset(loop)
            if key not in cycles_seen:
                cycles_seen.add(key)
                issues.append(_issue("error", "pipeline-cycle", "Execute Pipeline loop: " + " -> ".join(loop), pipeline=name))
            return out
        if len(path) > 25:
            out["truncated"] = True
            return out
        out["triggers"] = triggered.get(name, [])
        out["children"] = [node(a.get("pipeline"), a["path"], path + (name,)) for a in _calls(model["pipelines"][name])]
        return out

    roots = [n for n in model["pipelines"] if n in triggered or n not in called]
    tree = [node(n) for n in roots]
    reachable: set = set()

    def mark(n):
        reachable.add(n["pipeline"])
        for c in n.get("children") or []:
            mark(c)
    for t in tree:
        mark(t)
    for n in model["pipelines"]:
        if n not in reachable:
            tree.append(node(n))
    for n, p in model["pipelines"].items():
        if n not in triggered and n not in called:
            issues.append(_issue("info", "never-runs", "no trigger or other pipeline starts this pipeline", pipeline=n))
        elif n not in called and all(model["triggers"][t]["runtime_state"] == "Stopped" for t in triggered.get(n, [])):
            issues.append(_issue("info", "never-runs", "only stopped triggers start this pipeline", pipeline=n))
    return tree


def build_parameter_flow(model: dict) -> list[dict]:
    flows = []
    for tname, t in model["triggers"].items():
        for tp in t["pipelines"]:
            flows.append(_flow({"kind": "trigger", "name": tname}, tp["pipeline"], tp["parameters"], model))
    for pname, pipe in model["pipelines"].items():
        for a in _calls(pipe):
            flows.append(_flow({"kind": "pipeline", "name": pname, "activity": a["path"]}, a.get("pipeline"), a["parameters"], model))
    return flows


def _flow(frm: dict, target: str | None, params: list[dict], model: dict) -> dict:
    tp = model["pipelines"].get(target or "")
    declared = tp["parameters"] if tp else {}
    passed = {p["name"] for p in params}
    rows = []
    for p in params:
        rows.append({"parameter": p["name"], "value": p["value"], "from": p["from"],
                     "declared": p["name"] in declared, "lands_in": _uses_of(tp, p["name"]) if tp else []})
    for n, spec in declared.items():
        if n not in passed:
            rows.append({"parameter": n, "value": None, "from": {"kind": "default" if spec["has_default"] else "missing",
                                                                 "value": spec["default"]},
                         "declared": True, "lands_in": _uses_of(tp, n)})
    return {"from": frm, "to": target, "found": tp is not None, "parameters": rows}


def _uses_of(pipe: dict | None, param: str) -> list[str]:
    if not pipe:
        return []
    out = []
    for a in pipe["activities"]:
        for u in a["_uses"]:
            if param in u["refs"].get("parameters", []):
                label = f"{a['path']} ({_where_label(u['where'])})"
                if label not in out:
                    out.append(label)
    return out


def _where_label(where: str) -> str:
    w = where.replace("typeProperties.", "")
    w = re.sub(r"^(inputs|outputs)\[\d+\]\.parameters\.", r"\1 dataset parameter ", w)
    w = re.sub(r"\[\d+\]", "", w)
    return w.replace(".value", "")


# --------------------------------------------------------------------------- the map

def build_map(paths: list[Path]) -> dict:
    loaded, issues = load_inputs(paths)
    raw = loaded["raw"]
    factory = raw["factory"] or {}
    gparams = dict((factory.get("properties") or {}).get("globalParameters") or {})
    gparams.update(raw["global_parameters"])
    model = {
        "factory": {"name": factory.get("name"), "file": factory.get("file"),
                    "global_parameters": {k: {"type": (v or {}).get("type"), "value": (v or {}).get("value")}
                                          for k, v in gparams.items()}},
        "linked_services": {n: parse_linked_service(e) for n, e in sorted(raw["linked_services"].items())},
        "datasets": {n: parse_dataset(e) for n, e in sorted(raw["datasets"].items())},
        "dataflows": {n: parse_dataflow(e) for n, e in sorted(raw["dataflows"].items())},
        "integration_runtimes": {n: {"file": e["file"], "type": e["properties"].get("type"),
                                     "description": e["properties"].get("description")}
                                 for n, e in sorted(raw["integration_runtimes"].items())},
        "triggers": {n: parse_trigger(e) for n, e in sorted(raw["triggers"].items())},
        "pipelines": {n: parse_pipeline(n, e) for n, e in sorted(raw["pipelines"].items())},
    }
    for pname, pipe in model["pipelines"].items():
        check_pipeline(pname, pipe, model, issues)
    check_factory(model, issues)
    hierarchy = build_hierarchy(model, issues)
    flows = build_parameter_flow(model)
    for pname, pipe in model["pipelines"].items():
        for n, spec in pipe["parameters"].items():
            spec["used_in"] = _uses_of(pipe, n)
        pipe["called_by"] = [{"pipeline": f["from"]["name"], "activity": f["from"]["activity"]}
                             for f in flows if f["from"]["kind"] == "pipeline" and f["to"] == pname]
        pipe["triggered_by"] = [f["from"]["name"] for f in flows if f["from"]["kind"] == "trigger" and f["to"] == pname]
        pipe["calls"] = [a.get("pipeline") for a in _calls(pipe)]
    for g, spec in model["factory"]["global_parameters"].items():
        spec["used_by"] = [p for p, pipe in model["pipelines"].items() if g in pipe["_used_globals"]]
        if not spec["used_by"]:
            issues.append(_issue("info", "unused-global-parameter", f"global parameter {g} is not used by any pipeline"))
    used_ls = {ds["linked_service"] for ds in model["datasets"].values()}
    used_ls |= {a.get("linked_service") for p in model["pipelines"].values() for a in p["activities"]}
    used_ls |= {s.get("store") for ls in model["linked_services"].values() for s in ls["secrets"]}
    used_ds = {r["dataset"] for p in model["pipelines"].values() for a in p["activities"]
               for r in (a.get("inputs") or []) + (a.get("outputs") or []) + ([a["dataset"]] if a.get("dataset") else [])}
    used_ds |= {s["dataset"] for df in model["dataflows"].values() for s in df["sources"] + df["sinks"]}
    for ls in model["linked_services"]:
        if ls not in used_ls:
            issues.append(_issue("info", "unused-linked-service", f"linked service {ls} is not used by any dataset or activity",
                                 linked_service=ls))
    for ds in model["datasets"]:
        if ds not in used_ds:
            issues.append(_issue("info", "unused-dataset", f"dataset {ds} is not used by any activity or data flow", dataset=ds))
    lineage = build_lineage(model)
    objects = build_objects(lineage)
    for pipe in model["pipelines"].values():
        pipe.pop("_used_globals", None)
        for a in pipe["activities"]:
            a.pop("_uses", None)
    order = {"error": 0, "warning": 1, "info": 2}
    issues.sort(key=lambda i: (order[i["severity"]], i.get("pipeline") or "~", i.get("activity") or "", i["code"], i["message"]))
    acts = [a for p in model["pipelines"].values() for a in p["activities"]]
    sources = loaded["sources"]
    summary = {
        "factory": model["factory"]["name"],
        "input": ("arm" if any(s["kind"] == "arm" for s in sources) else "git") if sources else None,
        "pipelines": len(model["pipelines"]), "activities": len(acts),
        "activity_types": dict(sorted(_count(a["type"] for a in acts).items())),
        "datasets": len(model["datasets"]), "linked_services": len(model["linked_services"]),
        "dataflows": len(model["dataflows"]), "triggers": len(model["triggers"]),
        "global_parameters": len(model["factory"]["global_parameters"]),
        "execute_pipeline_calls": sum(1 for a in acts if a["type"] == "ExecutePipeline"),
        "lineage_entries": len(lineage), "objects": len(objects),
        "errors": sum(1 for i in issues if i["severity"] == "error"),
        "warnings": sum(1 for i in issues if i["severity"] == "warning"),
        "infos": sum(1 for i in issues if i["severity"] == "info"),
    }
    return {"tool": "adf-pipeline-mapper", "version": TOOL_VERSION, "summary": summary,
            "sources": sources, "factory": model["factory"], "hierarchy": hierarchy,
            "pipelines": model["pipelines"], "triggers": model["triggers"], "datasets": model["datasets"],
            "linked_services": model["linked_services"], "dataflows": model["dataflows"],
            "integration_runtimes": model["integration_runtimes"], "parameter_flow": flows,
            "lineage": lineage, "objects": objects, "issues": issues}


def _count(items) -> dict:
    out: dict = {}
    for x in items:
        out[x] = out.get(x, 0) + 1
    return out


# --------------------------------------------------------------------------- Markdown and Mermaid

def _md(text) -> str:
    return str(text if text is not None else "").replace("|", "\\|").replace("\n", " ").replace("<", "&lt;")


def _clip(text, n=90) -> str:
    text = str(text or "")
    return text if len(text) <= n else text[: n - 1] + "\u2026"


def _mm(text) -> str:
    return re.sub(r"[\"<>{}\[\]|`]", "'", str(text))


def _mid(prefix, name) -> str:
    return prefix + "_" + re.sub(r"\W", "_", name)


def render_mermaid(result: dict) -> str:
    """The factory as a Mermaid flowchart: triggers, pipelines and Execute Pipeline calls."""
    lines = ["flowchart LR"]
    for name, t in result["triggers"].items():
        state = " (stopped)" if t["runtime_state"] == "Stopped" else ""
        lines.append(f'    {_mid("t", name)}(["{_mm(name)}<br/>{_mm(t["type"] or "")}{state}"])')
    missing = set()
    for name, p in result["pipelines"].items():
        lines.append(f'    {_mid("p", name)}["{_mm(name)}<br/>{len(p["activities"])} activities"]')
    for name, t in result["triggers"].items():
        for tp in t["pipelines"]:
            if tp["pipeline"] not in result["pipelines"]:
                missing.add(tp["pipeline"])
            lines.append(f'    {_mid("t", name)} -.-> {_mid("p", tp["pipeline"] or "missing")}')
    for name, p in result["pipelines"].items():
        for a in p["activities"]:
            if a["type"] == "ExecutePipeline":
                if a.get("pipeline") not in result["pipelines"]:
                    missing.add(a.get("pipeline"))
                lines.append(f'    {_mid("p", name)} -->|"{_mm(a["name"])}"| {_mid("p", a.get("pipeline") or "missing")}')
    for m in sorted(x for x in missing if x):
        lines.append(f'    {_mid("p", m)}["{_mm(m)}<br/>NOT FOUND"]:::missing')
    lines.append("    classDef missing fill:#fff4f4,stroke:#c62828,stroke-dasharray:4 3")
    return "\n".join(lines) + "\n"


def render_pipeline_mermaid(name: str, pipe: dict) -> str:
    """One pipeline's activities, with containers as subgraphs and dependency conditions on the arrows."""
    by_path = {a["path"]: a for a in pipe["activities"]}
    ids = {a["path"]: f"a{i}" for i, a in enumerate(pipe["activities"])}
    lines = ["flowchart LR"]

    def emit(paths, indent):
        for p in paths:
            a = by_path[p]
            if a.get("children"):
                lines.append(f'{indent}subgraph {ids[p]}["{_mm(a["name"])} · {_mm(a["type"])}"]')
                for branch, kids in a["children"].items():
                    if len(a["children"]) > 1:
                        lines.append(f'{indent}    subgraph {ids[p]}_{re.sub(r"[^A-Za-z0-9]", "_", branch)}["{_mm(branch)}"]')
                        emit(kids, indent + "        ")
                        lines.append(f"{indent}    end")
                    else:
                        emit(kids, indent + "    ")
                lines.append(f"{indent}end")
            else:
                lines.append(f'{indent}{ids[p]}["{_mm(a["name"])}<br/><small>{_mm(a["type"])}</small>"]')

    emit(pipe["top_level"], "    ")
    for a in pipe["activities"]:
        for d in a["depends_on"]:
            src = f"{a['container']}/{d['activity']}" if a["container"] else d["activity"]
            if src in ids:
                cond = "/".join(d["conditions"])
                arrow = "-->" if cond == "Succeeded" else f'-->|"{cond}"|'
                lines.append(f"    {ids[src]} {arrow} {ids[a['path']]}")
    return "\n".join(lines) + "\n"


def _flow_from_text(src: dict) -> str:
    k = src["kind"]
    if k == "missing":
        return "**MISSING** (required, no default)"
    if k == "default":
        return f"not passed, default {src.get('value')!r}"
    if k == "expression":
        return f"expression `{_clip(src.get('expression'), 70)}`"
    return describe(src)


def render_markdown(result: dict) -> str:
    s = result["summary"]
    out = [f"# Pipeline map: {_md(s['factory'] or 'factory')}", "",
           f"Generated by [adf-pipeline-mapper]({REPO_URL}) {result['version']} from {s['input'] or 'no'} input.", "",
           "| Pipelines | Activities | Datasets | Linked services | Data flows | Triggers | Errors | Warnings |",
           "|---|---|---|---|---|---|---|---|",
           f"| {s['pipelines']} | {s['activities']} | {s['datasets']} | {s['linked_services']} | {s['dataflows']} | "
           f"{s['triggers']} | {s['errors']} | {s['warnings']} |", "", "## Issues", ""]
    if result["issues"]:
        out += ["| Severity | Where | Problem |", "|---|---|---|"]
        for i in result["issues"]:
            where = " / ".join(str(i[k]) for k in ("trigger", "pipeline", "activity", "dataset", "linked_service", "dataflow")
                               if i.get(k))
            out.append(f"| {i['severity']} | {_md(where)} | {_md(i['message'])} |")
    else:
        out.append("No issues found.")
    out += ["", "## Factory", "", "```mermaid", render_mermaid(result).rstrip(), "```", "", "## Run hierarchy", ""]

    def tree(n, depth=0):
        mark = " **NOT FOUND**" if n.get("missing") else " (loop)" if n.get("cycle") else ""
        via = f" via `{n['via']}`" if n.get("via") else ""
        trig = f" — triggers: {', '.join(n['triggers'])}" if n.get("triggers") else ""
        out.append(f"{'  ' * depth}- {_md(n['pipeline'])}{via}{mark}{trig}")
        for c in n.get("children") or []:
            tree(c, depth + 1)
    for n in result["hierarchy"]:
        tree(n)
    out += ["", "## Parameter flow", "", "| From | To | Parameter | Value comes from | Lands in |", "|---|---|---|---|---|"]
    for f in result["parameter_flow"]:
        frm = f"trigger {f['from']['name']}" if f["from"]["kind"] == "trigger" else f"{f['from']['name']} / {f['from']['activity']}"
        for r in f["parameters"]:
            extra = "" if r["declared"] else " **(not declared)**"
            out.append(f"| {_md(frm)} | {_md(f['to'])} | {_md(r['parameter'])}{extra} | {_md(_flow_from_text(r['from']))} | "
                       f"{_md('; '.join(r['lands_in']) or '-')} |")
    out += ["", "## Table and file lineage", "", "| Pipeline / activity | Reads | Writes |", "|---|---|---|"]
    for e in result["lineage"]:
        def eps(xs):
            return "<br>".join(f"`{_md(x['object'])}`" + ("" if x.get("resolved") else " (pattern)") for x in xs) or "-"
        out.append(f"| {_md(e['pipeline'])} / {_md(e['activity'])} | {eps(e['sources'])} | {eps(e['sinks'])} |")
    out += ["", "## Pipelines", ""]
    for name, p in result["pipelines"].items():
        out += [f"### {_md(name)}", ""]
        if p["description"]:
            out += [_md(p["description"]), ""]
        meta = [f"folder `{p['folder']}`" if p["folder"] else None,
                f"triggered by {', '.join(p['triggered_by'])}" if p["triggered_by"] else None,
                f"called by {', '.join(c['pipeline'] for c in p['called_by'])}" if p["called_by"] else None]
        if any(meta):
            out += ["; ".join(m for m in meta if m), ""]
        if p["parameters"]:
            out += ["| Parameter | Type | Default | Used in |", "|---|---|---|---|"]
            for n, spec in p["parameters"].items():
                default = "_required_" if spec["required"] else f"`{_md(spec['default'])}`"
                out.append(f"| {_md(n)} | {_md(spec['type'])} | {default} | {_md('; '.join(spec['used_in']) or 'not used')} |")
            out.append("")
        out += ["| Activity | Type | Runs after | Details |", "|---|---|---|---|"]
        for a in p["activities"]:
            deps = ", ".join(f"{d['activity']} ({'/'.join(d['conditions'])})" for d in a["depends_on"]) or "-"
            out.append(f"| {'&nbsp;&nbsp;' * a['depth']}{_md(a['name'])} | {_md(a['type'])} | {_md(deps)} | "
                       f"{_md(_clip(_activity_summary(a)))} |")
        out += ["", "```mermaid", render_pipeline_mermaid(name, p).rstrip(), "```", ""]
    out += ["## Datasets", "", "| Dataset | Type | Linked service | Points at | Parameters |", "|---|---|---|---|---|"]
    for n, d in result["datasets"].items():
        at = ", ".join(f"{k}={v}" for k, v in d["fields"].items())
        out.append(f"| {_md(n)} | {_md(d['type'])} | {_md(d['linked_service'])} | {_md(_clip(at))} | {_md(', '.join(d['parameters']) or '-')} |")
    out += ["", "## Linked services", "", "| Linked service | Type | Runs on | Secrets |", "|---|---|---|---|"]
    for n, ls in result["linked_services"].items():
        sec = ", ".join(f"{x['property']} ({x['kind'].replace('_', ' ')})" for x in ls["secrets"]) or "none"
        out.append(f"| {_md(n)} | {_md(ls['type'])} | {_md(ls['connect_via'] or 'AutoResolve')} | {_md(sec)} |")
    out += ["", "## Triggers", "", "| Trigger | Type | State | Starts |", "|---|---|---|---|"]
    for n, t in result["triggers"].items():
        out.append(f"| {_md(n)} | {_md(t['type'])} | {_md(t['runtime_state'])} | {_md(', '.join(p['pipeline'] or '?' for p in t['pipelines']))} |")
    return "\n".join(out) + "\n"


def _activity_summary(a: dict) -> str:
    t = a["type"]
    if t == "ExecutePipeline":
        return f"runs {a.get('pipeline')}" + ("" if a.get("wait_on_completion") else " without waiting")
    if t == "Copy":
        i = (a.get("inputs") or [{}])[0].get("dataset")
        o = (a.get("outputs") or [{}])[0].get("dataset")
        return f"{i} -> {o}"
    if t == "ExecuteDataFlow":
        return f"data flow {a.get('dataflow')}"
    if t in ("SqlServerStoredProcedure", "SqlPoolStoredProcedure"):
        return f"procedure {a.get('procedure')}"
    if t == "ForEach":
        return ("sequential" if a.get("is_sequential") else f"parallel, batch {a.get('batch_count')}") + f" over {a.get('items')}"
    if t in ("IfCondition", "Until", "Switch"):
        return str(a.get("expression"))
    if t in ("SetVariable", "AppendVariable"):
        return f"{a.get('variable')} = {a.get('value')}"
    if t == "Lookup":
        return f"{(a.get('dataset') or {}).get('dataset')}"
    if t == "Script":
        return " ".join((s.get("text") or "") for s in a.get("scripts") or [])
    if t in ("WebActivity", "WebHook"):
        return f"{a.get('method')} {a.get('url')}"
    return ""


# --------------------------------------------------------------------------- CLI

def write_outputs(result: dict, out: Path, title: str, links: list) -> list[Path]:
    import adf_graph  # noqa: E402  (sibling module, imported here so the parser has no rendering cost)
    out.mkdir(parents=True, exist_ok=True)
    written = []

    def put(name, text):
        p = out / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding="utf-8")
        written.append(p)

    put("pipeline-map.json", json.dumps(result, indent=2) + "\n")
    put("pipeline-map.md", render_markdown(result))
    put("pipeline-map.mmd", render_mermaid(result))
    put("pipeline-map.svg", adf_graph.render_svg(result, "factory"))
    put("lineage.svg", adf_graph.render_svg(result, "lineage"))
    for name in result["pipelines"]:
        put(f"pipelines/{re.sub(r'[^A-Za-z0-9_.-]', '_', name)}.svg", adf_graph.render_svg(result, name))
    put("pipeline-map.html", adf_graph.render_html(result, title=title, links=links))
    return written


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Map Azure Data Factory and Synapse pipelines.")
    ap.add_argument("paths", nargs="+", type=Path, help="factory git folder(s), JSON files or ARM template exports")
    ap.add_argument("--out", type=Path, help="write pipeline-map.json/.md/.mmd/.svg/.html, lineage.svg and pipelines/*.svg here")
    ap.add_argument("--format", choices=["all", "json", "md", "mermaid", "svg", "html"], default="all")
    ap.add_argument("--view", default="factory", help="for --format svg: factory, lineage or a pipeline name")
    ap.add_argument("--title", default=None, help="page title for the HTML map")
    ap.add_argument("--link", action="append", default=[], metavar="LABEL=URL", help="add a link to the HTML header (repeatable)")
    ap.add_argument("--strict", action="store_true", help="exit with code 1 if any error is found")
    args = ap.parse_args(argv)
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import adf_graph  # noqa: E402

    result = build_map(args.paths)
    title = args.title or f"Pipeline map: {result['summary']['factory'] or 'factory'}"
    links = []
    for item in args.link:
        label, _, url = item.partition("=")
        if label and url:
            links.append((label, url))
    if args.out:
        written = write_outputs(result, args.out, title, links)
        s = result["summary"]
        print(f"Mapped {s['pipelines']} pipelines, {s['activities']} activities, {s['objects']} tables and files: "
              f"{s['errors']} errors, {s['warnings']} warnings. Wrote {len(written)} files to {args.out}.", file=sys.stderr)
    elif args.format in ("json", "all"):
        print(json.dumps(result, indent=2))
    elif args.format == "md":
        print(render_markdown(result), end="")
    elif args.format == "mermaid":
        print(render_mermaid(result), end="")
    elif args.format == "svg":
        if args.view not in ("factory", "lineage") and args.view not in result["pipelines"]:
            print(f"No pipeline named {args.view}", file=sys.stderr)
            return 2
        print(adf_graph.render_svg(result, args.view), end="")
    elif args.format == "html":
        print(adf_graph.render_html(result, title=title, links=links), end="")
    if args.strict and result["summary"]["errors"]:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
