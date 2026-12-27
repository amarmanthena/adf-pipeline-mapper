#!/usr/bin/env python3
"""Audit an Azure Data Factory or Synapse factory's JSON for security problems: secrets typed into linked services
instead of Key Vault, stores reached over public endpoints, connections that skip managed identity, switched-off
certificate and host key checks, unauthenticated web calls, and secrets that would land in run history.

It reads the same input as adf-pipeline-mapper (a git folder, single files or an ARM template export), needs no
Azure login, and never prints a secret: evidence names the property and the kind of value, not the value.

Standard library only:

    python security_audit.py path/to/factory --out security/
"""
from __future__ import annotations

import argparse
import html
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
MAPPER = HERE.parents[1] / "adf-pipeline-mapper" / "scripts"
sys.path.insert(0, str(MAPPER))
import adf_map  # noqa: E402

TOOL_VERSION = "0.2.0"
REPO_URL = adf_map.REPO_URL
SEVERITY = {"high": 0, "medium": 1, "low": 2}
SARIF_LEVEL = {"high": "error", "medium": "warning", "low": "note"}

# Azure stores whose linked services can sign in with the factory's managed identity.
MI_TYPES = {"AzureSqlDatabase", "AzureSqlDW", "AzureSqlMI", "AzureBlobStorage", "AzureBlobFS", "AzureDataLakeStore",
            "AzureTableStorage", "AzureFileStorage", "CosmosDb", "CosmosDbMongoDbApi", "AzureDataExplorer",
            "AzureKeyVault", "AzureDatabricks", "AzureFunction", "AzureSynapseAnalytics", "AzurePostgreSql",
            "AzureSearch", "AzureBatch", "AzureMLService", "RestService", "HttpServer", "Dynamics", "AzureDatabricksDeltaLake"}
AZURE_HOST_RE = re.compile(r"(?i)\b[\w.-]+\.(database\.windows\.net|blob\.core\.windows\.net|dfs\.core\.windows\.net|"
                           r"vault\.azure\.net|documents\.azure\.com|azuredatabricks\.net|kusto\.windows\.net|"
                           r"sql\.azuresynapse\.net|azurewebsites\.net|file\.core\.windows\.net|table\.core\.windows\.net|"
                           r"postgres\.database\.azure\.com|search\.windows\.net)\b")
KEY_AUTH_RE = re.compile(r"(?i)\b(accountkey|sharedaccesssignature|sharedaccesskey|sig|password|pwd)\s*=")
SECRET_NAME_RE = re.compile(r"(?i)(password|passwd|secret|token|apikey|api_key|accesskey|connectionstring|sastoken|"
                            r"webhook|signature|privatekey)")
INLINE_SECRET_RE = re.compile(r"(?i)(accountkey|sharedaccesssignature|sharedaccesskey|password|pwd)\s*=\s*[^;'\"\s]+|"
                              r"\bsig=[A-Za-z0-9%+/=]{16,}|bearer\s+[A-Za-z0-9._~+/=-]{20,}")


# --------------------------------------------------------------------------- reading

def _walk_activities(acts, path=""):
    for a in acts or []:
        if not isinstance(a, dict):
            continue
        p = f"{path}/{a.get('name')}" if path else str(a.get("name"))
        yield p, a
        tp = a.get("typeProperties") or {}
        for key in ("activities", "ifTrueActivities", "ifFalseActivities", "defaultActivities"):
            yield from _walk_activities(tp.get(key), p)
        for case in tp.get("cases") or []:
            yield from _walk_activities((case or {}).get("activities"), p)


def _strings(obj, path=""):
    if isinstance(obj, dict):
        for k, v in obj.items():
            yield from _strings(v, f"{path}.{k}" if path else k)
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            yield from _strings(v, f"{path}[{i}]")
    elif isinstance(obj, str):
        yield path, obj


def read_factory_extras(paths: list[Path]) -> dict:
    """Factory identity, managed virtual network and managed private endpoints, which the map leaves out."""
    extras = {"identity": None, "public_network_access": None, "managed_vnet": False, "private_endpoints": [],
              "seen_factory": False}
    files = []
    for p in paths:
        files += sorted(p.rglob("*.json")) if p.is_dir() else [p]
    for f in files:
        try:
            obj = json.loads(f.read_text(encoding="utf-8-sig"))
        except (OSError, ValueError):
            continue
        if not isinstance(obj, dict):
            continue
        resources = obj.get("resources") if isinstance(obj.get("resources"), list) else None
        if resources is not None:
            for res in resources:
                if not isinstance(res, dict):
                    continue
                t = str(res.get("type", "")).lower()
                if t in ("microsoft.datafactory/factories", "microsoft.synapse/workspaces"):
                    extras["seen_factory"] = True
                    extras["identity"] = (res.get("identity") or {}).get("type") or extras["identity"]
                    extras["public_network_access"] = (res.get("properties") or {}).get("publicNetworkAccess")
                    if (res.get("properties") or {}).get("managedVirtualNetwork"):
                        extras["managed_vnet"] = True
                elif t.endswith("/managedvirtualnetworks"):
                    extras["managed_vnet"] = True
                elif t.endswith("/managedprivateendpoints"):
                    extras["private_endpoints"].append(adf_map._arm_name(res.get("name", "")))
            continue
        parent = f.parent.name.lower()
        if parent == "factory":
            extras["seen_factory"] = True
            extras["identity"] = (obj.get("identity") or {}).get("type")
            extras["public_network_access"] = (obj.get("properties") or {}).get("publicNetworkAccess")
        elif parent == "managedvirtualnetwork" or "managedvirtualnetwork" in [x.lower() for x in f.parts]:
            extras["managed_vnet"] = True
            if parent == "managedprivateendpoint":
                extras["private_endpoints"].append(obj.get("name"))
    return extras


# --------------------------------------------------------------------------- checks

def audit(paths: list[Path]) -> dict:
    loaded, load_issues = adf_map.load_inputs(paths)
    raw = loaded["raw"]
    model = adf_map.build_map(paths)
    extras = read_factory_extras(paths)
    findings: list[dict] = []

    def add(severity, code, title, message, fix, file=None, **where):
        findings.append({"severity": severity, "code": code, "title": title, "message": message, "fix": fix,
                         "file": file, **{k: v for k, v in where.items() if v is not None}})

    used_ls = set()
    for d in model["datasets"].values():
        if d.get("linked_service"):
            used_ls.add(d["linked_service"])
    for p in model["pipelines"].values():
        for a in p["activities"]:
            for key in ("linked_service",):
                if a.get(key):
                    used_ls.add(a[key])

    public_stores = []
    for name, ls in sorted(model["linked_services"].items()):
        entry = raw["linked_services"].get(name) or {}
        props = entry.get("properties") or {}
        tp = props.get("typeProperties") or {}
        typ = ls["type"]
        file = ls["file"]
        unused = "" if name in used_ls else " Nothing in the factory uses it, so removing it is the simplest fix."
        for s in ls["secrets"]:
            if s["kind"] == "inline":
                add("high", "inline-secret", f"Secret typed into {name}",
                    f"{name} ({typ}) holds a secret in {s['property']}, typed into the linked service. Anyone who can "
                    f"read the factory's git repo or export can read it, and it has to be changed in every copy of the "
                    f"factory when it rotates.{unused}",
                    "Store the secret in Key Vault and reference it from the linked service (an AzureKeyVaultSecret "
                    "reference), or use managed identity where the store supports it.",
                    file, linked_service=name, property=s["property"])
            elif s["kind"] == "arm_parameter":
                add("low", "secret-from-template", f"{name} takes a secret at deployment",
                    f"{name} ({typ}) gets {s['property']} from an ARM template parameter, so its value, which may hold a "
                    f"secret, lives wherever the deployment pipeline keeps its parameter values.",
                    "Reference the secret from Key Vault in the linked service, so no deployment step handles it, or make "
                    "sure the release pipeline reads it from Key Vault.", file, linked_service=name,
                    property=s["property"])
        has_key_vault = any(s["kind"] == "key_vault" for s in ls["secrets"])
        raw_cs = adf_map.raw_text(tp.get("connectionString")) or ""
        key_auth = bool(KEY_AUTH_RE.search(raw_cs)) or any(k in tp for k in ("accountKey", "sasUri", "sasToken")) or \
            bool(tp.get("userName") or re.search(r"(?i)user id|uid=", raw_cs))
        on_azure = (ls.get("connect_via") or "AutoResolveIntegrationRuntime") not in raw["integration_runtimes"] or \
            (raw["integration_runtimes"].get(ls.get("connect_via") or "") or {}).get("properties", {}).get("type") == "Managed"
        endpoint = " ".join(str(v) for _, v in _strings(ls["type_properties"]))
        is_azure_host = bool(AZURE_HOST_RE.search(endpoint))
        if typ in MI_TYPES and typ not in ("RestService", "HttpServer") and key_auth:
            add("medium", "no-managed-identity", f"{name} signs in with a key or password",
                f"{name} ({typ}) connects with a {'password' if 'user' in raw_cs.lower() or tp.get('userName') else 'key'}, "
                f"though {typ} accepts the factory's managed identity" + (", and the secret is in Key Vault, which helps"
                                                                          if has_key_vault else "") + ".",
                "Grant the factory's managed identity access to the store and switch the linked service to managed "
                "identity authentication, so there is no secret to keep or rotate.", file, linked_service=name)
        # Transport security
        for path, value in _strings(tp):
            if re.match(r"(?i)^http://", value.strip()):
                add("high", "plain-http", f"{name} uses plain HTTP",
                    f"{name} points at {value.split('?')[0]} over plain HTTP, so data and any credential travel unencrypted.",
                    "Use the https:// address of the endpoint.", file, linked_service=name, property=path)
        if tp.get("enableServerCertificateValidation") is False:
            add("high", "certificate-check-off", f"{name} does not check the server certificate",
                f"{name} turns off server certificate validation, so it would talk to anyone answering at that address.",
                "Remove enableServerCertificateValidation: false and fix the certificate on the server instead.",
                file, linked_service=name)
        if tp.get("skipHostKeyValidation") is True:
            add("high", "sftp-host-key-skipped", f"{name} skips the SFTP host key check",
                f"{name} connects to {tp.get('host')} without checking its host key, so a machine in the middle could "
                f"pose as the server and receive what the factory sends." + unused,
                "Set skipHostKeyValidation to false and put the server's host key fingerprint in hostKeyFingerprint.",
                file, linked_service=name)
        if raw_cs and re.search(r"(?i)\bData Source\b|\bServer\s*=", raw_cs):
            if re.search(r"(?i)TrustServerCertificate\s*=\s*(true|yes)", raw_cs):
                add("high", "certificate-check-off", f"{name} trusts any SQL Server certificate",
                    f"{name} sets TrustServerCertificate=True, so the connection is encrypted but not checked.",
                    "Remove TrustServerCertificate=True and install a certificate the integration runtime trusts.",
                    file, linked_service=name)
            if re.search(r"(?i)\bEncrypt\s*=\s*(false|no|optional)", raw_cs):
                add("medium", "sql-not-encrypted", f"{name} turns SQL encryption off",
                    f"{name} sets Encrypt=False, so queries and results cross the network in clear text.",
                    "Set Encrypt=True (or Mandatory).", file, linked_service=name)
            elif not re.search(r"(?i)\bEncrypt\s*=", raw_cs) and typ == "SqlServer":
                add("low", "sql-encrypt-unset", f"{name} does not ask for an encrypted connection",
                    f"{name} reaches SQL Server without Encrypt=True in its connection string, so whether the link is "
                    f"encrypted depends on the driver and the server's settings.",
                    "Add Encrypt=True to the connection string.", file, linked_service=name)
        auth_type = str(tp.get("authenticationType") or "")
        if typ in ("HttpServer", "RestService", "OData", "Web") and auth_type.lower() == "anonymous" and \
                not tp.get("authHeaders"):
            add("medium", "anonymous-endpoint", f"{name} calls its API with no sign-in",
                f"{name} ({typ}) uses anonymous authentication, so the API it calls answers anyone who can reach it."
                + unused,
                "Use managed identity (or a service principal) if the API is behind Microsoft Entra ID, or put the API "
                "behind authentication and keep the credential in Key Vault.", file, linked_service=name)
        if is_azure_host and on_azure:
            public_stores.append(name)

    # Factory-level network and identity.
    if not extras["managed_vnet"] and public_stores:
        add("medium", "public-endpoints", "Azure stores are reached over public endpoints",
            f"The factory has no managed virtual network, so {', '.join(public_stores)} "
            f"{'is' if len(public_stores) == 1 else 'are'} reached from shared Azure integration runtimes over "
            "public endpoints. Each store has to accept traffic from Azure's public ranges.",
            "Turn on a managed virtual network for the Azure integration runtime, add managed private endpoints for "
            "these stores, and then disable public network access on the stores.", (raw.get("factory") or {}).get("file"))
    if extras["seen_factory"] and not extras["identity"]:
        add("medium", "no-factory-identity", "The factory has no managed identity",
            "The factory definition has no identity, so no linked service or web call can use managed identity.",
            "Give the factory a system-assigned identity.", (raw.get("factory") or {}).get("file"))
    if str(extras.get("public_network_access") or "").lower() == "enabled":
        add("low", "factory-public-access", "The factory accepts traffic from any network",
            "publicNetworkAccess is Enabled, so the factory's studio and API answer from any network.",
            "Disable public network access and reach the factory through a private endpoint.",
            (raw.get("factory") or {}).get("file"))

    # Global parameters and pipeline parameter defaults that look like secrets.
    for gname, g in (model["factory"].get("global_parameters") or {}).items():
        if SECRET_NAME_RE.search(gname) and g.get("value") not in (None, ""):
            add("low", "secret-like-parameter", f"Global parameter {gname} looks like a secret",
                f"Global parameter {gname} holds a plain value that, going by its name, works like a credential (a "
                f"webhook address usually carries its own token). Global parameters show in the factory's JSON and in "
                f"the input of every activity that uses them" + (f", here {', '.join(g.get('used_by') or [])}" if g.get("used_by") else "") + ".",
                "Keep the value in Key Vault and read it at run time with a Web activity that has secure output on, or "
                "pass it as a secure string parameter.", (raw.get("factory") or {}).get("file"), parameter=gname)
    for pname, pipe in model["pipelines"].items():
        for prm, spec in (pipe.get("parameters") or {}).items():
            if SECRET_NAME_RE.search(prm) and spec.get("has_default") and spec.get("default") not in (None, "") and \
                    str(spec.get("type", "")).lower() != "securestring":
                add("low", "secret-like-parameter", f"Parameter {prm} of {pname} looks like a secret",
                    f"{pname} declares {prm} with a plain default value, which shows in its JSON and in run inputs.",
                    "Make it a SecureString parameter with no default, or read the value from Key Vault.",
                    pipe.get("file"), pipeline=pname, parameter=prm)

    # Activities.
    for pname, entry in sorted(raw["pipelines"].items()):
        props = entry.get("properties") or {}
        file = entry.get("file")
        for path, a in _walk_activities(props.get("activities")):
            typ = a.get("type")
            tp = a.get("typeProperties") or {}
            policy = a.get("policy") or {}
            name = a.get("name")
            if typ in ("WebActivity", "WebHook"):
                url = adf_map.raw_text(tp.get("url")) or ""
                auth = (tp.get("authentication") or {}).get("type")
                headers = tp.get("headers") or {}
                has_header_auth = any(str(k).lower() in ("authorization", "x-api-key", "x-functions-key") for k in
                                      (headers if isinstance(headers, dict) else {}))
                if not auth and not has_header_auth:
                    add("medium", "web-call-no-auth", f"{name} calls a URL with no authentication",
                        f"{name} in {pname} sends a {tp.get('method') or 'request'} to "
                        f"{_shorten(url)} with no authentication, so the endpoint has to accept calls from anyone "
                        "who can reach it." + (" The factory has a managed identity it could use." if extras["identity"] else ""),
                        "Set the activity's authentication to the factory's managed identity (System Assigned Managed "
                        "Identity) and have the endpoint check the token.", file, pipeline=pname, activity=path)
                if "vault.azure.net" in url.lower() and "/secrets/" in url.lower() and not policy.get("secureOutput"):
                    add("high", "secret-in-run-output", f"{name} reads a Key Vault secret without secure output",
                        f"{name} in {pname} reads a secret from Key Vault, and its output is not secured, so the secret "
                        "is stored in plain text in the run history.",
                        "Turn on Secure output for the activity (and Secure input for activities that use the value).",
                        file, pipeline=pname, activity=path)
            for spath, value in _strings(tp):
                if INLINE_SECRET_RE.search(value) and "@{" not in value[:2]:
                    add("high", "secret-in-pipeline", f"{name} has a credential in its definition",
                        f"{name} in {pname} has what looks like a credential in {spath} (value not shown).",
                        "Move the credential to Key Vault and read it at run time with secure output on.",
                        file, pipeline=pname, activity=path, property=spath)
                    break
    findings.sort(key=lambda f: (SEVERITY[f["severity"]], f["code"], f.get("linked_service") or f.get("pipeline") or ""))
    counts = {s: sum(1 for f in findings if f["severity"] == s) for s in SEVERITY}
    secrets = []
    for name, ls in sorted(model["linked_services"].items()):
        kinds = sorted({s["kind"] for s in ls["secrets"]}) or ["none"]
        secrets.append({"linked_service": name, "type": ls["type"], "authentication": ls["authentication"],
                        "connect_via": ls.get("connect_via"), "secrets": kinds,
                        "findings": sum(1 for f in findings if f.get("linked_service") == name)})
    return {"tool": "adf-security-audit", "version": TOOL_VERSION,
            "summary": {"factory": model["summary"]["factory"], "input": model["summary"]["input"],
                        "linked_services": len(model["linked_services"]), "pipelines": len(model["pipelines"]),
                        "findings": len(findings), **counts, "managed_identity": extras["identity"],
                        "managed_virtual_network": extras["managed_vnet"],
                        "managed_private_endpoints": len(extras["private_endpoints"])},
            "findings": findings, "linked_services": secrets,
            "load_issues": [i for i in load_issues if i["severity"] == "error"]}


def _shorten(url: str) -> str:
    url = url.strip()
    if url.startswith("@"):
        m = re.search(r"https?://[^'\s,)]+", url)
        if m:
            return m.group(0).rstrip("/") + "/\u2026 (built by an expression)"
        g = adf_map.GLOBAL_RE.search(url)
        if g:
            return f"the address in global parameter {g.group(1) or g.group(2)}"
        return "an address built by an expression"
    return url.split("?")[0]


# --------------------------------------------------------------------------- output

def _md(text) -> str:
    return str(text if text is not None else "").replace("|", "\\|").replace("\n", " ")


def render_markdown(result: dict) -> str:
    s = result["summary"]
    lines = [f"# Security audit: {s['factory'] or 'factory'}", "",
             f"Generated by [adf-security-audit]({REPO_URL}) {result['version']} from {s['input'] or 'no'} input: "
             f"{s['findings']} findings ({s['high']} high, {s['medium']} medium, {s['low']} low) across "
             f"{s['linked_services']} linked services and {s['pipelines']} pipelines. No secret value is shown.", ""]
    for sev in ("high", "medium", "low"):
        items = [f for f in result["findings"] if f["severity"] == sev]
        if not items:
            continue
        lines += [f"## {sev.capitalize()}", ""]
        for f in items:
            where = f.get("file") or ""
            lines += [f"### {f['title']}", "", f"`{f['code']}` in `{where}`" if where else f"`{f['code']}`", "",
                      f["message"], "", f"**Fix:** {f['fix']}", ""]
    lines += ["## Linked services", "", "| Linked service | Type | Sign-in | Secrets | Findings |", "|---|---|---|---|---|"]
    for ls in result["linked_services"]:
        lines.append(f"| {_md(ls['linked_service'])} | {_md(ls['type'])} | {_md(ls['authentication'] or '-')} | "
                     f"{_md(', '.join(ls['secrets']).replace('_', ' '))} | {ls['findings']} |")
    lines.append("")
    return "\n".join(lines)


def render_sarif(result: dict) -> str:
    rules = {}
    results = []
    for f in result["findings"]:
        rules.setdefault(f["code"], {"id": f["code"], "name": f["code"].replace("-", " "),
                                     "shortDescription": {"text": f["title"]}, "help": {"text": f["fix"]},
                                     "defaultConfiguration": {"level": SARIF_LEVEL[f["severity"]]}})
        loc = {"physicalLocation": {"artifactLocation": {"uri": f.get("file") or "."}}}
        results.append({"ruleId": f["code"], "level": SARIF_LEVEL[f["severity"]],
                        "message": {"text": f"{f['message']} Fix: {f['fix']}"}, "locations": [loc]})
    doc = {"$schema": "https://json.schemastore.org/sarif-2.1.0.json", "version": "2.1.0",
           "runs": [{"tool": {"driver": {"name": "adf-security-audit", "version": result["version"],
                                         "informationUri": REPO_URL, "rules": list(rules.values())}},
                     "results": results}]}
    return json.dumps(doc, indent=2) + "\n"


PAGE_STYLE = """
.filters{display:flex;gap:6px;flex-wrap:wrap;margin:10px 0}
.filters button{border:1px solid #c9d3e0;background:#fff;border-radius:6px;padding:4px 12px;cursor:pointer;font:13px system-ui,sans-serif}
.filters button.on{background:#1b2533;color:#fff;border-color:#1b2533}
.cols{display:grid;grid-template-columns:minmax(0,1fr) 510px;gap:14px;align-items:start}
aside td,aside th{overflow-wrap:normal;word-break:normal;font-size:12.5px;padding:4px 5px}
.box{background:#fff;border:1px solid #d8dee8;border-radius:8px;padding:12px}
.finding{border:1px solid #d8dee8;border-left-width:5px;border-radius:6px;padding:10px 12px;margin-bottom:10px;background:#fff}
.finding.high{border-left-color:#c62828}.finding.medium{border-left-color:#d98200}.finding.low{border-left-color:#8aa0bd}
.finding h3{margin:0 0 4px;font-size:14.5px}
.finding .meta{font-size:12px;color:#5b6b82;margin-bottom:6px}
.finding .fix{font-size:13px;background:#f1f8f1;border-radius:5px;padding:6px 8px;margin-top:6px}
.pill{display:inline-block;font-size:11px;font-weight:700;text-transform:uppercase;border-radius:4px;padding:0 6px;color:#fff;margin-right:6px}
.pill.high{background:#c62828}.pill.medium{background:#d98200}.pill.low{background:#607d8b}
.ok{color:#2e7d32}
@media (max-width:1000px){.cols{grid-template-columns:1fr}}
"""

PAGE_SCRIPT = r"""
(function(){
  var buttons=document.querySelectorAll('.filters button'), items=document.querySelectorAll('.finding');
  function pick(sev,ls){buttons.forEach(function(b){b.classList.toggle('on',b.getAttribute('data-sev')===sev&&!ls);});
    items.forEach(function(f){f.hidden=(sev!=='all'&&f.getAttribute('data-sev')!==sev)||(ls&&f.getAttribute('data-ls')!==ls);});
    var n=document.getElementById('showing');n.textContent=ls?'Findings for '+ls:'';}
  buttons.forEach(function(b){b.addEventListener('click',function(){pick(b.getAttribute('data-sev'),null);});});
  document.querySelectorAll('[data-pick-ls]').forEach(function(a){a.addEventListener('click',function(ev){ev.preventDefault();
    pick('all',a.getAttribute('data-pick-ls'));document.getElementById('list').scrollIntoView({block:'start'});});});
  pick('all',null);
})();
"""


def _safe_url(url: str) -> bool:
    u = (url or "").strip()
    if re.match(r"(?i)^[a-z][a-z0-9+.-]*:", u):
        return bool(re.match(r"(?i)^https?://", u))
    return bool(u)


def render_html(result: dict, title: str, links: list | None = None, map_url: str | None = None) -> str:
    h = lambda t: html.escape("" if t is None else str(t), quote=True)  # noqa: E731
    s = result["summary"]
    try:
        import adf_graph  # noqa: E402
        base = adf_graph.HTML_STYLE
    except ImportError:
        base = ""
    from_run_trace = """
.wrap{max-width:1500px;margin:0 auto;padding:14px 18px}
"""
    if map_url and _safe_url(map_url):
        links = [("Pipeline map", map_url)] + list(links or [])
    head_links = "".join(f' \u00b7 <a href="{h(u)}">{h(lbl)}</a>' for lbl, u in (links or []) if _safe_url(u))
    cards = []
    for f in result["findings"]:
        where = " \u00b7 ".join(x for x in (f.get("linked_service"), f.get("pipeline"), f.get("activity"), f.get("file")) if x)
        cards.append(f'<div class="finding {h(f["severity"])}" data-sev="{h(f["severity"])}" data-ls="{h(f.get("linked_service") or "")}">'
                     f'<h3><span class="pill {h(f["severity"])}">{h(f["severity"])}</span>{h(f["title"])}</h3>'
                     f'<div class="meta"><code>{h(f["code"])}</code> \u00b7 {h(where)}</div>'
                     f'<div>{h(f["message"])}</div><div class="fix"><b>Fix:</b> {h(f["fix"])}</div></div>')
    rows = "".join(
        f'<tr><td>{h(ls["linked_service"])}</td><td>{h(ls["type"])}</td><td>{h((ls["authentication"] or "-").replace("_", " "))}</td>'
        f'<td>{h(", ".join(ls["secrets"]).replace("_", " "))}</td><td>'
        + (f'<a href="#" data-pick-ls="{h(ls["linked_service"])}">{ls["findings"]}</a>' if ls["findings"] else '<span class="ok">0</span>')
        + "</td></tr>" for ls in result["linked_services"])
    stats = [(s["high"], "high", "err" if s["high"] else ""), (s["medium"], "medium", "warn" if s["medium"] else ""),
             (s["low"], "low", ""), (s["linked_services"], "linked services", ""), (s["pipelines"], "pipelines", "")]
    stat_html = "".join(f'<span class="stat {c}"><b>{n}</b> {h(w)}</span>' for n, w, c in stats)
    net = ("managed virtual network" if s["managed_virtual_network"] else "no managed virtual network")
    return ("<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n"
            "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n"
            f"<title>{h(title)}</title>\n<style>{base}{from_run_trace}{PAGE_STYLE}</style>\n</head>\n<body>\n"
            f"<header><h1>{h(title)}</h1><p>Generated by <a href=\"{REPO_URL}\">adf-security-audit</a> {h(result['version'])} "
            f"from {h(s['input'] or 'no')} input. No secret value appears on this page.{head_links}</p>"
            f"<div class=\"stats\">{stat_html}</div></header>\n<div class=\"wrap\"><div class=\"cols\"><div id=\"list\">"
            "<div class=\"filters\" role=\"group\" aria-label=\"Filter by severity\">"
            "<button type=\"button\" data-sev=\"all\">All</button><button type=\"button\" data-sev=\"high\">High</button>"
            "<button type=\"button\" data-sev=\"medium\">Medium</button><button type=\"button\" data-sev=\"low\">Low</button>"
            "<span id=\"showing\" class=\"muted\" style=\"align-self:center\"></span></div>"
            f"{''.join(cards) or '<p>No findings.</p>'}</div>"
            "<aside class=\"box\"><h2 style=\"font-size:16px;margin:0 0 6px\">Linked services</h2>"
            "<table><tr><th>Name</th><th>Type</th><th>Sign-in</th><th>Secrets</th><th>Findings</th></tr>"
            f"{rows}</table><h2 style=\"font-size:16px;margin:14px 0 6px\">Factory</h2>"
            f"<p style=\"font-size:13px\">Managed identity: <b>{h(s['managed_identity'] or 'none')}</b><br>Network: <b>{h(net)}</b>, "
            f"{s['managed_private_endpoints']} managed private endpoints</p>"
            "<p class=\"hint\">Secrets column: where each linked service keeps its secrets. <i>inline</i> means typed into "
            "the JSON, <i>key vault</i> means a Key Vault reference, <i>arm parameter</i> means supplied at deployment.</p>"
            "</aside></div></div>\n"
            f"<script>{PAGE_SCRIPT}</script>\n</body>\n</html>\n")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Audit Azure Data Factory and Synapse JSON for security problems.")
    ap.add_argument("paths", nargs="+", type=Path, help="factory git folder(s), JSON files or ARM template exports")
    ap.add_argument("--out", type=Path, help="write security-audit.json/.md/.html/.sarif here")
    ap.add_argument("--format", choices=["json", "md", "html", "sarif"], default="json")
    ap.add_argument("--title", default=None)
    ap.add_argument("--map-url", help="link the page to the interactive pipeline map at this URL")
    ap.add_argument("--link", action="append", default=[], metavar="LABEL=URL")
    ap.add_argument("--strict", action="store_true", help="exit with code 1 if any high finding is found")
    args = ap.parse_args(argv)
    for p in args.paths:
        if not p.exists():
            print(f"security_audit: {p} does not exist", file=sys.stderr)
            return 2
    result = audit(args.paths)
    title = args.title or f"Security audit: {result['summary']['factory'] or 'factory'}"
    links = []
    for item in args.link:
        label, _, url = item.partition("=")
        if label and url:
            links.append((label, url))
    files = {"json": lambda: json.dumps(result, indent=2) + "\n", "md": lambda: render_markdown(result),
             "html": lambda: render_html(result, title, links, args.map_url), "sarif": lambda: render_sarif(result)}
    if args.out:
        args.out.mkdir(parents=True, exist_ok=True)
        for ext, fn in files.items():
            (args.out / f"security-audit.{ext}").write_text(fn(), encoding="utf-8")
        s = result["summary"]
        print(f"{s['findings']} findings: {s['high']} high, {s['medium']} medium, {s['low']} low. "
              f"Wrote 4 files to {args.out}.", file=sys.stderr)
    else:
        print(files[args.format](), end="")
    return 1 if args.strict and result["summary"]["high"] else 0


if __name__ == "__main__":
    sys.exit(main())
