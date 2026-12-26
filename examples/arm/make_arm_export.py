#!/usr/bin/env python3
"""Build an ARM template export from the sample factory's git folder, the way ADF's "Export ARM template" does.

Each resource becomes Microsoft.DataFactory/factories/<type> named [concat(parameters('factoryName'), '/<name>')],
global parameters go on the factory resource, and every secure string and connection string in a linked service
is replaced by a template parameter, so no secret value reaches the template.

    python examples/arm/make_arm_export.py examples/factory examples/arm
"""
import json
import sys
from pathlib import Path

TYPES = [("integrationRuntime", "integrationRuntimes"), ("linkedService", "linkedServices"), ("dataset", "datasets"),
         ("dataflow", "dataflows"), ("pipeline", "pipelines"), ("trigger", "triggers")]


def parameterize(name, obj, params, path=""):
    if isinstance(obj, dict):
        if obj.get("type") == "SecureString":
            key = f"{name}_{path.rsplit('.', 1)[-1].replace('-', '_')}"
            params[key] = {"type": "secureString"}
            return {"type": "SecureString", "value": f"[parameters('{key}')]"}
        return {k: parameterize(name, v, params, f"{path}.{k}" if path else k) for k, v in obj.items()}
    if isinstance(obj, list):
        return [parameterize(name, v, params, path) for v in obj]
    if path.endswith("connectionString") and isinstance(obj, str):
        key = f"{name}_connectionString"
        params[key] = {"type": "secureString"}
        return f"[parameters('{key}')]"
    return obj


def escape(obj):
    if isinstance(obj, str):
        return "[" + obj if obj.startswith("[") else obj
    if isinstance(obj, list):
        return [escape(x) for x in obj]
    if isinstance(obj, dict):
        return {k: escape(v) for k, v in obj.items()}
    return obj


def main(src: Path, out: Path) -> None:
    factory = json.loads(next((src / "factory").glob("*.json")).read_text())
    params = {"factoryName": {"type": "string", "defaultValue": factory["name"]}}
    resources = [{"name": "[parameters('factoryName')]", "type": "Microsoft.DataFactory/factories", "apiVersion": "2018-06-01",
                  "properties": {"globalParameters": factory["properties"]["globalParameters"]},
                  "location": factory.get("location"), "identity": factory.get("identity")}]
    for folder, rtype in TYPES:
        for f in sorted((src / folder).glob("*.json")):
            obj = json.loads(f.read_text())
            props = escape(obj["properties"])
            if folder == "linkedService":
                props = parameterize(obj["name"], props, params)
            resources.append({"name": f"[concat(parameters('factoryName'), '/{obj['name']}')]",
                              "type": f"Microsoft.DataFactory/factories/{rtype}", "apiVersion": "2018-06-01",
                              "properties": props, "dependsOn": []})
    template = {"$schema": "http://schema.management.azure.com/schemas/2015-01-01/deploymentTemplate.json#",
                "contentVersion": "1.0.0.0", "parameters": params,
                "variables": {"factoryId": "[concat('Microsoft.DataFactory/factories/', parameters('factoryName'))]"},
                "resources": resources}
    out.mkdir(parents=True, exist_ok=True)
    (out / "ARMTemplateForFactory.json").write_text(json.dumps(template, indent=4) + "\n")
    values = {k: {"value": "" if v["type"] == "secureString" else v.get("defaultValue")} for k, v in params.items()}
    (out / "ARMTemplateParametersForFactory.json").write_text(json.dumps(
        {"$schema": "https://schema.management.azure.com/schemas/2015-01-01/deploymentParameters.json#",
         "contentVersion": "1.0.0.0", "parameters": values}, indent=4) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
