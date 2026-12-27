"""Tests for the run trace, cost estimator and security audit skills."""
import json
import re
import subprocess
import sys
import tempfile
import unittest
from html.parser import HTMLParser
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FACTORY = ROOT / "examples" / "factory"
ARM = ROOT / "examples" / "arm" / "ARMTemplateForFactory.json"
RUNS = ROOT / "examples" / "runs"
for sub in ("adf-pipeline-mapper", "adf-run-trace", "adf-cost-estimator", "adf-security-audit"):
    sys.path.insert(0, str(ROOT / "skills" / sub / "scripts"))

import adf_map  # noqa: E402
import cost_estimate as ce  # noqa: E402
import run_trace as rt  # noqa: E402
import security_audit as sa  # noqa: E402

MAP = adf_map.build_map([FACTORY])


def act(name, typ, run, start, end, status="Succeeded", output=None, inp=None, error=None, pipeline="P"):
    return {"activityName": name, "activityType": typ, "activityRunId": f"{run}-{name}-{start}", "pipelineName": pipeline,
            "pipelineRunId": run, "activityRunStart": start, "activityRunEnd": end, "status": status,
            "output": output or {}, "input": inp or {}, "error": error or {"errorCode": "", "message": ""}}


def prun(run, pipeline, start, end, status="Succeeded", invoked=None):
    return {"runId": run, "pipelineName": pipeline, "runStart": start, "runEnd": end, "status": status,
            "invokedBy": invoked or {"name": "T", "invokedByType": "ScheduleTrigger"}, "parameters": {}}


class Texts(HTMLParser):
    def __init__(self):
        super().__init__()
        self.scripts, self._in, self.ids = [], None, set()

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if a.get("id"):
            self.ids.add(a["id"])
        if tag == "script":
            self._in = a.get("type") or "js"
            self.scripts.append([self._in, ""])

    def handle_endtag(self, tag):
        if tag == "script":
            self._in = None

    def handle_data(self, data):
        if self._in:
            self.scripts[-1][1] += data


class RunTraceSample(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.r = rt.build_trace([RUNS], MAP)

    def codes(self):
        return [i["code"] for i in self.r["insights"]]

    def test_counts(self):
        s = self.r["summary"]
        self.assertEqual((s["pipeline_runs"], s["activity_runs"], s["root_runs"], s["failed_root_runs"]), (91, 574, 32, 3))

    def test_child_runs_nest_under_execute_pipeline(self):
        t = next(t for t in self.r["traces"] if t["pipeline"] == "PL_Master_NightlyLoad" and t["status"] == "Succeeded")
        self.assertEqual(t["runs"], 6)
        rows = t["rows"]
        child = next(i for i, r in enumerate(rows) if r["kind"] == "pipeline" and r["name"] == "PL_Refresh_Inventory")
        self.assertEqual(rows[rows[child]["parent"]]["name"], "ExecRefreshInventory")

    def test_loop_children_nest_in_their_container(self):
        t = next(t for t in self.r["traces"] if t["pipeline"] == "PL_Master_NightlyLoad")
        rows = t["rows"]
        copies = [r for r in rows if r["name"] == "CopyStoreSales"]
        self.assertEqual(len(copies), 16)
        self.assertTrue(all(rows[r["parent"]]["name"] == "ForEachStore" for r in copies))

    def test_critical_path_follows_the_slowest_branch(self):
        t = next(t for t in self.r["traces"] if t["pipeline"] == "PL_Master_NightlyLoad" and t["status"] == "Succeeded")
        crit = {r["name"] for r in t["rows"] if r.get("critical")}
        self.assertTrue({"ExecRefreshInventory", "CopyStockLevels", "ExecBuildFacts", "LogRunEnd"} <= crit)
        self.assertNotIn("ExecIngestPOS", crit)

    def test_failure_matches_the_map(self):
        i = next(i for i in self.r["insights"] if i["code"] == "activity-failing" and i["activity"] == "ExecRefreshInventory")
        self.assertIn("every run since Dec 18", i["message"])
        self.assertIn("WarehouseId", i["message"])
        self.assertIn("The map reports the same cause", i["message"])

    def test_findings(self):
        for code in ("alert-needs-all-failed", "no-runs", "held-back", "copy-queue", "dataflow-startup", "copy-slow",
                     "slowest-step", "polling-loop", "rerun-loop"):
            self.assertIn(code, self.codes())
        held = [i for i in self.r["insights"] if i["code"] == "held-back"]
        self.assertEqual(len(held), 1, "error handlers that had nothing to handle are not findings")
        self.assertIn("LogRunEnd", held[0]["message"])
        hidden = next(i for i in self.r["insights"] if i.get("activity") == "MergeCustomers")
        self.assertIn("still shows Succeeded", hidden["message"])
        self.assertIn("PL_Export_Finance_Daily", next(i for i in self.r["insights"] if i["code"] == "no-runs")["message"])

    def test_not_run_rows_explain_why(self):
        t = next(t for t in self.r["traces"] if t["status"] == "Failed")
        nr = {r["name"]: r for r in t["rows"] if r["kind"] == "not_run"}
        self.assertEqual(nr["ExecBuildFacts"]["unmet"][0]["activity"], "ExecRefreshInventory")
        self.assertEqual(nr["ExecBuildFacts"]["unmet"][0]["was"], "Failed")

    def test_copy_metrics(self):
        a = next(a for a in self.r["activities"] if a["activity"] == "CopyStockLevels")
        self.assertEqual(a["integration_runtime"], "ir-selfhosted-wms")
        self.assertEqual(a["bound"], "source")
        self.assertLess(a["throughput_p50_kbps"], 1024)

    def test_without_a_map(self):
        r = rt.build_trace([RUNS], None)
        self.assertEqual(r["summary"]["root_runs"], 32)
        self.assertFalse(any(row["kind"] == "not_run" for t in r["traces"] for row in t["rows"]))
        self.assertIn("activity-failing", [i["code"] for i in r["insights"]])

    def test_outputs(self):
        with tempfile.TemporaryDirectory() as d:
            rt.write_outputs(self.r, Path(d), "Run traces", [("Home", "../"), ("Bad", "javascript:alert(1)")], "../", None)
            page = (Path(d) / "run-trace.html").read_text()
            self.assertNotIn("javascript:", page)
            p = Texts()
            p.feed(page)
            data = json.loads(next(s for t, s in p.scripts if t == "application/json"))
            self.assertEqual(len(data["traces"]), 32)
            self.assertNotIn("</", next(s for t, s in p.scripts if t == "application/json"))
            self.assertTrue({"runs", "wf", "detail", "data"} <= p.ids)
            json.loads((Path(d) / "run-trace.json").read_text())
            svg = (Path(d) / "run-trace.svg").read_text()
            self.assertIn("CopyStoreSales \u00d716", svg)
            md = (Path(d) / "run-trace.md").read_text()
            self.assertIn("## What stands out", md)


class RunTraceInputs(unittest.TestCase):
    def test_csv_and_cli_shapes(self):
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            (d / "pipes.json").write_text(json.dumps({"value": [prun("r1", "P", "2026-01-01T00:00:00Z",
                                                                     "2026-01-01T00:01:00Z")]}))
            (d / "acts.csv").write_text(
                "ActivityRunId,ActivityName,ActivityType,PipelineName,PipelineRunId,Start,End,Status,Output\n"
                "a1,Copy1,Copy,P,r1,2026-01-01T00:00:01.1234567Z,2026-01-01T00:00:31Z,Succeeded,"
                "\"{\"\"dataRead\"\": 2048, \"\"copyDuration\"\": 20, \"\"usedDataIntegrationUnits\"\": 4}\"\n")
            runs = rt.load_runs([d])
            self.assertEqual(len(runs["pipeline_runs"]), 1)
            a = runs["activity_runs"][0]
            self.assertAlmostEqual(a["duration_s"], 29.877, places=2)
            self.assertEqual(rt.metrics(a)["diu"], 4)

    def test_activity_runs_alone(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "a.json"
            p.write_text(json.dumps([act("A", "Wait", "r1", "2026-01-01T00:00:00Z", "2026-01-01T00:00:05Z")]))
            r = rt.build_trace([p])
            self.assertEqual(r["summary"]["root_runs"], 1)

    def test_bad_input(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "x.json"
            p.write_text("{nope")
            with self.assertRaises(rt.TraceError):
                rt.load_runs([p])
            p.write_text("{}")
            with self.assertRaises(rt.TraceError):
                rt.load_runs([p])

    def test_percentile_and_formatting(self):
        self.assertEqual(rt.percentile([1, 2, 3, 4], .5), 2.5)
        self.assertIsNone(rt.percentile([], .5))
        self.assertEqual(rt.fmt_s(0.25), "250 ms")
        self.assertEqual(rt.fmt_s(125), "2m 05s")
        self.assertEqual(rt.fmt_s(3725), "1h 02m")

    def test_cli(self):
        out = subprocess.run([sys.executable, str(ROOT / "skills/adf-run-trace/scripts/run_trace.py"), str(RUNS),
                              "--factory", str(FACTORY), "--format", "md"], capture_output=True, text=True)
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertIn("ExecRefreshInventory failed", out.stdout)


class CostSample(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.r = ce.build_estimate([RUNS], MAP)
        cls.R = cls.r["rates"]["rates"]

    def find(self, code, activity=None):
        return [f for f in self.r["findings"] if f["code"] == code and (activity is None or f.get("activity") == activity)]

    def test_rates_are_labelled_and_dated(self):
        self.assertEqual(self.r["rates"]["as_of"], "2026-12-27")
        self.assertIn("Illustrative", self.r["rates"]["label"])

    def test_projection_uses_trigger_schedules(self):
        p = {x["pipeline"]: x for x in self.r["pipelines"]}
        self.assertAlmostEqual(p["PL_Customer_Sync"]["runs_per_month"], 720)
        self.assertAlmostEqual(p["PL_Master_NightlyLoad"]["runs_per_month"], 30)
        self.assertIn("observed", p["PL_Build_Dimensions"]["basis"])

    def test_total_is_the_sum_of_pipelines(self):
        total = sum(ce.price(p["monthly_usage"], self.R) for p in self.r["pipelines"])
        self.assertAlmostEqual(total, self.r["summary"]["monthly_cost"], places=6)
        self.assertTrue(150 < total < 220, total)

    def test_billing_figures_are_used_when_present(self):
        a = {"type": "Copy", "duration_s": 600, "metrics": {"diu": 32, "billing": [
            {"meter": "AzureIR", "quantity": 0.5, "unit": "DIUHours", "activity_type": "DataMovement"}]}}
        u, src = ce.usage_of(a)
        self.assertEqual(src, "billed")
        self.assertAlmostEqual(u["move_azure"], 0.5)

    def test_estimates_round_up_to_the_minute(self):
        u, src = ce.usage_of({"type": "Copy", "duration_s": 61, "metrics": {"diu": 8, "copy_s": 61}})
        self.assertEqual(src, "estimated")
        self.assertAlmostEqual(u["move_azure"], 8 * 2 / 60)
        u, _ = ce.usage_of({"type": "ExecuteDataFlow", "duration_s": 300, "metrics": {}},
                           {"core_count": 16, "compute_type": "MemoryOptimized"})
        self.assertAlmostEqual(u["df_memory"], 16 * 5 / 60)
        u, _ = ce.usage_of({"type": "Lookup", "duration_s": 5, "metrics": {"self_hosted": True}})
        self.assertAlmostEqual(u["pipe_shir"], 1 / 60)
        self.assertAlmostEqual(u["orch_shir"], 1 / 1000)

    def test_findings(self):
        diu = self.find("oversized-diu", "CopyChangedCustomers")[0]
        self.assertIn("32 DIU", diu["message"])
        self.assertGreater(-ce.price(diu["delta_usage"], self.R), 80)
        self.assertEqual({f["activity"] for f in self.find("oversized-dataflow")}, {"LoadDimCustomer", "CleanOrders"})
        for code in ("copies-in-loop", "reuse-cluster", "rerun-on-failure", "failed-run-spend"):
            self.assertTrue(self.find(code), code)
        for f in self.r["findings"]:
            if f.get("delta_usage"):
                self.assertGreater(-ce.price(f["delta_usage"], self.R), 0, f["code"])
        self.assertTrue(all(f.get("overlaps") for f in self.find("reuse-cluster") + self.find("rerun-on-failure")))

    def test_own_rates(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "rates.json"
            p.write_text(json.dumps({"as_of": "2027-01-01", "currency": "EUR", "rates": {"move_azure": 0.5}}))
            rates = ce.load_rates(p)
            self.assertEqual(rates["rates"]["move_azure"], 0.5)
            self.assertEqual(rates["rates"]["df_general"], ce.SAMPLE_RATES["rates"]["df_general"])
            r = ce.build_estimate([RUNS], MAP, rates)
            self.assertGreater(r["summary"]["monthly_cost"], self.r["summary"]["monthly_cost"])
            self.assertIn("EUR", ce.money(1.5, "EUR"))

    def test_outputs(self):
        page = ce.render_html(self.r, "Cost", [("Map", "../")])
        p = Texts()
        p.feed(page)
        data = json.loads(next(s for t, s in p.scripts if t == "application/json"))
        self.assertIn("total", data["usage"])
        self.assertIn("Illustrative sample rates, dated 2026-12-27", page)
        self.assertIn("monthly_saving", json.dumps(ce.public(self.r)))
        self.assertIn("## What to change", ce.render_markdown(self.r))
        self.assertTrue(ce.render_svg(self.r).startswith("<svg"))


class SecuritySample(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.r = sa.audit([FACTORY])

    def codes(self, name=None):
        return [f["code"] for f in self.r["findings"] if name is None or f.get("linked_service") == name
                or f.get("activity") == name]

    def test_counts(self):
        s = self.r["summary"]
        self.assertEqual((s["high"], s["medium"], s["low"]), (4, 4, 3))
        self.assertEqual(s["managed_identity"], "SystemAssigned")

    def test_inline_secrets_but_not_key_vault(self):
        inline = {f["linked_service"] for f in self.r["findings"] if f["code"] == "inline-secret"}
        self.assertEqual(inline, {"LS_Legacy_PromoDb", "LS_OnPrem_WMS", "LS_Rest_Shopfront"})
        self.assertNotIn("inline-secret", self.codes("LS_Sftp_Finance"))

    def test_network_and_transport(self):
        self.assertIn("sftp-host-key-skipped", self.codes("LS_Sftp_Finance"))
        self.assertNotIn("sftp-host-key-skipped", self.codes("LS_Sftp_Stores"))
        pub = next(f for f in self.r["findings"] if f["code"] == "public-endpoints")
        for name in ("LS_Adls_Lake", "LS_AzureSql_DW", "LS_KeyVault"):
            self.assertIn(name, pub["message"])
        self.assertIn("sql-encrypt-unset", self.codes("LS_OnPrem_WMS"))
        self.assertNotIn("sql-encrypt-unset", self.codes("LS_AzureSql_DW"))
        self.assertIn("anonymous-endpoint", self.codes("LS_Web_StatusApi"))
        self.assertNotIn("anonymous-endpoint", self.codes("LS_Rest_Shopfront"))

    def test_web_calls_and_parameters(self):
        self.assertIn("web-call-no-auth", self.codes("WaitForWmsSnapshot/CheckSnapshotStatus"))
        self.assertIn("web-call-no-auth", self.codes("NotifyFailure"))
        self.assertIn("AlertWebhookUrl", " ".join(f["message"] for f in self.r["findings"]
                                                  if f["code"] == "secret-like-parameter"))

    def test_never_prints_a_secret(self):
        text = json.dumps(self.r) + sa.render_markdown(self.r) + sa.render_html(self.r, "t") + sa.render_sarif(self.r)
        self.assertNotIn("example-not-a-real", text)

    def test_arm_export(self):
        r = sa.audit([ARM])
        codes = [f["code"] for f in r["findings"]]
        self.assertNotIn("inline-secret", codes)
        self.assertIn("secret-from-template", codes)
        self.assertIn("sftp-host-key-skipped", codes)
        self.assertEqual(r["summary"]["managed_identity"], "SystemAssigned")

    def test_more_checks(self):
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            (d / "linkedService").mkdir()
            (d / "pipeline").mkdir()
            (d / "factory").mkdir()
            (d / "factory" / "f.json").write_text(json.dumps({"name": "f", "properties": {}}))
            (d / "linkedService" / "Blob.json").write_text(json.dumps({"name": "Blob", "properties": {
                "type": "AzureBlobStorage", "typeProperties": {
                    "connectionString": "DefaultEndpointsProtocol=https;AccountName=x;AccountKey=abc123secret"}}}))
            (d / "linkedService" / "Api.json").write_text(json.dumps({"name": "Api", "properties": {
                "type": "RestService", "typeProperties": {"url": "http://api.example/", "authenticationType": "Anonymous",
                                                          "enableServerCertificateValidation": False}}}))
            (d / "linkedService" / "Sql.json").write_text(json.dumps({"name": "Sql", "properties": {
                "type": "SqlServer", "typeProperties": {
                    "connectionString": "Data Source=s;Encrypt=False;TrustServerCertificate=True;Integrated Security=True"}}}))
            (d / "pipeline" / "P.json").write_text(json.dumps({"name": "P", "properties": {"activities": [
                {"name": "GetSecret", "type": "WebActivity", "policy": {"secureOutput": False}, "typeProperties": {
                    "method": "GET", "url": "https://kv.vault.azure.net/secrets/x?api-version=7.0",
                    "authentication": {"type": "MSI", "resource": "https://vault.azure.net"}}},
                {"name": "Call", "type": "WebActivity", "typeProperties": {
                    "method": "GET", "url": "https://x.example/", "headers": {"Authorization": "Bearer abcdefghijklmnopqrstuvwxyz0123"}}}],
                "parameters": {"ApiToken": {"type": "string", "defaultValue": "t0k3n"}}}}))
            r = sa.audit([d])
            codes = {(f["code"], f.get("linked_service") or f.get("activity") or f.get("parameter")) for f in r["findings"]}
            for want in [("inline-secret", "Blob"), ("no-managed-identity", "Blob"), ("plain-http", "Api"),
                         ("certificate-check-off", "Api"), ("anonymous-endpoint", "Api"),
                         ("certificate-check-off", "Sql"), ("sql-not-encrypted", "Sql"),
                         ("secret-in-run-output", "GetSecret"), ("secret-in-pipeline", "Call"),
                         ("secret-like-parameter", "ApiToken"), ("no-factory-identity", None)]:
                self.assertIn(want, codes)
            self.assertNotIn(("web-call-no-auth", "Call"), codes)
            text = json.dumps(r) + sa.render_markdown(r)
            self.assertNotIn("abc123secret", text)
            self.assertNotIn("abcdefghijklmnop", text)

    def test_sarif_and_strict(self):
        doc = json.loads(sa.render_sarif(self.r))
        self.assertEqual(doc["version"], "2.1.0")
        self.assertEqual(len(doc["runs"][0]["results"]), self.r["summary"]["findings"])
        out = subprocess.run([sys.executable, str(ROOT / "skills/adf-security-audit/scripts/security_audit.py"),
                              str(FACTORY), "--strict", "--format", "md"], capture_output=True, text=True)
        self.assertEqual(out.returncode, 1)


class SampleRuns(unittest.TestCase):
    def test_generator_is_reproducible(self):
        with tempfile.TemporaryDirectory() as d:
            out = subprocess.run([sys.executable, str(RUNS / "make_sample_runs.py"), d], capture_output=True, text=True)
            self.assertEqual(out.returncode, 0, out.stderr)
            for name in ("pipeline-runs.json", "activity-runs.json"):
                self.assertEqual((Path(d) / name).read_text(), (RUNS / name).read_text(), name)

    def test_activity_names_exist_in_the_factory(self):
        acts = json.loads((RUNS / "activity-runs.json").read_text())["value"]
        for a in acts:
            names = {x["name"] for x in MAP["pipelines"][a["pipelineName"]]["activities"]}
            self.assertIn(a["activityName"], names)


if __name__ == "__main__":
    unittest.main()


class ExamplesUpToDate(unittest.TestCase):
    def test_round_two_outputs(self):
        pmap = json.loads((ROOT / "examples/output/pipeline-map.json").read_text())
        cases = [
            ("runs", lambda d: rt.write_outputs(rt.build_trace([RUNS], pmap), d,
                                                "Run traces: invented Larkspur Retail factory", [], "../pipeline-map.html", None)),
            ("cost", lambda d: subprocess.run([sys.executable, str(ROOT / "skills/adf-cost-estimator/scripts/cost_estimate.py"),
                                               str(RUNS), "--map", str(ROOT / "examples/output/pipeline-map.json"), "--out",
                                               str(d), "--title", "Cost estimate: invented Larkspur Retail factory"],
                                              check=True, capture_output=True)),
            ("security", lambda d: subprocess.run([sys.executable, str(ROOT / "skills/adf-security-audit/scripts/security_audit.py"),
                                                   str(FACTORY), "--out", str(d), "--title",
                                                   "Security audit: invented Larkspur Retail factory", "--map-url",
                                                   "../pipeline-map.html"], check=True, capture_output=True)),
        ]
        for sub, make in cases:
            with tempfile.TemporaryDirectory() as d:
                make(Path(d))
                for p in sorted(Path(d).iterdir()):
                    checked_in = ROOT / "examples" / "output" / sub / p.name
                    self.assertTrue(checked_in.exists(), f"{sub}/{p.name} missing")
                    self.assertEqual(p.read_text(), checked_in.read_text(), f"examples/output/{sub}/{p.name} is stale; "
                                     "run examples/output/regenerate.sh")
