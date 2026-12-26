import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "skills" / "adf-pipeline-mapper" / "scripts"
SCRIPT = SCRIPTS / "adf_map.py"
FACTORY = ROOT / "examples" / "factory"
ARM = ROOT / "examples" / "arm" / "ARMTemplateForFactory.json"
sys.path.insert(0, str(SCRIPTS))

import adf_map  # noqa: E402


def E(v):
    return {"value": v, "type": "Expression"}


def write_factory(base: Path, pipelines=(), datasets=(), linked=(), triggers=(), dataflows=(), globals_=None):
    for folder, items in (("pipeline", pipelines), ("dataset", datasets), ("linkedService", linked),
                          ("trigger", triggers), ("dataflow", dataflows)):
        for obj in items:
            p = base / folder / f"{obj['name']}.json"
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(json.dumps(obj))
    if globals_ is not None:
        p = base / "factory" / "f.json"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps({"name": "f", "properties": {"globalParameters": globals_}}))


def pipe(name, activities, parameters=None, variables=None):
    props = {"activities": activities}
    if parameters is not None:
        props["parameters"] = parameters
    if variables is not None:
        props["variables"] = variables
    return {"name": name, "properties": props}


def act(name, typ, deps=(), **tp):
    return {"name": name, "type": typ,
            "dependsOn": [{"activity": d, "dependencyConditions": ["Succeeded"]} if isinstance(d, str)
                          else {"activity": d[0], "dependencyConditions": list(d[1:])} for d in deps],
            "typeProperties": tp}


def build(**kw):
    with tempfile.TemporaryDirectory() as d:
        write_factory(Path(d), **kw)
        return adf_map.build_map([Path(d)])


def codes(result):
    return [i["code"] for i in result["issues"]]


class SampleFactoryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.m = adf_map.build_map([FACTORY])

    def test_summary(self):
        s = self.m["summary"]
        self.assertEqual(s["factory"], "adf-larkspur-retail")
        self.assertEqual(s["input"], "git")
        self.assertEqual(s["pipelines"], 11)
        self.assertEqual(s["triggers"], 5)
        self.assertEqual(s["dataflows"], 2)
        self.assertEqual(s["execute_pipeline_calls"], 7)
        self.assertEqual((s["errors"], s["warnings"]), (7, 4))

    def test_every_planted_problem_is_found(self):
        found = {(i["code"], i.get("pipeline") or i.get("trigger"), i.get("activity")) for i in self.m["issues"]}
        expected = {
            ("missing-parameter", "PL_Master_NightlyLoad", "ExecRefreshInventory"),
            ("missing-parameter", "PL_Export_Finance_Daily", None),
            ("unknown-parameter", "PL_Export_Finance_Daily", None),
            ("undeclared-parameter", "PL_Ingest_Ecom_Orders", "CopyOrdersToLake"),
            ("undeclared-global-parameter", "PL_Export_Finance_Daily", "CopySalesToFinance"),
            ("missing-dependency", "PL_Build_Sales_Facts", "CopyFactsToCurated"),
            ("activity-not-upstream", "PL_Build_Sales_Facts", "LogFactRows"),
            ("missing-dataset", "PL_Archive_Raw_Files", "ForEachOldFile/CopyToArchive"),
            ("pipeline-cycle", "PL_Customer_Sync", None),
            ("variable-in-parallel-loop", "PL_Ingest_POS_Sales", "ForEachStore/SetLastStore"),
            ("no-wait-before-dependents", "PL_Customer_Sync", "ExecMergeCustomers"),
            ("never-runs", "PL_Legacy_Promo_Load", None),
            ("never-runs", "PL_Archive_Raw_Files", None),
        }
        self.assertTrue(expected <= found, expected - found)

    def test_misspelt_trigger_parameter_gets_a_hint(self):
        msg = next(i["message"] for i in self.m["issues"] if i["code"] == "unknown-parameter")
        self.assertIn("WindowStrat", msg)
        self.assertIn("did you mean WindowStart", msg)

    def test_nesting_paths_and_branches(self):
        acts = {a["path"]: a for a in self.m["pipelines"]["PL_Build_Sales_Facts"]["activities"]}
        self.assertEqual(acts["IfFullReload/LoadFactFull"]["branch"], "true")
        self.assertEqual(acts["IfFullReload/LoadFactIncremental"]["branch"], "false")
        self.assertEqual(acts["IfFullReload"]["children"]["true"], ["IfFullReload/TruncateFactSales", "IfFullReload/LoadFactFull"])
        dims = {a["path"]: a for a in self.m["pipelines"]["PL_Build_Dimensions"]["activities"]}
        self.assertEqual(dims["CheckEnvironment/RefreshDimStats"]["branch"], "case:prod")
        self.assertEqual(dims["CheckEnvironment/SkipStatsOutsideProd"]["branch"], "default")
        inv = {a["path"]: a for a in self.m["pipelines"]["PL_Refresh_Inventory"]["activities"]}
        self.assertEqual(inv["WaitForWmsSnapshot/PauseBeforeRetry"]["depth"], 1)

    def test_until_may_read_its_own_activities(self):
        self.assertFalse([i for i in self.m["issues"] if i.get("activity") == "WaitForWmsSnapshot"])

    def test_parameter_flow_tracks_where_values_land(self):
        flow = next(f for f in self.m["parameter_flow"] if f["from"].get("activity") == "ExecIngestPOS")
        rows = {r["parameter"]: r for r in flow["parameters"]}
        self.assertEqual(rows["LoadDate"]["from"], {"kind": "variable", "name": "RunDate", "expression": "@variables('RunDate')"})
        self.assertEqual(rows["StoreGroup"]["from"]["kind"], "global_parameter")
        self.assertIn("GetStoreList (source.sqlReaderQuery)", rows["StoreGroup"]["lands_in"])
        inv = next(f for f in self.m["parameter_flow"] if f["from"].get("activity") == "ExecRefreshInventory")
        missing = next(r for r in inv["parameters"] if r["parameter"] == "WarehouseId")
        self.assertEqual(missing["from"]["kind"], "missing")
        self.assertTrue(missing["lands_in"])

    def test_hierarchy(self):
        master = next(n for n in self.m["hierarchy"] if n["pipeline"] == "PL_Master_NightlyLoad")
        self.assertEqual(master["triggers"], ["TR_Nightly_0200"])
        self.assertEqual([c["pipeline"] for c in master["children"]],
                         ["PL_Ingest_POS_Sales", "PL_Ingest_Ecom_Orders", "PL_Refresh_Inventory", "PL_Build_Dimensions",
                          "PL_Build_Sales_Facts"])
        sync = next(n for n in self.m["hierarchy"] if n["pipeline"] == "PL_Customer_Sync")
        self.assertTrue(sync["children"][0]["children"][0].get("cycle"))

    def test_lineage_resolves_generic_datasets(self):
        copy = next(e for e in self.m["lineage"] if e["activity"] == "ForEachStore/CopyStoreSales")
        self.assertEqual(copy["sinks"][0]["object"], "stg.PosSales")
        self.assertTrue(copy["sinks"][0]["resolved"])
        self.assertEqual(copy["sources"][0]["object"], "pos/{item.StoreId}/sales_{LoadDate}.csv")
        self.assertFalse(copy["sources"][0]["resolved"])

    def test_lineage_reads_tables_from_queries_and_scripts(self):
        facts = next(e for e in self.m["lineage"] if e["activity"] == "CopyFactsToCurated")
        self.assertEqual([x["object"] for x in facts["sources"]], ["dw.FactSales", "dw.DimStore"])
        self.assertEqual(facts["sinks"][0]["object"], "curated/sales/fact_sales/{LoadDate}")
        merge = next(e for e in self.m["lineage"] if e["activity"] == "MergeDimStore")
        self.assertEqual([x["object"] for x in merge["sinks"]], ["dw.DimStore"])
        self.assertEqual([x["object"] for x in merge["sources"]], ["stg.StoreMaster"])

    def test_data_flow_streams_use_their_dataset_parameters(self):
        dim = next(e for e in self.m["lineage"] if e["activity"] == "LoadDimCustomer")
        self.assertEqual(sorted(x["object"] for x in dim["sources"]), ["dw.DimCustomer", "stg.EcomOrders", "stg.PosSales"])
        self.assertEqual([x["stream"] for x in dim["sinks"]], ["sinkDimCustomer"])

    def test_objects_index(self):
        o = self.m["objects"]["LS_AzureSql_DW:stg.PosSales"]
        self.assertEqual(o["written_by"], ["PL_Ingest_POS_Sales/ForEachStore/CopyStoreSales"])
        self.assertEqual(o["read_by"], ["PL_Build_Dimensions/LoadDimCustomer"])

    def test_channel_bug_shows_as_a_path_mismatch(self):
        writes = self.m["objects"]
        self.assertIn("LS_Adls_Lake:raw/ecom/orders/{Channel}/{LoadDate}", writes)
        self.assertIn("LS_Adls_Lake:raw/ecom/orders/{LoadDate}", writes)

    def test_secrets_are_redacted_and_classified(self):
        text = json.dumps(self.m)
        self.assertNotIn("example-not-a-real", text)
        kinds = {n: [s["kind"] for s in ls["secrets"]] for n, ls in self.m["linked_services"].items()}
        self.assertEqual(kinds["LS_Legacy_PromoDb"], ["inline"])
        self.assertEqual(kinds["LS_Rest_Shopfront"], ["inline"])
        self.assertEqual(kinds["LS_Sftp_Stores"], ["key_vault"])
        self.assertEqual(kinds["LS_AzureSql_DW"], [])
        self.assertIn("Password=***", self.m["linked_services"]["LS_Legacy_PromoDb"]["type_properties"]["connectionString"])

    def test_output_is_deterministic(self):
        again = adf_map.build_map([FACTORY])
        self.assertEqual(json.dumps(again, sort_keys=True), json.dumps(self.m, sort_keys=True))


class ArmExportTest(unittest.TestCase):
    def test_arm_export_maps_the_same_factory(self):
        git = adf_map.build_map([FACTORY])
        arm = adf_map.build_map([ARM])
        self.assertEqual(arm["summary"]["input"], "arm")
        self.assertEqual(arm["summary"]["factory"], "adf-larkspur-retail")
        for key in ("lineage", "parameter_flow", "hierarchy", "objects"):
            self.assertEqual(arm[key], git[key], key)
        self.assertEqual({(i["code"], i["message"]) for i in arm["issues"]}, {(i["code"], i["message"]) for i in git["issues"]})

    def test_arm_secrets_are_template_parameters(self):
        arm = adf_map.build_map([ARM])
        self.assertEqual([s["kind"] for s in arm["linked_services"]["LS_Legacy_PromoDb"]["secrets"]], ["arm_parameter"])

    def test_arm_example_is_up_to_date(self):
        with tempfile.TemporaryDirectory() as d:
            subprocess.run([sys.executable, str(ROOT / "examples" / "arm" / "make_arm_export.py"), str(FACTORY), d], check=True)
            self.assertEqual((Path(d) / "ARMTemplateForFactory.json").read_text(), ARM.read_text())

    def test_synapse_workspace_template(self):
        template = {"resources": [
            {"name": "[concat(parameters('workspaceName'), '/PL_Notebook')]", "type": "Microsoft.Synapse/workspaces/pipelines",
             "properties": {"activities": [{"name": "RunNotebook", "type": "SynapseNotebook", "dependsOn": [],
                                            "typeProperties": {"notebook": {"referenceName": "nb_clean", "type": "NotebookReference"}}}]}},
            {"name": "[concat(parameters('workspaceName'), '/TR_Daily')]", "type": "Microsoft.Synapse/workspaces/triggers",
             "properties": {"type": "ScheduleTrigger", "runtimeState": "Started",
                            "pipelines": [{"pipelineReference": {"referenceName": "PL_Notebook"}, "parameters": {}}]}},
            {"name": "[concat(parameters('workspaceName'), '/nb_clean')]", "type": "Microsoft.Synapse/workspaces/notebooks",
             "properties": {}},
        ]}
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "TemplateForWorkspace.json"
            p.write_text(json.dumps(template))
            m = adf_map.build_map([p])
        self.assertEqual(list(m["pipelines"]), ["PL_Notebook"])
        self.assertEqual(m["pipelines"]["PL_Notebook"]["activities"][0]["notebook"], "nb_clean")
        self.assertEqual(m["pipelines"]["PL_Notebook"]["triggered_by"], ["TR_Daily"])


class ExpressionTest(unittest.TestCase):
    def test_classify(self):
        c = adf_map.classify
        self.assertEqual(c("stg")["kind"], "constant")
        self.assertEqual(c(E("@pipeline().parameters.LoadDate"))["name"], "LoadDate")
        self.assertEqual(c("@pipeline().parameters['Load Date']")["name"], "Load Date")
        self.assertEqual(c("@pipeline().globalParameters.Env")["kind"], "global_parameter")
        self.assertEqual(c("@variables('x')")["kind"], "variable")
        self.assertEqual(c("@item().StoreId")["field"], "StoreId")
        self.assertEqual(c("@activity('Get').output.firstRow.Id")["name"], "Get")
        self.assertEqual(c("@trigger().outputs.windowStartTime")["name"], "outputs.windowStartTime")
        self.assertEqual(c("@pipeline().RunId")["kind"], "system")
        self.assertEqual(c("@@literal")["value"], "@literal")
        self.assertEqual(c(3)["value"], "3")
        e = c("@concat(pipeline().parameters.A, variables('b'))")
        self.assertEqual(e["kind"], "expression")
        self.assertEqual(e["refs"], {"parameters": ["A"], "variables": ["b"]})

    def test_interpolated_refs(self):
        r = adf_map.expression_refs("select * from t where d = '@{pipeline().parameters.D}' and s = '@{item().S}'")
        self.assertEqual(r["parameters"], ["D"])
        self.assertTrue(r["item"])
        self.assertEqual(adf_map.expression_refs("plain text"), {})

    def test_resolve_template(self):
        env = adf_map._placeholder_env
        self.assertEqual(adf_map.resolve_template("stg", env), ("stg", True))
        self.assertEqual(adf_map.resolve_template("@concat('pos/', dataset().StoreId)", env), ("pos/{StoreId}", False))
        self.assertEqual(adf_map.resolve_template("sales_@{dataset().D}.csv", env), ("sales_{D}.csv", False))
        self.assertEqual(adf_map.resolve_template("@concat('a', 'b')", env), ("ab", True))
        self.assertEqual(adf_map.resolve_template("@formatDateTime(utcNow(), 'yyyy')", env)[0], "{formatDateTime(...)}")

    def test_sql_objects(self):
        o = adf_map.sql_objects("WITH x AS (SELECT 1 FROM a.B) INSERT INTO [dw].[Fact] SELECT * FROM x JOIN dim.C c ON 1=1 "
                                "-- FROM commented.Out\n WHERE y = 'FROM quoted.Table'")
        self.assertEqual(o["writes"], ["dw.Fact"])
        self.assertEqual(o["reads"], ["a.B", "dim.C"])
        self.assertEqual(adf_map.sql_objects("EXEC etl.usp_Run @a = 1")["procedures"], ["etl.usp_Run"])
        self.assertEqual(adf_map.sql_objects("TRUNCATE TABLE stg.X")["writes"], ["stg.X"])


class ChecksTest(unittest.TestCase):
    def test_dependency_cycle(self):
        m = build(pipelines=[pipe("P", [act("A", "Wait", ["B"], waitTimeInSeconds=1), act("B", "Wait", ["A"], waitTimeInSeconds=1)])])
        self.assertIn("dependency-cycle", codes(m))

    def test_dependency_in_another_container(self):
        m = build(pipelines=[pipe("P", [act("Loop", "ForEach", items=E("@createArray(1)"),
                                            activities=[act("Inner", "Wait", waitTimeInSeconds=1)]),
                                        act("After", "Wait", ["Inner"], waitTimeInSeconds=1)])])
        issue = next(i for i in m["issues"] if i["code"] == "missing-dependency")
        self.assertIn("different container", issue["message"])

    def test_item_outside_loop_and_undeclared_variable(self):
        m = build(pipelines=[pipe("P", [act("S", "SetVariable", variableName="v", value=E("@item().x"))])])
        self.assertIn("item-outside-loop", codes(m))
        self.assertIn("undeclared-variable", codes(m))

    def test_missing_pipeline_dataflow_and_linked_service(self):
        m = build(pipelines=[pipe("P", [
            act("Run", "ExecutePipeline", pipeline={"referenceName": "Nope"}),
            act("Flow", "ExecuteDataFlow", dataflow={"referenceName": "NoFlow"}),
            {"name": "Sp", "type": "SqlServerStoredProcedure", "dependsOn": [], "linkedServiceName": {"referenceName": "NoLs"},
             "typeProperties": {"storedProcedureName": "x"}}])])
        self.assertTrue({"missing-pipeline", "missing-dataflow", "missing-linked-service"} <= set(codes(m)))

    def test_required_dataset_parameter(self):
        ds = {"name": "D", "properties": {"type": "AzureSqlTable", "linkedServiceName": {"referenceName": "L"},
                                          "parameters": {"T": {"type": "string"}},
                                          "typeProperties": {"table": E("@dataset().T")}}}
        ls = {"name": "L", "properties": {"type": "AzureSqlDatabase", "typeProperties": {}}}
        m = build(pipelines=[pipe("P", [{"name": "L1", "type": "Lookup", "dependsOn": [],
                                         "typeProperties": {"dataset": {"referenceName": "D"}, "source": {}}}])],
                  datasets=[ds], linked=[ls])
        self.assertIn("missing-parameter", codes(m))

    def test_inactive_activity(self):
        a = act("A", "Wait", waitTimeInSeconds=1)
        a["state"] = "Inactive"
        m = build(pipelines=[pipe("P", [a])])
        self.assertIn("inactive-activity", codes(m))

    def test_bad_json_is_reported_not_raised(self):
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "pipeline").mkdir()
            (Path(d) / "pipeline" / "broken.json").write_text("{not json")
            m = adf_map.build_map([Path(d)])
        self.assertEqual(codes(m), ["bad-file"])

    def test_duplicate_names(self):
        with tempfile.TemporaryDirectory() as d:
            for sub in ("a", "b"):
                p = Path(d) / sub / "pipeline" / "P.json"
                p.parent.mkdir(parents=True)
                p.write_text(json.dumps(pipe("P", [])))
            m = adf_map.build_map([Path(d)])
        self.assertIn("duplicate-name", codes(m))


class CliTest(unittest.TestCase):
    def run_cli(self, *args):
        return subprocess.run([sys.executable, str(SCRIPT), *args], capture_output=True, text=True)

    def test_writes_every_output(self):
        with tempfile.TemporaryDirectory() as d:
            r = self.run_cli(str(FACTORY), "--out", d)
            self.assertEqual(r.returncode, 0, r.stderr)
            names = {p.relative_to(d).as_posix() for p in Path(d).rglob("*") if p.is_file()}
        self.assertTrue({"pipeline-map.json", "pipeline-map.md", "pipeline-map.mmd", "pipeline-map.svg", "pipeline-map.html",
                         "lineage.svg", "pipelines/PL_Master_NightlyLoad.svg"} <= names)

    def test_strict_fails_on_errors(self):
        self.assertEqual(self.run_cli(str(FACTORY), "--format", "md", "--strict").returncode, 1)

    def test_svg_view_of_one_pipeline(self):
        r = self.run_cli(str(FACTORY), "--format", "svg", "--view", "PL_Ingest_POS_Sales")
        self.assertEqual(r.returncode, 0)
        self.assertIn("ForEachStore", r.stdout)
        self.assertEqual(self.run_cli(str(FACTORY), "--format", "svg", "--view", "Nope").returncode, 2)

    def test_examples_output_is_up_to_date(self):
        with tempfile.TemporaryDirectory() as d:
            r = self.run_cli(str(FACTORY), "--out", d, "--title", "Pipeline map: invented Larkspur Retail factory")
            self.assertEqual(r.returncode, 0, r.stderr)
            for p in sorted(Path(d).rglob("*")):
                if p.is_file():
                    rel = p.relative_to(d)
                    checked_in = ROOT / "examples" / "output" / rel
                    self.assertTrue(checked_in.exists(), f"{rel} missing from examples/output")
                    self.assertEqual(p.read_text(), checked_in.read_text(), f"examples/output/{rel} is stale")


if __name__ == "__main__":
    unittest.main()
