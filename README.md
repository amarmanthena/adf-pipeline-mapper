# adf-pipeline-mapper

Point it at an Azure Data Factory or Synapse git repo, or an ARM template export, and get one map of every pipeline: its activity graph, what starts it, how parameters flow down Execute Pipeline chains, and which tables and files each activity reads and writes.
It flags broken wiring (a required parameter nobody passes, a misspelt trigger parameter, a dependency on an activity that is gone) before it fails in a run, and it needs no Azure login.
Add your run history and three more skills show where each run's time goes, what the factory costs a month and what to cut, and which linked services leak secrets or skip managed identity.
Moving a factory to Microsoft Fabric starts with knowing what is in it; a Fabric migration planner built on this map is the headline of the next release.

[![ci](https://github.com/amarmanthena/adf-pipeline-mapper/actions/workflows/ci.yml/badge.svg)](https://github.com/amarmanthena/adf-pipeline-mapper/actions/workflows/ci.yml)
[![live demo](https://img.shields.io/badge/pipeline%20map-live%20demo-2e7d32)](https://amarmanthena.github.io/adf-pipeline-mapper/)
[![run traces](https://img.shields.io/badge/run%20traces-live%20demo-2e7d32)](https://amarmanthena.github.io/adf-pipeline-mapper/runs/)
[![cost estimate](https://img.shields.io/badge/cost%20estimate-live%20demo-2e7d32)](https://amarmanthena.github.io/adf-pipeline-mapper/cost/)
[![security audit](https://img.shields.io/badge/security%20audit-live%20demo-2e7d32)](https://amarmanthena.github.io/adf-pipeline-mapper/security/)
[![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Four Claude Agent Skills, each a standard-library Python script. Claude runs the script and answers questions from
its output: what a pipeline runs, what a child pipeline receives and where each value ends up, which pipelines write
a table, what will break, why last night's run was slow, and what to change to cut the bill.

| Skill | What it does | See it |
|---|---|---|
| [`adf-pipeline-mapper`](skills/adf-pipeline-mapper/SKILL.md) | maps pipelines, activities, triggers, parameter flow and lineage, and flags broken wiring | [live map](https://amarmanthena.github.io/adf-pipeline-mapper/) |
| [`adf-run-trace`](skills/adf-run-trace/SKILL.md) | turns exported pipeline and activity runs into a waterfall per run, with child pipelines nested, the critical path, queue time, copy throughput and data flow cluster start-up | [run traces](https://amarmanthena.github.io/adf-pipeline-mapper/runs/) |
| [`adf-cost-estimator`](skills/adf-cost-estimator/SKILL.md) | meters every activity run, projects a month from the trigger schedules, and prices what is oversized: DIU, data flow clusters, tiny copies in loops, whole-pipeline retries | [cost estimate](https://amarmanthena.github.io/adf-pipeline-mapper/cost/) |
| [`adf-security-audit`](skills/adf-security-audit/SKILL.md) | finds secrets typed into linked services, public endpoints, missing managed identity, switched-off certificate and host key checks, and unauthenticated web calls, with SARIF for GitHub code scanning | [security audit](https://amarmanthena.github.io/adf-pipeline-mapper/security/) |

```mermaid
flowchart LR
    A["ADF or Synapse git repo<br/>or ARM template export"] --> B["adf_map.py<br/>parse, resolve, check"]
    B --> C["pipeline-map.json<br/>full model"]
    B --> D["pipeline-map.md<br/>tables and diagrams"]
    B --> E["SVG pictures<br/>factory, pipelines, lineage"]
    B --> G["pipeline-map.html<br/>interactive map"]
    C & D --> F["Claude answers:<br/>what runs, what flows where,<br/>what will break"]
```

## See it

[![Factory map of the invented sample: five triggers start eleven pipelines, the nightly orchestrator runs five child pipelines, and a customer sync loops back on itself](examples/output/pipeline-map.svg)](https://amarmanthena.github.io/adf-pipeline-mapper/)

**[Open the live demo](https://amarmanthena.github.io/adf-pipeline-mapper/)** to click through it. The page has three views:

- **Factory:** triggers and pipelines, with each Execute Pipeline call as an arrow. Red arrows are broken calls or loops.
- **Pipeline:** one pipeline's activities laid out left to right, the way the ADF canvas shows them, with ForEach,
  Until, If Condition and Switch drawn as boxes around what they run, and arrows coloured by dependency condition
  (succeeded, failed, completed, skipped). Try the [nightly orchestrator](https://amarmanthena.github.io/adf-pipeline-mapper/#PL_Master_NightlyLoad).
- **Lineage:** tables and files, and the activities that read and write them.

Click anything for details: an Execute Pipeline call shows each child parameter, where its value comes from, and
which of the child's activities use it. A number on a card counts its errors (red) or warnings (amber).

[![Activity graph of the nightly orchestrator: set the run date, run three ingest pipelines in parallel, build dimensions and facts, log on completion and alert on failure](examples/output/pipelines/PL_Master_NightlyLoad.svg)](https://amarmanthena.github.io/adf-pipeline-mapper/#PL_Master_NightlyLoad)

The page is one HTML file with no outside scripts or fonts, so you can map your own factory and open it offline.
GitHub Pages rebuilds the demo from `examples/factory` on every push.

## Why this exists

A factory keeps its logic spread across hundreds of JSON files. A nightly orchestrator runs child pipelines,
those loop over lookups and branch on expressions, and a date set in a variable at the top ends up in a dataset
folder path three levels down. The ADF studio shows one pipeline at a time. Before you change a pipeline, retire a
table, or plan a move to Fabric, you need the whole picture: what runs what, with which values, touching which data.

## What it maps

| Piece | What you get |
|---|---|
| Inputs | ADF and Synapse git layouts, single JSON files, and ARM template exports (Data Factory and Synapse resource types) |
| Activities | every activity with its dependency conditions, policy and state, nested inside ForEach, Until, If Condition and Switch to any depth |
| Execute Pipeline chains | which pipeline runs which, from which activity, waiting or not, with loops detected |
| Triggers | schedule, tumbling window and storage event triggers, their state, and the parameters they pass |
| Parameter flow | for every trigger and Execute Pipeline call, each child parameter's source (constant, parent parameter, global parameter, variable, loop item, activity output, trigger value or expression) and the child activities where it lands |
| Dataset references | dataset parameters resolved into table names and file paths, with `{placeholders}` for run-time values |
| Lineage | tables and files read and written by Copy, Data Flow (per stream), Lookup, Get Metadata, Delete, Script and stored procedure activities, including tables named in queries |
| Linked services | type, integration runtime, authentication and where each secret lives (inline, Key Vault or ARM parameter), with every secret value redacted |
| Checks | 31 issue codes, from missing required parameters to Set Variable inside a parallel ForEach ([full list](skills/adf-pipeline-mapper/reference/output-schema.md#issue-codes)) |

## The sample factory

`examples/factory` is an invented retail company's factory, Larkspur Retail: 11 pipelines, 45 activities, 10
datasets, 9 linked services, 2 data flows and 5 triggers, in the folder layout ADF writes to git.
`examples/arm` holds the same factory as an ARM template export, built by `make_arm_export.py`, and the tests check
that both map to the same result. None of it comes from a real factory. It has realistic problems planted in it,
and the mapper finds all of them:

| Where | Problem the mapper reports |
|---|---|
| PL_Master_NightlyLoad / ExecRefreshInventory | required parameter WarehouseId is never passed |
| TR_Finance_Daily_Window | passes `WindowStrat` (did you mean WindowStart?), so WindowStart is missing |
| PL_Ingest_Ecom_Orders / CopyOrdersToLake | uses `pipeline().parameters.Channel`, which is not declared, so the lake path it writes no longer matches the one the data flow reads |
| PL_Export_Finance_Daily | uses global parameter FinanceFilePrefix, which the factory does not declare |
| PL_Build_Sales_Facts | depends on an activity that no longer exists, and reads the output of an activity inside an If branch |
| PL_Archive_Raw_Files | copies to a dataset that is not in the factory, and its only trigger is stopped |
| PL_Customer_Sync and PL_Customer_Merge | call each other in a loop, and the sync does not wait for the merge it reports on |
| PL_Ingest_POS_Sales | sets a pipeline variable inside a parallel ForEach |
| PL_Legacy_Promo_Load | nothing starts it, and its linked service has a password typed into the connection string |

[`examples/output`](examples/output) has everything the mapper writes for it: the JSON, the
[Markdown report](examples/output/pipeline-map.md), the SVGs and the HTML page.

## Run it

Python 3.11 or newer, standard library only:

```bash
python skills/adf-pipeline-mapper/scripts/adf_map.py path/to/factory-repo --out map/
python skills/adf-pipeline-mapper/scripts/adf_map.py ARMTemplateForFactory.json --format md
python skills/adf-pipeline-mapper/scripts/adf_map.py path/to/factory-repo --format svg --view PL_Master_NightlyLoad > master.svg
python skills/adf-pipeline-mapper/scripts/adf_map.py path/to/factory-repo --strict   # exit 1 on errors, for CI
```

To use them as Claude skills, copy the folders under `skills/` into your skills folder (for Claude Code,
`.claude/skills/`), keeping `adf-pipeline-mapper` beside the others, since they read its map, then ask Claude about
your factory. [`SKILL.md`](skills/adf-pipeline-mapper/SKILL.md) tells
Claude how to run it and read the result, and [`output-schema.md`](skills/adf-pipeline-mapper/reference/output-schema.md)
documents every field of the map.

## Trace the runs

`examples/runs` is an invented week of run history for the sample factory, in the shape the Azure CLI returns it:
91 pipeline runs and 574 activity runs, built by [`make_sample_runs.py`](examples/runs/make_sample_runs.py). Feed it
to the tracer with the map:

```bash
python skills/adf-run-trace/scripts/run_trace.py examples/runs --factory examples/factory --out trace/
```

[![Waterfall of one nightly run: three ingest pipelines start together, the inventory refresh polls for 13 minutes and then copies slowly through the self-hosted runtime, which decides when the whole run ends](examples/output/runs/run-trace.svg)](https://amarmanthena.github.io/adf-pipeline-mapper/runs/)

Each child pipeline run sits under the Execute Pipeline activity that started it, and each ForEach and Until holds
its iterations. The outlined bars are the critical path, the only steps that decide when the run ends; the light
part of a bar is time waiting for an integration runtime or a Spark cluster. What it finds in the sample week:

| Finding | What the tracer says |
|---|---|
| A failure the map predicted | ExecRefreshInventory has failed every night since Dec 18 with a missing WarehouseId, the same cause the map reports, so sales facts were not built |
| An alert that can't fire | NotifyFailure waits for all three of its dependencies to fail, because ADF joins dependencies with AND, so one failure never reaches it |
| A pipeline that never runs | the finance export has no runs, though its trigger should have started it 7 times; the map says the trigger misspells WindowStart |
| A failure the run list hides | MergeCustomers hit a deadlock 3 times, but every pipeline run still shows Succeeded |
| Where the time goes | the slowest step of the nightly load is the inventory copy through the self-hosted runtime, reading at under 0.5 MB/s after 12 polls of a snapshot API |
| Cluster start-up | the customer dimension data flow spends 74% of its time starting its cluster |

## Estimate the cost

```bash
python skills/adf-cost-estimator/scripts/cost_estimate.py examples/runs --factory examples/factory --out cost/
```

[![Monthly cost by pipeline: the hourly customer sync costs most, almost all of it data movement](examples/output/cost/cost-estimate.svg)](https://amarmanthena.github.io/adf-pipeline-mapper/cost/)

Every activity run becomes usage on Data Factory's meters, from the billing figures ADF writes into activity output,
and the trigger schedules in the map project it to a month. The sample comes to about $180 a month, and the
estimator finds about $142 of it to cut: a copy that runs with 32 DIU to move a few hundred KB every hour, a
32-core memory optimized data flow writing 12,000 rows, 16 tiny store copies each billed a full minute, a 16-core
flow that needs 8, a retry that re-runs the whole sync, and two data flows that could share a warm cluster.

The rates are **illustrative sample rates dated 2026-12-27**, rounded from pay-as-you-go list prices for one US
region. They are not a quote and will go out of date. Pass `--rates` with your own, or type them into the
[live page](https://amarmanthena.github.io/adf-pipeline-mapper/cost/), where every figure updates.

## Audit the security

```bash
python skills/adf-security-audit/scripts/security_audit.py examples/factory --out security/
python skills/adf-security-audit/scripts/security_audit.py examples/factory --strict --format sarif > adf.sarif
```

It reads the same JSON as the mapper and never prints a secret: findings name the property, not the value. On the
sample it finds 11 problems, 4 of them high: passwords and an API key typed into three linked services, and an SFTP
connection to a partner that skips the host key check. The rest are the lake, warehouse and Key Vault reached over
public endpoints with no managed virtual network, two Web activities and an API that sign in with nothing though
the factory has a managed identity, a webhook address kept as a plain global parameter, and two SQL connections
that don't ask for encryption. `--strict` exits with 1 on high findings, and the SARIF file can go straight to
GitHub code scanning.

## Coming next

**Fabric migration planner:** sorts each pipeline into moves as is, needs changes, or blocked, with a sized
backlog; plus a pull request reviewer for factory changes and an MCP server so agents can query the map.

## Limits

- Tables in queries and scripts come from a pattern match, not a SQL parser, and stored procedure bodies are not
  in the factory JSON, so lineage stops at the procedure name.
- Data flows are traced at the stream level: every source is treated as feeding every sink.
- Expressions are classified, not evaluated. Names that depend on run-time values keep `{placeholders}`.
- Cost estimates use sample rates and cover Data Factory's pipeline meters only, not self-hosted machines, managed
  virtual network charges or the stores and compute that pipelines call.
- The security audit sees only the factory JSON: not role assignments, Key Vault access policies or network rules
  on the stores.

## Related

[ssrs-rdl-mapper](https://github.com/amarmanthena/ssrs-rdl-mapper) does the same for SSRS report estates. Together
they cover two of the Microsoft data platform moves most teams are planning: reports to Power BI, and pipelines to Fabric.

MIT licensed. See [CHANGELOG.md](CHANGELOG.md) for what changed.
