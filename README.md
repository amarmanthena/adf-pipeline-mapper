# adf-pipeline-mapper

Point it at an Azure Data Factory or Synapse git repo, or an ARM template export, and get one map of every pipeline: its activity graph, what starts it, how parameters flow down Execute Pipeline chains, and which tables and files each activity reads and writes.
It flags broken wiring (a required parameter nobody passes, a misspelt trigger parameter, a dependency on an activity that is gone) before it fails in a run, and it needs no Azure login.
Moving a factory to Microsoft Fabric starts with knowing what is in it; a Fabric migration planner built on this map is the headline of the next release.

[![ci](https://github.com/amarmanthena/adf-pipeline-mapper/actions/workflows/ci.yml/badge.svg)](https://github.com/amarmanthena/adf-pipeline-mapper/actions/workflows/ci.yml)
[![live demo](https://img.shields.io/badge/pipeline%20map-live%20demo-2e7d32)](https://amarmanthena.github.io/adf-pipeline-mapper/)
[![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A Claude Agent Skill and a standard-library Python script. Claude runs the script and answers questions from its
output: what a pipeline runs, what a child pipeline receives and where each value ends up, which pipelines write a
table, and what will break.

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

To use it as a Claude skill, copy `skills/adf-pipeline-mapper` into your skills folder (for Claude Code,
`.claude/skills/`), then ask Claude about your factory. [`SKILL.md`](skills/adf-pipeline-mapper/SKILL.md) tells
Claude how to run it and read the result, and [`output-schema.md`](skills/adf-pipeline-mapper/reference/output-schema.md)
documents every field of the map.

## Coming next

The map is built so the next skills can read it rather than parse the JSON again:

1. **Run traces, cost and security:** a waterfall per pipeline run from exported activity runs, a cost estimate
   from copy and data flow time, and an audit of inline secrets, public endpoints and missing managed identity.
2. **Fabric migration planner:** sorts each pipeline into moves as is, needs changes, or blocked, with a sized
   backlog; plus a pull request reviewer for factory changes and an MCP server so agents can query the map.

## Limits

- Tables in queries and scripts come from a pattern match, not a SQL parser, and stored procedure bodies are not
  in the factory JSON, so lineage stops at the procedure name.
- Data flows are traced at the stream level: every source is treated as feeding every sink.
- Expressions are classified, not evaluated. Names that depend on run-time values keep `{placeholders}`.

## Related

[ssrs-rdl-mapper](https://github.com/amarmanthena/ssrs-rdl-mapper) does the same for SSRS report estates. Together
they cover two of the Microsoft data platform moves most teams are planning: reports to Power BI, and pipelines to Fabric.

MIT licensed. See [CHANGELOG.md](CHANGELOG.md) for what changed.
