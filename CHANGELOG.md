# Changelog

All notable changes to this project are written down here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.2.0] - 2026-12-27

### Added

- `adf-run-trace` skill and `run_trace.py`: reads pipeline and activity runs from the Azure CLI or REST API (JSON)
  or Log Analytics (CSV or JSON) and builds a waterfall per top-level run, with child pipeline runs nested under the
  Execute Pipeline activity that started them and loop iterations inside their ForEach or Until. Marks the critical
  path, shows queue time, copy throughput and source or sink bottleneck, and data flow cluster start-up, explains
  activities that did not run from their dependency conditions, and gives p50 and p95 per pipeline and activity.
  Ten finding codes, including failures the map predicted, error handlers that need every dependency to fail,
  failures a retry hides, and pipelines a trigger should have run.
- `adf-cost-estimator` skill and `cost_estimate.py`: meters every activity run on Data Factory's meters, from ADF's
  own billing figures where the output has them, projects a month from the trigger schedules in the map, and prices
  it at illustrative sample rates dated 2026-12-27 or your own (`--rates`). Findings with a monthly saving:
  oversized DIU, oversized data flow clusters, tiny copies in a loop, flows that could share a warm cluster,
  whole-pipeline retries and spend on failed runs. The page lets you type other rates.
- `adf-security-audit` skill and `security_audit.py`: 16 checks, from secrets typed into linked services and keys
  where managed identity works to public endpoints, plain HTTP, switched-off certificate and SFTP host key checks,
  unencrypted SQL, anonymous APIs, unauthenticated Web activities and Key Vault reads without secure output. Never
  prints a secret. Writes SARIF for GitHub code scanning, and `--strict` exits with 1 on high findings.
- An invented week of run history for the sample factory (`examples/runs`, built by `make_sample_runs.py`), with
  its traces, cost estimate and audit under `examples/output`.
- Live pages for run traces, costs and security, linked from the pipeline map's header.
- 81 tests.

## [0.1.0] - 2026-12-26

### Added

- `adf-pipeline-mapper` skill and `adf_map.py`: reads Azure Data Factory and Synapse JSON from a git layout, single
  files or an ARM template export, and maps every pipeline's activities, dependency conditions and nesting inside
  ForEach, Until, If Condition and Switch; Execute Pipeline chains and the triggers that start them; how trigger,
  global, pipeline and dataset parameters flow, and where each value lands; and the tables and files each Copy,
  Data Flow, Lookup, Get Metadata, Delete, Script and stored procedure activity reads and writes.
- 31 issue codes, including missing and misspelt parameters, undeclared parameters and variables, missing
  references, dependency and Execute Pipeline loops, activity outputs read before they exist, and Set Variable
  inside a parallel ForEach. `--strict` exits with code 1 on errors.
- Linked service secrets redacted in every output, with where each lives (inline, Key Vault or ARM parameter).
- Outputs: JSON, Markdown with Mermaid diagrams, a Mermaid factory flowchart, SVG pictures of the factory, the
  lineage and each pipeline, and a self-contained interactive HTML page with factory, pipeline and lineage views.
- Invented sample factory (Larkspur Retail, 11 pipelines with planted problems) in git layout and as an ARM export,
  with its generated output under `examples/output`.
- GitHub Actions: tests on Python 3.11 and 3.13, and a Pages workflow that publishes the live demo.
- 47 tests.
