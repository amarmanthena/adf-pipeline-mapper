# Changelog

All notable changes to this project are written down here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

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
