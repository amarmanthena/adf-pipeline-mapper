#!/bin/sh
# Rebuild everything under examples/output from the sample factory and runs. Run from the repo root.
set -e
python skills/adf-pipeline-mapper/scripts/adf_map.py examples/factory --out examples/output \
  --title "Pipeline map: invented Larkspur Retail factory"
python skills/adf-run-trace/scripts/run_trace.py examples/runs --map examples/output/pipeline-map.json \
  --out examples/output/runs --title "Run traces: invented Larkspur Retail factory" --map-url ../pipeline-map.html
python skills/adf-cost-estimator/scripts/cost_estimate.py examples/runs --map examples/output/pipeline-map.json \
  --out examples/output/cost --title "Cost estimate: invented Larkspur Retail factory"
python skills/adf-security-audit/scripts/security_audit.py examples/factory --out examples/output/security \
  --title "Security audit: invented Larkspur Retail factory" --map-url ../pipeline-map.html
