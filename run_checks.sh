#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

python3 -m unittest discover -s tests -v
python3 -m trace_drain.cli chaos --output artifacts/trace-drain-report.json
