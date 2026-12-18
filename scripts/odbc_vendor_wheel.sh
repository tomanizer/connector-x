#!/usr/bin/env bash
# The observer and wheel live exclusively in this disposable runner.
set -euo pipefail
cd connectorx-python
uv sync --frozen
uv pip install --no-deps --only-binary :all: pyodbc==5.3.0
.venv/bin/maturin build --locked --compatibility linux -i .venv/bin/python --out "$RUNNER_TEMP/wheels"
sha256sum "$RUNNER_TEMP"/wheels/*.whl
uv pip install --no-index --no-deps "$RUNNER_TEMP"/wheels/*.whl
echo "CONNECTORX_VENDOR_PYTHON=$PWD/.venv/bin/python" >> "$GITHUB_ENV"
