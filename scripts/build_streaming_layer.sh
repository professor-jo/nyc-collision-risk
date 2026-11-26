#!/usr/bin/env bash
# Rebuild streaming_layer/ with the streaming Lambdas' third-party dependencies (h3).
# The CDK CLI runs this before synth, diff and deploy (see "build" in infra/cdk.json).
# Set PYTHON to use a specific interpreter.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LAYER_DIR="$ROOT/streaming_layer"

# Start clean so old dependencies can't linger
rm -rf "$LAYER_DIR"
mkdir -p "$LAYER_DIR/python"

# Lambda adds a layer's python/ folder to the import path.
# Install Linux wheels that match the Lambda runtime in streaming_stack.py,
# whatever machine this script is running on
"${PYTHON:-python3}" -m pip install \
    --requirement "$ROOT/requirements-streaming-layer.txt" \
    --target "$LAYER_DIR/python" \
    --platform manylinux2014_x86_64 \
    --implementation cp \
    --python-version 3.12 \
    --only-binary=:all: \
    --no-compile \
    --quiet

# Console scripts aren't used by Lambda
rm -rf "$LAYER_DIR/python/bin"

echo "Built $LAYER_DIR"
