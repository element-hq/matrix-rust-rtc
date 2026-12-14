#!/bin/bash
# Copyright 2026 Element Creations Ltd.
#
# SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
# Please see LICENSE in the repository root for full details.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WEB_DIR="$(dirname "$SCRIPT_DIR")"
ROOT_DIR="$(dirname "$WEB_DIR")"
WASM_CRATE="$ROOT_DIR/crates/matrix-rtc-wasm"
BROWSER_OUT="$WEB_DIR/pkg/browser"
NODE_OUT="$WEB_DIR/pkg/node"

if ! command -v wasm-pack >/dev/null 2>&1; then
  echo "wasm-pack is required. Install it with: cargo install wasm-pack"
  exit 1
fi

rm -rf "$BROWSER_OUT" "$NODE_OUT"
mkdir -p "$BROWSER_OUT" "$NODE_OUT"

echo "Building browser bindings..."
wasm-pack build "$WASM_CRATE" --profile wasm-release --target web --out-dir "$BROWSER_OUT" --out-name matrix_rtc_wasm

echo "Building node bindings..."
wasm-pack build "$WASM_CRATE" --profile wasm-release --target nodejs --out-dir "$NODE_OUT" --out-name matrix_rtc_wasm

# wasm-pack ignores everything it writes ("*" in each out dir's .gitignore), which npm also honours: the
# package would ship without its bindings. pkg/ stays out of git through web/.gitignore.
rm -f "$BROWSER_OUT/.gitignore" "$NODE_OUT/.gitignore"

echo "Done. Generated bindings in:"
echo "  $BROWSER_OUT"
echo "  $NODE_OUT"

