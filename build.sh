#!/usr/bin/env bash
# Zero-dependency build: only a JDK 21 is required.
set -euo pipefail
cd "$(dirname "$0")"
rm -rf out && mkdir out
javac --release 21 -d out $(find src -name '*.java')
echo "built into ./out"
