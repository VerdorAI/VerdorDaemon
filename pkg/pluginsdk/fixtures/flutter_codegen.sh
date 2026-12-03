#!/usr/bin/env bash
# Generates pure Dart gRPC client stubs (package:grpc + package:protobuf) for VerdorMobile
# (Flutter iOS / Android / HarmonyOS NEXT) directly from VerdorDaemon's frozen verdor.core.v1 protos.
#
# Prerequisites:
#   dart pub global activate protoc_plugin
#   export PATH="$PATH:$HOME/.pub-cache/bin"
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROTO_ROOT="$(cd "${SCRIPT_DIR}/../../../proto" && pwd)"
OUT_DIR="${1:-${SCRIPT_DIR}/dart_gen}"

mkdir -p "${OUT_DIR}"

protoc \
  -I "${PROTO_ROOT}" \
  --dart_out="grpc:${OUT_DIR}" \
  "${PROTO_ROOT}/verdor/core/v1/common.proto" \
  "${PROTO_ROOT}/verdor/core/v1/plugin.proto" \
  "${PROTO_ROOT}/verdor/core/v1/notice.proto"

echo "Generated Flutter Dart gRPC stubs -> ${OUT_DIR}"
