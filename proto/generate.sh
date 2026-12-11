#!/usr/bin/env bash
# Regenerate the agent gRPC stubs from every proto/*.proto for BOTH sides: gen/ here and
# lib/agent/gen/ in the control-plane checkout (DEPLO_REPO, default ../deplo, with its
# node_modules installed for ts-proto). Commit both; AGENTS.md has the whole dance.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROTO_DIR="$ROOT/proto"
GO_OUT="$ROOT/gen"

DEPLO_REPO="${DEPLO_REPO:-$ROOT/../deplo}"
TS_OUT="$DEPLO_REPO/lib/agent/gen"
TS_PROTO_BIN="$DEPLO_REPO/node_modules/.bin/protoc-gen-ts_proto"

# Make the Go toolchain discoverable whether or not the caller exported it.
export PATH="$PATH:/usr/local/go/bin:${GOPATH:-$HOME/go}/bin"

if [ ! -x "$TS_PROTO_BIN" ]; then
  echo "[generate] FAILED: $TS_PROTO_BIN not found, so the TS stubs would fall behind the Go ones." >&2
  echo "[generate] Set DEPLO_REPO to a control-plane checkout with deps installed, then re-run." >&2
  exit 1
fi

cd "$PROTO_DIR"
PROTOS=(*.proto)

# Both folders hold generated output only: clearing them leaves no stub of a removed proto.
mkdir -p "$GO_OUT" "$TS_OUT"
rm -f "$GO_OUT"/*.pb.go "$TS_OUT"/*.ts

echo "[generate] Go stubs -> gen/"
protoc \
  --proto_path=. \
  --go_out="$GO_OUT" --go_opt=paths=source_relative \
  --go-grpc_out="$GO_OUT" --go-grpc_opt=paths=source_relative \
  "${PROTOS[@]}"

echo "[generate] TS stubs -> $TS_OUT"
# outputIndex writes index.deplo.agent.v1.ts, the one module the control plane imports.
protoc \
  --proto_path=. \
  --plugin=protoc-gen-ts_proto="$TS_PROTO_BIN" \
  --ts_proto_out="$TS_OUT" \
  --ts_proto_opt=outputServices=grpc-js,esModuleInterop=true,useOptionals=messages,snakeToCamel=true,outputIndex=true \
  "${PROTOS[@]}"

echo "[generate] done: commit gen/ here and $TS_OUT in the control-plane repo"
