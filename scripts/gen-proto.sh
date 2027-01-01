#!/bin/sh
# Generates Go code for the virtax control API (third_party/virtax-proto, from the npm package
# `virtax`) and for cleanroom's own runner protocol (proto/). Needs protoc, protoc-gen-go and
# protoc-gen-go-grpc on PATH.
set -eu
cd "$(dirname "$0")/.."
P=third_party/virtax-proto
FILES=$(cd $P && find virtax -name '*.proto' | sort)
M=""
for f in $FILES; do
  d=$(dirname "$f")
  case $f in
    virtax/not_given.proto) d=virtax/notgiven ;;
    virtax/control/*) d=virtax/control/$(basename "$f" .proto | tr -d _) ;;
  esac
  M="$M --go_opt=M$f=cleanroom/internal/vxpb/$d --go-grpc_opt=M$f=cleanroom/internal/vxpb/$d"
done
rm -rf internal/vxpb && mkdir -p internal/vxpb
# shellcheck disable=SC2086
protoc -I $P --go_out=internal/vxpb --go_opt=module=cleanroom/internal/vxpb \
  --go-grpc_out=internal/vxpb --go-grpc_opt=module=cleanroom/internal/vxpb $M $FILES
if [ -d proto ]; then
  mkdir -p internal/runnerpb
  protoc -I proto --go_out=internal/runnerpb --go_opt=paths=source_relative \
    --go-grpc_out=internal/runnerpb --go-grpc_opt=paths=source_relative proto/cleanroom/v1/*.proto
fi
