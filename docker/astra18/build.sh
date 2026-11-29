#!/bin/sh
# Builds SimpleKafka1C.so for Astra Linux 1.8 inside a container.
#
#   docker/astra18/build.sh [output dir] [--test]
#
# Output defaults to out/astra18. --test runs the tests inside the Astra image
# (needs docker/kafka-ssl and a plain broker on 127.0.0.1:9092).
set -eu
cd "$(dirname "$0")/../.."
OUT=out/astra18
TEST=0
for a in "$@"; do
  case "$a" in
    --test) TEST=1 ;;
    *) OUT="$a" ;;
  esac
done
VCPKG_REF=${VCPKG_REF:-aa2d37682e3318d93aef87efa7b0e88e81cd3d59}
ASTRA_IMAGE=${ASTRA_IMAGE:-registry.astralinux.ru/library/astra/ubi18:1.8.6}
VER=${VER:-$(sed -n 's/.*Version\[\] *= *u8"\([^"]*\)".*/\1/p' src/SimpleKafka1C.h)}
COMMIT=$(git rev-parse --short HEAD)

docker build -f docker/astra18/Dockerfile --target artifact --output "$OUT" \
  --build-arg VCPKG_REF="$VCPKG_REF" --build-arg VER="$VER" --build-arg COMMIT="$COMMIT" .

if [ "$TEST" = 1 ]; then
  docker build -f docker/astra18/Dockerfile --target tests --output "$OUT/tests" --build-arg VCPKG_REF="$VCPKG_REF" .
  docker run --rm --network host -v "$(cd "$OUT" && pwd):/o" -v "$(cd "$OUT/tests" && pwd):/b" -v "$(pwd):/r" \
    "$ASTRA_IMAGE" sh -c "chmod +x /b/*; sh /r/docker/astra18/run-tests.sh"
fi
ls -l "$OUT"
