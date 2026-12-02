# Release build of SimpleKafka1C.so for Astra Linux 1.8
#
# Astra Linux 1.8 has glibc 2.36 and gcc 12, the same ABI as Debian 12, so the
# library is built on debian:12 and runs on Astra 1.8, Debian 12 and any newer
# glibc (checked on registry.astralinux.ru/library/astra/ubi18:1.8.6 and Ubuntu 24.04).
#
# All third-party dependencies are built from source by vcpkg as static libraries
# (triplet x64-linux-release); libstdc++ is linked statically too. The only runtime
# dependencies left are libc, libm and libgcc_s.
#
# Build context: repository root. See docker/astra18/README.md.

ARG BASE_IMAGE=debian:12

FROM ${BASE_IMAGE} AS deps
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      build-essential git curl ca-certificates zip unzip tar xz-utils pkg-config ninja-build cmake \
      autoconf autoconf-archive automake libtool bison flex python3 perl file binutils linux-libc-dev \
    && rm -rf /var/lib/apt/lists/*

ENV VCPKG_ROOT=/opt/vcpkg VCPKG_DISABLE_METRICS=1
# vcpkg commit the 1.10.3 release was built with
ARG VCPKG_REF=aa2d37682e3318d93aef87efa7b0e88e81cd3d59
RUN git clone https://github.com/microsoft/vcpkg.git $VCPKG_ROOT \
    && git -C $VCPKG_ROOT checkout $VCPKG_REF \
    && $VCPKG_ROOT/bootstrap-vcpkg.sh -disableMetrics

# librdkafka 2.16.0 overlay port (vcpkg baseline ships an older version)
COPY vcpkg-overlay /opt/overlay-ports

# The cache mount keeps vcpkg's binary cache between builds on the same host.
# GitHub sometimes answers 429 while vcpkg downloads sources: just run the build again.
RUN --mount=type=cache,target=/root/.cache/vcpkg \
    $VCPKG_ROOT/vcpkg install --triplet x64-linux-release --overlay-ports=/opt/overlay-ports --clean-after-build \
      "librdkafka[core,curl,ssl,zlib,zstd]" avro-cpp "protobuf[zlib]" "curl[core,openssl,non-http]" \
      boost-json boost-container boost-algorithm boost-property-tree \
      fmt zlib libuuid abseil utf8-range cyrus-sasl

# ---------------------------------------------------------------------------
FROM deps AS build
ARG VER=dev
ARG COMMIT=unknown
COPY CMakeLists.txt /src/CMakeLists.txt
COPY include /src/include
COPY src /src/src
RUN find /src -type f -exec sed -i 's/\r$//' {} +
# -include fmt/format.h and -luuid are needed by avro-cpp 1.12 and include/com.h (not in CMakeLists.txt yet)
RUN INST=$VCPKG_ROOT/installed/x64-linux-release \
    && cmake -S /src -B /build -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake -DVCPKG_TARGET_TRIPLET=x64-linux-release \
      -DCMAKE_CXX_FLAGS="-isystem $INST/include -include fmt/format.h" \
      -DCMAKE_SHARED_LINKER_FLAGS="-static-libstdc++ -L$INST/lib -luuid" \
    && cmake --build /build
RUN mkdir /out \
    && SO=$(find /build -maxdepth 1 -name '*SimpleKafka1C*.so' | head -1) \
    && DST=/out/SimpleKafka1C-$VER-linux-x64-astra18.so \
    && cp "$SO" "$DST" && strip --strip-unneeded "$DST" \
    && { echo "base system     : debian:12 build image, target Astra Linux 1.8"; \
         echo "gcc             : $(gcc -dumpversion)"; \
         echo "glibc (build)   : $(ldd --version | head -1 | awk '{print "glibc " $NF}')"; \
         echo "vcpkg commit    : $(git -C $VCPKG_ROOT rev-parse HEAD)"; \
         echo "librdkafka      : 2.16.0 (overlay port vcpkg-overlay/librdkafka)"; \
         echo "triplet         : x64-linux-release"; \
         echo "component ver   : $VER"; \
         echo "git commit      : $COMMIT"; \
         echo "sha256          : $(sha256sum $DST | cut -d' ' -f1)"; echo; \
         echo "== ldd =="; ldd $DST; echo; \
         echo "== required glibc symbol versions =="; objdump -T $DST | grep -o 'GLIBC_[0-9.]*' | sort -u -V; \
         echo "max required: $(objdump -T $DST | grep -o 'GLIBC_[0-9.]*' | sort -u -V | tail -1)"; \
       } > /out/SimpleKafka1C-$VER-linux-x64-astra18.build-info.txt

FROM scratch AS artifact
COPY --from=build /out/ /

# ---------------------------------------------------------------------------
# Test programs built with the same toolchain, runnable on Astra 1.8 (--target tests)
FROM deps AS tests-build
COPY include /t/include
COPY tests /t/tests
RUN find /t -type f -exec sed -i 's/\r$//' {} + \
    && INST=$VCPKG_ROOT/installed/x64-linux-release \
    && for t in error-result ssl-fail-fast schema-registry-tls service-log; do \
         cmake -S /t/tests/$t -B /tb/$t -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS="-isystem $INST/include" \
         && cmake --build /tb/$t || exit 1; \
       done \
    && mkdir /bin-out \
    && cp /tb/error-result/error_result /tb/ssl-fail-fast/ssl_fail_fast /tb/schema-registry-tls/schema_registry_tls \
          /tb/service-log/service_log /bin-out/

FROM scratch AS tests
COPY --from=tests-build /bin-out/ /

# Default target: the library
FROM artifact
