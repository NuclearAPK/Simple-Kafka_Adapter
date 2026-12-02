#!/bin/sh
# Runs inside the Astra Linux 1.8 image (started by build.ps1 / build.sh with -Test):
#   /o = built library, /b = test programs, /r = repository
# Needs the docker/kafka-ssl stand (127.0.0.1:9194/9195) and a plain broker on 127.0.0.1:9092.
SO=$(ls -t /o/*-astra18.so | head -1)  # newest if the output dir holds several
C=/r/docker/kafka-ssl/certs
cat /etc/astra_version 2>/dev/null; ldd --version | head -1
echo "== error-result"; /b/error_result "$SO" | tail -1
echo "== ssl-fail-fast"; /b/ssl_fail_fast "$SO" 127.0.0.1:9194 "$C" Test "$C/wrong-ca.pem" \
  --share --sasl 127.0.0.1:9195 --closed 127.0.0.1:9199 2>/dev/null | grep -E '^\s+FAIL|checks'
echo "== service-log"; /b/service_log "$SO" 127.0.0.1:9092 --ssl 127.0.0.1:9194 "$C" 2>&1 | grep -E '^\s+FAIL|checks'
echo "== schema-registry-tls"
if command -v python3 >/dev/null; then
  /b/schema_registry_tls "$SO" /r --brokers 127.0.0.1:9092 2>&1 | grep -E 'FAIL|checks'
else
  echo "python3 is missing in the image (the registry stub needs it): skipped"
fi
