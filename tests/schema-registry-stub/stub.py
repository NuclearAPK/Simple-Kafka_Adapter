#!/usr/bin/env python3
"""Minimal Confluent-compatible Schema Registry stub for tests/schema-registry-tls
(specs/schema-registry-tls-auth.md). Standard library only.

Endpoints: GET /subjects/<s>/versions/latest, GET /schemas/ids/<id>, GET /subjects/<s>/versions,
POST /subjects/<s>/versions, DELETE /subjects/<s>.

Options:
  --port N            listening port (127.0.0.1)
  --cert F --key F    serve HTTPS with this certificate (otherwise HTTP)
  --client-ca F       require a client certificate signed by this CA (mTLS)
  --basic user:pass   require HTTP Basic
  --bearer token      require Authorization: Bearer
  --delay-ms N        answer after N ms
Every request is logged to stdout as one JSON line; secrets are never printed.
"""
import argparse
import base64
import json
import ssl
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SCHEMA = '{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}'


def make_handler(args):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *a):  # silence default stderr log
            pass

        def _log(self, status, auth):
            print(json.dumps({"method": self.command, "path": self.path, "status": status, "auth": auth}), flush=True)

        def _auth(self):
            header = self.headers.get("Authorization", "")
            if args.basic:
                if not header.startswith("Basic "):
                    return False, "missing"
                try:
                    user, _, password = base64.b64decode(header[6:]).decode("utf-8").partition(":")
                except Exception:
                    return False, "malformed"
                expected_user, _, expected_password = args.basic.partition(":")
                ok = user == expected_user and password == expected_password
                return ok, "basic user=%s ok=%s" % (user, ok)
            if args.bearer:
                ok = header == "Bearer " + args.bearer
                return ok, "bearer ok=%s" % ok
            return True, "none" if not header else "unexpected"

        def _reply(self, status, body, auth):
            if args.delay_ms:
                time.sleep(args.delay_ms / 1000.0)
            data = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/vnd.schemaregistry.v1+json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            self._log(status, auth)

        def _handle(self):
            ok, auth = self._auth()
            if not ok:
                return self._reply(401, {"error_code": 40101, "message": "Unauthorized"}, auth)
            parts = [p for p in self.path.split("/") if p]
            if self.command == "GET" and len(parts) == 4 and parts[0] == "subjects" and parts[2:] == ["versions", "latest"]:
                return self._reply(200, {"subject": parts[1], "version": 1, "id": 1, "schema": SCHEMA}, auth)
            if self.command == "GET" and len(parts) == 3 and parts[:2] == ["schemas", "ids"]:
                return self._reply(200, {"schema": SCHEMA}, auth)
            if self.command == "GET" and len(parts) == 3 and parts[0] == "subjects" and parts[2] == "versions":
                return self._reply(200, [1], auth)
            if self.command == "POST" and len(parts) == 3 and parts[0] == "subjects" and parts[2] == "versions":
                length = int(self.headers.get("Content-Length", "0"))
                self.rfile.read(length)
                return self._reply(200, {"id": 1}, auth)
            if self.command == "DELETE" and len(parts) == 2 and parts[0] == "subjects":
                return self._reply(200, [1], auth)
            return self._reply(404, {"error_code": 40401, "message": "Not found"}, auth)

        do_GET = _handle
        do_POST = _handle
        do_DELETE = _handle

    return Handler


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--cert")
    p.add_argument("--key")
    p.add_argument("--client-ca")
    p.add_argument("--basic")
    p.add_argument("--bearer")
    p.add_argument("--delay-ms", type=int, default=0)
    p.add_argument("--tls12", action="store_true", help="cap TLS at 1.2")
    args = p.parse_args()

    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(args))
    if args.cert:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(args.cert, args.key)
        if args.tls12:
            ctx.maximum_version = ssl.TLSVersion.TLSv1_2
        if args.client_ca:
            ctx.verify_mode = ssl.CERT_REQUIRED
            ctx.load_verify_locations(args.client_ca)
        server.socket = ctx.wrap_socket(server.socket, server_side=True)
    print("READY", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
