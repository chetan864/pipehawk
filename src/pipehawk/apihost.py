"""A small, private HTTP API for one Hawk tool. The same file ships in every Hawk tool. Python standard library only.

It listens on this computer unless you say otherwise, needs a secret token for every real call, takes and returns JSON,
and never writes request contents to a log."""
from __future__ import annotations

import hmac
import json
import os
import secrets
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlsplit

MAX_BODY = 10 * 1024 * 1024      # 10 MB a request
AT_ONCE = 8                      # calls worked on at the same time; more get "busy, try again"
TOKEN_ENV = "HAWK_API_TOKEN"
LOCAL = ("127.0.0.1", "localhost", "::1")


class ApiError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


class Route:
    """One call. run(body, query) returns something JSON can hold. example is a body that works, or None for GET."""

    def __init__(self, method, path, summary, run, example=None, query=None):
        self.method, self.path, self.summary, self.run = method, path, summary, run
        self.example, self.query = example, query or {}


def need(body, name, kind, what):
    """A required field of the right type, or a clear 400."""
    v = body.get(name)
    if not isinstance(v, kind) or isinstance(v, bool) or v in ("", [], {}):
        raise ApiError(400, "'%s' is needed: %s" % (name, what))
    return v


def rows(body, name, most=10000):
    v = need(body, name, list, "a list of records")
    if len(v) > most:
        raise ApiError(413, "'%s' may hold at most %d records a call" % (name, most))
    if not all(isinstance(x, dict) for x in v):
        raise ApiError(400, "every item in '%s' must be a record like {\"name\": \"value\"}" % name)
    return v


def openapi(tool, version, routes):
    paths = {}
    for r in routes:
        op = {"summary": r.summary, "operationId": (r.method.lower() + r.path).replace("/", "_").replace("-", "_"),
              "responses": {"200": {"description": "The result", "content": {"application/json": {"schema": {"type": "object"}}}},
                            "400": {"description": "Something in the request is wrong; 'error' says what"},
                            "401": {"description": "The token is missing or wrong"}}}
        if r.query:
            op["parameters"] = [{"name": k, "in": "query", "required": False, "description": v, "schema": {"type": "string"}}
                                for k, v in r.query.items()]
        if r.method == "POST":
            op["requestBody"] = {"required": True, "content": {"application/json": {"schema": {"type": "object"}, "example": r.example}}}
        paths.setdefault(r.path, {})[r.method.lower()] = op
    paths["/health"] = {"get": {"summary": "Is it running? Needs no token", "operationId": "health", "security": [],
                                "responses": {"200": {"description": "It is running"}}}}
    return {"openapi": "3.1.0", "info": {"title": tool + " API", "version": version}, "paths": paths,
            "components": {"securitySchemes": {"token": {"type": "http", "scheme": "bearer"}}}, "security": [{"token": []}]}


def make_server(tool, version, routes, token, host="127.0.0.1", port=0, user_errors=()):
    """user_errors: the tool's own error types whose text is safe and useful to the caller."""
    table = {(r.method, r.path): r for r in routes}
    known = {r.path for r in routes}
    spec = openapi(tool, version, routes)
    slots = threading.BoundedSemaphore(AT_ONCE)

    class Handler(BaseHTTPRequestHandler):
        server_version, sys_version, timeout = "Hawk", "", 30
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):               # never log requests: they can hold private data
            pass

        def reply(self, status, data, close=False):
            raw = json.dumps(data, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if status == 401:
                self.send_header("WWW-Authenticate", "Bearer")
            if close:
                self.send_header("Connection", "close")
                self.close_connection = True
            self.end_headers()
            self.wfile.write(raw)

        def body(self):
            if self.headers.get("Transfer-Encoding"):
                raise ApiError(411, "send a Content-Length, not a chunked body")
            size = self.headers.get("Content-Length", "")
            if not size.isdigit():
                raise ApiError(411, "send a Content-Length")
            if int(size) > MAX_BODY:
                raise ApiError(413, "a request may be at most %d MB" % (MAX_BODY // 1048576))
            if self.headers.get("Content-Type", "").split(";")[0].strip().lower() != "application/json":
                raise ApiError(415, "send JSON, with the header Content-Type: application/json")
            try:
                data = json.loads(self.rfile.read(int(size)).decode("utf-8"))
            except (ValueError, RecursionError):
                raise ApiError(400, "the body isn't valid JSON") from None
            if not isinstance(data, dict):
                raise ApiError(400, "the body must be a JSON object, like {\"name\": \"value\"}")
            return data

        def handle_call(self, method):
            url = urlsplit(self.path)
            if method == "GET" and url.path == "/health":
                return self.reply(200, {"ok": True, "tool": tool, "version": version})
            if method == "GET" and url.path == "/openapi.json":
                return self.reply(200, spec)
            sent = self.headers.get("Authorization", "")
            if not hmac.compare_digest(sent.encode("utf-8", "replace"), ("Bearer " + token).encode("utf-8")):
                return self.reply(401, {"error": "send your token in the header  Authorization: Bearer YOUR-TOKEN"}, close=True)
            route = table.get((method, url.path))
            if route is None:
                return self.reply(405 if url.path in known else 404,
                                  {"error": "no such call; GET /openapi.json lists them all"}, close=True)
            if not slots.acquire(blocking=False):
                return self.reply(503, {"error": "busy, try again in a moment"}, close=True)
            try:
                body = self.body() if method == "POST" else {}
                return self.reply(200, route.run(body, dict(parse_qsl(url.query))))
            except ApiError as e:
                return self.reply(e.status, {"error": str(e)}, close=True)
            except user_errors as e:
                return self.reply(400, {"error": str(e)}, close=True)
            except (ConnectionError, TimeoutError):
                self.close_connection = True
            except Exception as e:  # noqa: BLE001  the caller gets no inner detail; the owner sees the error's type
                print("%s api: %s in %s" % (tool, type(e).__name__, url.path), file=sys.stderr)
                return self.reply(500, {"error": "something went wrong inside %s (%s)" % (tool, type(e).__name__)}, close=True)
            finally:
                slots.release()

        def do_GET(self):
            self.handle_call("GET")

        def do_POST(self):
            self.handle_call("POST")

    class Server(ThreadingHTTPServer):
        daemon_threads = True

    return Server((host, port), Handler)


def add_arguments(p, port):
    p.add_argument("--port", type=int, default=port, help="port to listen on (default %d)" % port)
    p.add_argument("--host", default="127.0.0.1", help="address to listen on (default: this computer only)")
    p.add_argument("--allow-network", action="store_true",
                   help="needed with --host to let other computers call it; put it behind your own HTTPS gateway")


def serve(tool, version, routes, a, user_errors=()):
    token = os.environ.get(TOKEN_ENV, "")
    made = not token
    if a.host not in LOCAL:
        if not a.allow_network:
            print("%s: --host %s lets other computers call this. Add --allow-network if you mean it." % (tool, a.host), file=sys.stderr)
            return 4
        if made:
            print("%s: set %s to your own long secret before opening this to a network." % (tool, TOKEN_ENV), file=sys.stderr)
            return 4
    if made:
        token = secrets.token_urlsafe(32)
    elif len(token) < 24:
        print("%s: %s is too short. Use at least 24 characters." % (tool, TOKEN_ENV), file=sys.stderr)
        return 4
    try:
        httpd = make_server(tool, version, routes, token, a.host, a.port, user_errors)
    except OSError as e:
        print("%s: can't listen on %s:%s (%s). Try another --port." % (tool, a.host, a.port, e.strerror), file=sys.stderr)
        return 4
    print("%s API is running at http://%s:%d  (Ctrl+C stops it)" % (tool, a.host, httpd.server_port))
    if made:
        print("Token for this run: %s\nSet %s to keep the same token next time." % (token, TOKEN_ENV))
    print("Calls it offers: http://%s:%d/openapi.json" % (a.host, httpd.server_port), flush=True)
    if a.host not in LOCAL:
        print("This address is plain HTTP. Put it behind your own HTTPS gateway.", file=sys.stderr, flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0
