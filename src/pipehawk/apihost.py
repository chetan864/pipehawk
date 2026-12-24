"""A small, private HTTP API for one Hawk tool. The same file ships in every Hawk tool. Python standard library only.

It listens on this computer unless you say otherwise, needs a secret token for every real call, takes and returns JSON,
and never writes request contents to a log. A key file gives each app its own token, allowed calls, speed limit and end date.
Send the header  Prefer: respond-async  with any POST to run it in the background."""
from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import json
import os
import secrets
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlsplit

MAX_BODY = 10 * 1024 * 1024      # 10 MB a request
AT_ONCE = 8                      # calls worked on at the same time; more get "busy, try again"
TOKEN_ENV = "HAWK_API_TOKEN"
LOCAL = ("127.0.0.1", "localhost", "::1")
JOBS_AT_ONCE, JOBS_KEPT, JOB_HOURS = 2, 200, 24      # background jobs: run together, remembered, and for how long


class ApiError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


class Route:
    """One call. run(body, query) returns something JSON can hold. example is a body that works, or None for GET."""

    def __init__(self, method, path, summary, run, example=None, query=None):
        self.method, self.path, self.summary, self.run = method, path, summary, run
        self.example, self.query = example, query or {}


def digest(token):
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


class Keys:
    """Who may call. One token for everything, or a key file with one entry per app. The file holds only fingerprints of the
    tokens, never the tokens, and is read again when it changes, so a removed key stops working without a restart."""

    def __init__(self, token=None, path=None):
        self.path, self.stamp, self.lock, self.recent = path, None, threading.Lock(), {}
        self.keys = [{"name": "owner", "sha256": digest(token)}] if token else []
        if path:
            self.refresh()

    def refresh(self):
        st = os.stat(self.path)
        if (st.st_mtime_ns, st.st_size) != self.stamp:
            self.keys, self.stamp = read_keys(self.path), (st.st_mtime_ns, st.st_size)

    def who(self, token):
        """The key's entry, or None. Every entry is compared, so timing tells a caller nothing."""
        with self.lock:
            if self.path:
                try:
                    self.refresh()
                except (OSError, ValueError) as e:       # a missing or broken key file lets nobody in
                    if self.keys or self.stamp:
                        print("api: nobody can call until the key file is mended: %s" % e, file=sys.stderr, flush=True)
                    self.keys, self.stamp = [], None
            found, sent, today = None, digest(token), dt.datetime.now(dt.timezone.utc).date().isoformat()
            for k in self.keys:
                if hmac.compare_digest(sent, k["sha256"]) and k.get("expires", "9999") >= today:
                    found = k
            return found

    def too_fast(self, key):
        most = key.get("per_minute")
        if not most:
            return False
        with self.lock:
            now = time.monotonic()
            calls = [t for t in self.recent.get(key["name"], []) if now - t < 60]
            full = len(calls) >= most
            self.recent[key["name"]] = calls if full else calls + [now]
            return full


def read_keys(path):
    with open(path, encoding="utf-8-sig") as f:
        data = json.load(f)
    keys, names = data.get("keys") if isinstance(data, dict) else None, set()
    if not isinstance(keys, list):
        raise ValueError('%s must look like {"keys": [...]}' % path)
    for k in keys:
        name = k.get("name") if isinstance(k, dict) else None
        if not isinstance(name, str) or not name or name in names:
            raise ValueError("%s: every key needs a name of its own" % path)
        names.add(name)
        sha, most, calls = k.get("sha256"), k.get("per_minute", 1), k.get("calls", ["*"])
        if not isinstance(sha, str) or len(sha) != 64 or set(sha) - set("0123456789abcdef"):
            raise ValueError("%s: key %s has a damaged sha256" % (path, name))
        if type(most) is not int or most < 1:
            raise ValueError("%s: key %s: per_minute must be a whole number, 1 or more" % (path, name))
        if not isinstance(calls, list) or not all(isinstance(c, str) for c in calls):
            raise ValueError("%s: key %s: calls must be a list of text" % (path, name))
        try:
            if "expires" in k and dt.date.fromisoformat(k["expires"]).isoformat() != k["expires"]:
                raise ValueError
        except (ValueError, TypeError):
            raise ValueError("%s: key %s: expires must be a date such as 2027-01-31" % (path, name)) from None
    return keys


def write_keys(path, keys):
    tmp = path + ".tmp"
    with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w", encoding="utf-8") as f:
        json.dump({"keys": keys}, f, indent=1)
    os.replace(tmp, path)


def allowed(key, method, path):
    """"*" is every call, "GET *" every read, and "POST /v1/check" that call only."""
    if path.startswith("/v1/jobs/"):
        return True                                      # a job is shown only to the key that started it
    return any(c in ("*", method + " *", method + " " + path) for c in key.get("calls", ["*"]))


class Jobs:
    """Background work. Results stay in memory, only for the key that asked, and go when the API stops."""

    def __init__(self):
        self.pool, self.lock, self.jobs = ThreadPoolExecutor(JOBS_AT_ONCE), threading.Lock(), {}

    def start(self, owner, work):
        with self.lock:
            now = time.time()
            for i in [i for i, j in self.jobs.items() if j["done"] and now - j["done"] > JOB_HOURS * 3600]:
                del self.jobs[i]
            if len(self.jobs) >= JOBS_KEPT:
                old = next((i for i, j in self.jobs.items() if j["done"]), None)
                if old is None:
                    raise ApiError(503, "too many jobs are waiting, try again later")
                del self.jobs[old]
            i = secrets.token_urlsafe(12)
            job = self.jobs[i] = {"owner": owner, "state": "waiting", "done": 0, "status": None, "result": None}

        def go():
            job["state"] = "running"
            job["status"], job["result"] = work()
            job["done"] = time.time()
            job["state"] = "done" if job["status"] == 200 else "failed"
        self.pool.submit(go)
        return i

    def show(self, owner, i):
        with self.lock:
            j = self.jobs.get(i)
        if j is None or j["owner"] != owner:
            raise ApiError(404, "no such job; results are kept for %d hours, until the API stops" % JOB_HOURS)
        out = {"job": i, "state": j["state"]}
        if j["done"]:
            out["result"] = j["result"]
        return out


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
                            "401": {"description": "The token is missing, wrong or has ended"},
                            "403": {"description": "This key may not make this call"}, "429": {"description": "Too many calls this minute"}}}
        if r.query:
            op["parameters"] = [{"name": k, "in": "query", "required": False, "description": v, "schema": {"type": "string"}}
                                for k, v in r.query.items()]
        if r.method == "POST":
            op["parameters"] = [{"name": "Prefer", "in": "header", "required": False, "schema": {"type": "string"},
                                 "description": "respond-async runs it in the background and answers 202 with a job to look up"}]
            op["responses"]["202"] = {"description": "Started. Look it up at /v1/jobs/{job}"}
            op["requestBody"] = {"required": True, "content": {"application/json": {"schema": {"type": "object"}, "example": r.example}}}
        paths.setdefault(r.path, {})[r.method.lower()] = op
    paths["/v1/jobs/{job}"] = {"get": {"summary": "How a background job is doing, and its result", "operationId": "job",
                                       "parameters": [{"name": "job", "in": "path", "required": True, "schema": {"type": "string"}}],
                                       "responses": {"200": {"description": "waiting, running, done or failed"}, "404": {"description": "No such job"}}}}
    paths["/health"] = {"get": {"summary": "Is it running? Needs no token", "operationId": "health", "security": [],
                                "responses": {"200": {"description": "It is running"}}}}
    return {"openapi": "3.1.0", "info": {"title": tool + " API", "version": version}, "paths": paths,
            "components": {"securitySchemes": {"token": {"type": "http", "scheme": "bearer"}}}, "security": [{"token": []}]}


def _no_constant(name):
    raise ApiError(400, "%s isn't a number that JSON allows. Send null instead" % name)


def make_server(tool, version, routes, token, host="127.0.0.1", port=0, user_errors=(), log=None):
    """token: one token, or a Keys. user_errors: the tool's own error types whose text is safe and useful to the caller."""
    keys, jobs, log_lock = token if isinstance(token, Keys) else Keys(token), Jobs(), threading.Lock()
    table = {(r.method, r.path): r for r in routes}
    known = {r.path for r in routes}
    spec = openapi(tool, version, routes)
    slots = threading.BoundedSemaphore(AT_ONCE)

    def work(route, body, query):
        """(status, answer) for one call. The caller gets no inner detail; the owner sees the error's type."""
        try:
            return 200, route.run(body, query)
        except ApiError as e:
            return e.status, {"error": str(e)}
        except user_errors as e:
            return 400, {"error": str(e)}
        except Exception as e:  # noqa: BLE001
            print("%s api: %s in %s" % (tool, type(e).__name__, route.path), file=sys.stderr)
            return 500, {"error": "something went wrong inside %s (%s)" % (tool, type(e).__name__)}

    class Handler(BaseHTTPRequestHandler):
        server_version, sys_version, timeout = "Hawk", "", 30
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):               # never log requests: they can hold private data
            pass

        def reply(self, status, data, close=False):
            if log and self.key:                 # who, which call and how it went. Never what was in it
                try:
                    with log_lock, open(log, "a", encoding="utf-8") as f:
                        f.write(json.dumps({"time": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "key": self.key["name"],
                                            "call": self.command + " " + self.at, "status": status}) + "\n")
                except OSError as e:
                    print("%s api: can't write the log (%s)" % (tool, e.strerror), file=sys.stderr, flush=True)
            raw = json.dumps(data, ensure_ascii=False, default=str).encode("utf-8", "replace")      # half an emoji can't be sent as it is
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
            if self.command != "HEAD":
                self.wfile.write(raw)

        def send_error(self, code, message=None, explain=None):     # the server's own complaints, as JSON too
            self.key, self.command = None, getattr(self, "command", None) or "GET"
            self.reply(405 if code == 501 else code, {"error": "this address takes GET, HEAD and POST only" if code == 501
                                                      else message or "the request couldn't be read"}, close=True)

        def body(self):
            if self.headers.get("Transfer-Encoding"):
                raise ApiError(411, "send a Content-Length, not a chunked body")
            size = self.headers.get("Content-Length", "")
            if not (size.isascii() and size.isdigit() and len(size) < 12):
                raise ApiError(411, "send a Content-Length")
            if int(size) > MAX_BODY:
                raise ApiError(413, "a request may be at most %d MB" % (MAX_BODY // 1048576))
            if self.headers.get("Content-Type", "").split(";")[0].strip().lower() != "application/json":
                raise ApiError(415, "send JSON, with the header Content-Type: application/json")
            try:
                data = json.loads(self.rfile.read(int(size)).decode("utf-8"), parse_constant=_no_constant)
            except (ValueError, RecursionError):
                raise ApiError(400, "the body isn't valid JSON") from None
            if not isinstance(data, dict):
                raise ApiError(400, "the body must be a JSON object, like {\"name\": \"value\"}")
            return data

        def handle_call(self, method):
            self.key = None
            try:
                url = urlsplit(self.path)
            except ValueError:
                return self.reply(400, {"error": "the address couldn't be read"}, close=True)
            if method == "GET" and (self.headers.get("Transfer-Encoding") or self.headers.get("Content-Length", "0") != "0"):
                self.close_connection = True         # a GET's body is never read, so nothing may follow it here
            if method == "GET" and url.path == "/health":
                return self.reply(200, {"ok": True, "tool": tool, "version": version})
            if method == "GET" and url.path == "/openapi.json":
                return self.reply(200, spec)
            sent = self.headers.get("Authorization", "")
            key = keys.who(sent[7:].strip()) if sent[:7].lower() == "bearer " else None
            if key is None:
                return self.reply(401, {"error": "send your token in the header  Authorization: Bearer YOUR-TOKEN"}, close=True)
            self.key, self.at = key, url.path if url.path in known else "/v1/jobs" if url.path.startswith("/v1/jobs/") else "unknown"
            if keys.too_fast(key):
                return self.reply(429, {"error": "too many calls this minute for this key"}, close=True)
            route, is_job = table.get((method, url.path)), method == "GET" and url.path.startswith("/v1/jobs/")
            if route is None and not is_job:
                return self.reply(405 if url.path in known else 404,
                                  {"error": "no such call; GET /openapi.json lists them all"}, close=True)
            if not allowed(key, method, url.path):
                return self.reply(403, {"error": "this key may not make this call"}, close=True)
            try:
                if is_job:
                    return self.reply(200, jobs.show(key["name"], url.path[9:]))
                body, query = self.body() if method == "POST" else {}, dict(parse_qsl(url.query))
                if method == "POST" and "respond-async" in self.headers.get("Prefer", "").lower():
                    job = jobs.start(key["name"], lambda: work(route, body, query))
                    return self.reply(202, {"job": job, "state": "waiting", "look_at": "/v1/jobs/" + job})
                if not slots.acquire(blocking=False):
                    return self.reply(503, {"error": "busy, try again in a moment"}, close=True)
                try:
                    status, data = work(route, body, query)
                finally:
                    slots.release()
                return self.reply(status, data, close=status != 200)
            except ApiError as e:
                return self.reply(e.status, {"error": str(e)}, close=True)
            except (ConnectionError, TimeoutError):
                self.close_connection = True

        def do_GET(self):
            self.handle_call("GET")

        do_HEAD = do_GET

        def do_POST(self):
            self.handle_call("POST")

    class Server(ThreadingHTTPServer):
        daemon_threads = True

        def server_close(self):
            super().server_close()
            jobs.pool.shutdown(wait=False)

    return Server((host, port), Handler)


def add_arguments(p, port):
    p.add_argument("--port", type=int, default=port, help="port to listen on (default %d)" % port)
    p.add_argument("--host", default="127.0.0.1", help="address to listen on (default: this computer only)")
    p.add_argument("--allow-network", action="store_true",
                   help="needed with --host to let other computers call it; put it behind your own HTTPS gateway")
    p.add_argument("--keys", metavar="FILE", help="key file, so each app has its own token")
    p.add_argument("--new-key", metavar="NAME", help="with --keys: add a key for one app, print its token once, and stop")
    p.add_argument("--calls", action="append", metavar="CALL",
                   help='with --new-key: a call it may make, such as "GET *" or "POST /v1/check"; repeat for more (default: all)')
    p.add_argument("--per-minute", type=int, metavar="N", help="with --new-key: most calls a minute")
    p.add_argument("--days", type=int, metavar="N", help="with --new-key: stop working after N days")
    p.add_argument("--remove-key", metavar="NAME", help="with --keys: take a key away, and stop")
    p.add_argument("--log", metavar="FILE", help="write who called, which call and the result code. Never the contents")


def manage_keys(tool, routes, a):
    keys = read_keys(a.keys) if os.path.exists(a.keys) else []
    if a.remove_key:
        left = [k for k in keys if k["name"] != a.remove_key]
        if len(left) == len(keys):
            print("%s: no key called %s in %s" % (tool, a.remove_key, a.keys), file=sys.stderr)
            return 4
        write_keys(a.keys, left)
        print("Removed %s. It stops working at once." % a.remove_key)
        return 0
    if not a.new_key.strip():
        print("%s: give the key a name, such as --new-key billing-app" % tool, file=sys.stderr)
        return 4
    if any(k["name"] == a.new_key for k in keys):
        print("%s: there is already a key called %s. Remove it first." % (tool, a.new_key), file=sys.stderr)
        return 4
    real = {"*", "GET *", "POST *"} | {r.method + " " + r.path for r in routes}
    wrong = [c for c in a.calls or [] if c not in real]
    if wrong or (a.days is not None and not 1 <= a.days <= 36500) or (a.per_minute is not None and a.per_minute < 1):
        print("%s: %s" % (tool, "no such call: %s. Choose from: %s" % (", ".join(wrong), ", ".join(sorted(real))) if wrong
                          else "--days must be 1 to 36500, and --per-minute 1 or more"), file=sys.stderr)
        return 4
    token, key = secrets.token_urlsafe(32), {"name": a.new_key, "calls": a.calls or ["*"]}
    key["sha256"] = digest(token)
    if a.per_minute:
        key["per_minute"] = a.per_minute
    if a.days:
        key["expires"] = (dt.datetime.now(dt.timezone.utc).date() + dt.timedelta(days=a.days)).isoformat()
    write_keys(a.keys, keys + [key])
    print("Token for %s, shown only this once:\n%s" % (a.new_key, token))
    return 0


def serve(tool, version, routes, a, user_errors=()):
    if (a.new_key is not None or a.remove_key) and not a.keys:
        print("%s: add --keys and a file name, such as --keys hawk-keys.json" % tool, file=sys.stderr)
        return 4
    try:
        if a.new_key is not None or a.remove_key:
            return manage_keys(tool, routes, a)
        keys = Keys(path=a.keys) if a.keys else None
    except FileNotFoundError:
        print("%s: no key file at %s. Make one with --new-key." % (tool, a.keys), file=sys.stderr)
        return 4
    except (OSError, ValueError) as e:
        print("%s: can't use the key file: %s" % (tool, e), file=sys.stderr)
        return 4
    if not 0 <= a.port <= 65535:
        print("%s: --port must be from 0 to 65535" % tool, file=sys.stderr)
        return 4
    if a.log:
        try:
            open(a.log, "a", encoding="utf-8").close()
        except OSError as e:
            print("%s: can't write the log %s (%s)" % (tool, a.log, e.strerror), file=sys.stderr)
            return 4
    token = "" if keys else os.environ.get(TOKEN_ENV, "")
    made = not token and not keys
    if a.host not in LOCAL:
        if not a.allow_network:
            print("%s: --host %s lets other computers call this. Add --allow-network if you mean it." % (tool, a.host), file=sys.stderr)
            return 4
        if made:
            print("%s: use --keys, or set %s to your own long secret, before opening this to a network." % (tool, TOKEN_ENV), file=sys.stderr)
            return 4
    if made:
        token = secrets.token_urlsafe(32)
    elif not keys and len(token) < 24:
        print("%s: %s is too short. Use at least 24 characters." % (tool, TOKEN_ENV), file=sys.stderr)
        return 4
    try:
        httpd = make_server(tool, version, routes, keys or token, a.host, a.port, user_errors, a.log)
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
