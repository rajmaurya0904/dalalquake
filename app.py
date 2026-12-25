"""Dashboard + automatic scan every 15 minutes, and a look at new filings every minute while the market is open. Run: python app.py, then open http://127.0.0.1:8765"""
import csv, io, json, sys, threading, time, webbrowser
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import scanner as S

# Local only on purpose: there is no login. Add one before exposing this on a server.
HOST, PORT, EVERY = "127.0.0.1", 8765, 15 * 60


def data():
    c = S.db()
    try:
        today = S.now().date().isoformat()
        ev = [dict(r) for r in c.execute("SELECT e.*,s.nse,s.bse,s.name,s.mcap,s.fno FROM events e LEFT JOIN stocks s USING(isin) WHERE d>=? ORDER BY d,kind", (today,))]
        full = {(e["d"], e["isin"]) for e in ev if "results, " in e["kind"] or ", results" in e["kind"]}
        ev = [e for e in ev if not (e["kind"] == "results" and (e["d"], e["isin"]) in full)]     # same meeting, fuller entry kept
        return {"picks": S.picks(c), "events": ev, "health": [dict(r) for r in c.execute("SELECT * FROM health ORDER BY ok,src")],
                **{k: S.meta(c, k) for k in ("quotes", "flows", "ban", "scan", "claude", "market_view", "grade")}, "orders": orders(c), "alerts": S.alerts(c), "open": S.market_open(c),
                "bt": S.meta(c, "bt") or S.model()["bt"], "check": S.model()["check"],
                "now": S.now().isoformat(), "scanning": S._scan_lock.locked()}
    finally:
        c.close()


def orders(c):
    """Order wins, cancellations, debt repayments and named bulk or block deals of the last few days, one row per stock, type and day."""
    out = {}
    for r in c.execute("SELECT i.ts,i.src,i.cat,i.dir,i.crore,i.title,i.url,i.body,x.isin,s.nse,s.bse,s.name,s.mcap,s.fno FROM items i JOIN item_stocks x ON x.item=i.id JOIN stocks s USING(isin) "
                       "WHERE i.ts>=? AND (i.cat LIKE 'order %' OR i.cat LIKE 'bulk deal%' OR i.cat='debt repaid') ORDER BY i.ts DESC", ((S.now() - timedelta(S.KEEP_DAYS)).isoformat(),)):
        r = dict(r)
        k = (r["isin"], r["cat"], r["ts"][:10], r["title"] if r["cat"].startswith("bulk") else "")
        if k not in out:
            out[k] = r | {"n": 1}
            continue
        o = out[k]
        o["n"] += 1
        o["crore"] = max(o["crore"] or 0, r["crore"] or 0)
        if r["src"] in S.OFFICIAL and o["src"] not in S.OFFICIAL:     # the filing outranks the headline about it
            o.update({f: r[f] for f in ("src", "title", "url")})
    return [r | {"label": S.label(r["cat"], r["crore"], r["mcap"])} for r in out.values()]


def news(q="", limit=None):
    c = S.db()
    try:
        like = "%" + q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        return [dict(r) for r in c.execute(
            "SELECT i.ts,i.src,i.cat,i.dir,i.crore,i.title,i.url,GROUP_CONCAT(COALESCE(s.nse,s.bse),' ') symbols FROM items i "
            "LEFT JOIN item_stocks x ON x.item=i.id LEFT JOIN stocks s ON s.isin=x.isin WHERE i.ts>=? GROUP BY i.id "
            "HAVING i.title LIKE ? ESCAPE '\\' OR i.src LIKE ? ESCAPE '\\' OR i.cat LIKE ? ESCAPE '\\' OR symbols LIKE ? ESCAPE '\\' ORDER BY i.ts DESC LIMIT ?",
            ((S.now() - timedelta(S.KEEP_DAYS)).isoformat(), like, like, like, like, limit or -1))]
    finally:
        c.close()


def to_csv(rs):
    f = io.StringIO()
    w = csv.writer(f)
    if rs:
        w.writerow(rs[0])
        for r in rs:    # a leading = + - @ would run as a formula in Excel
            w.writerow(["'" + v if isinstance(v, str) and v[:1] in "=+-@" else v for v in r.values()])
    return "\ufeff" + f.getvalue()


class H(BaseHTTPRequestHandler):
    def send(self, body, kind="application/json", code=200, name=None):
        b = body.encode() if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type", kind + "; charset=utf-8")
        self.send_header("Content-Length", str(len(b)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'")
        if name:
            self.send_header("Content-Disposition", f'attachment; filename="{name}"')
        self.end_headers()
        self.wfile.write(b)

    def local(self):    # blocks other websites from reaching this server through the browser
        ok = self.headers.get("Host", "") in (f"127.0.0.1:{PORT}", f"localhost:{PORT}")
        if not ok:
            self.send("{}", code=403)
        return ok

    def do_GET(self):
        if not self.local():
            return
        u = urlparse(self.path)
        q = parse_qs(u.query).get("q", [""])[0][:100]
        if u.path == "/":
            self.send((S.ROOT / "index.html").read_bytes(), "text/html")
        elif u.path == "/api/data":
            self.send(json.dumps(data()))
        elif u.path == "/api/news":
            self.send(json.dumps(news(q, 500)))
        elif u.path == "/news.csv":
            self.send(to_csv(news(q)), "text/csv", name="news.csv")
        else:
            self.send("{}", code=404)

    def do_POST(self):
        if not self.local():
            return
        if self.path != "/api/scan" or self.headers.get("X-Scan") != "1":
            return self.send("{}", code=403)
        threading.Thread(target=S.scan, args=(True,), daemon=True).start()
        self.send("{}")

    def log_message(self, *a):
        pass


class Server(ThreadingHTTPServer):
    allow_reuse_address = sys.platform != "win32"      # on Windows, reuse would let two copies share the port


def loop():
    while True:
        try:
            print(S.now(), S.scan(), flush=True)
        except Exception as e:
            print(S.now(), "scan failed:", type(e).__name__, e, flush=True)
        time.sleep(EVERY)


def watch_loop():
    while True:
        try:
            S.watch()
        except Exception as e:
            print(S.now(), "market-hours check failed:", type(e).__name__, e, flush=True)
        time.sleep(60)


if __name__ == "__main__":
    url = f"http://{HOST}:{PORT}"
    try:
        srv = Server((HOST, PORT), H)   # bind first: a second copy stops here instead of scanning twice
    except OSError:
        print("Already running at", url)
        srv = None
    if "--open" in sys.argv:
        webbrowser.open(url)
    if not srv:
        sys.exit(1)
    threading.Thread(target=loop, daemon=True).start()
    threading.Thread(target=watch_loop, daemon=True).start()
    print(f"Dashboard: {url}  (close this window to stop)", flush=True)
    srv.serve_forever()
