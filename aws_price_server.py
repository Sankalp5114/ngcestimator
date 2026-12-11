#!/usr/bin/env python3
"""
AWS Mumbai price server for the NGC Quote Builder.

It downloads the public AWS Price List for the Mumbai region (ap-south-1) for EVERY service, On-Demand AND Reserved
(1 yr / 3 yr, No / Partial / All Upfront, Standard / Convertible), keeps it in a local SQLite file, refreshes it
automatically, and serves it to the "AWS Mumbai" tab of the quote builder. Visitors just open the tab: they never
download or upload anything.

    sudo python3 aws_price_server.py                 # then open http://server-ip/  (port 80)
    python3 aws_price_server.py --port 8080          # if you cannot use port 80

Needs only Python 3.8+ (standard library) and outbound internet to pricing.us-east-1.amazonaws.com.
No AWS account or keys. The first start builds the database (a few minutes, a few hundred MB on disk);
the tab shows a progress bar meanwhile. Later starts reuse the database and refresh it in the background,
swapping in the new one only when it is complete, so the tab never goes blank.

It also serves the quote builder page itself from the same folder (index.html), so the page and
the API share one address. To host the page elsewhere, set AWS_API_BASE near the top of the page's script to this
server's address; CORS is enabled.

API (all GET, JSON):
    /api/aws/status                 build progress, last update, AWS publication date
    /api/aws/services               every service with its price count
    /api/aws/families?service=ID    product types inside a service
    /api/aws/prices?service=ID&family=&term=OnDemand|Reserved&lease=1yr|3yr&purchase=&class=&q=&sort=asc|desc&page=0&size=100
"""
import argparse, csv, io, json, os, re, sqlite3, sys, threading, time, urllib.error, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

AWS_BASE = "https://pricing.us-east-1.amazonaws.com"
REGION = "ap-south-1"
REGION_NAME = "Asia Pacific (Mumbai)"
HERE = os.path.dirname(os.path.abspath(__file__))

DETAIL_KEYS = [
    ("instancetype", ""), ("vcpu", " vCPU"), ("memory", ""), ("operatingsystem", ""), ("tenancy", ""),
    ("databaseengine", ""), ("databaseedition", ""), ("deploymentoption", ""), ("licensemodel", ""),
    ("volumetype", ""), ("storageclass", ""), ("storage", ""), ("networkperformance", ""),
]
SKIP_VALUES = {"", "na", "n/a", "no", "none"}
MAX_DETAILS = 7
SCHEMA = """
CREATE TABLE services(id INTEGER PRIMARY KEY, code TEXT, name TEXT, published TEXT, count INTEGER);
CREATE TABLE prices(id INTEGER PRIMARY KEY, s INTEGER, family TEXT, descr TEXT, unit TEXT, usd REAL, details TEXT,
                    usage TEXT, from_r REAL, to_r REAL, term TEXT, lease TEXT, purchase TEXT, class TEXT, hay TEXT);
CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT);
"""
INDEXES = """
CREATE INDEX i_s ON prices(s, term);
CREATE INDEX i_fam ON prices(s, family);
CREATE INDEX i_term ON prices(term, lease, purchase, class);
CREATE INDEX i_usd ON prices(usd);
"""

STATE = {"phase": "starting", "done": 0, "total": 0, "message": "", "updated": None, "published": None, "rows": 0, "services": 0}
STATE_LOCK = threading.Lock()


def set_state(**kw):
    with STATE_LOCK:
        STATE.update(kw)


# --------------------------------------------------------------------------------------- download / ingest
def norm(h):
    return re.sub(r"[^a-z0-9]", "", h.lower())


def pretty_code(code):
    s = re.sub(r"^(Amazon|AWS)", r"\1 ", code)
    s = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def http_get(url, stream=False, tries=4):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "ngc-quote-builder-aws-price-server/1.0"})
            resp = urllib.request.urlopen(req, timeout=180)
            return resp if stream else resp.read()
        except urllib.error.HTTPError as e:
            if e.code in (403, 404):
                raise
            last = e
        except Exception as e:
            last = e
        time.sleep(2 * (i + 1))
    raise last


def ingest_service(base, code, offer, region, con, lock, sid):
    """Stream one service's CSV into the database. Returns (name, published, rows_inserted) or None if not in region."""
    try:
        ri = json.loads(http_get(base + offer["currentRegionIndexUrl"]))
        reg = ri["regions"].get(region)
        if not reg:
            return None
        resp = http_get(base + reg["currentVersionUrl"].replace(".json", ".csv"), stream=True)
    except urllib.error.HTTPError as e:
        if e.code in (403, 404):
            return None
        raise
    rd = csv.reader(io.TextIOWrapper(resp, encoding="utf-8-sig", newline=""))
    hdr, published, name, batch, total = None, None, None, [], 0
    for row in rd:
        if not row:
            continue
        if hdr is None:
            if row[0] == "Publication Date" and len(row) > 1:
                published = row[1]
            elif row[0] == "SKU":
                hdr = {norm(h): i for i, h in enumerate(row)}
                g = hdr.get
                i_term, i_desc, i_from, i_to = g("termtype"), g("pricedescription"), g("startingrange"), g("endingrange")
                i_unit, i_price, i_cur, i_fam, i_svc = g("unit"), g("priceperunit"), g("currency"), g("productfamily"), g("servicename")
                i_usage, i_lease, i_pay, i_cls = g("usagetype"), g("leasecontractlength"), g("purchaseoption"), g("offeringclass")
                det = [(hdr[k], suf) for k, suf in DETAIL_KEYS if k in hdr]
            continue
        try:
            term = row[i_term]
            if term not in ("OnDemand", "Reserved") or (i_cur is not None and row[i_cur] != "USD"):
                continue
            price = float(row[i_price])
        except (ValueError, IndexError, TypeError):
            continue
        if name is None and i_svc is not None and i_svc < len(row) and row[i_svc]:
            name = row[i_svc]
        parts, seen = [], set()
        for j, suf in det:
            v = row[j].strip() if j < len(row) else ""
            if v.lower() in SKIP_VALUES or v in seen:
                continue
            seen.add(v)
            parts.append(v + suf)
            if len(parts) >= MAX_DETAILS:
                break

        def cell(i):
            return row[i].strip() if i is not None and i < len(row) else ""

        def rng(i):
            v = cell(i)
            if v in ("", "Inf"):
                return None
            try:
                return float(v)
            except ValueError:
                return None

        fam, desc, usage, lease, pay, cls = cell(i_fam), cell(i_desc), cell(i_usage), cell(i_lease), cell(i_pay), cell(i_cls).lower()
        det_s = " \u00b7 ".join(parts)
        hay = " ".join(x for x in (desc, det_s, usage, fam, "reserved" if term == "Reserved" else "on demand ondemand", lease, pay, cls) if x).lower()
        batch.append((sid, fam, desc, cell(i_unit), price, det_s, usage, rng(i_from), rng(i_to), term, lease, pay, cls, hay))
        if len(batch) >= 5000:
            with lock:
                con.executemany("INSERT INTO prices(s,family,descr,unit,usd,details,usage,from_r,to_r,term,lease,purchase,class,hay) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", batch)
            total += len(batch); batch = []
    if batch:
        with lock:
            con.executemany("INSERT INTO prices(s,family,descr,unit,usd,details,usage,from_r,to_r,term,lease,purchase,class,hay) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", batch)
        total += len(batch)
    return (name or pretty_code(code)), published, total


def build_database(db_path, base, region, workers):
    """Build a fresh database next to the live one, then swap it in. The live one keeps serving meanwhile."""
    tmp = db_path + ".building"
    for p in (tmp, tmp + "-journal"):
        if os.path.exists(p):
            os.remove(p)
    set_state(message="Reading the AWS service index", done=0, total=0)
    index = json.loads(http_get(base + "/offers/v1.0/aws/index.json"))
    offers = {c: o for c, o in index["offers"].items() if o.get("currentRegionIndexUrl")}
    con = sqlite3.connect(tmp, check_same_thread=False)
    con.execute("PRAGMA journal_mode=OFF"); con.execute("PRAGMA synchronous=OFF")
    con.executescript(SCHEMA)
    lock = threading.Lock()
    set_state(total=len(offers), done=0, message="Downloading AWS prices")
    sid_of, failed, done = {}, [], 0
    with ThreadPoolExecutor(max_workers=max(1, workers)) as ex:
        futs = {}
        for n, (code, offer) in enumerate(sorted(offers.items())):
            sid_of[code] = n + 1
            futs[ex.submit(ingest_service, base, code, offer, region, con, lock, n + 1)] = code
        for f in as_completed(futs):
            code = futs[f]; done += 1
            try:
                r = f.result()
            except Exception as e:
                failed.append(code); print(f"  {code}: FAILED ({e})", flush=True); r = None
            if r and r[2]:
                with lock:
                    con.execute("INSERT INTO services(id,code,name,published,count) VALUES (?,?,?,?,?)", (sid_of[code], code, r[0], r[1], r[2]))
            set_state(done=done, message=f"Downloaded {done} of {len(offers)} services")
    if failed:                                  # keep the old database rather than publish a partial one
        con.close(); os.remove(tmp)
        raise RuntimeError("could not download: " + ", ".join(failed))
    set_state(message="Indexing")
    con.executescript(INDEXES)
    rows = con.execute("SELECT COUNT(*) FROM prices").fetchone()[0]
    pub = con.execute("SELECT MAX(published) FROM services").fetchone()[0]
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    con.executemany("INSERT INTO meta VALUES (?,?)", [("region", region), ("regionName", REGION_NAME), ("updated", now), ("published", pub or ""), ("rows", str(rows))])
    con.commit(); con.close()
    for i in range(10):                         # Windows can hold the old file briefly
        try:
            os.replace(tmp, db_path); break
        except PermissionError:
            time.sleep(1)
    return rows


def read_meta(db_path):
    try:
        con = sqlite3.connect(db_path)
        meta = dict(con.execute("SELECT k, v FROM meta").fetchall())
        n = con.execute("SELECT COUNT(*) FROM services").fetchone()[0]
        con.close()
        return meta, n
    except Exception:
        return None, 0


def refresher(db_path, base, region, workers, refresh_hours):
    while True:
        meta, nsvc = read_meta(db_path)
        age_h = None
        if meta and meta.get("updated"):
            age_h = (datetime.now(timezone.utc) - datetime.fromisoformat(meta["updated"])).total_seconds() / 3600
            set_state(phase="ready", updated=meta["updated"], published=meta.get("published"), rows=int(meta.get("rows", 0)), services=nsvc, message="")
        if age_h is None or age_h >= refresh_hours:
            had = age_h is not None
            set_state(phase="refreshing" if had else "building")
            print("Building the AWS price database ..." if not had else "Refreshing the AWS price database ...", flush=True)
            try:
                rows = build_database(db_path, base, region, workers)
                meta, nsvc = read_meta(db_path)
                set_state(phase="ready", updated=meta["updated"], published=meta.get("published"), rows=rows, services=nsvc, message="")
                print(f"Database ready: {rows:,} prices from {nsvc} services.", flush=True)
            except Exception as e:
                print("Price download failed:", e, flush=True)
                set_state(phase="ready" if had else "error", message=str(e))
                time.sleep(600 if had else 60)       # try again later
                continue
        time.sleep(3600)


# --------------------------------------------------------------------------------------- queries
def like_escape(t):
    return t.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def open_db(db_path):
    con = sqlite3.connect(db_path, timeout=30)
    con.row_factory = sqlite3.Row
    return con


def q_services(con):
    return [dict(r) for r in con.execute("SELECT id, code, name, published, count FROM services ORDER BY lower(name)")]


def q_families(con, sid):
    return [r[0] for r in con.execute("SELECT DISTINCT family FROM prices WHERE s=? AND family<>'' ORDER BY family", (sid,))]


def q_prices(con, a):
    where, args = [], []
    def one(name, default=""):
        return (a.get(name, [default])[0] or "").strip()
    sid = one("service")
    if sid.isdigit():
        where.append("p.s=?"); args.append(int(sid))
    if one("family"):
        where.append("p.family=?"); args.append(one("family"))
    if one("term") in ("OnDemand", "Reserved"):
        where.append("p.term=?"); args.append(one("term"))
    if one("lease") in ("1yr", "3yr"):
        where.append("p.lease=?"); args.append(one("lease"))
    if one("purchase") in ("No Upfront", "Partial Upfront", "All Upfront"):
        where.append("p.purchase=?"); args.append(one("purchase"))
    if one("class") in ("standard", "convertible"):
        where.append("p.class=?"); args.append(one("class"))
    toks = [t for t in one("q").lower().split() if t][:8]
    if toks:
        names = [(r["id"], r["name"].lower()) for r in con.execute("SELECT id, name FROM services")]
        for t in toks:
            ids = [i for i, n in names if t in n]
            expr = "(p.hay LIKE ? ESCAPE '\\'"
            args.append("%" + like_escape(t) + "%")
            if ids:
                expr += " OR p.s IN (" + ",".join(str(i) for i in ids) + ")"
            where.append(expr + ")")
    w = (" WHERE " + " AND ".join(where)) if where else ""
    order = {"asc": " ORDER BY p.usd ASC, p.id", "desc": " ORDER BY p.usd DESC, p.id"}.get(one("sort"), " ORDER BY p.id")
    try:
        size = max(1, min(200, int(one("size", "100"))))
        page = max(0, int(one("page", "0")))
    except ValueError:
        size, page = 100, 0
    cap = 50000      # an exact count is only worth a full scan while the result is small
    total = con.execute("SELECT COUNT(*) FROM (SELECT 1 FROM prices p" + w + " LIMIT ?)", args + [cap + 1]).fetchone()[0]
    capped = total > cap
    if capped:
        total = cap
    rows = con.execute(
        "SELECT p.id, sv.name AS service, p.family, p.descr, p.details, p.unit, p.usd, p.usage, p.from_r, p.to_r, p.term, p.lease, p.purchase, p.class"
        " FROM prices p JOIN services sv ON sv.id=p.s" + w + order + " LIMIT ? OFFSET ?", args + [size, page * size]).fetchall()
    return {"total": total, "capped": capped, "page": page, "size": size, "rows": [dict(r) for r in rows]}


# --------------------------------------------------------------------------------------- http
def make_handler(db_path, html_path):
    class H(BaseHTTPRequestHandler):
        server_version = "NGCAwsPrices/1.0"

        def log_message(self, fmt, *args):
            pass

        def send(self, code, body, ctype="application/json; charset=utf-8", cache="no-store"):
            if isinstance(body, (dict, list)):
                body = json.dumps(body, separators=(",", ":")).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", cache)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(body)

        def do_OPTIONS(self):
            self.send(204, b"")

        def do_GET(self):
            u = urllib.parse.urlparse(self.path)
            path, a = u.path, urllib.parse.parse_qs(u.query)
            try:
                if path in ("/", "/index.html") and html_path and os.path.exists(html_path):
                    return self.send(200, open(html_path, "rb").read(), "text/html; charset=utf-8")
                if path == "/api/aws/status":
                    with STATE_LOCK:
                        st = dict(STATE)
                    st["region"], st["regionName"] = REGION, REGION_NAME
                    return self.send(200, st)
                if path.startswith("/api/aws/"):
                    if not os.path.exists(db_path):
                        return self.send(503, {"error": "The AWS price database is still being built. Try again shortly."})
                    con = open_db(db_path)
                    try:
                        if path == "/api/aws/services":
                            return self.send(200, q_services(con))
                        if path == "/api/aws/families":
                            sid = (a.get("service", [""])[0])
                            return self.send(200, q_families(con, int(sid)) if sid.isdigit() else [])
                        if path == "/api/aws/prices":
                            return self.send(200, q_prices(con, a))
                    finally:
                        con.close()
                self.send(404, {"error": "not found"})
            except (BrokenPipeError, ConnectionResetError):
                pass
            except Exception as e:
                self.send(500, {"error": str(e)})
    return H


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--port", type=int, default=80, help="default 80, so the page opens at http://server-ip/ (needs root on Linux; use --port 8080 otherwise)")
    ap.add_argument("--host", default="0.0.0.0", help="use 127.0.0.1 to allow only this computer")
    ap.add_argument("--db", default=os.path.join(HERE, "aws_prices.db"))
    ap.add_argument("--html", default=os.path.join(HERE, "index.html"), help="quote builder page to serve at /")
    ap.add_argument("--refresh-hours", type=float, default=168, help="rebuild the price database when older than this (default 168 = weekly)")
    ap.add_argument("--workers", type=int, default=3, help="parallel downloads")
    ap.add_argument("--region", default=REGION)
    ap.add_argument("--base", default=AWS_BASE, help=argparse.SUPPRESS)
    a = ap.parse_args()
    threading.Thread(target=refresher, args=(a.db, a.base, a.region, a.workers, a.refresh_hours), daemon=True).start()
    try:
        srv = ThreadingHTTPServer((a.host, a.port), make_handler(a.db, a.html))
    except PermissionError:
        sys.exit(f"Port {a.port} needs administrator rights. Run with sudo (sudo python3 aws_price_server.py), or choose another port with --port 8080.")
    except OSError as e:
        sys.exit(f"Could not use port {a.port}: {e}. Another program (for example nginx or apache) may already be using it.")
    print(f"AWS price server running. Open http://<server-ip>{'' if a.port == 80 else ':%d' % a.port}/  (database: {a.db})", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
