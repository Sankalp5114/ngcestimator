#!/usr/bin/env python3
"""
AWS Mumbai price server for the NGC Quote Builder.

It downloads the public AWS Price List for the Mumbai region (ap-south-1) for EVERY service, On-Demand prices, keeps it in a local SQLite file, refreshes it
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
    /api/aws/rate                   live USD to INR rate (fetched automatically)
    /api/aws/status                 build progress, last update, AWS publication date
    /api/aws/services               every service with its price count
    /api/aws/families?service=ID    product types inside a service
    /api/aws/prices?service=ID&family=&nonzero=1&q=&sort=asc|desc&page=0&size=100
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
SCHEMA_VERSION = "3"      # bump when the stored columns change: the database is then rebuilt once
SCHEMA = """
CREATE TABLE services(id INTEGER PRIMARY KEY, code TEXT, name TEXT, published TEXT, count INTEGER);
CREATE TABLE prices(id INTEGER PRIMARY KEY, s INTEGER, family TEXT, descr TEXT, unit TEXT, usd REAL, details TEXT,
                    usage TEXT, from_r REAL, to_r REAL, term TEXT, lease TEXT, purchase TEXT, class TEXT, hay TEXT,
                    kind TEXT, hide INTEGER, itype TEXT, os TEXT, sw TEXT, lic TEXT, ten TEXT, cap TEXT, oper TEXT, vol TEXT, vcpu TEXT, mem TEXT, stor TEXT, net TEXT);
CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT);
"""
INDEXES = """
CREATE INDEX i_itype ON prices(itype, cap, ten);
CREATE INDEX i_hide ON prices(hide);
CREATE INDEX i_s ON prices(s, term);
CREATE INDEX i_fam ON prices(s, family);
CREATE INDEX i_term ON prices(term, lease, purchase, class);
CREATE INDEX i_usd ON prices(usd);
"""

STATE = {"phase": "starting", "done": 0, "total": 0, "message": "", "updated": None, "published": None, "rows": 0, "services": 0}
STATE_LOCK = threading.Lock()
RATE = {"rate": None, "source": "", "date": "", "fetched": None}
RATE_ERR = {"detail": ""}
FALLBACK_RATE = {"value": None}
RATE_SOURCES = [
    ("frankfurter.dev (European Central Bank)", "https://api.frankfurter.dev/v1/latest?base=USD&symbols=INR", lambda j: (float(j["rates"]["INR"]), j.get("date", ""))),
    ("open.er-api.com", "https://open.er-api.com/v6/latest/USD", lambda j: (float(j["rates"]["INR"]), (j.get("time_last_update_utc") or "")[:16])),
    ("currency-api (jsDelivr)", "https://cdn.jsdelivr.net/npm/@fawazahmed0/currency-api@latest/v1/currencies/usd.json", lambda j: (float(j["usd"]["inr"]), j.get("date", ""))),
    ("currency-api (pages.dev)", "https://latest.currency-api.pages.dev/v1/currencies/usd.json", lambda j: (float(j["usd"]["inr"]), j.get("date", ""))),
]


def rate_loop(db_path, hours):
    """Keep the USD to INR rate fresh, on the same schedule as the price database (--refresh-hours).
    Tries each free source in turn; keeps the last good value if all fail and retries in 15 minutes."""
    cache = os.path.join(os.path.dirname(os.path.abspath(db_path)), "usd_inr_rate.json")
    try:
        RATE.update(json.load(open(cache)))
    except Exception:
        pass
    while True:
        age = None
        if RATE["rate"] and RATE["fetched"]:
            age = (datetime.now(timezone.utc) - datetime.fromisoformat(RATE["fetched"])).total_seconds()
        if age is not None and age < hours * 3600:
            time.sleep(min(3600, hours * 3600 - age))
            continue
        ok = False
        errs = []
        for name, url, pick in RATE_SOURCES:
            try:
                j = json.loads(http_get(url, tries=1, timeout=10))
                r, d = pick(j)
                if 30 < r < 300:                       # sanity check
                    RATE.update(rate=round(r, 4), source=name, date=d, fetched=datetime.now(timezone.utc).isoformat(timespec="seconds"))
                    try:
                        json.dump(RATE, open(cache, "w"))
                    except Exception:
                        pass
                    print(f"USD to INR rate: {r} ({name})", flush=True)
                    ok = True
                    break
            except Exception as e:
                print(f"Rate source {name} failed: {e}", flush=True)
                errs.append(f"{name}: {e}")
        if ok:
            RATE_ERR["detail"] = ""
        else:
            RATE_ERR["detail"] = "; ".join(errs)[:400]
            if FALLBACK_RATE["value"] and not RATE["rate"]:       # last resort set with --usd-inr, for servers that cannot reach any rate site
                RATE.update(rate=FALLBACK_RATE["value"], source="fixed value set on the server (--usd-inr)", date="", fetched=datetime.now(timezone.utc).isoformat(timespec="seconds"))
            time.sleep(300)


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


def http_get(url, stream=False, tries=4, timeout=180):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "ngc-quote-builder-aws-price-server/1.0"})
            resp = urllib.request.urlopen(req, timeout=timeout)
            return resp if stream else resp.read()
        except urllib.error.HTTPError as e:
            if e.code in (403, 404):
                raise
            last = e
        except Exception as e:
            last = e
        if i < tries - 1:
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
                x = {k: g(k) for k in ("instancetype", "operatingsystem", "preinstalledsw", "licensemodel", "tenancy", "capacitystatus",
                                       "operation", "volumeapiname", "vcpu", "memory", "storage", "networkperformance")}
            continue
        try:
            term = row[i_term]
            if term != "OnDemand" or (i_cur is not None and row[i_cur] != "USD"):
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
        ex = {k: cell(i) for k, i in x.items()}
        # EC2 compute instances come in hundreds of variants (OS, SQL licence, tenancy, capacity reservations ...).
        # Only one row per instance type is listed (Linux, shared, normal on-demand use). The rest stay in the database
        # and are offered as choices when the instance is configured.
        is_inst = fam.startswith("Compute Instance") and bool(ex["instancetype"])
        canon = (is_inst and ex["capacitystatus"] in ("Used", "") and ex["tenancy"] in ("Shared", "") and ex["operatingsystem"] == "Linux"
                 and ex["preinstalledsw"] in ("NA", "") and ex["licensemodel"] in ("No License required", "") and ex["operation"] in ("RunInstances", ""))
        kind = "ec2inst" if canon else ""
        hide = 1 if (is_inst and not canon) else 0
        batch.append((sid, fam, desc, cell(i_unit), price, det_s, usage, rng(i_from), rng(i_to), term, lease, pay, cls, hay, kind, hide,
                      ex["instancetype"], ex["operatingsystem"], ex["preinstalledsw"], ex["licensemodel"], ex["tenancy"], ex["capacitystatus"],
                      ex["operation"], ex["volumeapiname"], ex["vcpu"], ex["memory"], ex["storage"], ex["networkperformance"]))
        if len(batch) >= 5000:
            with lock:
                con.executemany("INSERT INTO prices(s,family,descr,unit,usd,details,usage,from_r,to_r,term,lease,purchase,class,hay,kind,hide,itype,os,sw,lic,ten,cap,oper,vol,vcpu,mem,stor,net) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", batch)
            total += len(batch); batch = []
    if batch:
        with lock:
            con.executemany("INSERT INTO prices(s,family,descr,unit,usd,details,usage,from_r,to_r,term,lease,purchase,class,hay,kind,hide,itype,os,sw,lic,ten,cap,oper,vol,vcpu,mem,stor,net) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", batch)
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
    con.executemany("INSERT INTO meta VALUES (?,?)", [("region", region), ("regionName", REGION_NAME), ("updated", now), ("published", pub or ""), ("rows", str(rows)), ("schema", SCHEMA_VERSION)])
    con.commit(); con.close()
    ensure_monthly(tmp)
    for i in range(10):                         # Windows can hold the old file briefly
        try:
            os.replace(tmp, db_path); break
        except PermissionError:
            time.sleep(1)
    return rows


def ensure_ondemand_only(db_path):
    """An older database may still hold Reserved rows. Only On-Demand prices are kept, so remove them once."""
    con = sqlite3.connect(db_path, timeout=120)
    n = con.execute("SELECT COUNT(*) FROM prices WHERE term<>'OnDemand'").fetchone()[0]
    if n:
        con.execute("DELETE FROM prices WHERE term<>'OnDemand'")
        con.execute("UPDATE services SET count=(SELECT COUNT(*) FROM prices WHERE prices.s=services.id)")
        con.execute("DELETE FROM services WHERE count=0")
        rows = con.execute("SELECT COUNT(*) FROM prices").fetchone()[0]
        con.execute("INSERT OR REPLACE INTO meta VALUES ('rows', ?)", (str(rows),))
        con.commit()
        print(f"Removed {n:,} Reserved rows, {rows:,} On-Demand prices kept.", flush=True)
    con.close()


def ensure_monthly(db_path):
    """Adds an indexed 'monthly USD' column (hourly price x 730) so sorting by the monthly figure is instant.
    Runs on a freshly built database, and once on an older database that does not have it yet."""
    con = sqlite3.connect(db_path, timeout=120)
    cols = [r[1] for r in con.execute("PRAGMA table_info(prices)")]
    if "mo" not in cols:
        con.execute("ALTER TABLE prices ADD COLUMN mo REAL")
        con.execute("UPDATE prices SET mo = CASE WHEN lower(unit) IN ('hrs','hr','hours','hour') THEN usd*730 ELSE usd END")
    con.execute("CREATE INDEX IF NOT EXISTS i_mo ON prices(mo)")
    con.commit(); con.close()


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
        if os.path.exists(db_path):
            try:
                ensure_ondemand_only(db_path)
                ensure_monthly(db_path)
            except Exception as e:
                print("Could not add the monthly price column:", e, flush=True)
        meta, nsvc = read_meta(db_path)
        age_h = None
        if meta and meta.get("updated"):
            age_h = (datetime.now(timezone.utc) - datetime.fromisoformat(meta["updated"])).total_seconds() / 3600
            set_state(phase="ready", updated=meta["updated"], published=meta.get("published"), rows=int(meta.get("rows", 0)), services=nsvc, message="")
        stale = bool(meta) and meta.get("schema") != SCHEMA_VERSION      # older database layout: rebuild once, the old one keeps serving meanwhile
        if age_h is None or age_h >= refresh_hours or stale:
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


# --------------------------------------------------------------------------------------- common names (tags)
# Each rule: a regex tested against the lower-case service name and AWS code, and the everyday names people use for it.
# Tags are worked out when the server answers, so editing this table needs no database rebuild.
TAG_RULES = [
    (r"elastic compute cloud|amazonec2|\bec2\b", "EC2, VM, virtual machine, instance, server, compute"),
    (r"simple storage service|amazons3\b|^amazon s3$", "S3, object storage, bucket"),
    (r"glacier", "Glacier, archive, cold storage"),
    (r"relational database|amazonrds", "RDS, database, MySQL, PostgreSQL, SQL Server, Oracle, MariaDB, Aurora"),
    (r"aurora", "Aurora, database, MySQL, PostgreSQL"),
    (r"dynamodb", "DynamoDB, NoSQL, DDB"),
    (r"documentdb", "DocumentDB, MongoDB, NoSQL"),
    (r"neptune", "Neptune, graph database"),
    (r"timestream", "Timestream, time series database"),
    (r"elasticache", "ElastiCache, Redis, Memcached, cache"),
    (r"memorydb", "MemoryDB, Redis, in-memory database"),
    (r"redshift", "Redshift, data warehouse, DWH"),
    (r"\blambda\b", "Lambda, serverless, function, FaaS"),
    (r"fargate", "Fargate, serverless containers"),
    (r"elastic kubernetes|amazoneks", "EKS, Kubernetes, K8s"),
    (r"elastic container service|amazonecs", "ECS, containers, Docker"),
    (r"elastic container registry|amazonecr", "ECR, container registry, Docker registry"),
    (r"app runner", "App Runner, containers, PaaS"),
    (r"elastic beanstalk", "Beanstalk, PaaS"),
    (r"lightsail", "Lightsail, VPS, simple server"),
    (r"virtual private cloud|amazonvpc", "VPC, network, NAT gateway, VPN, Transit Gateway, PrivateLink, public IP, elastic IP"),
    (r"cloudfront", "CloudFront, CDN, content delivery"),
    (r"route 53|route53", "Route 53, DNS, domain"),
    (r"elastic load balanc|awselb", "ELB, ALB, NLB, GWLB, load balancer"),
    (r"direct connect", "Direct Connect, DX, dedicated link, leased line"),
    (r"global accelerator", "Global Accelerator, GA, anycast"),
    (r"api gateway", "API Gateway, APIGW, REST API"),
    (r"data transfer", "Data transfer, egress, bandwidth, data out"),
    (r"elastic file system|amazonefs", "EFS, NFS, file storage, shared file system"),
    (r"fsx", "FSx, Windows file server, Lustre, NetApp ONTAP, file storage"),
    (r"storage gateway", "Storage Gateway, hybrid storage"),
    (r"datasync", "DataSync, data migration"),
    (r"snow", "Snowball, Snowcone, offline data transfer"),
    (r"awsbackup|aws backup|^backup", "AWS Backup, backup, snapshots"),
    (r"transfer family|awstransfer", "Transfer Family, SFTP, FTP"),
    (r"simple notification|amazonsns", "SNS, notification, pub/sub"),
    (r"simple queue|amazonsqs", "SQS, queue, messaging"),
    (r"simple email|amazonses", "SES, email, SMTP"),
    (r"amazon mq|amazonmq", "Amazon MQ, RabbitMQ, ActiveMQ, message broker"),
    (r"managed streaming|amazonmsk|\bmsk\b", "MSK, Kafka, streaming"),
    (r"kinesis", "Kinesis, streaming, Firehose, data streams"),
    (r"eventbridge|awsevents", "EventBridge, events, CloudWatch Events"),
    (r"step functions|amazonstates", "Step Functions, workflow, state machine"),
    (r"cloudwatch", "CloudWatch, monitoring, logs, metrics, alarms, observability"),
    (r"cloudtrail", "CloudTrail, audit logs"),
    (r"x-ray|xray", "X-Ray, tracing"),
    (r"systems manager|awssystemsmanager", "SSM, Systems Manager, patching"),
    (r"cloudformation", "CloudFormation, CFN, IaC, infrastructure as code"),
    (r"aws config|awsconfig", "Config, compliance, configuration tracking"),
    (r"key management|awskms|\bkms\b", "KMS, encryption keys"),
    (r"secrets manager", "Secrets Manager, secrets, passwords"),
    (r"cognito", "Cognito, login, user pool, authentication"),
    (r"\bwaf\b|web application firewall|awswaf", "WAF, web firewall"),
    (r"shield", "Shield, DDoS protection"),
    (r"firewall manager|network firewall", "Network Firewall, firewall"),
    (r"guardduty", "GuardDuty, threat detection"),
    (r"inspector", "Inspector, vulnerability scanning"),
    (r"security hub", "Security Hub, security posture"),
    (r"macie", "Macie, sensitive data discovery"),
    (r"certificate manager|private ca", "ACM, SSL, TLS, certificates"),
    (r"directory service", "Directory Service, Active Directory, AD"),
    (r"athena", "Athena, SQL on S3, query"),
    (r"\bglue\b", "Glue, ETL, data catalog"),
    (r"elastic mapreduce|\bemr\b", "EMR, Hadoop, Spark, big data"),
    (r"opensearch|amazones\b|elasticsearch", "OpenSearch, Elasticsearch, search"),
    (r"quicksight", "QuickSight, BI, dashboards, reports"),
    (r"managed workflows|mwaa", "MWAA, Airflow"),
    (r"sagemaker", "SageMaker, ML, machine learning, AI"),
    (r"bedrock", "Bedrock, GenAI, LLM, foundation models, AI"),
    (r"rekognition", "Rekognition, image recognition, face detection"),
    (r"textract", "Textract, OCR, document extraction"),
    (r"transcribe", "Transcribe, speech to text"),
    (r"polly", "Polly, text to speech"),
    (r"translate", "Translate, translation"),
    (r"comprehend", "Comprehend, NLP, text analysis"),
    (r"database migration|awsdatabasemigration", "DMS, database migration"),
    (r"workspaces", "WorkSpaces, VDI, virtual desktop, DaaS"),
    (r"appstream", "AppStream, application streaming"),
    (r"amazon connect|amazonconnect", "Connect, contact center, call center"),
    (r"codebuild|codepipeline|codecommit|codedeploy|codeartifact", "CI/CD, DevOps, pipeline, build, git"),
    (r"auto ?scaling", "Auto Scaling, ASG"),
    (r"\biot\b", "IoT, internet of things"),
    (r"appsync", "AppSync, GraphQL"),
]
_TAG_RES = [(re.compile(p), [t.strip() for t in tags.split(",")]) for p, tags in TAG_RULES]
_TAG_CACHE = {}


def tags_for(name, code=""):
    key = (name, code)
    if key not in _TAG_CACHE:
        hay = (name + " " + code).lower()
        out = []
        for rx, tags in _TAG_RES:
            if rx.search(hay):
                for t in tags:
                    if t not in out:
                        out.append(t)
        _TAG_CACHE[key] = out
    return _TAG_CACHE[key]


# --------------------------------------------------------------------------------------- queries
def like_escape(t):
    return t.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def open_db(db_path):
    con = sqlite3.connect(db_path, timeout=30)
    con.row_factory = sqlite3.Row
    return con


def has_struct(con):
    return "itype" in [r[1] for r in con.execute("PRAGMA table_info(prices)")]


def q_services(con):
    out = []
    for r in con.execute("SELECT id, code, name, published, count FROM services ORDER BY lower(name)"):
        d = dict(r); d["tags"] = tags_for(d["name"], d["code"]); out.append(d)
    return out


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
    if one("nonzero") == "1":
        where.append("p.mo>0")          # AWS lists many $0.00 placeholder rows (dedicated host reservations, free tiers)
    toks = [t for t in one("q").lower().split() if t][:8]
    if toks:
        svcs = [(r["id"], r["name"].lower(), tags_for(r["name"], r["code"])) for r in con.execute("SELECT id, name, code FROM services")]
        for t in toks:
            # An exact acronym or headline name (S3, EC2, RDS, VM, Lambda ...) means "that service". It must not also be
            # substring-matched against the rows, because AWS usage codes for Mumbai all contain "APS3".
            strict = [i for i, n, tg in svcs if any(t == x.lower() and (x.isupper() or x == tg[0]) for x in tg)]
            if strict:
                where.append("p.s IN (" + ",".join(str(i) for i in strict) + ")")
                continue
            ids = [i for i, n, tg in svcs if t in n or any(t in x.lower() for x in tg)]
            expr = "(p.hay LIKE ? ESCAPE '\\'"
            args.append("%" + like_escape(t) + "%")
            if ids:
                expr += " OR p.s IN (" + ",".join(str(i) for i in ids) + ")"
            where.append(expr + ")")
    st = has_struct(con)
    if st:
        where.append("p.hide=0")         # EC2 instance variants are not listed one by one, they are chosen when configuring
    w = (" WHERE " + " AND ".join(where)) if where else ""
    # sort by the monthly figure the page shows: hourly prices count x 730 (hours in a month)
    mo = "p.mo"
    order = {"asc": f" ORDER BY {mo} ASC, p.id", "desc": f" ORDER BY {mo} DESC, p.id"}.get(one("sort"), " ORDER BY p.id")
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
        + (", p.kind, p.itype, p.vcpu, p.mem, p.stor, p.net" if st else "") +
        " FROM prices p JOIN services sv ON sv.id=p.s" + w + order + " LIMIT ? OFFSET ?", args + [size, page * size]).fetchall()
    return {"total": total, "capped": capped, "page": page, "size": size, "rows": [dict(r) for r in rows]}


_ADDON_CACHE = {}


def q_ec2_config(con, itype, db_path):
    """Everything the page needs to configure one EC2 instance: its OS / SQL / licence variants and the prices of the
    items bundled with it (root volume, IOPS, snapshot, public IPv4, data transfer out). Missing prices are returned
    as null, and the page leaves that option out."""
    if not has_struct(con):
        return {"error": "The price database is being rebuilt, try again in a few minutes."}
    variants, seen, meta, prefix = [], set(), {}, ""
    rows = con.execute(
        "SELECT p.os, p.sw, p.lic, p.usd, p.vcpu, p.mem, p.stor, p.net, p.usage, p.unit FROM prices p "
        "WHERE p.itype=? AND p.cap IN ('Used','') AND p.ten IN ('Shared','') AND p.oper LIKE 'RunInstances%' AND p.family LIKE 'Compute Instance%'", (itype,)).fetchall()
    for r in rows:
        if r["unit"].lower() not in ("hrs", "hr", "hours", "hour") or r["usd"] <= 0:
            continue
        key = (r["os"], r["sw"] or "NA", r["lic"] or "No License required")
        if key[2].startswith("License Included"):
            continue   # "License Included - Infrastructure" is hardware only (same price as Linux), not a full price
        if key in seen:
            continue
        seen.add(key)
        variants.append({"os": key[0], "sw": key[1], "lic": key[2], "usd": r["usd"]})
        meta = {"vcpu": r["vcpu"], "mem": r["mem"], "stor": r["stor"], "net": r["net"]}
        m = re.match(r"^([A-Z0-9]+-)", r["usage"] or "")
        prefix = prefix or (m.group(1) if m else "")
    if not variants:
        return {"error": "No prices found for " + itype}
    mt = os.path.getmtime(db_path)
    if _ADDON_CACHE.get("mt") != mt or _ADDON_CACHE.get("prefix") != prefix:
        _ADDON_CACHE.clear(); _ADDON_CACHE.update(mt=mt, prefix=prefix, data=_addons(con, prefix))
    return {"type": itype, **meta, "variants": variants, "addons": _ADDON_CACHE["data"]}


def _svc_ids(con, codes, name_like):
    ids = [r[0] for r in con.execute("SELECT id FROM services WHERE code IN (%s)" % ",".join("?" * len(codes)), codes)]
    if not ids:
        ids = [r[0] for r in con.execute("SELECT id FROM services WHERE lower(name) LIKE ?", (name_like,))]
    return ids


def _first(con, ids, usage_like, units=None, order="p.from_r"):
    if not ids:
        return None
    q = "SELECT p.usd, p.unit, p.from_r, p.to_r FROM prices p WHERE p.s IN (%s) AND p.usage LIKE ? AND p.term='OnDemand' ORDER BY %s" % (",".join(str(i) for i in ids), order)
    for r in con.execute(q, (usage_like,)):
        if units is None or r["unit"] in units:
            return r
    return None


def _addons(con, prefix):
    ec2 = _svc_ids(con, ["AmazonEC2"], "amazon elastic compute cloud")
    vpc = _svc_ids(con, ["AmazonVPC"], "amazon virtual private cloud")
    dt = _svc_ids(con, ["AWSDataTransfer"], "aws data transfer")
    pf = prefix.replace("%", "") if prefix else "%"
    out = {"ebs": {}, "iops": {}, "snapshot": None, "ipv4": None, "transfer": None}
    for vol, usage in (("gp3", "gp3"), ("gp2", "gp2"), ("io1", "piops"), ("io2", "io2"), ("st1", "st1"), ("sc1", "sc1")):
        r = _first(con, ec2, pf + "EBS:VolumeUsage." + usage, ("GB-Mo",))
        if r:
            out["ebs"][vol] = r["usd"]
    for vol, usage in (("io1", "piops"), ("io2", "io2")):
        r = _first(con, ec2, pf + "EBS:VolumeP-IOPS." + usage, ("IOPS-Mo",))
        if r:
            out["iops"][vol] = r["usd"]
    r = _first(con, ec2, pf + "EBS:SnapshotUsage", ("GB-Mo",))
    if r:
        out["snapshot"] = r["usd"]
    r = _first(con, vpc, pf + "PublicIPv4:InUseAddress", ("Hrs", "Hr"))
    if r:
        out["ipv4"] = r["usd"]
    tiers = []
    for r in (con.execute("SELECT p.usd, p.unit, p.from_r, p.to_r FROM prices p WHERE p.s IN (%s) AND p.usage LIKE ? AND p.term='OnDemand' ORDER BY p.from_r" % ",".join(str(i) for i in dt), (pf + "DataTransfer-Out-Bytes",)) if dt else []):
        if r["unit"] == "GB":
            tiers.append({"from": r["from_r"] or 0, "to": r["to_r"], "usd": r["usd"]})
    if tiers:
        out["transfer"] = tiers
    return out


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
                if path == "/api/aws/rate":
                    return self.send(200 if RATE["rate"] else 503, dict(RATE) if RATE["rate"] else {"error": "No exchange rate available yet", "detail": RATE_ERR["detail"]})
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
                        if path == "/api/aws/ec2/config":
                            return self.send(200, q_ec2_config(con, (a.get("type", [""])[0]).strip(), db_path))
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
    ap.add_argument("--refresh-hours", type=float, default=24, help="rebuild the price database, and refresh the USD to INR rate, when older than this many hours (default 24 = daily)")
    ap.add_argument("--usd-inr", type=float, default=None, help="only if this server cannot reach any exchange-rate website: a fixed rate to use as a last resort")
    ap.add_argument("--workers", type=int, default=3, help="parallel downloads")
    ap.add_argument("--region", default=REGION)
    ap.add_argument("--base", default=AWS_BASE, help=argparse.SUPPRESS)
    a = ap.parse_args()
    FALLBACK_RATE["value"] = a.usd_inr
    threading.Thread(target=rate_loop, args=(a.db, a.refresh_hours), daemon=True).start()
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
