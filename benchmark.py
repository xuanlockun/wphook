"""Run one paginated Plugin Info API scan and serve its results."""
import json
import os
import secrets
import sqlite3
import threading
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urlsplit

from fetch_wordpress_plugins import API_URL, plugin_page_url, request_json

DATA = Path(os.getenv("DATA_DIR", "benchmark-data"))
LIVE = os.getenv("MODE", "live") == "live" and "--scan-only" not in sys.argv
WORKERS = int(os.getenv("VERSION_WORKERS", "4") if LIVE else os.getenv("WORKERS", "16"))
BROWSE = "updated" if LIVE else os.getenv("BROWSE", "new")
PER_PAGE = int(os.getenv("PER_PAGE") or 100)
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "1"))
PROBE_INTERVAL = float(os.getenv("PROBE_INTERVAL", "30"))
MAX_RPS = float(os.getenv("MAX_RPS", "10"))
PAGE_LIMIT = int(os.getenv("PAGE_LIMIT", "0"))
if WORKERS < 1 or not 1 <= PER_PAGE <= 250 or not 0 < MAX_RPS < float("inf") or PAGE_LIMIT < 0 or not 1 <= POLL_INTERVAL < float("inf") or not 0 <= PROBE_INTERVAL < float("inf"):
    raise SystemExit("Use WORKERS >= 1, PER_PAGE 1–100, MAX_RPS > 0 and PAGE_LIMIT >= 0.")
STATUS = {"state": "starting", "workers": WORKERS, "max_rps": MAX_RPS, "page_limit": PAGE_LIMIT, "browse": BROWSE}
RATE_LOCK = threading.Lock()
NEXT_REQUEST = 0.0
LIVE_SLUGS = ()
HTML = Path(__file__).with_name("benchmark.html").read_bytes()


def connect():
    conn = sqlite3.connect(DATA / "results.sqlite3")
    conn.row_factory = sqlite3.Row
    return conn


def fetch_json(url, *, accept="application/json", accept_encoding=None, response_headers=None):
    global NEXT_REQUEST
    for attempt in range(3):
        while True:
            with RATE_LOCK:
                wait_seconds = NEXT_REQUEST - time.monotonic()
                if wait_seconds <= 0:
                    NEXT_REQUEST = time.monotonic() + 1 / MAX_RPS
                    break
            time.sleep(wait_seconds)
        try:
            return request_json(url, 20, 1, 0, accept=accept, accept_encoding=accept_encoding,
                                response_headers=response_headers), attempt
        except (RuntimeError, ValueError) as exc:
            cause = exc.__cause__
            if isinstance(cause, HTTPError) and cause.code in (429, 503):
                retry_after = cause.headers.get("Retry-After", "")
                with RATE_LOCK:
                    NEXT_REQUEST = max(NEXT_REQUEST, time.monotonic() + (
                        int(retry_after) if retry_after.isdigit() else 30
                    ))
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def fetch_page(page):
    started = time.monotonic()
    data, attempts = fetch_json(plugin_page_url(page, PER_PAGE, BROWSE))
    if not isinstance(data.get("plugins"), list) or not data.get("info", {}).get("pages"):
        raise ValueError("Unexpected catalog response")
    observed = utc_now()
    rows = [
        (item["slug"], str(item.get("version") or ""), observed)
        for item in data["plugins"] if isinstance(item, dict) and item.get("slug")
    ]
    return data["info"], rows, time.monotonic() - started, attempts


def scan(run_id):
    started = time.monotonic()
    errors = []
    durations = []
    retries = 0
    received = 0
    STATUS.update(state="running", pages_done=0, rows_received=0, failed_pages=0)
    try:
        with closing(connect()) as conn:
            def save(result):
                nonlocal received, retries
                _, rows, duration, retried = result
                with conn:
                    conn.executemany("""
                        INSERT INTO results VALUES (?, ?, ?, ?)
                        ON CONFLICT(run_id, slug) DO UPDATE SET
                            version=excluded.version, checked_at=excluded.checked_at
                        WHERE excluded.checked_at >= results.checked_at
                    """, ((run_id, *row) for row in rows))
                durations.append(duration)
                retries += retried
                received += len(rows)
                STATUS.update(pages_done=len(durations) + len(errors), rows_received=received,
                              failed_pages=len(errors), elapsed_seconds=round(time.monotonic() - started, 2))

            first = fetch_page(1)
            total = int(first[0]["pages"])
            pages = min(total, PAGE_LIMIT) if PAGE_LIMIT else total
            STATUS.update(pages=pages, catalog_pages=total, catalog_total=first[0].get("results"))
            save(first)
            with ThreadPoolExecutor(max_workers=WORKERS) as pool:
                pending = {pool.submit(fetch_page, page): page for page in range(2, pages + 1)}
                for future in as_completed(pending):
                    try:
                        result = future.result()
                    except (RuntimeError, ValueError) as exc:
                        errors.append(pending[future])
                        print(f"Page {pending[future]} failed: {exc}")
                        STATUS.update(failed_pages=len(errors), pages_done=len(durations) + len(errors))
                    else:
                        save(result)
            unique = conn.execute("SELECT count(*) FROM results WHERE run_id=?", (run_id,)).fetchone()[0]
            elapsed = time.monotonic() - started
            durations.sort()
            expected = int(first[0].get("results") or 0)
            covered = pages == total and not errors and unique >= expected
            STATUS.update(state="complete" if covered else "partial",
                          catalog_shortfall=max(0, expected - unique) if pages == total else None,
                          elapsed_seconds=round(elapsed, 2), unique_plugins=unique,
                          duplicate_rows=received - unique, failed_page_numbers=errors,
                          retries_on_successful_pages=retries,
                          pages_per_second=round(len(durations) / elapsed, 2),
                          p95_page_seconds=round(durations[(95 * len(durations) - 1) // 100], 3))
    except Exception as exc:
        STATUS.update(state="failed", error=str(exc), elapsed_seconds=round(time.monotonic() - started, 2))
    finally:
        with closing(connect()) as conn, conn:
            conn.execute("UPDATE runs SET summary=? WHERE id=?", (json.dumps(STATUS), run_id))
        print(json.dumps(STATUS), flush=True)


def updated_feed_url(size):
    return "https://wordpress.org/plugins/wp-json/plugins/v1/query-plugins/?" + urlencode({
        "browse": "updated", "posts_per_page": size,
    })


FEED_INTERVALS = {10: POLL_INTERVAL, 2: max(3, POLL_INTERVAL), 3: max(3, POLL_INTERVAL)}
FEED_INTERVALS.setdefault(PER_PAGE, 5)
PROBE_ROWS = 5


def probe_feed_url():
    return updated_feed_url(PROBE_ROWS) + "&foo=bar" + secrets.token_hex(6)


def fetch_updated_slugs(url):
    # urllib's default Accept-Encoding: identity received an older snapshot.
    headers = {}
    data, retries = fetch_json(url, accept="*/*", accept_encoding="", response_headers=headers)
    entries = data.get("plugins")
    if not isinstance(entries, list) or not entries or not all(
        isinstance(slug, str) and slug for slug in entries
    ):
        raise ValueError("Unexpected WordPress.org slug feed")
    return entries, retries, headers.get("x-nc", "")


def fetch_version(slug):
    query = urlencode({
        "action": "plugin_information", "request[slug]": slug,
        **{f"request[fields][{field}]": 0 for field in (
            "description", "short_description", "sections", "icons", "banners", "screenshots", "reviews",
        )},
    })
    data, _ = fetch_json(f"{API_URL}?{query}")
    version = data.get("version")
    if not isinstance(version, str) or not version.strip() or data.get("error"):
        raise ValueError(f"No public version for {slug}")
    return version.strip(), utc_now(), data.get("last_updated"), data.get("active_installs")


def update_timestamp(value):
    try:
        return datetime.strptime(value, "%Y-%m-%d %I:%M%p GMT").replace(tzinfo=timezone.utc).timestamp()
    except (TypeError, ValueError):
        return float("-inf")


def watch(run_id):
    global LIVE_SLUGS
    STATUS.update(state="watching", polls=0, version_changes=0, detail_checks=0,
                  detail_failures=0, db_changes=0, interval_seconds=POLL_INTERVAL, source=updated_feed_url(10))
    slugs = []
    pending = {}
    due = {}
    priority_until = {}
    feeds = {(size, False): interval for size, interval in FEED_INTERVALS.items()}
    if PROBE_INTERVAL:
        feeds[PROBE_ROWS, True] = PROBE_INTERVAL
    next_poll = dict.fromkeys(feeds, 0.0)
    STATUS.update(probe_interval_seconds=PROBE_INTERVAL, probe_polls=0)
    feed_pending = {}
    snapshots = {}
    upstream_cache = {}
    fast_slugs = set()
    with (closing(connect()) as conn, ThreadPoolExecutor(max_workers=WORKERS) as pool,
          ThreadPoolExecutor(max_workers=len(feeds)) as feed_pool):
        sample_ends_at = conn.execute("SELECT ends_at FROM update_sample").fetchone()[0]
        sample_export_at = datetime.fromisoformat(sample_ends_at).timestamp()
        updated = {slug: update_timestamp(value) for slug, value in
                   conn.execute("SELECT slug, updated_at FROM live_updates") if value}
        while True:
            now = time.monotonic()
            refreshed = False
            for key, (future, started) in list(feed_pending.items()):
                size, is_probe = key
                if not future.done():
                    continue
                del feed_pending[key]
                try:
                    entries, retries, cache_header = future.result()
                    cache_status, _, cache_node = cache_header.partition(" ")
                    cache_node = cache_node.strip() or "unknown"
                    snapshots[size, is_probe, cache_node] = (now, entries)
                    upstream_cache[size, is_probe, cache_node] = {
                        "page_size": size, "probe": is_probe, "node": cache_node, "status": cache_status or "unknown",
                        "checked_at": utc_now(), "first_slug": entries[0],
                    }
                except (RuntimeError, ValueError) as exc:
                    print(f"{size}-row feed poll failed: {exc}", flush=True)
                    next_poll[key] = now + max(10, feeds[key])
                    STATUS.update(state="retrying", error=str(exc))
                    continue
                refreshed = True
                if is_probe:
                    STATUS["probe_polls"] += 1
                STATUS.update(state="watching", error=None, polls=STATUS["polls"] + 1,
                              last_checked=utc_now(), last_retries=retries,
                              elapsed_seconds=round(now - started, 2))
            for key, interval in feeds.items():
                if key not in feed_pending and now >= next_poll[key]:
                    size, is_probe = key
                    url = probe_feed_url() if is_probe else updated_feed_url(size)
                    feed_pending[key] = (feed_pool.submit(fetch_updated_slugs, url), now)
                    next_poll[key] = now + interval

            if refreshed:
                # Keep recent cache-node snapshots even when a later hit is older.
                snapshots = {key: value for key, value in snapshots.items() if now - value[0] <= 120}
                recent = sorted(snapshots.items(), key=lambda item: -item[1][0])
                fast_slugs = dict.fromkeys(
                    slug for (size, probe, _), (_, entries) in recent
                    if probe or size in (10, 3, 2) for slug in entries
                )
                latest = list(dict.fromkeys([
                    *fast_slugs,
                    *(slug for _, (_, entries) in recent for slug in entries),
                ]))
                old_rank = {slug: index for index, slug in enumerate(slugs)}
                for index, slug in enumerate(latest):
                    if slugs and index < old_rank.get(slug, len(slugs)):
                        priority_until[slug] = now + 120
                        due[slug] = 0
                slugs = latest
                tracked = set(slugs) | set(pending)
                due = {slug: when for slug, when in due.items() if slug in tracked}
                priority_until = {slug: when for slug, when in priority_until.items()
                                  if slug in tracked and when > now}
                STATUS.update(feed_slugs=len(slugs), feed_sizes=sorted({size for size, _, _ in snapshots}),
                              upstream_cache=[upstream_cache[key] for key in sorted(snapshots)])

            for slug, future in list(pending.items()):
                if not future.done():
                    continue
                del pending[slug]
                try:
                    version, checked_at, updated_at, installs = future.result()
                except (RuntimeError, ValueError, TypeError) as exc:
                    due[slug] = time.monotonic() + 30
                    STATUS["detail_failures"] += 1
                    print(f"Version check for {slug} failed: {exc}", flush=True)
                    continue
                with conn:
                    previous = conn.execute(
                        "SELECT version FROM results WHERE run_id=? AND slug=?", (run_id, slug)
                    ).fetchone()
                    version_changed = previous is not None and previous["version"] != version
                    conn.execute("""
                        INSERT INTO results VALUES (?, ?, ?, ?)
                        ON CONFLICT(run_id, slug) DO UPDATE SET
                            version=excluded.version, checked_at=excluded.checked_at
                        WHERE results.version IS NOT excluded.version
                    """, (run_id, slug, version, checked_at))
                    conn.execute("""
                        INSERT INTO live_updates (slug, updated_at, active_installs) VALUES (?, ?, ?)
                        ON CONFLICT(slug) DO UPDATE SET updated_at=excluded.updated_at,
                                                       active_installs=excluded.active_installs
                        WHERE live_updates.updated_at IS NOT excluded.updated_at
                           OR live_updates.active_installs IS NOT excluded.active_installs
                    """, (slug, updated_at, installs))
                    # Temporary 24-hour measurement, committed with the version change.
                    if version_changed and isinstance(installs, int) and installs >= 1_000:
                        sample_update = conn.execute("""
                            UPDATE update_sample SET updates = updates + 1
                            WHERE started_at <= ? AND ? < ends_at
                        """, (checked_at, checked_at))
                        if sample_update.rowcount and sample_export_at is None:
                            sample_export_at = time.time()
                if version_changed:
                    STATUS["version_changes"] += 1
                    print(f"{slug}: {previous['version']} -> {version}", flush=True)
                if updated_at:
                    updated[slug] = update_timestamp(updated_at)
                STATUS["detail_checks"] += 1
                now = time.monotonic()
                due[slug] = now + (15 if priority_until.get(slug, 0) > now else 30 if slug in slugs[:10] else 300)

            now = time.monotonic()
            candidates = [slug for slug in slugs if slug not in pending and due.get(slug, 0) <= now]
            candidates.sort(key=lambda slug: (slug not in fast_slugs, priority_until.get(slug, 0) <= now))
            for slug in candidates[:WORKERS - len(pending)]:
                pending[slug] = pool.submit(fetch_version, slug)

            ranked = sorted(slugs, key=lambda slug: updated.get(slug, float("-inf")), reverse=True)
            LIVE_SLUGS = tuple(ranked[:max(15, PER_PAGE)])
            STATUS.update(db_changes=conn.total_changes, version_checks_in_flight=len(pending), version_checks_due=len(candidates),
                          unique_plugins=conn.execute(
                              "SELECT count(*) FROM results WHERE run_id=?", (run_id,)
                          ).fetchone()[0])
            if sample_export_at is not None and time.time() >= sample_export_at:
                total = conn.execute("SELECT updates FROM update_sample").fetchone()[0]
                output = DATA / "update-count-24h.txt"
                temporary = output.with_suffix(".tmp")
                try:
                    temporary.write_text(f"{total}\n", encoding="utf-8")
                    temporary.replace(output)
                except OSError as exc:
                    print(f"Could not write {output}: {exc}", flush=True)
                    sample_export_at = time.time() + 30
                else:
                    sample_export_at = None
            time.sleep(0.1)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        target = urlsplit(self.path)
        if target.path == "/":
            self.send_body(HTML, "text/html; charset=utf-8")
        elif target.path == "/api/results":
            query = parse_qs(target.query)
            try:
                offset = min(10**7, max(0, int(query.get("offset", ["0"])[0])))
            except ValueError:
                self.send_error(400)
                return
            status = STATUS.copy()
            with closing(connect()) as conn:
                search = query.get("q", [""])[0].lower()
                if LIVE:
                    sample = dict(conn.execute("SELECT * FROM update_sample").fetchone())
                    sample["complete"] = utc_now() >= sample["ends_at"]
                    status["update_sample"] = sample
                    rows = conn.execute("""
                        SELECT feed.value AS slug, r.version, u.updated_at, u.active_installs
                        FROM json_each(?) AS feed
                        LEFT JOIN results AS r ON r.run_id=? AND r.slug=feed.value
                        LEFT JOIN live_updates AS u ON u.slug=feed.value
                        WHERE instr(feed.value, ?) > 0
                        ORDER BY feed.key LIMIT 101 OFFSET ?
                    """, (json.dumps(LIVE_SLUGS), self.server.run_id, search, offset)).fetchall()
                else:
                    rows = conn.execute("""
                        SELECT slug, version, checked_at FROM results
                        WHERE run_id=? AND instr(slug, ?) > 0
                        ORDER BY checked_at DESC, slug LIMIT 101 OFFSET ?
                    """, (self.server.run_id, search, offset)).fetchall()
            body = {"status": status, "plugins": [dict(row) for row in rows[:100]],
                    "has_more": len(rows) > 100}
            self.send_body(json.dumps(body).encode(), "application/json")
        else:
            self.send_error(404)

    def send_body(self, body, content_type):
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass


if __name__ == "__main__":
    DATA.mkdir(parents=True, exist_ok=True)
    with closing(connect()) as conn, conn:
        conn.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS runs (id INTEGER PRIMARY KEY, summary TEXT);
            CREATE TABLE IF NOT EXISTS results (
                run_id INTEGER, slug TEXT, version TEXT, checked_at TEXT,
                PRIMARY KEY (run_id, slug)
            );
            CREATE TABLE IF NOT EXISTS live_updates (slug TEXT PRIMARY KEY, updated_at TEXT);
            CREATE INDEX IF NOT EXISTS results_recent ON results(run_id, checked_at DESC, slug);
        """)
        columns = {column["name"] for column in conn.execute("PRAGMA table_info(live_updates)")}
        if "active_installs" not in columns:
            conn.execute("ALTER TABLE live_updates ADD COLUMN active_installs INTEGER")
        if LIVE:
            run_id = -1
            conn.execute("INSERT OR IGNORE INTO runs(id) VALUES (?)", (run_id,))
            conn.execute("""
                CREATE TABLE IF NOT EXISTS update_sample (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    started_at TEXT NOT NULL,
                    ends_at TEXT NOT NULL,
                    updates INTEGER NOT NULL DEFAULT 0
                )
            """)
            started_at = utc_now()
            ends_at = datetime.fromisoformat(started_at) + timedelta(hours=24)
            conn.execute("""
                INSERT OR IGNORE INTO update_sample(id, started_at, ends_at) VALUES (1, ?, ?)
            """, (started_at, ends_at.isoformat(timespec="milliseconds")))
        else:
            run_id = conn.execute("INSERT INTO runs DEFAULT VALUES").lastrowid
    if sys.argv[1:] == ["--scan-only"]:
        scan(run_id)
        raise SystemExit(1 if STATUS["state"] == "failed" or STATUS["failed_pages"] else 0)
    with ThreadingHTTPServer(("0.0.0.0", 8765), Handler) as server:
        server.run_id = run_id
        threading.Thread(target=watch if LIVE else scan, args=(run_id,), daemon=True).start()
        server.serve_forever()
