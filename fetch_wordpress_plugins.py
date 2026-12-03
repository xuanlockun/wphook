#!/usr/bin/env python3
"""
Fetch public WordPress.org plugins and export slug/catalog files.

The script also scans the current workspace for analyzed plugin folders/files.
Local entries are expected to be named either:
  - plugin-slug
  - plugin-slug.1.2.3
  - plugin-slug.1.2.3.zip

Usage:
  python fetch_wordpress_plugins.py
  python fetch_wordpress_plugins.py --csv-output plugins.csv
  python fetch_wordpress_plugins.py --csv-output plugins.csv --start-page 419
  python fetch_wordpress_plugins.py --csv-output plugins.csv --remove 200
  python fetch_wordpress_plugins.py --output plugins.generated.txt
  python fetch_wordpress_plugins.py --mark-only
  python fetch_wordpress_plugins.py --mark-only --csv-output plugins.csv
  python fetch_wordpress_plugins.py --update
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from http.client import HTTPException
from typing import Any
from urllib.parse import urlencode
from urllib.request import Request, urlopen


API_URL = "https://api.wordpress.org/plugins/info/1.2/"
DEFAULT_CSV_OUTPUT = "plugins.csv"
CSV_FIELDNAMES = [
    "slug",
    "active_install",
    "analyzed",
    "version",
    "analyzed_version",
]
VERSION_SUFFIX_RE = re.compile(r"^(?P<slug>.+?)\.(?P<version>\d+(?:\.\d+)*(?:[-+][A-Za-z0-9_.-]+)?)$")
IGNORED_DIRS = {".git", ".agents", "__pycache__"}
REPORT_STATUSES = {"downloaded", "skipped", "checked"}


def request_json(
    url: str, timeout: int, retries: int, retry_delay: float, *,
    accept: str | None = "application/json", accept_encoding: str | None = None,
    response_headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    last_error: Exception | None = None

    for attempt in range(1, retries + 1):
        try:
            headers = {"User-Agent": "wordpress-plugin-fetcher/1.0"}
            if accept is not None:
                headers["Accept"] = accept
            if accept_encoding is not None:
                headers["Accept-Encoding"] = accept_encoding
            req = Request(url, headers=headers)
            with urlopen(req, timeout=timeout) as response:
                charset = response.headers.get_content_charset() or "utf-8"
                data = json.loads(response.read().decode(charset))
                if response_headers is not None:
                    response_headers.update((key.lower(), value) for key, value in response.headers.items())
                return data
        except (OSError, HTTPException, json.JSONDecodeError) as exc:
            last_error = exc
            if attempt < retries:
                time.sleep(retry_delay * attempt)

    raise RuntimeError(f"Request failed after {retries} attempts: {url} ({last_error})") from last_error


def split_slug_version(name: str) -> tuple[str, str]:
    if name.lower().endswith(".zip"):
        name = name[:-4]

    match = VERSION_SUFFIX_RE.match(name)
    if not match:
        return name, ""

    return match.group("slug"), match.group("version")


def looks_like_plugin_root(path: Path) -> bool:
    if not path.is_dir():
        return False

    if (path / ".bughunt").is_dir():
        return True

    child_names = {child.name.lower() for child in path.iterdir() if child.is_file()}
    if "readme.txt" in child_names:
        return True

    php_files = [child for child in path.iterdir() if child.is_file() and child.suffix.lower() == ".php"]
    return any(child.stem == path.name for child in php_files)


def scan_analyzed(root: Path) -> dict[str, set[str]]:
    analyzed: dict[str, set[str]] = {}

    def register(item: Path) -> None:
        slug, version = split_slug_version(item.name)
        if not version:
            parent_slug, parent_version = split_slug_version(item.parent.name)
            if parent_slug == slug and parent_version:
                version = parent_version
        if slug:
            analyzed.setdefault(slug, set()).add(version)

    for item in root.rglob("*"):
        if any(part in IGNORED_DIRS for part in item.parts):
            continue

        if item.is_file() and item.suffix.lower() == ".zip":
            register(item)
            continue

        if item.is_dir() and looks_like_plugin_root(item):
            register(item)

    return analyzed


def version_key(version: str) -> tuple[tuple[int, Any], ...]:
    if not version:
        return ()

    parts: list[tuple[int, Any]] = []
    for part in re.split(r"[.\-+_]", version):
        parts.append((0, int(part)) if part.isdigit() else (1, part.lower()))
    return tuple(parts)


def highest_version(versions: set[str]) -> str:
    known_versions = [version for version in versions if version]
    if not known_versions:
        return "unknown" if "" in versions else ""
    return max(known_versions, key=version_key)


def read_existing_analyzed(csv_path: Path) -> dict[str, set[str]]:
    existing: dict[str, set[str]] = {}
    if not csv_path.exists():
        return existing

    with csv_path.open("r", newline="", encoding="utf-8-sig") as fp:
        reader = csv.DictReader(fp)
        for row in reader:
            slug = (row.get("slug") or "").strip()
            if not slug:
                continue

            analyzed = (row.get("analyzed") or "").strip().upper() == "YES"
            versions_text = (row.get("analyzed_version") or row.get("analyzed_versions") or "").strip()
            latest_version = (row.get("analyzed_latest_version") or "").strip()

            versions: set[str] = set()
            if versions_text and versions_text != "unknown":
                versions.update(version.strip() for version in versions_text.split(";") if version.strip())
            if latest_version and latest_version != "unknown":
                versions.add(latest_version)
            if analyzed and not versions:
                versions.add("")

            if versions:
                existing.setdefault(slug, set()).update(versions)

    return existing


def read_download_reports(root: Path) -> dict[str, set[str]]:
    reported: dict[str, set[str]] = {}

    for report_path in root.rglob("download_report.csv"):
        if any(part in IGNORED_DIRS for part in report_path.parts):
            continue

        try:
            with report_path.open("r", newline="", encoding="utf-8-sig") as fp:
                reader = csv.DictReader(fp)
                for row in reader:
                    slug = (row.get("slug") or "").strip()
                    version = (row.get("version") or "").strip()
                    status = (row.get("status") or "").strip().lower()
                    if not slug or not version or version == "unknown":
                        continue
                    if status and status not in REPORT_STATUSES:
                        continue
                    reported.setdefault(slug, set()).add(version)
        except OSError as exc:
            print(f"Could not read download report {report_path}: {exc}", flush=True)

    return reported


def merge_analyzed(*sources: dict[str, set[str]]) -> dict[str, set[str]]:
    merged: dict[str, set[str]] = {}
    for source in sources:
        for slug, versions in source.items():
            merged.setdefault(slug, set()).update(versions)
    return merged


def plugin_page_url(page: int, per_page: int, browse: str) -> str:
    query = urlencode(
        {
            "action": "query_plugins",
            "request[page]": page,
            "request[per_page]": per_page,
            "request[browse]": browse,
            "request[fields][sections]": "0",
            "request[fields][description]": "0",
            "request[fields][short_description]": "0",
            "request[fields][icons]": "0",
            "request[fields][banners]": "0",
            "request[fields][screenshots]": "0",
            "request[fields][reviews]": "0",
        }
    )
    return f"{API_URL}?{query}"


def fetch_plugin_pages(
    delay: float,
    timeout: int,
    retries: int,
    retry_delay: float,
    per_page: int,
    browse: str,
    start_page: int,
    on_page: Any | None = None,
) -> list[dict[str, Any]]:
    plugins: list[dict[str, Any]] = []
    page = start_page
    total_pages: int | None = None

    while total_pages is None or page <= total_pages:
        url = plugin_page_url(page, per_page, browse)
        data = request_json(url, timeout=timeout, retries=retries, retry_delay=retry_delay)

        info = data.get("info", {})
        batch = data.get("plugins", [])

        if not isinstance(batch, list):
            raise RuntimeError(f"Unexpected API shape on page {page}: plugins is not a list")

        if total_pages is None:
            total_pages = int(info.get("pages") or 1)

        valid_plugins: list[dict[str, Any]] = []
        for plugin in batch:
            if isinstance(plugin, dict) and str(plugin.get("slug") or "").strip():
                plugins.append(plugin)
                valid_plugins.append(plugin)

        if on_page is not None:
            on_page(page, total_pages, valid_plugins)

        print(f"Fetched page {page}/{total_pages}: {len(batch)} plugins", flush=True)
        page += 1

        if total_pages is not None and page <= total_pages and delay > 0:
            time.sleep(delay)

    return plugins


def fetch_wordpress_current_version(
    slug: str,
    timeout: int,
    retries: int,
    retry_delay: float,
) -> str:
    params = {
        "action": "plugin_information",
        "request[slug]": slug,
        "request[fields][sections]": 0,
        "request[fields][description]": 0,
        "request[fields][short_description]": 0,
        "request[fields][icons]": 0,
        "request[fields][banners]": 0,
        "request[fields][screenshots]": 0,
        "request[fields][reviews]": 0,
    }
    url = f"{API_URL}?{urlencode(params)}"

    try:
        data = request_json(url, timeout=timeout, retries=retries, retry_delay=retry_delay)
    except RuntimeError as exc:
        print(f"Could not fetch WordPress.org info for {slug}: {exc}", flush=True)
        return "unknown"

    version = str(data.get("version") or "").strip()
    error = str(data.get("error") or "").strip()
    if error:
        print(f"WordPress.org returned no info for {slug}: {error}", flush=True)
    elif not version:
        print(f"WordPress.org returned no version for {slug}", flush=True)
    return version or "unknown"


def read_csv_rows(path: Path) -> tuple[list[str], list[dict[str, Any]]]:
    if not path.exists():
        raise FileNotFoundError(f"Existing CSV not found: {path}")

    with path.open("r", newline="", encoding="utf-8-sig") as fp:
        reader = csv.DictReader(fp)
        fieldnames = list(reader.fieldnames or [])
        rows = [dict(row) for row in reader]

    if "slug" not in fieldnames:
        raise RuntimeError(f"CSV is missing required 'slug' column: {path}")

    return fieldnames, rows


def update_current_versions(
    rows: list[dict[str, Any]],
    delay: float,
    timeout: int,
    retries: int,
    retry_delay: float,
    jobs: int,
) -> int:
    updated = 0
    # The CSV may already be filtered (for example to plugins with 1,000+
    # installs), so update exactly its rows instead of fetching the complete
    # WordPress.org catalog again.
    candidates = [row for row in rows if str(row.get("slug") or "").strip()]
    total = len(candidates)

    def fetch(row: dict[str, Any]) -> tuple[dict[str, Any], str, str, str]:
        slug = str(row.get("slug") or "").strip()
        old_version = str(row.get("version") or "").strip()
        new_version = fetch_wordpress_current_version(
            slug=slug,
            timeout=timeout,
            retries=retries,
            retry_delay=retry_delay,
        )
        return row, slug, old_version, new_version

    def apply_result(index: int, result: tuple[dict[str, Any], str, str, str]) -> None:
        nonlocal updated
        row, slug, old_version, new_version = result
        if new_version != "unknown" and old_version != new_version:
            row["version"] = new_version
            updated += 1
        print(f"Checked version {index}/{total}: {slug} {old_version or '(empty)'} -> {new_version}", flush=True)

    if jobs <= 1:
        for index, row in enumerate(candidates, start=1):
            apply_result(index, fetch(row))
            if index < total and delay > 0:
                time.sleep(delay)
        return updated

    with ThreadPoolExecutor(max_workers=jobs) as executor:
        futures = [executor.submit(fetch, row) for row in candidates]
        for index, future in enumerate(as_completed(futures), start=1):
            apply_result(index, future.result())

    return updated


def active_install_value(row: dict[str, Any]) -> int | None:
    raw_value = row.get("active_install")
    if raw_value in (None, ""):
        raw_value = row.get("active_installs")

    text = str(raw_value or "").strip().replace(",", "")
    if not text:
        return None

    try:
        return int(float(text))
    except ValueError:
        return None


def filter_removed_rows(rows: list[dict[str, Any]], remove_below: int) -> tuple[list[dict[str, Any]], int]:
    kept: list[dict[str, Any]] = []
    removed = 0

    for row in rows:
        active_install = active_install_value(row)
        if active_install is not None and active_install < remove_below:
            removed += 1
            continue
        kept.append(row)

    return kept, removed


def write_slug_file(plugins: list[dict[str, Any]], output: Path) -> int:
    seen: set[str] = set()
    slugs: list[str] = []

    for plugin in plugins:
        slug = str(plugin.get("slug") or "").strip()
        if slug and slug not in seen:
            seen.add(slug)
            slugs.append(slug)

    output.parent.mkdir(parents=True, exist_ok=True)
    write_target = output.with_suffix(output.suffix + ".tmp")
    write_target.write_text("\n".join(sorted(slugs)) + "\n", encoding="utf-8")

    try:
        os.replace(write_target, output)
    except Exception:
        if write_target.exists():
            write_target.unlink(missing_ok=True)
        raise

    return len(slugs)


def normalized_plugin(plugin: dict[str, Any], analyzed: dict[str, set[str]]) -> dict[str, Any]:
    slug = str(plugin.get("slug") or "").strip()
    analyzed_version = highest_version(analyzed.get(slug, set()))
    if analyzed_version == "unknown":
        analyzed_version = str(plugin.get("version") or "").strip() or "unknown"

    return {
        "slug": slug,
        "active_install": plugin.get("active_installs", ""),
        "analyzed": "YES" if slug in analyzed else "NO",
        "version": plugin.get("version", ""),
        "analyzed_version": analyzed_version if slug in analyzed else "",
    }


def read_existing_catalog_rows(csv_path: Path) -> dict[str, dict[str, Any]]:
    rows_by_slug: dict[str, dict[str, Any]] = {}
    if not csv_path.exists():
        return rows_by_slug

    with csv_path.open("r", newline="", encoding="utf-8-sig") as fp:
        reader = csv.DictReader(fp)
        if "slug" not in (reader.fieldnames or []):
            return rows_by_slug

        for row in reader:
            slug = str(row.get("slug") or "").strip()
            if not slug:
                continue
            rows_by_slug[slug] = {name: row.get(name, "") for name in CSV_FIELDNAMES}
            rows_by_slug[slug]["slug"] = slug

    return rows_by_slug


def merge_catalog_page(
    rows_by_slug: dict[str, dict[str, Any]],
    plugins: list[dict[str, Any]],
    analyzed: dict[str, set[str]],
    remove_below: int = 0,
) -> int:
    changed = 0
    for plugin in plugins:
        row = normalized_plugin(plugin, analyzed)
        slug = str(row.get("slug") or "").strip()
        if not slug:
            continue
        active_install = active_install_value(row)
        if remove_below > 0 and active_install is not None and active_install < remove_below:
            if slug in rows_by_slug:
                changed += 1
                del rows_by_slug[slug]
            continue
        if rows_by_slug.get(slug) != row:
            changed += 1
        rows_by_slug[slug] = row
    return changed


def ensure_mark_columns(fieldnames: list[str]) -> list[str]:
    updated = list(fieldnames)
    for column in ("analyzed", "analyzed_version"):
        if column not in updated:
            updated.append(column)
    return updated


def mark_rows(rows: list[dict[str, Any]], analyzed: dict[str, set[str]]) -> int:
    marked = 0
    for row in rows:
        slug = str(row.get("slug") or "").strip()
        analyzed_version = highest_version(analyzed.get(slug, set()))
        if analyzed_version == "unknown":
            analyzed_version = str(row.get("version") or row.get("current_version") or "").strip() or "unknown"

        row["analyzed"] = "YES" if slug in analyzed else "NO"
        row["analyzed_version"] = analyzed_version if slug in analyzed else ""
        row.pop("analyzed_versions", None)
        if slug in analyzed:
            marked += 1
    return marked


def write_csv_rows(rows: list[dict[str, Any]], fieldnames: list[str], output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    write_target = output.with_suffix(output.suffix + ".tmp")

    with write_target.open("w", newline="", encoding="utf-8-sig") as fp:
        writer = csv.DictWriter(fp, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({name: row.get(name, "") for name in fieldnames})

    try:
        os.replace(write_target, output)
    except PermissionError:
        fallback = output.with_suffix(output.suffix + ".new.csv")
        os.replace(write_target, fallback)
        print(f"Could not overwrite locked CSV. Wrote fallback file instead: {fallback}", flush=True)
    except Exception:
        if write_target.exists():
            write_target.unlink(missing_ok=True)
        raise


def write_catalog(plugins: list[dict[str, Any]], analyzed: dict[str, set[str]], output: Path) -> None:
    rows = [normalized_plugin(plugin, analyzed) for plugin in sorted(plugins, key=lambda item: str(item.get("slug") or ""))]
    write_csv_rows(rows, CSV_FIELDNAMES, output)


def write_catalog_checkpoint(rows_by_slug: dict[str, dict[str, Any]], output: Path) -> None:
    rows = [rows_by_slug[slug] for slug in sorted(rows_by_slug)]
    write_csv_rows(rows, CSV_FIELDNAMES, output)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Fetch public WordPress.org plugins.")
    parser.add_argument(
        "--output",
        default="",
        help="Optional slug list output path. Default: do not write a TXT slug list.",
    )
    parser.add_argument(
        "--csv-output",
        default=DEFAULT_CSV_OUTPUT,
        help=f"CSV catalog output path. Default: {DEFAULT_CSV_OUTPUT}",
    )
    parser.add_argument("--root", default=".", help="Workspace root to scan for analyzed plugin folders/zips.")
    parser.add_argument(
        "--mark-only",
        action="store_true",
        help="Do not fetch WordPress.org; only update analyzed columns in the existing CSV.",
    )
    parser.add_argument(
        "--update",
        action="store_true",
        help="Update the current version of every plugin in the existing CSV without fetching the full catalog.",
    )
    parser.add_argument(
        "--remove",
        type=int,
        default=0,
        metavar="ACTIVE_INSTALL",
        help=(
            "Remove existing CSV rows with active_install lower than this number. "
            "When used without --output, this is CSV-only and does not fetch WordPress.org."
        ),
    )
    parser.add_argument("--no-csv", action="store_true", help="Do not write the CSV catalog.")
    parser.add_argument(
        "--browse",
        default="popular",
        help="WordPress.org browse mode for query_plugins. Default: popular",
    )
    parser.add_argument("--per-page", type=int, default=100, help="Plugins per API page. Default: 100")
    parser.add_argument("--start-page", type=int, default=1, help="First WordPress.org API page to fetch. Default: 1")
    parser.add_argument("--delay", type=float, default=0.25, help="Seconds to wait between API pages. Default: 0.25")
    parser.add_argument("--timeout", type=int, default=30, help="HTTP timeout in seconds. Default: 30")
    parser.add_argument("--retries", type=int, default=3, help="HTTP retries per page. Default: 3")
    parser.add_argument("--retry-delay", type=float, default=3.0, help="Base retry delay in seconds. Default: 3.0")
    parser.add_argument(
        "--jobs",
        type=int,
        default=8,
        help="Concurrent WordPress.org lookups for --update. Use --jobs 1 for sequential mode. Default: 8",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.start_page < 1:
        raise RuntimeError("--start-page must be 1 or greater")
    if args.remove < 0:
        raise RuntimeError("--remove must be 0 or greater")

    root = Path(args.root).resolve()
    output = Path(args.output).resolve() if args.output else None
    csv_output = Path(args.csv_output).resolve()

    if args.update or args.mark_only:
        fieldnames, rows = read_csv_rows(csv_output)
        updated = 0
        marked = 0

        if args.mark_only:
            existing_analyzed = read_existing_analyzed(csv_output)
            local_analyzed = scan_analyzed(root)
            report_analyzed = read_download_reports(root)
            analyzed = merge_analyzed(existing_analyzed, local_analyzed, report_analyzed)
            print(f"Loaded {len(existing_analyzed)} analyzed plugin slugs from existing CSV history", flush=True)
            print(f"Detected {len(local_analyzed)} local analyzed plugin slugs in {root}", flush=True)
            print(f"Loaded {len(report_analyzed)} analyzed plugin slugs from download reports", flush=True)
            print(f"Tracking {len(analyzed)} analyzed plugin slugs after merge", flush=True)
            fieldnames = ensure_mark_columns(fieldnames)
            marked = mark_rows(rows, analyzed)

        if args.update:
            if "version" not in fieldnames:
                fieldnames.append("version")
            updated = update_current_versions(
                rows=rows,
                delay=args.delay,
                timeout=args.timeout,
                retries=args.retries,
                retry_delay=args.retry_delay,
                jobs=max(1, args.jobs),
            )

        removed = 0
        if args.remove > 0:
            rows, removed = filter_removed_rows(rows, args.remove)
        write_csv_rows(rows, fieldnames, csv_output)
        print(f"Updated {len(rows)} existing plugin rows in {csv_output}", flush=True)
        if args.update:
            print(f"Updated version for {updated} plugin rows in {csv_output}", flush=True)
        if args.mark_only:
            print(f"Marked {marked} plugins as already analyzed", flush=True)
        if args.remove > 0:
            print(f"Removed {removed} plugin rows with active_install below {args.remove}", flush=True)
        return 0

    if args.remove > 0 and output is None:
        fieldnames, rows = read_csv_rows(csv_output)
        rows, removed = filter_removed_rows(rows, args.remove)
        write_csv_rows(rows, fieldnames, csv_output)
        print(f"Removed {removed} plugin rows with active_install below {args.remove}", flush=True)
        print(f"Updated {len(rows)} existing plugin rows in {csv_output}", flush=True)
        return 0

    existing_analyzed = read_existing_analyzed(csv_output)
    local_analyzed = scan_analyzed(root)
    report_analyzed = read_download_reports(root)
    analyzed = merge_analyzed(existing_analyzed, local_analyzed, report_analyzed)
    print(f"Tracking {len(analyzed)} analyzed plugin slugs for CSV marking", flush=True)

    catalog_rows: dict[str, dict[str, Any]] = {}
    if not args.no_csv:
        catalog_rows = read_existing_catalog_rows(csv_output)
        if args.remove > 0 and catalog_rows:
            before_remove = len(catalog_rows)
            catalog_rows = {
                slug: row
                for slug, row in catalog_rows.items()
                if (active_install_value(row) is None or active_install_value(row) >= args.remove)
            }
            removed = before_remove - len(catalog_rows)
            if removed:
                print(f"Removed {removed} existing CSV rows with active_install below {args.remove}", flush=True)
        if catalog_rows:
            print(f"Loaded {len(catalog_rows)} existing CSV rows from {csv_output}", flush=True)

    def checkpoint_page(page: int, total_pages: int | None, batch: list[dict[str, Any]]) -> None:
        if args.no_csv:
            return
        changed = merge_catalog_page(catalog_rows, batch, analyzed, remove_below=args.remove)
        write_catalog_checkpoint(catalog_rows, csv_output)
        total_text = str(total_pages) if total_pages is not None else "?"
        print(
            f"Checkpointed CSV after page {page}/{total_text}: {len(catalog_rows)} rows ({changed} changed)",
            flush=True,
        )

    plugins = fetch_plugin_pages(
        delay=args.delay,
        timeout=args.timeout,
        retries=args.retries,
        retry_delay=args.retry_delay,
        per_page=args.per_page,
        browse=str(args.browse),
        start_page=args.start_page,
        on_page=checkpoint_page,
    )

    if output is not None:
        slug_count = write_slug_file(plugins, output)
        print(f"Wrote {slug_count} unique plugin slugs to {output}", flush=True)

    if not args.no_csv:
        print(f"Wrote {len(catalog_rows)} plugin rows to {csv_output}", flush=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
