# WordPress catalog benchmark

Run `docker compose up -d` and open http://127.0.0.1:8765. Live mode polls the ten-row WordPress.org `browse=updated` REST feed every second and the two- and three-row feeds every three seconds. The broader feed refreshes every five seconds. The requests use WordPress.org's default first page. The watcher keeps the latest snapshot per page size and reported `X-nc` node for two minutes, merges candidates, and deduplicates slugs before lookup. The dashboard status shows the observed cache results. A five-row probe with a new `foo=bar<hex>` query runs every 30 seconds by default. Set `PROBE_INTERVAL=0` to disable it. An upstream HIT can contain a new release, and a MISS gives no guarantee of publication freshness. Set `POLL_INTERVAL` to slow it down.

To let another container reach the benchmark over an existing `patchstack-net` network, run `docker compose -f compose.yaml -f compose.patchstack.yaml up -d`.

The feed returns slugs. Up to four workers (configurable with `VERSION_WORKERS`) fetch version metadata through `plugin_information`. Newly listed or promoted slugs take priority and are rechecked every 15 seconds for two minutes to allow for metadata lag. The first ten slugs are also rechecked every 30 seconds and the rest every five minutes, including when the feed order is unchanged. These are scheduling targets subject to request time, worker availability, and the shared request cap. Transient errors are retried with backoff.

The live dashboard sorts by WordPress.org update time, placing candidates with pending timestamps below confirmed rows and shows active installations and the Plugin Info API's `last_updated` timestamp in UTC+7. Details appear as their lookups complete. SQLite retains versions and UTC timestamps from detail responses across restarts. The first version observation establishes a baseline. Changes are counted in the dashboard and logged. Releases that disappear from the first feed page before discovery can be missed. Use the catalog sweep to reconcile broader coverage.

Slug feed polls update the in-memory ordering. SQLite changes only when a plugin is first recorded or a stored public version, last-updated timestamp, or active installation count changes. The elapsed time and poll counts are runtime metrics.

The temporary 24-hour counter starts on the first live launch with this feature. It counts each observed version change with at least 1,000 active installations at the time of the check, after the plugin has a stored version. The window and count persist across restarts in the SQLite volume. The dashboard displays the final count after 24 hours and polling continues.

Compose writes the running count to `reports/update-count-24h.txt` on the host when the live watcher starts. The count stops changing after the 24-hour window.

```powershell
cat reports/update-count-24h.txt
```


For a one-off catalog sweep in the dashboard, set `MODE=scan` and recreate the container. The scan defaults to `BROWSE=new` and 100 plugins per page. Set `BROWSE=popular` to reproduce the original script?s sorting. Runs persist in the Compose volume. Both modes run under a one-CPU, 1 GiB limit.

PowerShell examples for comparing concurrency on the same page range:

```powershell
foreach ($workers in 4, 8, 16) {
    docker compose run --rm --no-deps -e "WORKERS=$workers" -e BROWSE=popular -e PAGE_LIMIT=40 benchmark python -u benchmark.py --scan-only
}
```

Stop the dashboard service before running samples in isolation. Each sample writes a separate run to SQLite and prints its summary without switching the dashboard. For a full dashboard scan, set `PAGE_LIMIT=0` and recreate the service. Defaults are 16 workers, 100 rows per page, and 10 requests per second. Use `docker stats` to sample resource usage.

Compare elapsed time, successful pages per second, retries, and failures. At 10 requests per second, 815 pages require about 81.5 seconds even with instant responses. Page ranges are fetched from a live catalog, so compare the reported catalog total, unique slugs, and duplicates when assessing coverage. The catalog result represents versions visible through Plugin Info API listing responses.
