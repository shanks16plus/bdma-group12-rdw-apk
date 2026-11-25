"""BDMA Group 12, Part B
Predicting APK inspection defects with RDW open data.
Sections follow the report order.

How to run
    python part_b_analysis.py                uses the data that is already on disk
    python part_b_analysis.py --pull         first downloads the raw data from the RDW API
    python part_b_analysis.py --smoke-test   tiny download into data/raw_smoke_test that
                                             checks the download code (about one minute)

The download needs no manual steps. It can be stopped and started again at any time:
finished files are kept and only the missing parts are fetched.
"""

import argparse
import json
import os
import re
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from dotenv import load_dotenv

# =============================================================================
# 0. Configuration. Every setting that can change a result lives in this block.
# =============================================================================

# True = download everything again from the RDW API (same as running with --pull).
# False = use the files already in data/. Teammates leave this on False.
REBUILD_FROM_API = False
# True = redo the cleaning from data/raw with the settings in this block (Section 2).
REBUILD_CLEANING = False

RANDOM_SEED = 42  # one fixed seed for every random step, so results can be reproduced

PROJECT_DIR = Path(__file__).resolve().parent
DATA_DIR = PROJECT_DIR / "data"
RAW_DIR = DATA_DIR / "raw"              # exactly as pulled from the API, never edited
PROCESSED_DIR = DATA_DIR / "processed"  # joined and cleaned
FINAL_DIR = DATA_DIR / "final"          # the modelling dataset

# RDW open data (Socrata API, licence CC0). Dataset ids were checked against the
# API metadata at https://opendata.rdw.nl/api/views/<id>.json
RDW_ROWS_URL = "https://opendata.rdw.nl/resource/{dataset_id}.json"
RDW_METADATA_URL = "https://opendata.rdw.nl/api/views/{dataset_id}.json"
RDW_DATASETS = {
    "inspections": "sgfe-77wx",    # Meldingen Keuringsinstantie, one row per inspection report
    "defects": "a34c-vvps",        # Geconstateerde Gebreken, one row per defect code found
    "defect_lookup": "hx2c-gt7k",  # Gebreken, description of every defect code
    "vehicles": "m9d7-ebf2",       # Gekentekende voertuigen, one row per registered vehicle
    "fuel": "8ys7-d773",           # Gekentekende voertuigen brandstof, one row per vehicle and fuel
}

# Row filters applied at the API. We only drop what is clearly outside the project
# (download broadly, filter late). 'AL' is "APK Lichte voertuigen", the APK for
# light vehicles. Narrower choices are made later in code, where they can be undone.
INSPECTION_FILTER = "soort_erkenning_keuringsinstantie = 'AL'"
VEHICLE_FILTER = "voertuigsoort = 'Personenauto'"
# The fuel table has no vehicle-type field, so it is pulled whole and filtered in the join.
FUEL_FILTER = None
# Last report date included. Fixed, so that a later rerun asks for the same period.
PULL_END_DATE = "20261124"

# Request settings. RDW asks for considerate use, so requests are paced, and
# failed requests are repeated with a growing wait instead of hammering the server.
API_MAX_ROWS_PER_REQUEST = 50_000  # the busiest report date so far has 39,875 rows
VEHICLE_ROWS_PER_REQUEST = 25_000  # 98 columns per row, so smaller pages keep memory low
FUEL_ROWS_PER_REQUEST = 50_000
ROWS_PER_PART_FILE = 400_000       # vehicle and fuel rows per Parquet part file
API_PAUSE_SECONDS = 0.3
API_TIMEOUT_SECONDS = 180
API_MAX_TRIES = 7
API_PARALLEL_TABLES = 3            # at most three requests are open at the same time
API_USER_AGENT = "rdw-open-data-coursework/1.0"

OUTPUT_TABLES_DIR = PROJECT_DIR / "outputs" / "tables"
OUTPUT_FIGURES_DIR = PROJECT_DIR / "outputs" / "figures"

# Join settings (Section 1b).
# RDW's archive is complete from this report date. Older rows are remnants and get a flag.
ARCHIVE_COMPLETE_FROM = "2023-11-27"
# A report within this many days after a rejection of the same car counts as a re-test,
# not as a new periodic inspection. The gap table written by the join shows why.
RETEST_WINDOW_DAYS = 60
JOIN_CHUNKS = 48              # the wide join runs in plate ranges so it never fills memory
DUCKDB_MEMORY_LIMIT = "6GB"
DUCKDB_THREADS = 3

# Leakage rules. The vehicle table shows every car as it is TODAY, not as it was on the
# inspection date. Fields that an inspection sets, or that can change afterwards, would
# give the model information it could not have had when the car was booked in. They are
# left out of the joined table (they stay in data/raw). The reason is given per field.
VEHICLE_FIELDS_NOT_CARRIED = {
    "vervaldatum_apk": "outcome: the current APK expiry date is set by this and later inspections",
    "vervaldatum_apk_dt": "outcome: same field as a date",
    "datum_tenaamstelling": "today's snapshot: registration date of the current owner, changes when the car is sold",
    "datum_tenaamstelling_dt": "today's snapshot: same field as a date",
    "export_indicator": "today's snapshot: set when a car is exported, which happens after the inspection",
    "jaar_laatste_registratie_tellerstand": "updated at each inspection: year of the last odometer registration",
    "tellerstandoordeel": "updated at each inspection: current odometer judgement",
    "code_toelichting_tellerstandoordeel": "updated at each inspection: explanation of the odometer judgement",
    "wam_verzekerd": "today's snapshot: current insurance status",
    "tenaamstellen_mogelijk": "today's snapshot: whether the car can be transferred now",
    "openstaande_terugroepactie_indicator": "today's snapshot: recall open today, not on the inspection date",
    "wacht_op_keuren": "today's snapshot, and withheld by RDW in the open data",
    "taxi_indicator": "today's snapshot: current taxi registration",
    "registratie_datum_goedkeuring_afschrijvingsmoment_bpm": "can be updated after registration, mostly empty",
    "registratie_datum_goedkeuring_afschrijvingsmoment_bpm_dt": "same field as a date",
    "vervaldatum_tachograaf": "outcome of a tachograph inspection, empty for passenger cars",
    "vervaldatum_tachograaf_dt": "same field as a date",
    "datum_eerste_toelating_dt": "duplicate of datum_eerste_toelating",
    "datum_eerste_tenaamstelling_in_nederland_dt": "duplicate of datum_eerste_tenaamstelling_in_nederland",
    "voertuigsoort": "constant: only passenger cars are pulled",
    "api_gekentekende_voertuigen_assen": "web link, no information",
    "api_gekentekende_voertuigen_brandstof": "web link, no information",
    "api_gekentekende_voertuigen_carrosserie": "web link, no information",
    "api_gekentekende_voertuigen_carrosserie_specifiek": "web link, no information",
    "api_gekentekende_voertuigen_voertuigklasse": "web link, no information",
}


# =============================================================================
# 1. Data pull and join (Role 1)
# =============================================================================
# 1a. Raw layer. Five RDW tables are copied to data/raw as compressed Parquet with
# every column kept as text, exactly as the API sends it. Nothing is cleaned here.
# Types are set later, so that any cleaning choice can be redone without a new download.


def log(message):
    print(f"[{datetime.now():%H:%M:%S}] {message}", flush=True)


def new_session():
    """One HTTP session per table. An app token is optional: if RDW_APP_TOKEN is in
    the .env file it is sent along, which raises the request limit. It is never
    written to the code or to git."""
    load_dotenv(PROJECT_DIR / ".env")
    session = requests.Session()
    session.headers["User-Agent"] = API_USER_AGENT
    token = os.environ.get("RDW_APP_TOKEN")
    if token:
        session.headers["X-App-Token"] = token
    return session


def api_get_json(session, url, params=None):
    """GET one URL and return the parsed JSON.

    Throttling (HTTP 429), server errors, dropped connections and cut-off answers are
    normal in a pull of several thousand requests, so those are tried again after a
    wait that doubles each time. Any other HTTP error (for example a mistake in a
    query) stops the run at once, because repeating it would not help."""
    for attempt in range(1, API_MAX_TRIES + 1):
        try:
            response = session.get(url, params=params, timeout=API_TIMEOUT_SECONDS)
            if response.status_code == 200:
                payload = response.json()
                time.sleep(API_PAUSE_SECONDS)
                return payload
            if response.status_code not in (429, 500, 502, 503, 504):
                raise RuntimeError(
                    f"RDW API answered HTTP {response.status_code} for {response.url}: "
                    f"{response.text[:300]}"
                )
            problem = f"HTTP {response.status_code}"
        except (requests.ConnectionError, requests.Timeout,
                requests.exceptions.ChunkedEncodingError, ValueError) as error:
            problem = repr(error)[:200]
        wait_seconds = min(300, 10 * 2 ** (attempt - 1))
        log(f"request failed ({problem}), try {attempt} of {API_MAX_TRIES}, waiting {wait_seconds}s")
        time.sleep(wait_seconds)
    raise RuntimeError(f"RDW API kept failing for {url} with {params}")


def rdw_rows(session, dataset_id, soql):
    """Rows of one SoQL query as a list of dictionaries."""
    rows = api_get_json(session, RDW_ROWS_URL.format(dataset_id=dataset_id), soql)
    if not isinstance(rows, list):
        raise RuntimeError(f"Expected a list of rows from {dataset_id}, got: {str(rows)[:300]}")
    return rows


def rdw_count(session, dataset_id, where=None):
    """count(*) for a filter. Run before every pull, so that the number of rows we
    end up with can be checked against what the API says exists."""
    soql = {"$select": "count(*) AS row_count"}
    if where:
        soql["$where"] = where
    return int(rdw_rows(session, dataset_id, soql)[0]["row_count"])


def rdw_table_info(session, dataset_id):
    """Field names in the API's own order plus the time of RDW's last data refresh.
    Field names are read from the metadata and never typed by hand."""
    metadata = api_get_json(session, RDW_METADATA_URL.format(dataset_id=dataset_id))
    columns = [c["fieldName"] for c in metadata["columns"] if not c["fieldName"].startswith(":")]
    return columns, int(metadata["rowsUpdatedAt"])


def rows_to_text_table(rows, columns):
    """API rows become an Arrow table with one text column per API field.

    The API sends every value as text and leaves empty fields out of a row, so a
    missing key becomes a missing value. Keeping text avoids silent damage such as
    a defect code '005' turning into the number 5."""
    known = set(columns)
    for row in rows:
        unknown = [key for key in row if key not in known and not key.startswith(":")]
        if unknown:
            raise RuntimeError(f"The API sent fields that are not in the metadata: {unknown}")

    def as_text(value):
        if value is None or isinstance(value, str):
            return value
        return json.dumps(value, ensure_ascii=False)  # nested values, kept verbatim

    return pa.table(
        {column: pa.array([as_text(row.get(column)) for row in rows], type=pa.string())
         for column in columns}
    )


def text_schema(columns):
    return pa.schema([(column, pa.string()) for column in columns])


def write_parquet_atomically(tables, columns, path):
    """Write under a temporary name and rename when complete. A file that carries its
    final name is therefore always a whole file, even if the run was interrupted."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with pq.ParquetWriter(temporary, text_schema(columns), compression="zstd") as writer:
        for table in tables:
            writer.write_table(table)
    os.replace(temporary, path)


def write_json_atomically(payload, path):
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(payload, indent=1))
    os.replace(temporary, path)


def folder_summary(folder):
    files = sorted(folder.glob("*.parquet"))
    return {
        "files": len(files),
        "megabytes": round(sum(f.stat().st_size for f in files) / 1e6, 1),
        "rows_on_disk": sum(pq.read_metadata(f).num_rows for f in files),
    }


def fetch_one_report_date(session, dataset_id, report_date, expected_rows):
    """All rows of one report date. The number received must equal the count(*) taken
    before the pull, otherwise the day is fetched again and finally the run stops.
    That is the guard against a silently cut-off answer."""
    where = f"{INSPECTION_FILTER} AND meld_datum_door_keuringsinstantie = {report_date}"
    for _ in range(3):
        if expected_rows < API_MAX_ROWS_PER_REQUEST:
            rows = rdw_rows(session, dataset_id, {"$where": where, "$limit": API_MAX_ROWS_PER_REQUEST})
        else:
            # Not needed so far, but a busier day must be paged, never cut off.
            rows, offset = [], 0
            while True:
                page = rdw_rows(session, dataset_id, {
                    "$where": where, "$order": ":id",
                    "$limit": API_MAX_ROWS_PER_REQUEST, "$offset": offset,
                })
                rows.extend(page)
                if len(page) < API_MAX_ROWS_PER_REQUEST:
                    break
                offset += API_MAX_ROWS_PER_REQUEST
        if len(rows) == expected_rows:
            return rows
        log(f"{dataset_id} {report_date}: received {len(rows)} rows, expected {expected_rows}, fetching again")
        time.sleep(5)
    raise RuntimeError(
        f"{dataset_id} {report_date}: row count keeps differing from count(*). "
        "RDW may have refreshed the data during the pull. Start the pull again."
    )


def pull_reports_by_date(table_name, raw_dir, only_dates=None):
    """Inspection reports or defect rows of APK light vehicles, one request per report
    date and one Parquet file per month.

    Why per date: the two tables share the report date, a date is small enough for one
    request, and count(*) per date gives an exact check. A month file that already
    exists and still has the right number of rows is kept, so a stopped run resumes."""
    session = new_session()
    dataset_id = RDW_DATASETS[table_name]
    folder = raw_dir / table_name
    started = time.time()
    columns, refreshed_before = rdw_table_info(session, dataset_id)
    where = f"{INSPECTION_FILTER} AND meld_datum_door_keuringsinstantie <= {PULL_END_DATE}"
    # count(*) per report date, before any row is pulled. $limit is set on purpose:
    # without it the API returns only the first 1,000 groups.
    count_query = {
        "$select": "meld_datum_door_keuringsinstantie AS report_date, count(*) AS row_count",
        "$where": where,
        "$group": "meld_datum_door_keuringsinstantie",
        "$order": "meld_datum_door_keuringsinstantie",
        "$limit": 50_000,
    }
    expected = {r["report_date"]: int(r["row_count"]) for r in rdw_rows(session, dataset_id, count_query)}
    if only_dates is not None:
        expected = {d: n for d, n in expected.items() if d in only_dates}
    expected_total = sum(expected.values())
    log(f"{table_name}: {expected_total:,} rows on {len(expected):,} report dates to pull")

    for month in sorted({d[:6] for d in expected}):
        path = folder / f"{table_name}_{month[:4]}-{month[4:]}.parquet"
        dates = sorted(d for d in expected if d[:6] == month)
        month_rows = sum(expected[d] for d in dates)
        if path.exists() and pq.read_metadata(path).num_rows == month_rows:
            continue  # finished in an earlier run and still equal to the API count
        tables = (
            rows_to_text_table(fetch_one_report_date(session, dataset_id, d, expected[d]), columns)
            for d in dates
        )
        write_parquet_atomically(tables, columns, path)
        log(f"{table_name}: {month[:4]}-{month[4:]} saved, {month_rows:,} rows, "
            f"{(time.time() - started) / 60:.1f} min so far")

    _, refreshed_after = rdw_table_info(session, dataset_id)
    on_disk = folder_summary(folder)
    if only_dates is None and on_disk["rows_on_disk"] != expected_total:
        raise RuntimeError(f"{table_name}: {on_disk['rows_on_disk']:,} rows on disk, API count was {expected_total:,}")
    if refreshed_after != refreshed_before:
        raise RuntimeError(f"{table_name}: RDW refreshed this table during the pull. Run the pull again.")
    return {
        "table": table_name, "dataset_id": dataset_id, "api_filter": where,
        "count_query": count_query,
        "row_query": {"$where": f"{INSPECTION_FILTER} AND meld_datum_door_keuringsinstantie = <YYYYMMDD>",
                      "$limit": API_MAX_ROWS_PER_REQUEST},
        "rows_expected_from_count": expected_total, "report_dates": len(expected),
        "rdw_refreshed_at_utc": datetime.fromtimestamp(refreshed_before, timezone.utc).isoformat(),
        "minutes": round((time.time() - started) / 60, 1), **on_disk,
    }


def pull_in_plate_order(table_name, base_filter, order_by, rows_per_request, raw_dir, max_requests=None):
    """Vehicle or fuel table, walked in licence-plate order ("give me the next rows
    after plate X").

    Why not $offset paging: the API gets slow deep into a table (a page at row 3
    million took 38 seconds in our test), and offsets shift if rows change. Asking for
    plates after the last one seen stays fast and cannot skip or repeat a vehicle.
    A full page may end in the middle of a plate that has several fuel rows, so the
    last plate of a full page is dropped and fetched again with the next request."""
    session = new_session()
    dataset_id = RDW_DATASETS[table_name]
    folder = raw_dir / table_name
    folder.mkdir(parents=True, exist_ok=True)
    progress_path = folder / "_progress.json"
    started = time.time()
    columns, refreshed_before = rdw_table_info(session, dataset_id)
    expected_total = rdw_count(session, dataset_id, base_filter)

    progress = {"refreshed_at": refreshed_before, "last_plate": None, "rows": 0, "parts": 0, "complete": False}
    if progress_path.exists():
        saved = json.loads(progress_path.read_text())
        if saved["refreshed_at"] == refreshed_before:
            progress = saved  # same RDW snapshot, so continue where the last run stopped
        else:
            log(f"{table_name}: RDW refreshed the table since the last run, starting this table again")
            shutil.rmtree(folder)
            folder.mkdir(parents=True)
    if progress["complete"] and progress["rows"] == expected_total:
        log(f"{table_name}: already complete, {expected_total:,} rows")
    else:
        log(f"{table_name}: {expected_total:,} rows to pull, {progress['rows']:,} already on disk")

    def rows_up_to(plate):
        clause = f"kenteken <= '{plate}'"
        return rdw_count(session, dataset_id, f"{base_filter} AND {clause}" if base_filter else clause)

    last_plate, total_rows, parts = progress["last_plate"], progress["rows"], progress["parts"]
    buffered_tables, buffered_rows, requests_made = [], 0, 0
    finished = progress["complete"] and progress["rows"] == expected_total
    while not finished:
        clauses = [c for c in (base_filter, f"kenteken > '{last_plate}'" if last_plate else None) if c]
        soql = {"$order": order_by, "$limit": rows_per_request}
        if clauses:
            soql["$where"] = " AND ".join(clauses)
        rows = rdw_rows(session, dataset_id, soql)
        requests_made += 1
        full_page = len(rows) == rows_per_request
        if full_page:
            final_plate = rows[-1]["kenteken"]
            rows = [row for row in rows if row["kenteken"] != final_plate]
            if not rows:
                raise RuntimeError(f"{table_name}: one plate fills a whole page, raise the page size")
        if rows:
            plates = [row["kenteken"] for row in rows]
            # The walk is only valid if the API sorts plates the way Python compares them.
            if plates != sorted(plates) or (last_plate and plates[0] <= last_plate):
                raise RuntimeError(f"{table_name}: plates are not in increasing order after {last_plate}")
            if not re.fullmatch(r"[0-9A-Z]{1,10}", plates[-1]):
                raise RuntimeError(f"{table_name}: unexpected plate format {plates[-1]!r}")
            last_plate = plates[-1]
            buffered_tables.append(rows_to_text_table(rows, columns))
            buffered_rows += len(rows)
            total_rows += len(rows)
        finished = not full_page
        stop_early = max_requests is not None and requests_made >= max_requests
        if buffered_rows and (buffered_rows >= ROWS_PER_PART_FILE or finished or stop_early):
            parts += 1
            write_parquet_atomically(buffered_tables, columns, folder / f"{table_name}_part-{parts:04d}.parquet")
            buffered_tables, buffered_rows = [], 0
            write_json_atomically({"refreshed_at": refreshed_before, "last_plate": last_plate,
                                   "rows": total_rows, "parts": parts, "complete": finished}, progress_path)
            log(f"{table_name}: part {parts} saved, {total_rows:,} of {expected_total:,} rows, "
                f"{(time.time() - started) / 60:.1f} min so far")
            # Check along the way: rows pulled so far must equal count(*) up to this plate.
            if parts % 8 == 0 or stop_early:
                api_rows = rows_up_to(last_plate)
                if api_rows != total_rows:
                    raise RuntimeError(f"{table_name}: {total_rows:,} rows pulled up to plate {last_plate}, "
                                       f"API counts {api_rows:,}")
        if stop_early:
            break

    _, refreshed_after = rdw_table_info(session, dataset_id)
    on_disk = folder_summary(folder)
    if finished and (total_rows != expected_total or on_disk["rows_on_disk"] != expected_total):
        raise RuntimeError(f"{table_name}: pulled {total_rows:,} rows, {on_disk['rows_on_disk']:,} on disk, "
                           f"API count was {expected_total:,}")
    if refreshed_after != refreshed_before:
        raise RuntimeError(f"{table_name}: RDW refreshed this table during the pull. Run the pull again.")
    return {
        "table": table_name, "dataset_id": dataset_id, "api_filter": base_filter or "(none, whole table)",
        "count_query": {"$select": "count(*) AS row_count", "$where": base_filter or ""},
        "row_query": {"$where": " AND ".join(c for c in (base_filter, "kenteken > '<last plate>'") if c),
                      "$order": order_by, "$limit": rows_per_request},
        "rows_expected_from_count": expected_total, "complete": finished,
        "rdw_refreshed_at_utc": datetime.fromtimestamp(refreshed_before, timezone.utc).isoformat(),
        "minutes": round((time.time() - started) / 60, 1), **on_disk,
    }


def pull_defect_lookup(raw_dir):
    """The small lookup table with the description of every defect code."""
    session = new_session()
    dataset_id = RDW_DATASETS["defect_lookup"]
    started = time.time()
    columns, refreshed = rdw_table_info(session, dataset_id)
    expected_total = rdw_count(session, dataset_id)
    row_query = {"$order": "gebrek_identificatie", "$limit": API_MAX_ROWS_PER_REQUEST}
    rows = rdw_rows(session, dataset_id, row_query)
    if len(rows) != expected_total:
        raise RuntimeError(f"defect_lookup: received {len(rows)} rows, API count was {expected_total}")
    folder = raw_dir / "defect_lookup"
    write_parquet_atomically([rows_to_text_table(rows, columns)], columns, folder / "defect_lookup.parquet")
    log(f"defect_lookup: saved, {expected_total:,} rows")
    return {
        "table": "defect_lookup", "dataset_id": dataset_id, "api_filter": "(none, whole table)",
        "count_query": {"$select": "count(*) AS row_count"}, "row_query": row_query,
        "rows_expected_from_count": expected_total,
        "rdw_refreshed_at_utc": datetime.fromtimestamp(refreshed, timezone.utc).isoformat(),
        "minutes": round((time.time() - started) / 60, 1), **folder_summary(folder),
    }


def write_data_version(manifest):
    """data/DATA_VERSION.md states exactly which data this is: when it was pulled, the
    API queries, the filters and the row counts. Teammates and graders can check that
    they hold the same version. The file has no data in it, so it goes into git."""
    lines = [
        "# DATA_VERSION",
        "",
        "Written by `part_b_analysis.py`. Do not edit by hand.",
        "",
        f"- Pull started (UTC): {manifest['pull_started_utc']}",
        f"- Pull finished (UTC): {manifest['pull_finished_utc']}",
        f"- Last report date included: {PULL_END_DATE}",
        "- Source: RDW open data, https://opendata.rdw.nl, licence CC0",
        "- Every column of every table is stored as text, exactly as the API sends it.",
        "- RDW refreshes these tables every morning and removes reports of vehicles that",
        "  left the register, so a fresh pull will not match exactly. The files shared in",
        "  the group OneDrive are the single source of truth.",
        "",
        "## Raw layer (`data/raw/`)",
        "",
        "| Table | RDW dataset | Filter at the API | Rows by count(*) before the pull | Rows on disk | Files | MB | RDW refresh (UTC) |",
        "|---|---|---|---:|---:|---:|---:|---|",
    ]
    for t in manifest["tables"]:
        lines.append(
            f"| {t['table']} | {t['dataset_id']} | `{t['api_filter']}` | {t['rows_expected_from_count']:,} "
            f"| {t['rows_on_disk']:,} | {t['files']} | {t['megabytes']} | {t['rdw_refreshed_at_utc']} |"
        )
    lines += ["", "## Exact API queries", "",
              "Base URL `https://opendata.rdw.nl/resource/<dataset id>.json`. Parameters as sent:", ""]
    for t in manifest["tables"]:
        lines += [f"**{t['table']}** (`{t['dataset_id']}`)", "",
                  f"- count before the pull: `{json.dumps(t['count_query'])}`",
                  f"- rows: `{json.dumps(t['row_query'])}`", ""]
    (DATA_DIR / "DATA_VERSION.md").write_text("\n".join(lines) + "\n")


def pull_raw_layer(raw_dir=RAW_DIR, smoke_test=False):
    """Download the five tables. Three tables are pulled at the same time to shorten
    the wait, which means at most three open requests, well within polite use."""
    pull_started = datetime.now(timezone.utc)
    if smoke_test:
        # Two report dates (a remnant from 2022 and the busiest day) and a few small
        # pages of the plate-ordered tables: enough to exercise every code path.
        dates = {"20220823", "20260603"}
        jobs = [
            lambda: pull_reports_by_date("inspections", raw_dir, only_dates=dates),
            lambda: pull_reports_by_date("defects", raw_dir, only_dates=dates),
            lambda: pull_in_plate_order("vehicles", VEHICLE_FILTER, "kenteken", 1_500, raw_dir, max_requests=3),
            lambda: pull_in_plate_order("fuel", FUEL_FILTER, "kenteken, brandstof_volgnummer", 1_500, raw_dir, max_requests=3),
            lambda: pull_defect_lookup(raw_dir),
        ]
    else:
        jobs = [
            lambda: pull_reports_by_date("inspections", raw_dir),
            lambda: pull_reports_by_date("defects", raw_dir),
            lambda: pull_in_plate_order("vehicles", VEHICLE_FILTER, "kenteken", VEHICLE_ROWS_PER_REQUEST, raw_dir),
            lambda: pull_in_plate_order("fuel", FUEL_FILTER, "kenteken, brandstof_volgnummer", FUEL_ROWS_PER_REQUEST, raw_dir),
            lambda: pull_defect_lookup(raw_dir),
        ]
    with ThreadPoolExecutor(max_workers=API_PARALLEL_TABLES) as pool:
        futures = [pool.submit(job) for job in jobs]
        tables = [future.result() for future in futures]  # an error in any table stops the run here
    manifest = {
        "pull_started_utc": pull_started.isoformat(timespec="seconds"),
        "pull_finished_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "pull_end_date": PULL_END_DATE, "smoke_test": smoke_test, "tables": tables,
    }
    write_json_atomically(manifest, raw_dir / "_pull_manifest.json")
    if not smoke_test:
        write_data_version(manifest)
    log("RAW LAYER COMPLETE" if not smoke_test else "SMOKE TEST COMPLETE")
    for t in tables:
        log(f"  {t['table']:<14} {t['rows_on_disk']:>12,} rows  {t['files']:>4} files  {t['megabytes']:>8} MB  {t['minutes']} min")
    return manifest


# 1b. Join. One row per APK light inspection report of a passenger car, with the
# defect counts of that report (the target), the car's fixed characteristics and its
# fuel data. DuckDB does the work on disk, so the full tables never sit in memory.


def sql_path(path):
    return "'" + str(path).replace("'", "''") + "'"


def build_joined_table(raw_dir=RAW_DIR, processed_dir=PROCESSED_DIR, tables_dir=OUTPUT_TABLES_DIR):
    started = time.time()
    processed_dir.mkdir(parents=True, exist_ok=True)
    tables_dir.mkdir(parents=True, exist_ok=True)
    work_dir = processed_dir / "_join_work"  # scratch space for DuckDB, removed at the end
    shutil.rmtree(work_dir, ignore_errors=True)
    work_dir.mkdir()
    con = duckdb.connect(str(work_dir / "work.duckdb"))
    con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
    con.execute(f"SET threads = {DUCKDB_THREADS}")
    con.execute(f"SET temp_directory = {sql_path(work_dir / 'tmp')}")
    con.execute("SET preserve_insertion_order = false")  # lets DuckDB use less memory

    def raw(table):
        return f"read_parquet({sql_path(raw_dir / table / '*.parquet')})"

    def fields_of(table):
        return [row[0] for row in con.execute(f"DESCRIBE SELECT * FROM {raw(table)}").fetchall()]

    def one(sql):
        return con.execute(sql).fetchall()[0][0]

    # --- Vehicles: one row per plate is required, otherwise the join would multiply rows.
    vehicle_fields = fields_of("vehicles")
    unknown = set(VEHICLE_FIELDS_NOT_CARRIED) - set(vehicle_fields)
    if unknown:
        raise RuntimeError(f"VEHICLE_FIELDS_NOT_CARRIED names fields that do not exist: {sorted(unknown)}")
    vehicle_rows, vehicle_plates = con.execute(
        f"SELECT count(*), count(DISTINCT kenteken) FROM {raw('vehicles')}").fetchall()[0]
    if vehicle_rows != vehicle_plates:
        raise RuntimeError(f"vehicles: {vehicle_rows:,} rows but {vehicle_plates:,} plates, expected one row per plate")
    carried_vehicle_fields = [f for f in vehicle_fields if f not in VEHICLE_FIELDS_NOT_CARRIED and f != "kenteken"]
    con.execute(f"CREATE TABLE car_plates AS SELECT kenteken FROM {raw('vehicles')}")
    log(f"join: {vehicle_plates:,} passenger cars, {len(carried_vehicle_fields)} vehicle fields carried, "
        f"{len(VEHICLE_FIELDS_NOT_CARRIED)} left out")

    # --- Fuel: a car can have up to three fuel rows (hybrids, LPG). They are folded into
    # one row per car, so the join cannot multiply inspections. Each fuel field takes the
    # value of the car's first fuel row that has one, and fuel_types lists all fuels of
    # the car in alphabetical order, for example 'Benzine+Elektriciteit'.
    fuel_fields = [f for f in fields_of("fuel") if f not in ("kenteken", "brandstof_volgnummer")]
    clash = set(fuel_fields) & set(carried_vehicle_fields)
    if clash:
        raise RuntimeError(f"fuel and vehicle tables share field names: {sorted(clash)}")
    fuel_picks = ",\n".join(
        f"arg_min({f}, CAST(brandstof_volgnummer AS INTEGER)) FILTER (WHERE {f} IS NOT NULL) AS {f}"
        for f in fuel_fields)
    con.execute(f"""
        CREATE TABLE fuel_per_car AS
        SELECT kenteken,
               count(*) AS fuel_rows,
               string_agg(brandstof_omschrijving, '+' ORDER BY brandstof_omschrijving) AS fuel_types,
               {fuel_picks}
        FROM {raw('fuel')}
        WHERE kenteken IN (SELECT kenteken FROM car_plates)
        GROUP BY kenteken
        ORDER BY kenteken""")
    log(f"join: fuel folded to {one('SELECT count(*) FROM fuel_per_car'):,} cars, {(time.time() - started) / 60:.1f} min")

    # --- Defects: counted per inspection report and per code family. The families follow
    # the code itself: AC = advisory (wear close to the limit), RA = repair advice
    # (warning lights, leaks), OP = remark (not a defect). Every other code is a reject
    # point, which must be repaired before the car can pass.
    # Report date and time are compared as numbers (20261119 and 949), the way RDW
    # stores them, so a different way of writing the time can never break the match.
    con.execute(f"""
        CREATE TABLE defect_counts AS
        SELECT kenteken,
               CAST(meld_datum_door_keuringsinstantie AS INTEGER) AS report_day,
               CAST(meld_tijd_door_keuringsinstantie AS INTEGER) AS report_minute,
               count(*)::INTEGER AS defect_rows,
               sum(items)::INTEGER AS defect_items,
               (count(*) FILTER (WHERE family = 'reject'))::INTEGER AS reject_codes,
               coalesce(sum(items) FILTER (WHERE family = 'reject'), 0)::INTEGER AS reject_items,
               (count(*) FILTER (WHERE family = 'reject' AND gebrek_identificatie <> '210'))::INTEGER
                   AS reject_codes_excl_210,
               (count(*) FILTER (WHERE family = 'repair_advice'))::INTEGER AS repair_advice_codes,
               (count(*) FILTER (WHERE family = 'advisory'))::INTEGER AS advisory_codes,
               (count(*) FILTER (WHERE family = 'remark'))::INTEGER AS remark_codes
        FROM (SELECT *,
                     CAST(aantal_gebreken_geconstateerd AS INTEGER) AS items,
                     CASE WHEN gebrek_identificatie LIKE 'AC%' THEN 'advisory'
                          WHEN gebrek_identificatie LIKE 'RA%' THEN 'repair_advice'
                          WHEN gebrek_identificatie LIKE 'OP%' THEN 'remark'
                          ELSE 'reject' END AS family
              FROM {raw('defects')})
        GROUP BY ALL""")

    # --- Inspection reports of passenger cars: the key fields and the outcome field.
    report_keys = f"""SELECT kenteken,
                             CAST(meld_datum_door_keuringsinstantie AS INTEGER) AS report_day,
                             CAST(meld_tijd_door_keuringsinstantie AS INTEGER) AS report_minute,
                             vervaldatum_keuring
                      FROM {raw('inspections')}"""
    con.execute(f"CREATE TABLE reports AS SELECT * FROM ({report_keys}) WHERE kenteken IN (SELECT kenteken FROM car_plates)")
    raw_reports = one(f"SELECT count(*) FROM {raw('inspections')}")
    car_reports = one("SELECT count(*) FROM reports")
    matched_defect_keys = one(f"""
        SELECT count(*) FROM (
            SELECT DISTINCT kenteken, report_day, report_minute FROM ({report_keys}) i
            WHERE EXISTS (SELECT 1 FROM defect_counts d
                          WHERE d.kenteken = i.kenteken AND d.report_day = i.report_day
                            AND d.report_minute = i.report_minute))""")
    orphan_defect_keys = one("SELECT count(*) FROM defect_counts") - matched_defect_keys
    log(f"join: {car_reports:,} of {raw_reports:,} reports belong to a passenger car, "
        f"{orphan_defect_keys:,} defect keys have no inspection report, {(time.time() - started) / 60:.1f} min")

    # --- From here the work runs in plate ranges of equal size, so memory use stays small
    # however large the tables are. A car's reports always fall in the same range.
    upper_bounds = [row[0] for row in con.execute(f"""
        SELECT max(kenteken) FROM (
            SELECT kenteken, ntile({JOIN_CHUNKS}) OVER (ORDER BY kenteken) AS chunk
            FROM (SELECT DISTINCT kenteken FROM reports))
        GROUP BY chunk ORDER BY 1""").fetchall()]
    for bound in upper_bounds:
        if not re.fullmatch(r"[0-9A-Z]+", bound):
            raise RuntimeError(f"join: unexpected plate {bound!r}")
    plate_ranges = list(zip([""] + upper_bounds[:-1], upper_bounds))

    def in_range(alias, lower, upper):
        return f"{alias}.kenteken > '{lower}' AND {alias}.kenteken <= '{upper}'"

    # --- Each report gets its defect counts, the target variants and its position in the
    # car's own history. Nothing is deleted here: doubtful rows get a flag, and the
    # modelling stage decides what to keep.
    for number, (lower, upper) in enumerate(plate_ranges):
        select = f"""
            WITH joined AS (
                SELECT r.kenteken, r.report_day, r.report_minute,
                       try_strptime(CAST(r.report_day AS VARCHAR), '%Y%m%d')::DATE AS report_date,
                       lpad(CAST(r.report_minute AS VARCHAR), 4, '0') AS report_time,
                       coalesce(r.vervaldatum_keuring = '0', FALSE) AS is_rejected,
                       try_strptime(nullif(r.vervaldatum_keuring, '0'), '%Y%m%d')::DATE AS apk_valid_until,
                       coalesce(d.defect_rows, 0) AS defect_rows,
                       coalesce(d.defect_items, 0) AS defect_items,
                       coalesce(d.reject_codes, 0) AS reject_codes,
                       coalesce(d.reject_items, 0) AS reject_items,
                       coalesce(d.reject_codes_excl_210, 0) AS reject_codes_excl_210,
                       coalesce(d.repair_advice_codes, 0) AS repair_advice_codes,
                       coalesce(d.advisory_codes, 0) AS advisory_codes,
                       coalesce(d.remark_codes, 0) AS remark_codes
                FROM reports r
                LEFT JOIN (SELECT * FROM defect_counts d WHERE {in_range('d', lower, upper)}) d
                       ON d.kenteken = r.kenteken AND d.report_day = r.report_day
                      AND d.report_minute = r.report_minute
                WHERE {in_range('r', lower, upper)}
            ), sequenced AS (
                SELECT * EXCLUDE (report_day, report_minute),
                       (defect_rows > 0)::TINYINT AS has_any_record,
                       (reject_codes + repair_advice_codes + advisory_codes > 0)::TINYINT AS has_defect_or_advice,
                       (reject_codes + repair_advice_codes > 0)::TINYINT AS has_reject_or_repair_advice,
                       (reject_codes > 0)::TINYINT AS has_reject_point,
                       (reject_codes_excl_210 > 0)::TINYINT AS has_reject_point_excl_210,
                       row_number() OVER car AS inspection_number,
                       date_diff('day', lag(report_date) OVER car, report_date) AS days_since_previous_inspection,
                       lag(is_rejected) OVER car AS previous_inspection_rejected,
                       lag(reject_codes > 0) OVER car AS previous_inspection_had_reject_point,
                       lag(repair_advice_codes + advisory_codes > 0) OVER car AS previous_inspection_had_advice,
                       coalesce((lag(report_day) OVER car = report_day AND lag(report_minute) OVER car = report_minute)
                             OR (lead(report_day) OVER car = report_day AND lead(report_minute) OVER car = report_minute),
                                FALSE) AS has_duplicate_key,
                       (lag(report_day) OVER car) IS DISTINCT FROM report_day AS is_first_report_of_day,
                       (lag(report_day) OVER car // 10000) IS DISTINCT FROM (report_day // 10000)
                           AS is_first_report_in_calendar_year,
                       report_date < DATE '{ARCHIVE_COMPLETE_FROM}' AS is_archive_remnant
                FROM joined
                WINDOW car AS (PARTITION BY kenteken ORDER BY report_day, report_minute)
            )
            SELECT *,
                   coalesce(previous_inspection_rejected AND days_since_previous_inspection <= {RETEST_WINDOW_DAYS},
                            FALSE) AS is_retest_after_rejection
            FROM sequenced
            ORDER BY kenteken, report_date, report_time"""
        con.execute(("CREATE TABLE inspection_rows AS " if number == 0 else "INSERT INTO inspection_rows ") + select)
        if (number + 1) % 4 == 0 or number + 1 == len(plate_ranges):
            log(f"join: history {number + 1}/{len(plate_ranges)} plate ranges")
    if one("SELECT count(*) FROM inspection_rows") != car_reports:
        raise RuntimeError("join: the plate ranges did not cover every report")
    log(f"join: report history and targets ready, {(time.time() - started) / 60:.1f} min")

    # --- The wide join, written in plate order into one Parquet file. Plate order keeps
    # the rows of one car together, which compresses the repeated car fields very well.
    vehicle_select = ", ".join(f"v.{f}" for f in carried_vehicle_fields)
    fuel_select = ", ".join(f"f.{f}" for f in ["fuel_rows", "fuel_types"] + fuel_fields)
    carried_sql = ", ".join(carried_vehicle_fields)
    out_path = processed_dir / "inspections_joined.parquet"
    temporary = out_path.with_name(out_path.name + ".tmp")
    writer, rows_written = None, 0
    for number, (lower, upper) in enumerate(plate_ranges):
        chunk = con.sql(f"""
            SELECT r.*,
                   date_diff('day', try_strptime(v.datum_eerste_toelating, '%Y%m%d')::DATE, r.report_date) / 365.25
                       AS vehicle_age_years,
                   {vehicle_select},
                   {fuel_select}
            FROM inspection_rows r
            JOIN (SELECT kenteken, {carried_sql} FROM {raw('vehicles')} v
                  WHERE {in_range('v', lower, upper)}) v ON v.kenteken = r.kenteken
            LEFT JOIN (SELECT * FROM fuel_per_car f WHERE {in_range('f', lower, upper)}) f
                   ON f.kenteken = r.kenteken
            WHERE {in_range('r', lower, upper)}
            ORDER BY r.kenteken, r.report_date, r.report_time""").to_arrow_table()
        if writer is None:
            writer = pq.ParquetWriter(temporary, chunk.schema, compression="zstd")
        writer.write_table(chunk, row_group_size=200_000)
        rows_written += chunk.num_rows
        if (number + 1) % 2 == 0 or number + 1 == len(plate_ranges):
            log(f"join: writing {number + 1}/{len(plate_ranges)} plate ranges, {rows_written:,} rows")
    writer.close()
    if rows_written != car_reports:
        raise RuntimeError(f"join: wrote {rows_written:,} rows, expected {car_reports:,}")
    os.replace(temporary, out_path)
    log(f"join: {out_path.name} written, {rows_written:,} rows, {len(pq.read_schema(out_path).names)} columns, "
        f"{out_path.stat().st_size / 1e9:.2f} GB, {(time.time() - started) / 60:.1f} min")

    # --- Data funnel: how many rows each filter would leave. The filters are flags in
    # the file, so the modelling stage can choose differently.
    steps = [
        ("APK light inspection reports in the raw layer", "raw", None),
        ("for a passenger car in the vehicle register", "all", "TRUE"),
        (f"in the complete archive (report date from {ARCHIVE_COMPLETE_FROM})", "all", "NOT is_archive_remnant"),
        ("without a duplicated report key", "all", "NOT is_archive_remnant AND NOT has_duplicate_key"),
        ("first report of the car on that day", "all",
         "NOT is_archive_remnant AND NOT has_duplicate_key AND is_first_report_of_day"),
        (f"not a re-test within {RETEST_WINDOW_DAYS} days after a rejection", "all",
         "NOT is_archive_remnant AND NOT has_duplicate_key AND is_first_report_of_day AND NOT is_retest_after_rejection"),
    ]
    funnel, previous = [], None
    for label, source, condition in steps:
        rows = raw_reports if source == "raw" else one(f"SELECT count(*) FROM inspection_rows WHERE {condition}")
        funnel.append({"step": label, "rows": rows, "removed": None if previous is None else previous - rows})
        previous = rows
    default_filter = steps[-1][2]
    calendar_year_rows = one(f"SELECT count(*) FROM inspection_rows WHERE {default_filter} AND is_first_report_in_calendar_year")
    funnel.append({"step": "alternative last step: first report of the car in the calendar year",
                   "rows": calendar_year_rows, "removed": funnel[-2]["rows"] - calendar_year_rows})
    funnel_frame = con.sql("SELECT * FROM (VALUES " + ", ".join(
        f"({i}, '{r['step']}', {r['rows']}, {r['removed'] if r['removed'] is not None else 'NULL'})"
        for i, r in enumerate(funnel, 1)) + ") AS t(step_number, step, rows_left, rows_removed)").df()
    funnel_frame.to_csv(tables_dir / "data_funnel.csv", index=False)

    # --- Class balance of every target variant on the default filter, overall and per year.
    targets = ["has_any_record", "has_defect_or_advice", "has_reject_or_repair_advice",
               "has_reject_point", "has_reject_point_excl_210", "is_rejected"]
    shares = ", ".join(f"round(100.0 * avg({t}::INTEGER), 2) AS pct_{t}" for t in targets)
    balance_frame = con.sql(f"""
        SELECT 'all years' AS report_year, count(*) AS inspections, {shares}
        FROM inspection_rows WHERE {default_filter}
        UNION ALL
        SELECT CAST(year(report_date) AS VARCHAR), count(*), {shares}
        FROM inspection_rows WHERE {default_filter} GROUP BY year(report_date)
        ORDER BY 1""").df()
    balance_frame.to_csv(tables_dir / "class_balance.csv", index=False)

    # --- Gaps between consecutive reports of the same car. This is the evidence for the
    # re-test rule: after a rejection the next report comes within days, otherwise after
    # about one or two years.
    gaps_frame = con.sql("""
        SELECT CASE WHEN previous_inspection_rejected THEN 'previous report was a rejection'
                    ELSE 'previous report was a pass' END AS previous_report,
               CASE WHEN days_since_previous_inspection = 0 THEN '0 same day'
                    WHEN days_since_previous_inspection <= 7 THEN '1 to 7 days'
                    WHEN days_since_previous_inspection <= 30 THEN '8 to 30 days'
                    WHEN days_since_previous_inspection <= 60 THEN '31 to 60 days'
                    WHEN days_since_previous_inspection <= 180 THEN '61 to 180 days'
                    WHEN days_since_previous_inspection <= 300 THEN '181 to 300 days'
                    WHEN days_since_previous_inspection <= 430 THEN '301 to 430 days (about a year)'
                    ELSE 'over 430 days' END AS days_since_previous_report,
               count(*) AS reports,
               round(100.0 * avg(is_rejected::INTEGER), 2) AS pct_rejected,
               round(100.0 * avg(has_reject_point), 2) AS pct_has_reject_point
        FROM inspection_rows
        WHERE NOT is_archive_remnant AND days_since_previous_inspection IS NOT NULL
        GROUP BY ALL
        ORDER BY 1, min(days_since_previous_inspection)""").df()
    gaps_frame.to_csv(tables_dir / "inspection_gaps.csv", index=False)

    con.close()
    shutil.rmtree(work_dir, ignore_errors=True)
    log(f"join: done in {(time.time() - started) / 60:.1f} min")
    return {"funnel": funnel_frame, "class_balance": balance_frame, "gaps": gaps_frame,
            "orphan_defect_keys": orphan_defect_keys, "rows": rows_written}


# =============================================================================
# 2. Cleaning and missing values (Role 1)
# =============================================================================


# =============================================================================
# 3. Descriptive analysis (Role 1)
# =============================================================================


# =============================================================================
# 4. Predictive models, at least 3 (Role 2)
# =============================================================================


# =============================================================================
# 5. Evaluation and final model choice (Role 2)
# =============================================================================


def main():
    parser = argparse.ArgumentParser(description="BDMA Group 12, Part B analysis")
    parser.add_argument("--pull", action="store_true", help="download the raw data from the RDW API")
    parser.add_argument("--smoke-test", action="store_true", help="tiny test download into data/raw_smoke_test")
    parser.add_argument("--join", action="store_true", help="rebuild the joined table from data/raw")
    arguments = parser.parse_args()
    if arguments.smoke_test:
        pull_raw_layer(raw_dir=DATA_DIR / "raw_smoke_test", smoke_test=True)
        return
    if REBUILD_FROM_API or arguments.pull:
        pull_raw_layer()
    if not (RAW_DIR / "_pull_manifest.json").exists():
        log("No raw data on disk yet. Run with --pull, or copy the shared data into data/ (see README).")
        return
    if REBUILD_FROM_API or REBUILD_CLEANING or arguments.pull or arguments.join:
        result = build_joined_table()
        for name in ("funnel", "class_balance", "gaps"):
            print(f"\n{name}\n{result[name].to_string(index=False)}")


if __name__ == "__main__":
    main()
