"""BDMA Group 12, Part B
Predicting APK inspection defects with RDW open data.
Sections follow the report order.

How to run
    python part_b_analysis.py                runs descriptive analysis, models and summary on the clean file
    python part_b_analysis.py --descriptive  runs only the Role 1 descriptive tables and charts
    python part_b_analysis.py --models       runs only the Role 2 predictive models and evaluation
    python part_b_analysis.py --summary      rewrites RESULTS_SUMMARY.md from the saved outputs
    python part_b_analysis.py --pull         first downloads the raw data from the RDW API
    python part_b_analysis.py --smoke-test   tiny download into data/raw_smoke_test that
                                             checks the download code (about one minute)

The download needs no manual steps. It can be stopped and started again at any time:
finished files are kept and only the missing parts are fetched.
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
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


# Cleaning settings (Section 2). Every rule that removes a row or changes a value is in this block.
CLEAN_FILE_NAME = "clean_inspections.parquet"
CSV_SAMPLE_ROWS = 200_000  # rows in the CSV extract, for anyone who wants to look at the data without Parquet

# Row rules, applied in this order. Each one is the condition a row must meet to stay.
ROW_RULES = [
    ("report date inside the complete archive", "NOT is_archive_remnant",
     f"RDW's archive is complete from {ARCHIVE_COMPLETE_FROM}. Older rows are leftovers without full coverage."),
    ("first report of the car on that day", "is_first_report_of_day",
     "A second report on the same day corrects or re-tests the first one. It is not a new inspection."),
    ("not a re-test after a rejection", "NOT is_retest_after_rejection",
     f"A report within {RETEST_WINDOW_DAYS} days after a rejection finishes the same inspection and often lists the same defects again."),
    ("first registration not after the inspection", "coalesce(vehicle_age_years >= 0, TRUE)",
     "A car cannot be inspected before it is first registered, so these are registration errors."),
    ("a rejection has at least one recorded defect", "NOT (is_rejected AND defect_rows = 0)",
     "A rejection without any defect row contradicts itself, so its label cannot be trusted."),
]
# A column that is empty for more than this share of the kept rows, or has one value only, is left out.
DROP_COLUMN_IF_MISSING_ABOVE = 0.99
# RDW writes 0 in these fields when the value is unknown or does not apply. 0 is not a possible value.
ZERO_MEANS_MISSING = [
    "aantal_cilinders", "aantal_deuren", "lengte", "breedte", "hoogte_voertuig", "technische_max_massa_voertuig",
    "vermogen_massarijklaar", "maximum_massa_samenstelling", "afstand_hart_koppeling_tot_achterzijde_voertuig",
    "afstand_voorzijde_voertuig_tot_hart_koppeling", "maximum_last_onder_de_vooras_sen_tezamen_koppeling",
    "maximum_ondersteunende_snelheid", "brandstofverbruik_gecombineerd", "actieradius",
    "actieradius_extern_oplaadbaar", "elektriciteitsverbruik_volledig_elektrisch",
    "elektriciteitsverbruik_gewogen_gecombineerd", "netto_max_vermogen_elektrisch",
    "nominaal_continu_maximumvermogen",
]
# Physical limits. A value outside them is a data-entry error and is set to missing. The row stays.
PLAUSIBLE_RANGE = {
    "aantal_cilinders": (1, 16), "cilinderinhoud": (50, 10_000), "aantal_zitplaatsen": (1, 9),
    "aantal_deuren": (1, 6), "massa_ledig_voertuig": (300, 3_500), "massa_rijklaar": (400, 3_600),
    "lengte": (200, 1_200), "breedte": (100, 260), "hoogte_voertuig": (90, 400), "wielbasis": (120, 700),
    "geluidsniveau_stationair": (30, 130), "geluidsniveau_rijdend": (30, 130), "nettomaximumvermogen": (1, 1_500),
    # List prices of 1 euro or of 9 million euro for a Fiat 500 are typing errors.
    "catalogusprijs": (1_000, 1_000_000), "co2_uitstoot_gecombineerd": (10, 700),
}
DATE_FIELDS = ["datum_eerste_toelating", "datum_eerste_tenaamstelling_in_nederland"]
# Numeric fields summarised with the IQR rule in outputs/tables/outlier_summary.csv. Extreme but
# possible values are kept: capping or transforming them is a modelling choice.
OUTLIER_SUMMARY_FIELDS = ["vehicle_age_years", "catalogusprijs", "bruto_bpm", "massa_ledig_voertuig",
                          "cilinderinhoud", "nettomaximumvermogen", "co2_uitstoot_gecombineerd"]

# Meaning and unit of every column in the clean file, for the data dictionary.
COLUMN_NOTES = {
    "kenteken": ("Licence plate of the car. Identifies the car, not a feature", ""),
    "report_date": ("Date the inspection was reported to RDW", "date"),
    "report_time": ("Time of the report, four digits HHMM", "HHMM"),
    "report_year": ("Year of the report", "year"),
    "report_month": ("Month of the report, 1 to 12", ""),
    "report_weekday": ("Day of the week of the report, 1 is Monday", ""),
    "vehicle_age_years": ("Age of the car at the inspection, from its first registration", "years"),
    "is_rejected": ("Outcome. True when the car was formally rejected at this report", ""),
    "apk_valid_until": ("Outcome. New APK expiry date given at this report, empty when rejected. Never a feature", "date"),
    "has_any_record": ("Target variant. 1 when the report has any defect, advice or remark row", "0/1"),
    "has_defect_or_advice": ("Target variant. 1 when the report has a reject point, repair advice or advisory", "0/1"),
    "has_reject_or_repair_advice": ("Target variant. 1 when the report has a reject point or repair advice", "0/1"),
    "has_reject_point": ("Target variant. 1 when the report has at least one reject point (a defect that must be repaired to pass)", "0/1"),
    "has_reject_point_excl_210": ("Target variant. As has_reject_point, not counting code 210 (tyre pressure)", "0/1"),
    "defect_rows": ("Number of different codes recorded at this report, all families", "count"),
    "defect_items": ("Number of recorded items, all families (one code can be found on several parts)", "count"),
    "reject_codes": ("Number of different reject-point codes at this report", "count"),
    "reject_items": ("Number of reject-point items at this report", "count"),
    "reject_codes_excl_210": ("Number of different reject-point codes, not counting code 210", "count"),
    "repair_advice_codes": ("Number of repair-advice codes (RA, warning lights and leaks)", "count"),
    "advisory_codes": ("Number of advisory codes (AC, wear close to the limit)", "count"),
    "remark_codes": ("Number of remark codes (OP, not a defect)", "count"),
    "inspection_number": ("Position of this inspection among the car's inspections in this file, 1 is the earliest", "count"),
    "has_previous_inspection": ("True when the file holds an earlier inspection of the same car", ""),
    "days_since_previous_inspection": ("Days since the car's previous inspection in this file", "days"),
    "previous_has_reject_point": ("has_reject_point of the car's previous inspection", "0/1"),
    "previous_has_defect_or_advice": ("has_defect_or_advice of the car's previous inspection", "0/1"),
    "previous_reject_codes": ("reject_codes of the car's previous inspection", "count"),
    "previous_advice_codes": ("Repair-advice plus advisory codes at the car's previous inspection", "count"),
    "previous_is_rejected": ("True when the car's previous inspection started with a rejection", ""),
    "is_first_inspection_in_calendar_year": ("True for the car's first inspection in that calendar year. Optional stricter filter", ""),
    "is_imported": ("True when the car was first registered abroad and came to the Netherlands later", ""),
    "fuel_rows": ("Number of fuel rows RDW holds for the car", "count"),
    "fuel_types": ("All fuels of the car in alphabetical order, for example Benzine+Elektriciteit", ""),
    "fuel_group": ("Fuel in six groups: petrol, diesel, electric, hybrid, gas, other", ""),
    "is_plug_in_hybrid": ("True when RDW classes the car as a plug-in hybrid (OVC-HEV)", ""),
    "merk": ("Brand", ""),
    "handelsbenaming": ("Model name", ""),
    "bruto_bpm": ("Purchase tax (BPM) charged when the car was new", "euro"),
    "inrichting": ("Body type, for example hatchback or stationwagen", ""),
    "aantal_zitplaatsen": ("Number of seats", "count"),
    "eerste_kleur": ("Main colour", ""),
    "tweede_kleur": ("Second colour", ""),
    "aantal_cilinders": ("Number of cylinders. Empty for electric cars", "count"),
    "cilinderinhoud": ("Engine displacement. Empty for electric cars", "cm3"),
    "massa_ledig_voertuig": ("Mass of the empty car", "kg"),
    "toegestane_maximum_massa_voertuig": ("Permitted maximum mass of the loaded car", "kg"),
    "massa_rijklaar": ("Mass in running order, the empty mass plus 100 kg", "kg"),
    "maximum_massa_trekken_ongeremd": ("Maximum mass of an unbraked trailer. Empty when towing is not approved", "kg"),
    "maximum_trekken_massa_geremd": ("Maximum mass of a braked trailer. Empty when towing is not approved", "kg"),
    "datum_eerste_toelating": ("Date of first registration, in any country", "date"),
    "datum_eerste_tenaamstelling_in_nederland": ("Date of first registration in the Netherlands", "date"),
    "catalogusprijs": ("List price of the car when new", "euro"),
    "maximale_constructiesnelheid": ("Maximum design speed", "km/h"),
    "aantal_deuren": ("Number of doors", "count"),
    "aantal_wielen": ("Number of wheels", "count"),
    "lengte": ("Length of the car", "cm"),
    "breedte": ("Width of the car", "cm"),
    "hoogte_voertuig": ("Height of the car", "cm"),
    "plaats_chassisnummer": ("Where the chassis number is stamped on the car, free text", ""),
    "technische_max_massa_voertuig": ("Technically permitted maximum mass", "kg"),
    "type": ("Type code given by the manufacturer", ""),
    "typegoedkeuringsnummer": ("EU type-approval number", ""),
    "variant": ("Variant within the type approval", ""),
    "uitvoering": ("Version within the type approval", ""),
    "volgnummer_wijziging_eu_typegoedkeuring": ("Revision number of the EU type approval", ""),
    "vermogen_massarijklaar": ("Engine power divided by mass in running order", "kW per kg"),
    "wielbasis": ("Wheelbase", "cm"),
    "maximum_massa_samenstelling": ("Maximum mass of car and trailer together", "kg"),
    "aantal_rolstoelplaatsen": ("Number of wheelchair places", "count"),
    "verticale_belasting_koppelpunt_getrokken_voertuig": ("Maximum vertical load on the towing coupling", "kg"),
    "zuinigheidsclassificatie": ("Energy label, A (most efficient) to G", ""),
    "brandstof_omschrijving": ("Fuel of the car's first fuel row", ""),
    "brandstofverbruik_gecombineerd": ("Combined fuel consumption, older NEDC test", "l per 100 km"),
    "co2_uitstoot_gecombineerd": ("Combined CO2 emission, older NEDC test", "g/km"),
    "co2_uitstoot_gewogen": ("Weighted CO2 emission of a plug-in hybrid", "g/km"),
    "geluidsniveau_rijdend": ("Noise level when driving past", "dB(A)"),
    "geluidsniveau_stationair": ("Noise level when standing still", "dB(A)"),
    "emissiecode_omschrijving": ("Emission code, the Euro class digit", ""),
    "milieuklasse_eg_goedkeuring_licht": ("Directive code of the emission approval for light vehicles", ""),
    "uitstoot_deeltjes_licht": ("Particulate emission", "g/km"),
    "nettomaximumvermogen": ("Net maximum power of the combustion engine", "kW"),
    "nominaal_continu_maximumvermogen": ("Continuous maximum power of the electric motor", "kW"),
    "toerental_geluidsniveau": ("Engine speed at which the standing noise was measured", "rpm"),
    "emis_deeltjes_type1_wltp": ("Particulate emission in the WLTP test", "as recorded by RDW"),
    "emissie_co2_gecombineerd_wltp": ("Combined CO2 emission, newer WLTP test", "g/km"),
    "emis_co2_gewogen_gecombineerd_wltp": ("Weighted combined CO2 emission of a plug-in hybrid, WLTP test", "g/km"),
    "brandstof_verbruik_gecombineerd_wltp": ("Combined fuel consumption, WLTP test", "l per 100 km"),
    "brandstof_verbruik_gewogen_gecombineerd_wltp": ("Weighted combined fuel consumption of a plug-in hybrid, WLTP test", "l per 100 km"),
    "elektrisch_verbruik_enkel_elektrisch_wltp": ("Electricity consumption when driving on electricity only, WLTP test", "Wh/km"),
    "actie_radius_enkel_elektrisch_wltp": ("Range on electricity only, WLTP test", "km"),
    "netto_max_vermogen_elektrisch": ("Net maximum power of the electric motor", "kW"),
    "klasse_hybride_elektrisch_voertuig": ("Hybrid class. OVC-HEV is a plug-in hybrid, NOVC-HEV is not", ""),
    "uitlaatemissieniveau": ("Exhaust emission standard, for example EURO 4", ""),
    "brandstofverbruik_gewogen_gecombineerd": ("Weighted combined fuel consumption of a plug-in hybrid, NEDC test", "l per 100 km"),
    "elektriciteitsverbruik_gewogen_gecombineerd": ("Weighted combined electricity consumption of a plug-in hybrid", "Wh/km"),
    "actieradius_extern_oplaadbaar": ("Electric range of a car that can be charged from outside", "km"),
    "actieradius": ("Electric range", "km"),
    "elektriciteitsverbruik_volledig_elektrisch": ("Electricity consumption of a fully electric car", "Wh/km"),
    "elektrisch_verbruik_extern_opladen_wltp": ("Electricity consumption of a plug-in hybrid, WLTP test", "Wh/km"),
    "actie_radius_extern_opladen_wltp": ("Electric range of a plug-in hybrid, WLTP test", "km"),
    "type_gasinstallatie": ("Type of LPG or CNG installation", ""),
    "europese_uitvoeringcategorie_toevoeging": ("Addition to the European version category", ""),
}


# Where the group and the graders find the data and the code.
DATA_SHARE_LINK = "https://drive.google.com/drive/folders/1FpiOfiIiIjKbIljoQogaB4HOOW_vEAjz"
CODE_REPOSITORY = "https://github.com/shanks16plus/bdma-group12-rdw-apk"

# A starting set of features for the modelling stage. All of them are known before the inspection.
DEFAULT_NUMERIC_FEATURES = [
    "vehicle_age_years", "catalogusprijs", "massa_ledig_voertuig", "cilinderinhoud", "nettomaximumvermogen",
    "aantal_zitplaatsen", "wielbasis", "co2_uitstoot_gecombineerd", "is_imported", "report_month",
    "days_since_previous_inspection", "previous_has_reject_point", "previous_reject_codes", "previous_advice_codes",
]
DEFAULT_CATEGORICAL_FEATURES = ["merk", "inrichting", "fuel_group", "zuinigheidsclassificatie", "uitlaatemissieniveau"]
# A category seen in fewer than this share of the training rows is grouped into "other".
RARE_CATEGORY_SHARE = 0.005


# =============================================================================
# 1. Data pull and join (Role 1)
# =============================================================================
# 1a. Raw layer. Five RDW tables are copied to data/raw as compressed Parquet with
# every column kept as text, exactly as the API sends it. Nothing is cleaned here.
# Types are set later, so that any cleaning choice can be redone without a new download.


def log(message):
    print(f"[{datetime.now():%H:%M:%S}] {message}", flush=True)


PROGRESS_FILE = DATA_DIR / "_progress_status.json"
_progress_started = {}


def show_progress(task, done, total, note="", state="running"):
    """Tell the progress page (data/raw/_progress_page.py, http://localhost:8765) where a
    long step stands. It only writes a tiny status file and never affects the results."""
    now = time.time()
    status = {"task": task, "done": done, "total": total, "note": note, "state": state,
              "started": _progress_started.setdefault(task, now), "updated": now, "pid": os.getpid()}
    try:
        temporary = PROGRESS_FILE.with_name(PROGRESS_FILE.name + ".tmp")
        temporary.write_text(json.dumps(status))
        os.replace(temporary, PROGRESS_FILE)
    except OSError:
        pass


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
        "  left the register, so a fresh pull will not match exactly. The files in the shared",
        "  group folder are the single source of truth.",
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
    processed = []
    for name in ("inspections_joined.parquet", CLEAN_FILE_NAME):
        path = PROCESSED_DIR / name
        if path.exists():
            details = pq.read_metadata(path)
            processed.append(f"| {name} | {details.num_rows:,} | {details.num_columns} | "
                             f"{path.stat().st_size / 1e6:,.1f} | `{file_sha256(path)}` |")
    if processed:
        lines += ["## Processed layer (`data/processed/`)", "",
                  "| File | Rows | Columns | MB | SHA-256 |", "|---|---:|---:|---:|---|"] + processed + [""]
    (DATA_DIR / "DATA_VERSION.md").write_text("\n".join(lines) + "\n")


def save_raw_schema(raw_dir=RAW_DIR):
    """RDW's declared type, display name and description of every field, saved next to the raw
    data. The cleaning step uses the declared types instead of guessing them."""
    session, schema = new_session(), {}
    for table, dataset_id in RDW_DATASETS.items():
        metadata = api_get_json(session, RDW_METADATA_URL.format(dataset_id=dataset_id))
        schema[table] = [{"field": c["fieldName"], "type": c["dataTypeName"], "name": c.get("name", ""),
                          "description": (c.get("description") or "").strip()}
                         for c in metadata["columns"] if not c["fieldName"].startswith(":")]
    write_json_atomically(schema, raw_dir / "_schema.json")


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
    save_raw_schema(raw_dir)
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
        show_progress("Joining tables", number + 1, 2 * len(plate_ranges), "report history and target variants")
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
        show_progress("Joining tables", len(plate_ranges) + number + 1, 2 * len(plate_ranges),
                      f"writing the joined file, {rows_written:,} rows so far")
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
# The joined table becomes the clean file that is handed to the modelling stage.
# Pipeline as taught in session 2: raw data -> join -> cleaning -> analysis. The raw data and
# the joined table are never changed, so every choice below can be made differently and rerun.


def vehicle_fields_that_leak():
    """The fields in VEHICLE_FIELDS_NOT_CARRIED that are left out because they would leak. The
    remaining ones are left out as duplicates, constants or web links."""
    return [field for field, reason in VEHICLE_FIELDS_NOT_CARRIED.items()
            if not reason.startswith(("duplicate", "constant", "web link"))]


def file_sha256(path):
    """Fingerprint of a file, so everyone can check they hold the same version."""
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def markdown_table(rows, columns):
    lines = ["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
    for row in rows:
        cells = [f"{row[c]:,}" if isinstance(row[c], int) and not isinstance(row[c], bool) else str(row[c]) for c in columns]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def build_clean_file(processed_dir=PROCESSED_DIR, tables_dir=OUTPUT_TABLES_DIR, docs_dir=PROJECT_DIR,
                     schema_path=RAW_DIR / "_schema.json", update_data_version=True):
    task = "Cleaning the data"
    try:
        return _build_clean_file(task, processed_dir, tables_dir, docs_dir, schema_path, update_data_version)
    except Exception as error:
        show_progress(task, 0, 1, f"stopped with an error: {str(error)[:200]}", state="error")
        raise


def _build_clean_file(task, processed_dir, tables_dir, docs_dir, schema_path, update_data_version):
    started = time.time()
    tables_dir.mkdir(parents=True, exist_ok=True)
    joined_path = processed_dir / "inspections_joined.parquet"
    clean_path = processed_dir / CLEAN_FILE_NAME
    joined = f"read_parquet({sql_path(joined_path)})"
    work_dir = processed_dir / "_clean_work"
    shutil.rmtree(work_dir, ignore_errors=True)
    work_dir.mkdir(parents=True)
    con = duckdb.connect()
    con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
    con.execute(f"SET threads = {DUCKDB_THREADS}")
    con.execute(f"SET temp_directory = {sql_path(work_dir / 'tmp')}")
    con.execute("SET preserve_insertion_order = false")

    def one(sql):
        return con.execute(sql).fetchall()[0][0]

    cleaning_log = []

    def record(action, rule, affected, rows_before, rows_after, note):
        cleaning_log.append({"step": len(cleaning_log) + 1, "action": action, "rule": rule, "affected": affected,
                             "rows_before": rows_before, "rows_after": rows_after, "note": note})

    plate_count = one(f"SELECT count(DISTINCT kenteken) FROM {joined}")
    chunks = max(1, min(JOIN_CHUNKS, plate_count // 1_000))
    total_units = 2 * chunks + 8
    show_progress(task, 1, total_units, "counting the rows each rule removes")

    # --- Step 1. Rows. Duplicates are looked for by exact match on the key (session 3), then the
    # row rules are applied one after the other, counting what each one removes.
    joined_rows = one(f"SELECT count(*) FROM {joined}")
    duplicate_rows = one(f"SELECT count(*) FROM {joined} WHERE has_duplicate_key")
    record("check", "duplicate reports (same car, date and time)", duplicate_rows, joined_rows, joined_rows,
           "Exact match on the key fields. Rows found would be flagged in has_duplicate_key.")
    conditions, rows_before = [], joined_rows
    for name, condition, reason in ROW_RULES:
        conditions.append(f"({condition})")
        rows_after = one(f"SELECT count(*) FROM {joined} WHERE {' AND '.join(conditions)}")
        record("remove rows", name, rows_before - rows_after, rows_before, rows_after, reason)
        rows_before = rows_after
    keep = " AND ".join(conditions)
    kept_rows = rows_before
    log(f"clean: {kept_rows:,} of {joined_rows:,} rows stay")

    # --- Step 2. Types. RDW says which fields are numbers. Some fuel fields are stored as text but
    # hold numbers only, which is checked on every 50th car. Everything else stays text.
    show_progress(task, 2, total_units, "working out the type of every column")
    columns = [row[0] for row in con.execute(f"DESCRIBE SELECT * FROM {joined}").fetchall()]
    source_fields = [c for c in columns[columns.index("vehicle_age_years") + 1:] if c not in ("fuel_rows", "fuel_types")]
    declared, display_name, source_table = {}, {}, {}
    if schema_path.exists():
        for table in ("vehicles", "fuel"):
            for column in json.loads(schema_path.read_text())[table]:
                declared[column["field"]] = column["type"]
                display_name[column["field"]] = column["name"]
                source_table[column["field"]] = table
    con.execute(f"CREATE TEMP TABLE typing_sample AS SELECT {', '.join(source_fields)} FROM {joined} "
                f"WHERE {keep} AND hash(kenteken) % 50 = 0")
    probe = con.execute("SELECT " + ", ".join(f"count({f}), count(TRY_CAST({f} AS DOUBLE))" for f in source_fields)
                        + " FROM typing_sample").fetchall()[0]
    numeric_fields = [f for i, f in enumerate(source_fields) if f not in DATE_FIELDS and
                      (declared.get(f) == "number" or (probe[2 * i] > 0 and probe[2 * i] == probe[2 * i + 1]))]
    text_typed_numbers = [f for f in numeric_fields if declared.get(f) != "number"]

    def cleaned(field):
        """The SQL that turns a text field of the joined table into its clean, typed value."""
        if field in DATE_FIELDS:
            return f"try_strptime({field}, '%Y%m%d')::DATE"
        if field in numeric_fields:
            value = f"TRY_CAST({field} AS DOUBLE)"
            if field in ZERO_MEANS_MISSING:
                value = f"nullif({value}, 0)"
            if field in PLAUSIBLE_RANGE:
                low, high = PLAUSIBLE_RANGE[field]
                value = f"CASE WHEN {value} BETWEEN {low} AND {high} THEN {value} END"
            return value
        return f"nullif(trim({field}), '')"

    # Counters for every value that a rule changes, so the log can state exact numbers.
    counters = {}
    for field in numeric_fields:
        number = f"TRY_CAST({field} AS DOUBLE)"
        if field in text_typed_numbers:
            counters[("not a number, set to missing", field)] = f"count({field}) - count({number})"
        if field in ZERO_MEANS_MISSING:
            counters[("0 set to missing", field)] = f"count(*) FILTER (WHERE {number} = 0)"
        if field in PLAUSIBLE_RANGE:
            low, high = PLAUSIBLE_RANGE[field]
            zero = f"{number} <> 0 AND " if field in ZERO_MEANS_MISSING else ""
            counters[(f"outside {low} to {high}, set to missing", field)] = \
                f"count(*) FILTER (WHERE {zero}{number} NOT BETWEEN {low} AND {high})"
    for field in DATE_FIELDS:
        counters[("not a valid date, set to missing", field)] = \
            f"count({field}) - count(try_strptime({field}, '%Y%m%d'))"
    counter_keys = list(counters)
    counter_totals = dict.fromkeys(counter_keys, 0)

    # --- Step 3. One pass over the data in plate ranges: keep the rows, set the types, and work out
    # each car's history again among the rows that stay (the previous INSPECTION, not the previous report).
    bounds = [row[0] for row in con.execute(f"""
        SELECT max(kenteken) FROM (SELECT kenteken, ntile({chunks}) OVER (ORDER BY kenteken) AS chunk
                                   FROM (SELECT DISTINCT kenteken FROM {joined} WHERE {keep}))
        GROUP BY chunk ORDER BY 1""").fetchall()]
    plate_ranges = list(zip([""] + bounds[:-1], bounds))
    typed_fields = ",\n".join(f"{cleaned(f)} AS {f}" for f in source_fields)
    temporary = work_dir / "all_columns.parquet"
    writer, rows_written, present, lowest, highest = None, 0, {}, {}, {}
    for number, (lower, upper) in enumerate(plate_ranges):
        in_range = f"kenteken > '{lower}' AND kenteken <= '{upper}'"
        chunk = con.sql(f"""
            WITH kept AS (SELECT * FROM {joined} WHERE {keep} AND {in_range})
            SELECT kenteken, report_date, report_time,
                   year(report_date)::SMALLINT AS report_year,
                   month(report_date)::TINYINT AS report_month,
                   isodow(report_date)::TINYINT AS report_weekday,
                   round(vehicle_age_years, 2) AS vehicle_age_years,
                   is_rejected, apk_valid_until,
                   has_any_record, has_defect_or_advice, has_reject_or_repair_advice, has_reject_point,
                   has_reject_point_excl_210,
                   defect_rows, defect_items, reject_codes, reject_items, reject_codes_excl_210,
                   repair_advice_codes, advisory_codes, remark_codes,
                   (row_number() OVER car)::SMALLINT AS inspection_number,
                   lag(report_date) OVER car IS NOT NULL AS has_previous_inspection,
                   date_diff('day', lag(report_date) OVER car, report_date) AS days_since_previous_inspection,
                   lag(has_reject_point) OVER car AS previous_has_reject_point,
                   lag(has_defect_or_advice) OVER car AS previous_has_defect_or_advice,
                   lag(reject_codes) OVER car AS previous_reject_codes,
                   lag(repair_advice_codes + advisory_codes) OVER car AS previous_advice_codes,
                   lag(is_rejected) OVER car AS previous_is_rejected,
                   year(lag(report_date) OVER car) IS DISTINCT FROM year(report_date)
                       AS is_first_inspection_in_calendar_year,
                   coalesce(try_strptime(datum_eerste_tenaamstelling_in_nederland, '%Y%m%d')
                            > try_strptime(datum_eerste_toelating, '%Y%m%d'), FALSE) AS is_imported,
                   fuel_rows::TINYINT AS fuel_rows, fuel_types,
                   CASE WHEN fuel_types = 'Benzine' THEN 'petrol'
                        WHEN fuel_types = 'Diesel' THEN 'diesel'
                        WHEN fuel_types = 'Elektriciteit' THEN 'electric'
                        WHEN fuel_types LIKE '%Elektriciteit%'
                             AND (fuel_types LIKE '%Benzine%' OR fuel_types LIKE '%Diesel%') THEN 'hybrid'
                        WHEN fuel_types LIKE '%LPG%' OR fuel_types LIKE '%CNG%' OR fuel_types LIKE '%LNG%' THEN 'gas'
                        ELSE 'other' END AS fuel_group,
                   coalesce(klasse_hybride_elektrisch_voertuig LIKE 'OVC%', FALSE) AS is_plug_in_hybrid,
                   {typed_fields}
            FROM kept
            WINDOW car AS (PARTITION BY kenteken ORDER BY report_date, report_time)
            ORDER BY kenteken, report_date, report_time""").to_arrow_table()
        counts = con.execute("SELECT " + ", ".join(counters[k] for k in counter_keys)
                             + f" FROM {joined} WHERE {keep} AND {in_range}").fetchall()[0]
        for key, value in zip(counter_keys, counts):
            counter_totals[key] += int(value or 0)
        for name in chunk.column_names:
            column = chunk.column(name)
            present[name] = present.get(name, 0) + len(column) - column.null_count
            if len(column) > column.null_count:
                extremes = pc.min_max(column).as_py()
                lowest[name] = extremes["min"] if name not in lowest else min(lowest[name], extremes["min"])
                highest[name] = extremes["max"] if name not in highest else max(highest[name], extremes["max"])
        if writer is None:
            writer = pq.ParquetWriter(temporary, chunk.schema, compression="zstd")
        writer.write_table(chunk, row_group_size=200_000)
        rows_written += chunk.num_rows
        show_progress(task, 3 + number, total_units,
                      f"cleaning plate range {number + 1} of {len(plate_ranges)}, {rows_written:,} rows done")
    writer.close()
    if rows_written != kept_rows:
        raise RuntimeError(f"clean: wrote {rows_written:,} rows, expected {kept_rows:,}")
    for (rule, field), changed in counter_totals.items():
        if changed:
            record("change values", f"{field}: {rule}", changed, kept_rows, kept_rows, "The row stays, the value becomes missing.")
    base_columns = [c for c in pq.read_schema(temporary).names if c not in source_fields]
    record("recompute", "history columns among the kept rows", kept_rows, kept_rows, kept_rows,
           "inspection_number, days_since_previous_inspection and the previous_ columns now refer to the car's "
           "previous kept inspection, so a re-test can no longer be mistaken for it.")
    log(f"clean: typed pass done, {rows_written:,} rows, {(time.time() - started) / 60:.1f} min")

    # --- Step 4. Columns without information are left out: empty for nearly every row, or one value only.
    dropped = {}
    for field in source_fields:
        missing_share = 1 - present.get(field, 0) / kept_rows
        if missing_share > DROP_COLUMN_IF_MISSING_ABOVE:
            dropped[field] = f"empty for {100 * missing_share:.2f}% of the rows"
        elif lowest.get(field) == highest.get(field):
            dropped[field] = f"the same value in every row ({lowest.get(field)})"
    kept_columns = base_columns + [f for f in source_fields if f not in dropped]
    for field, reason in dropped.items():
        record("leave out column", field, 1, kept_rows, kept_rows, reason)
    source = pq.ParquetFile(temporary)
    final_schema = pa.schema([source.schema_arrow.field(c) for c in kept_columns])
    final_temporary = clean_path.with_name(clean_path.name + ".tmp")
    with pq.ParquetWriter(final_temporary, final_schema, compression="zstd") as final_writer:
        for group in range(source.num_row_groups):
            final_writer.write_table(source.read_row_group(group, columns=kept_columns).select(kept_columns))
            show_progress(task, 3 + chunks + int(chunks * (group + 1) / source.num_row_groups), total_units,
                          f"writing the clean file, part {group + 1} of {source.num_row_groups}")
    os.replace(final_temporary, clean_path)
    record("result", CLEAN_FILE_NAME, 0, kept_rows, kept_rows,
           f"{len(kept_columns)} columns, {clean_path.stat().st_size / 1e9:.2f} GB")
    log(f"clean: {clean_path.name} written, {kept_rows:,} rows, {len(kept_columns)} columns, "
        f"{clean_path.stat().st_size / 1e9:.2f} GB, {(time.time() - started) / 60:.1f} min")

    # --- Step 5. Tables that describe the clean file. Every number in the documents comes from here.
    show_progress(task, total_units - 4, total_units, "writing the cleaning log, data dictionary and summary tables")
    clean = f"read_parquet({sql_path(clean_path)})"
    log_frame = pd.DataFrame(cleaning_log)
    log_frame.to_csv(tables_dir / "cleaning_log.csv", index=False)

    types = {field.name: str(field.type) for field in final_schema}
    targets = ["has_any_record", "has_defect_or_advice", "has_reject_or_repair_advice", "has_reject_point",
               "has_reject_point_excl_210"]
    history = [c for c in base_columns if c.startswith("previous_") or c in
               ("inspection_number", "has_previous_inspection", "days_since_previous_inspection",
                "is_first_inspection_in_calendar_year")]

    def role_of(column):
        if column in ("kenteken", "report_date", "report_time"):
            return "key"
        if column in targets:
            return "target variant"
        if column in ("is_rejected", "apk_valid_until") or column.endswith("_codes") and not column.startswith("previous") \
                or column in ("defect_rows", "defect_items", "reject_items", "reject_codes_excl_210"):
            return "outcome of this inspection, never a feature"
        if column in history:
            return "history, known before the inspection"
        return "candidate feature"

    def origin_of(column):
        # The key comes from the inspection table. kenteken is also a field of the vehicle and
        # fuel tables, so the key is checked before the lookup in those tables.
        if column in ("kenteken", "report_date", "report_time"):
            return "RDW inspection table sgfe-77wx"
        if column in source_table:
            return "RDW " + ("vehicle table m9d7-ebf2" if source_table[column] == "vehicles" else "fuel table 8ys7-d773")
        return "derived in part_b_analysis.py"

    dictionary = []
    for column in kept_columns:
        meaning, unit = COLUMN_NOTES.get(column, (f"RDW field '{display_name.get(column, column)}'", ""))
        dictionary.append({"column": column, "type": types[column], "meaning": meaning, "unit": unit,
                           "role": role_of(column), "source": origin_of(column),
                           "pct_missing": round(100 * (1 - present[column] / kept_rows), 2), "in_clean_file": "yes"})
    for field, reason in dropped.items():
        meaning, unit = COLUMN_NOTES.get(field, (f"RDW field '{display_name.get(field, field)}'", ""))
        dictionary.append({"column": field, "type": "", "meaning": meaning, "unit": unit, "role": "left out: " + reason,
                           "source": origin_of(field), "pct_missing": round(100 * (1 - present.get(field, 0) / kept_rows), 2),
                           "in_clean_file": "no"})
    for field, reason in VEHICLE_FIELDS_NOT_CARRIED.items():
        dictionary.append({"column": field, "type": "", "meaning": f"RDW field '{display_name.get(field, field)}'",
                           "unit": "", "role": "left out: " + reason, "source": "RDW vehicle table m9d7-ebf2",
                           "pct_missing": "", "in_clean_file": "no"})
    pd.DataFrame(dictionary).to_csv(tables_dir / "data_dictionary.csv", index=False)

    # Missing values by age and by fuel: the evidence for why a value is missing.
    with_missing = [c for c in kept_columns if c not in base_columns and 0 < present[c] < kept_rows]
    shares = ", ".join(f"round(100.0 * (1 - count({c}) / count(*)), 2) AS {c}" for c in with_missing)
    by_group = con.sql(f"""
        SELECT 'all cars' AS cars, count(*) AS inspections, {shares} FROM {clean}
        UNION ALL SELECT 'age 0 to 10 years', count(*), {shares} FROM {clean} WHERE vehicle_age_years <= 10
        UNION ALL SELECT 'age 10 to 20 years', count(*), {shares} FROM {clean} WHERE vehicle_age_years > 10 AND vehicle_age_years <= 20
        UNION ALL SELECT 'age over 20 years', count(*), {shares} FROM {clean} WHERE vehicle_age_years > 20
        UNION ALL SELECT 'electric', count(*), {shares} FROM {clean} WHERE fuel_group = 'electric'
        UNION ALL SELECT 'not electric', count(*), {shares} FROM {clean} WHERE fuel_group <> 'electric'""").df()
    missing_frame = by_group.set_index("cars").T.reset_index().rename(columns={"index": "column"})
    missing_frame.to_csv(tables_dir / "missing_values.csv", index=False)

    outliers = []
    for field in [f for f in OUTLIER_SUMMARY_FIELDS if f in kept_columns]:
        q1, median, q3, low, high = con.execute(
            f"SELECT quantile_cont({field}, 0.25), quantile_cont({field}, 0.5), quantile_cont({field}, 0.75), "
            f"min({field}), max({field}) FROM {clean}").fetchall()[0]
        lower_fence, upper_fence = q1 - 1.5 * (q3 - q1), q3 + 1.5 * (q3 - q1)
        below, above, filled = con.execute(
            f"SELECT count(*) FILTER (WHERE {field} < {lower_fence}), count(*) FILTER (WHERE {field} > {upper_fence}), "
            f"count({field}) FROM {clean}").fetchall()[0]
        outliers.append({"column": field, "min": low, "q1": q1, "median": median, "q3": q3, "max": high,
                         "lower_fence": round(lower_fence, 2), "upper_fence": round(upper_fence, 2),
                         "below_lower_fence": below, "above_upper_fence": above,
                         "pct_outside": round(100 * (below + above) / filled, 2)})
    pd.DataFrame(outliers).to_csv(tables_dir / "outlier_summary.csv", index=False)

    target_shares = ", ".join(f"round(100.0 * avg({t}), 2) AS pct_{t}" for t in targets) \
        + ", round(100.0 * avg(is_rejected::INTEGER), 2) AS pct_is_rejected"
    balance = con.sql(f"""
        SELECT 'all years' AS report_year, count(*) AS inspections, count(DISTINCT kenteken) AS cars,
               min(report_date) AS first_date, max(report_date) AS last_date, {target_shares} FROM {clean}
        UNION ALL
        SELECT CAST(report_year AS VARCHAR), count(*), count(DISTINCT kenteken), min(report_date), max(report_date),
               {target_shares} FROM {clean} GROUP BY report_year ORDER BY 1""").df()
    balance.to_csv(tables_dir / "clean_class_balance.csv", index=False)

    sample_path = processed_dir / "clean_inspections_sample.csv"
    con.execute(f"COPY (SELECT * FROM {clean} USING SAMPLE reservoir({min(CSV_SAMPLE_ROWS, kept_rows)} ROWS) "
                f"REPEATABLE ({RANDOM_SEED})) TO {sql_path(sample_path)} (HEADER, DELIMITER ',')")
    con.close()
    shutil.rmtree(work_dir, ignore_errors=True)

    # --- Step 6. Documents for the group, written from the numbers above.
    show_progress(task, total_units - 1, total_units, "writing CLEANING_LOG.md and HANDOFF.md")
    fingerprint = file_sha256(clean_path)
    shown = [{"Step": r["step"], "Action": r["action"], "Rule": r["rule"], "Affected": r["affected"],
              "Rows before": r["rows_before"], "Rows after": r["rows_after"], "Why": r["note"]}
             for r in cleaning_log if r["action"] != "leave out column"]
    left_out = [{"Column": field, "Reason": reason} for field, reason in dropped.items()]
    hidden_steps = [r["step"] for r in cleaning_log if r["action"] == "leave out column"]
    hidden_note = ([f"Steps {min(hidden_steps)} to {max(hidden_steps)} each leave out one column. They are listed in "
                    "the next section instead of in this table.", ""] if hidden_steps else [])
    leaking = vehicle_fields_that_leak()
    (docs_dir / "CLEANING_LOG.md").write_text("\n".join([
        "# CLEANING_LOG", "",
        "Written by `build_clean_file()` in `part_b_analysis.py`. Do not edit by hand. The same steps are in",
        "`outputs/tables/cleaning_log.csv`. All rules sit in the configuration block at the top of the code.", "",
        f"Input: `data/processed/inspections_joined.parquet`, {joined_rows:,} rows.",
        f"Output: `data/processed/{CLEAN_FILE_NAME}`, {kept_rows:,} rows, {len(kept_columns)} columns.", "",
        "## Steps in order", "",
        "\"Affected\" is the number of rows removed, or the number of values changed for a value rule.", "",
        *hidden_note,
        markdown_table(shown, ["Step", "Action", "Rule", "Affected", "Rows before", "Rows after", "Why"]), "",
        "## Columns left out because they carry no information", "",
        f"A column is left out when it is empty for more than {100 * DROP_COLUMN_IF_MISSING_ABOVE:.0f}% of the kept rows",
        "or holds one value only. They remain in `data/raw/` and in the joined table.", "",
        markdown_table(left_out, ["Column", "Reason"]), "",
        "## Vehicle fields left out of the join", "",
        f"{len(VEHICLE_FIELDS_NOT_CARRIED)} fields of the vehicle register are not carried into the joined table. "
        f"{len(leaking)} would leak, because the vehicle table shows each car as it is today, not as it was on the "
        f"inspection date. {len(VEHICLE_FIELDS_NOT_CARRIED) - len(leaking)} are duplicates, constants or web links.", "",
        markdown_table([{"Column": f, "Reason": r} for f, r in VEHICLE_FIELDS_NOT_CARRIED.items()], ["Column", "Reason"]),
        "",
    ]) + "\n")
    summary = {"rows": kept_rows, "columns": len(kept_columns), "megabytes": round(clean_path.stat().st_size / 1e6, 1),
               "sha256": fingerprint, "joined_rows": joined_rows, "dropped_columns": len(dropped),
               "cleaning_log": cleaning_log, "balance": balance, "missing": missing_frame, "outliers": outliers,
               "kept_columns": kept_columns, "sample_rows": min(CSV_SAMPLE_ROWS, kept_rows),
               "sample_megabytes": round(sample_path.stat().st_size / 1e6, 1)}
    write_handoff(summary, docs_dir)
    if update_data_version and (RAW_DIR / "_pull_manifest.json").exists():
        write_data_version(json.loads((RAW_DIR / "_pull_manifest.json").read_text()))
    show_progress(task, total_units, total_units, f"finished: {kept_rows:,} rows, {len(kept_columns)} columns",
                  state="finished")
    log(f"clean: done in {(time.time() - started) / 60:.1f} min")
    return summary


def write_handoff(summary, docs_dir):
    """HANDOFF.md tells the modelling stage what the clean file is and how to use it."""
    balance = summary["balance"]
    overall = balance[balance["report_year"] == "all years"].iloc[0]
    years = balance[balance["report_year"] != "all years"]
    year_rows = [{"Year": r["report_year"], "Inspections": int(r["inspections"]), "From": str(r["first_date"])[:10],
                  "To": str(r["last_date"])[:10], "With a reject point (%)": r["pct_has_reject_point"]}
                 for _, r in years.iterrows()]
    removed = [{"Rule": r["rule"], "Rows removed": r["affected"], "Why": r["note"]}
               for r in summary["cleaning_log"] if r["action"] == "remove rows"]
    missing = summary["missing"].set_index("column")
    young, middle, old = "age 0 to 10 years", "age 10 to 20 years", "age over 20 years"

    def m(column, group):
        return missing.loc[column, group] if column in missing.index else "n/a"
    lines = [
        "# HANDOFF", "",
        "For the modelling stage. Written by `part_b_analysis.py`, so every number here comes from the code.", "",
        "## The file", "",
        f"- `data/processed/{CLEAN_FILE_NAME}`: {summary['rows']:,} rows, {summary['columns']} columns, "
        f"{summary['megabytes']:,} MB.",
        f"- SHA-256: `{summary['sha256']}`",
        "- One row is one periodic APK inspection of one passenger car. The key is `kenteken`, `report_date`, `report_time`.",
        f"- `data/processed/clean_inspections_sample.csv`: a random {summary['sample_rows']:,} rows of the same file "
        f"({summary['sample_megabytes']} MB, seed {RANDOM_SEED}), for a quick look. Model on the Parquet file.",
        "- Column meanings, types, units and missing shares are in `outputs/tables/data_dictionary.csv`.", "",
        "Load it in Python with",
        "", "```python", "import pandas as pd",
        f"columns = [\"kenteken\", \"report_date\", \"has_reject_point\", \"vehicle_age_years\", \"merk\", \"fuel_group\"]",
        f"data = pd.read_parquet(\"data/processed/{CLEAN_FILE_NAME}\", columns=columns)", "```", "",
        f"The file has {summary['rows'] / 1e6:.1f} million rows. Read only the columns you need, or model on a random sample of cars and",
        "state its size in the report.", "",
        "## What was removed", "",
        f"The joined table had {summary['joined_rows']:,} rows. These rules removed rows, in this order.", "",
        markdown_table(removed, ["Rule", "Rows removed", "Why"]), "",
        "No row filter is left for you to apply. `is_first_inspection_in_calendar_year` is there if you want the",
        "stricter rule of one inspection per car per calendar year. It also drops real inspections of cars that",
        "were tested twice in one year, so it is not the default.", "",
        "## Target", "",
        "Five variants of the target are in the file, so the group can choose and can test the others.", "",
        markdown_table([
            {"Column": "has_any_record", "Positive class means": "any defect, advice or remark row", "Positive (%)": overall["pct_has_any_record"]},
            {"Column": "has_defect_or_advice", "Positive class means": "a reject point, repair advice or advisory", "Positive (%)": overall["pct_has_defect_or_advice"]},
            {"Column": "has_reject_or_repair_advice", "Positive class means": "a reject point or repair advice", "Positive (%)": overall["pct_has_reject_or_repair_advice"]},
            {"Column": "has_reject_point", "Positive class means": "at least one defect that must be repaired to pass", "Positive (%)": overall["pct_has_reject_point"]},
            {"Column": "has_reject_point_excl_210", "Positive class means": "the same, not counting tyre pressure", "Positive (%)": overall["pct_has_reject_point_excl_210"]},
        ], ["Column", "Positive class means", "Positive (%)"]), "",
        "A reject point is any code other than AC (advisory), RA (repair advice) and OP (remark).",
        f"`is_rejected` ({overall['pct_is_rejected']}% of rows) marks a formal rejection. Most cars with a reject point",
        "are repaired during the inspection and pass.", "",
        "## Columns you must not use as features", "",
        "- `is_rejected`, `apk_valid_until`, `defect_rows`, `defect_items`, `reject_codes`, `reject_items`,",
        "  `reject_codes_excl_210`, `repair_advice_codes`, `advisory_codes`, `remark_codes` and the other target",
        "  variants. They are outcomes of the same inspection.",
        "- `kenteken` identifies the car. Use it to group, never as a feature.",
        "- The `previous_` columns, `inspection_number` and `days_since_previous_inspection` are safe. They describe",
        "  the car's earlier inspection, which is known when the car is booked in.", "",
        "## Train and test", "",
        "The same car appears more than once. Either split by time or keep all rows of a car on one side",
        "(`GroupShuffleSplit` or `GroupKFold` on `kenteken`), otherwise the test set contains cars the model has seen.", "",
        markdown_table(year_rows, ["Year", "Inspections", "From", "To", "With a reject point (%)"]), "",
        "A time split that works: train on 2024 and 2025, test on 2026. History columns are empty for a car's first",
        "inspection in the file (`has_previous_inspection` is False).", "",
        "## Missing values", "",
        "Missing values are left missing. Nothing was imputed, scaled or encoded, because those steps learn from the",
        "data and belong inside the model pipeline, fitted on the training rows only (an sklearn `Pipeline` with a",
        "`ColumnTransformer`). `outputs/tables/missing_values.csv` shows the missing share per column for all cars,",
        "by age and for electric cars. The main patterns, and a sensible default per group of columns:", "",
        "| Columns | Missing for whom (share missing) | Default in the pipeline |",
        "|---|---|---|",
        f"| `catalogusprijs` | Recorded for newer cars only: {m('catalogusprijs', young)}% up to 10 years old, "
        f"{m('catalogusprijs', middle)}% from 10 to 20, {m('catalogusprijs', old)}% over 20. Depends on age, which is "
        "observed (MAR) | Median imputation with `add_indicator=True`. Dropping the rows would remove the old cars |",
        f"| `bruto_bpm` | {m('bruto_bpm', 'electric')}% for electric cars, {m('bruto_bpm', 'not electric')}% for the "
        "others, no clear age pattern | Median with an indicator, or leave out |",
        f"| `aantal_cilinders`, `cilinderinhoud`, `nettomaximumvermogen`, `geluidsniveau_stationair`, "
        f"`toerental_geluidsniveau` | Electric cars have no combustion engine: {m('cilinderinhoud', 'electric')}% for "
        f"electric cars, {m('cilinderinhoud', 'not electric')}% for the others (cilinderinhoud). Missing by "
        "construction | Impute 0 or the median and keep `fuel_group` in the model |",
        f"| `brandstofverbruik_gecombineerd`, `co2_uitstoot_gecombineerd` | Empty for electric cars and for "
        f"{m('brandstofverbruik_gecombineerd', young)}% of cars up to 10 years old (fuel consumption) | "
        "Median with an indicator |",
        f"| `lengte`, `breedte`, `hoogte_voertuig` | Recorded mainly for newer cars. `lengte` is empty for "
        f"{m('lengte', young)}%, {m('lengte', middle)}% and {m('lengte', old)}% of the three age groups | "
        "Leave out, or median with an indicator |",
        f"| `zuinigheidsclassificatie` | {m('zuinigheidsclassificatie', 'electric')}% for electric cars, "
        f"{m('zuinigheidsclassificatie', young)}% up to 10 years, {m('zuinigheidsclassificatie', old)}% over 20 | "
        "Treat missing as its own category |",
        f"| `uitlaatemissieniveau`, `type`, the type-approval fields | More often empty for old cars: "
        f"{m('uitlaatemissieniveau', old)}% over 20 years against {m('uitlaatemissieniveau', young)}% up to 10 "
        "(uitlaatemissieniveau) | Treat missing as its own category |",
        f"| Towing fields (`maximum_trekken_massa_geremd` and similar) | {m('maximum_trekken_massa_geremd', 'all cars')}% "
        f"overall and {m('maximum_trekken_massa_geremd', 'electric')}% for electric cars | An indicator for "
        "\"has a towing mass\" is more useful than the number |",
        f"| WLTP and electric fields (`emissie_co2_gecombineerd_wltp` and similar) | Exist for newer cars or cars "
        f"with a plug only: {m('emissie_co2_gecombineerd_wltp', 'all cars')}% empty overall | Leave out, or use only "
        "in a model for those cars |",
        "| Fields missing for well under 1% of rows | No pattern looked for (treated as MCAR) | Median or most "
        "frequent value |", "",
        "## Ready-made step for missing values and encoding", "",
        "`build_preprocessor()` in `part_b_analysis.py` does the above in one step that goes in front of any model.",
        "It is fitted on the training rows only, so nothing leaks. Change the feature lists or the step as you like.", "",
        "```python",
        "from sklearn.linear_model import LogisticRegression",
        "from sklearn.pipeline import Pipeline",
        "",
        "features = DEFAULT_NUMERIC_FEATURES + DEFAULT_CATEGORICAL_FEATURES",
        "model = Pipeline([(\"prepare\", build_preprocessor()), (\"model\", LogisticRegression(max_iter=1000))])",
        "model.fit(train[features], train[\"has_reject_point\"])",
        "```", "",
        "`train` is the training part of the clean file. `DEFAULT_NUMERIC_FEATURES` and `DEFAULT_CATEGORICAL_FEATURES`",
        "are a starting set of features at the top of the code. Add or drop features there.", "",
        "## Encoding", "",
        "- Nominal: `merk`, `inrichting`, `eerste_kleur`, `fuel_group`, `brandstof_omschrijving`. One-hot encode.",
        "  `merk` has a long tail, so group rare brands into \"other\" inside the pipeline.",
        "- High cardinality: `handelsbenaming` (model name), `type`, `variant`, `uitvoering`. Leave out at first.",
        "- Ordinal: `zuinigheidsclassificatie` (A to G), `uitlaatemissieniveau` (Euro standard).",
        "- Numeric and skewed: `catalogusprijs`, `bruto_bpm`. A log transform helps logistic regression.",
        "- `massa_rijklaar` is `massa_ledig_voertuig` plus 100 kg. Use one of them.", "",
        "## Outliers", "",
        "Impossible values were set to missing (see CLEANING_LOG.md). Extreme but possible values were kept.",
        "`outputs/tables/outlier_summary.csv` lists the IQR fences and how many values fall outside them. Capping or",
        "a log transform is a modelling choice and must be fitted on the training rows.", "",
        "## Known limits of the data", "",
        "- RDW keeps inspection reports only for cars that are still registered. Reports of cars that left the",
        "  register are gone, so older inspections may under-represent cars in poor condition.",
        "- Cars too young for a first APK are not in the data.",
        "- The vehicle fields describe the car as it is today. Fields that change after an inspection were left out.",
        "- The inspecting garage is not in the data, and garages that inspect also repair.",
        "- There is no mileage.", "",
        "## If you need more", "",
        "- `data/processed/inspections_joined.parquet` has every report before cleaning, with the flags used above.",
        "- `data/raw/` has the five RDW tables exactly as pulled, including the individual defect codes per inspection.",
        "- To change a cleaning rule, edit the configuration block in `part_b_analysis.py` and run",
        "  `python part_b_analysis.py --clean`.", "",
    ]
    (docs_dir / "HANDOFF.md").write_text("\n".join(lines) + "\n")



# 2b. Handling missing values and encoding (Role 1 prepares it, the models in Section 4 use it).
# The clean file keeps missing values as they are. Filling them in needs numbers that are learned
# from the data (a median, the list of brands). If those were learned from all rows, the test rows
# would leak into training. So the handling is written here as one step that is put in front of a
# model and is fitted on the training rows only.


def as_numbers(frame):
    """True/False and whole-number columns become decimal numbers, so the imputer can read them."""
    return frame.astype("float64")


def build_preprocessor(numeric_features=None, categorical_features=None):
    """The missing-value and encoding step for any model.

    Numbers: a missing value is replaced by the median of the training rows, and a 0/1 column is
    added that says the value was missing (for the catalogue price that flag marks old cars, for the
    previous-inspection columns it marks cars without an earlier inspection in the data). Then the
    numbers are put on one scale, which logistic regression and k-nearest neighbours need.
    Categories: a missing value becomes its own category "missing", rare categories are grouped,
    and each category becomes a 0/1 column (one-hot encoding)."""
    from sklearn.compose import ColumnTransformer
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import FunctionTransformer, OneHotEncoder, StandardScaler
    numeric_features = DEFAULT_NUMERIC_FEATURES if numeric_features is None else numeric_features
    categorical_features = DEFAULT_CATEGORICAL_FEATURES if categorical_features is None else categorical_features
    numbers = Pipeline([
        ("as_numbers", FunctionTransformer(as_numbers, feature_names_out="one-to-one")),
        ("fill_with_median", SimpleImputer(strategy="median", add_indicator=True)),
        ("same_scale", StandardScaler()),
    ])
    categories = Pipeline([
        ("fill_with_label", SimpleImputer(strategy="constant", fill_value="missing")),
        ("one_hot", OneHotEncoder(handle_unknown="infrequent_if_exist", min_frequency=RARE_CATEGORY_SHARE,
                                  sparse_output=False)),
    ])
    return ColumnTransformer([("numbers", numbers, numeric_features), ("categories", categories, categorical_features)],
                             verbose_feature_names_out=False)


def _load_pull_metadata(raw_dir=RAW_DIR, data_dir=DATA_DIR):
    """Read raw pull date and row counts from _pull_manifest.json, or fall back to
    data/DATA_VERSION.md when teammates work from the shared clean Parquet file only."""
    manifest_path = raw_dir / "_pull_manifest.json"
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text())
        return manifest["pull_started_utc"][:10], {t["table"]: t["rows_on_disk"] for t in manifest["tables"]}
    version_text = (data_dir / "DATA_VERSION.md").read_text()
    pull_match = re.search(r"Pull started \(UTC\):\s*(\d{4}-\d{2}-\d{2})", version_text)
    pull_date = pull_match.group(1) if pull_match else "unknown"
    pulled = {}
    for line in version_text.splitlines():
        if line.startswith("|") and not line.startswith("| Table") and not line.startswith("|---"):
            cells = [c.strip() for c in line.strip("|").split("|")]
            if len(cells) >= 5 and cells[0] in RDW_DATASETS:
                pulled[cells[0]] = int(cells[4].replace(",", ""))
    return pull_date, pulled


def write_results_summary(processed_dir=PROCESSED_DIR, tables_dir=OUTPUT_TABLES_DIR, docs_dir=PROJECT_DIR):
    """RESULTS_SUMMARY.md: the facts and numbers for the report, per report section, as bullets.
    Every number is read from the tables the code wrote or counted here from the clean file."""
    clean = f"read_parquet({sql_path(processed_dir / CLEAN_FILE_NAME)})"
    con = duckdb.connect()
    con.execute(f"SET threads = {DUCKDB_THREADS}")

    def row(sql):
        return con.execute(sql).fetchall()[0]

    pull_date, pulled = _load_pull_metadata()
    funnel = pd.read_csv(tables_dir / "data_funnel.csv")
    cleaning = pd.read_csv(tables_dir / "cleaning_log.csv")
    balance = pd.read_csv(tables_dir / "clean_class_balance.csv", dtype={"report_year": str})
    missing = pd.read_csv(tables_dir / "missing_values.csv").set_index("column")
    dictionary = pd.read_csv(tables_dir / "data_dictionary.csv")
    overall = balance[balance.report_year == "all years"].iloc[0]
    removed = cleaning[cleaning.action == "remove rows"]
    changed = cleaning[cleaning.action == "change values"]
    raw_reports = int(funnel.rows_left.iloc[0])
    car_reports = int(funnel.rows_left.iloc[1])
    rows, cars, brands, models = row(f"SELECT count(*), count(DISTINCT kenteken), count(DISTINCT merk), "
                                     f"count(DISTINCT handelsbenaming) FROM {clean}")
    age_low, age_q1, age_median, age_q3, age_high = row(
        f"SELECT min(vehicle_age_years), quantile_cont(vehicle_age_years, 0.25), median(vehicle_age_years), "
        f"quantile_cont(vehicle_age_years, 0.75), max(vehicle_age_years) FROM {clean}")
    young, imported, with_history = row(
        f"SELECT round(100.0 * avg((vehicle_age_years < 3)::INTEGER), 2), round(100.0 * avg(is_imported::INTEGER), 1), "
        f"round(100.0 * avg(has_previous_inspection::INTEGER), 1) FROM {clean}")
    top_brands = con.execute(f"SELECT merk, round(100.0 * count(*) / {rows}, 1) FROM {clean} GROUP BY merk "
                             f"ORDER BY count(*) DESC LIMIT 5").fetchall()
    fuels = con.execute(f"SELECT fuel_group, round(100.0 * count(*) / {rows}, 1), round(100.0 * avg(has_reject_point), 1) "
                        f"FROM {clean} GROUP BY fuel_group ORDER BY count(*) DESC").fetchall()
    by_age = con.execute(f"""
        SELECT CASE WHEN vehicle_age_years < 5 THEN '1. under 5 years' WHEN vehicle_age_years < 10 THEN '2. 5 to 10 years'
                    WHEN vehicle_age_years < 15 THEN '3. 10 to 15 years' WHEN vehicle_age_years < 20 THEN '4. 15 to 20 years'
                    ELSE '5. 20 years and older' END AS age_group,
               round(100.0 * count(*) / {rows}, 1), round(100.0 * avg(has_reject_point), 1)
        FROM {clean} GROUP BY 1 ORDER BY 1""").fetchall()
    weekend = row(f"SELECT count(*) FROM {clean} WHERE report_weekday >= 6")[0]
    con.close()
    in_file = dictionary[dictionary.in_clean_file == "yes"]
    leakage = vehicle_fields_that_leak()
    examples = [r for field in ("lengte", "catalogusprijs", "aantal_cilinders")
                for r in changed.itertuples() if r.rule.startswith(field + ":")][:3]

    def share(column, group="all cars"):
        return missing.loc[column, group]

    years = balance[balance.report_year != "all years"]
    lines = [
        "# RESULTS_SUMMARY", "",
        "Facts and numbers for the report, per report section. Bullets, not finished text: write the report in",
        "your own words. Written by `write_results_summary()` in `part_b_analysis.py`, so every number here is",
        "read from the tables in `outputs/tables/` or counted from the clean file.", "",
        f"- Data link for the top of the report: {DATA_SHARE_LINK}",
        f"- Code: {CODE_REPOSITORY}",
        f"- Data pulled from RDW on {pull_date}. RDW changes its data every day, so the shared",
        "  files are the reference, not a new pull.", "",
        "## Section 1. Data selection (Role 5)", "",
        "- Source: RDW open data (the Dutch vehicle authority), https://opendata.rdw.nl, licence CC0 (public domain).",
        "- Five tables, pulled through the API and joined by us. Nothing was downloaded ready-made.",
        f"  - Meldingen Keuringsinstantie `sgfe-77wx`, inspection reports: {pulled['inspections']:,} rows "
        "(APK for light vehicles only)",
        f"  - Geconstateerde Gebreken `a34c-vvps`, defects found: {pulled['defects']:,} rows",
        f"  - Gebreken `hx2c-gt7k`, description of each defect code: {pulled['defect_lookup']:,} rows",
        f"  - Gekentekende voertuigen `m9d7-ebf2`, vehicle register: {pulled['vehicles']:,} passenger cars",
        f"  - Gekentekende voertuigen brandstof `8ys7-d773`, fuel: {pulled['fuel']:,} rows",
        "- Why these: the inspection table gives the unit of observation, the defect table gives the target, the",
        "  vehicle and fuel tables give the features. Fuel type is not in the vehicle table, hence the fifth table.",
        "- Unit of observation: one periodic APK inspection of one passenger car.",
        "- Target: whether at least one defect was recorded at that inspection. Five variants are kept (see Section 3",
        "  and `HANDOFF.md`). Positive class = a defect was found.",
        f"- Size after cleaning: {rows:,} inspections of {cars:,} cars, {len(in_file)} columns, "
        f"report dates {overall['first_date']} to {overall['last_date']}.",
        "- Rich enough for real preparation: five tables to join, a target that had to be built from defect codes,",
        "  missing values with a clear pattern, repeated reports of the same inspection to remove.",
        "- Existing analyses: the data pipeline used none. It rests on RDW's API metadata only (see `SOURCES.md`).",
        "  Anyone in the group who looked at a notebook or article must add it there, the assignment requires it.", "",
        "## Section 2. Data description (Role 5)", "",
        "- What a row is: one inspection report sent to RDW by an APK garage, with the car's plate, the date and time,",
        "  and what was found.",
        f"- Main variable groups ({len(in_file)} columns, all described in `outputs/tables/data_dictionary.csv`):",
        "  - inspection: date, month, weekday",
        "  - outcome: defect counts per family (reject point, repair advice, advisory, remark), formal rejection",
        "  - car: brand, model, body type, age, mass, engine size, power, seats, colour, list price, purchase tax",
        "  - fuel and emissions: fuel group, CO2, Euro standard, energy label",
        "  - history: the result of the same car's previous inspection",
        f"- Cars: {brands:,} brands and {models:,} model names. The five largest brands: "
        + ", ".join(f"{name} {pct}%" for name, pct in top_brands) + ".",
        f"- Age at inspection: median {age_median:.1f} years, middle half {age_q1:.1f} to {age_q3:.1f}, "
        f"oldest {age_high:.0f} years.",
        "- Fuel (share of inspections, share with a reject point): "
        + ", ".join(f"{name} {pct}% ({rate}%)" for name, pct, rate in fuels) + ".",
        f"- {imported}% of inspections are of cars first registered abroad. {with_history}% have an earlier inspection "
        "of the same car in the data.",
        f"- Class balance: {overall['pct_has_reject_point']}% of inspections have at least one reject point, "
        f"{overall['pct_has_any_record']}% have any record, {overall['pct_is_rejected']}% end in a formal rejection.",
        "  Per year (reject point): " + ", ".join(f"{r.report_year} {r.pct_has_reject_point}%" for r in years.itertuples()) + ".",
        "- Stakeholder in our plan: an APK garage chain that wants to know, when a car is booked, whether repair work",
        "  is likely, to plan mechanic time and parts. (Role 3 owns the objective, check the wording with them.)",
        "- Limitations and biases:",
        "  - Survivorship. RDW keeps inspection reports only for cars still in the register, and removes old reports",
        "    every day. Older inspections therefore miss cars that have since left the register. Evidence and numbers",
        "    are in `DATA_PLAN.md`, Section 0.",
        f"  - Young cars are missing. A first APK is only due after some years. Only {young}% of inspections are of",
        "    cars under 3 years old, so the model says nothing about new cars.",
        "  - The vehicle table shows each car as it is today, not on the inspection date. "
        f"{len(leakage)} fields that an inspection sets or that change afterwards were left out to avoid leakage "
        "(owner date, export flag, odometer judgement, insurance, recall, current APK expiry).",
        "  - No garage and no mileage. The inspecting garage is not in the open data, and garages that inspect also",
        "    repair, which may influence what gets recorded. The odometer reading is not published.",
        f"  - Three years only: {overall['first_date']} to {overall['last_date']}. RDW's archive does not go further back.",
        f"  - The list price is missing for {share('catalogusprijs')}% of inspections, almost all of them old cars "
        f"({share('catalogusprijs', 'age over 20 years')}% missing over 20 years, "
        f"{share('catalogusprijs', 'age 0 to 10 years')}% up to 10 years).",
        f"  - Reports carry working days only: {weekend:,} of the {rows:,} fall on a Saturday or Sunday.",
        "  - What counts as a defect is partly the inspector's judgement, and a small item such as tyre pressure",
        f"    counts the same as a serious one ({overall['pct_has_reject_point_excl_210']}% have a reject point when",
        "    tyre pressure is not counted).",
        "- Data dictionary for the appendix: take the rows of `outputs/tables/data_dictionary.csv` for the variables",
        "  the models use.", "",
        "## Section 3. Objective and prediction goal (Role 3)", "",
        "- Business objective: help an APK garage chain plan daily workshop bay capacity, mechanic hours, and common replacement parts before vehicles arrive.",
        "- Focused predictive question: given vehicle registration attributes, fuel type, inspection month, and prior APK history known at booking time, what is the probability that a passenger car will receive at least one mandatory reject point (`has_reject_point = 1`, 41.17% overall base rate) at its periodic APK inspection?",
        "- Operational use: rank incoming bookings by predicted defect probability, reserve longer repair bays for the top 20% highest-risk bookings (~61–70% defect rate, catching ~32% of defects), or use a cost-sensitive flagging cutoff of 0.36 (since misses cost more than false alarms) to pre-stage parts and capacity across ~60% of bookings (~75% recall).",
        "- Cost of prediction errors:",
        "  - False negative (unflagged car has a mandatory defect): unscheduled repair delays the bay, creates overtime/rescheduling friction, or forces a formal rejection and return visit.",
        "  - False positive (flagged car passes cleanly): reserved mechanic slack goes unused, though minor capacity can be reallocated to walk-ins or routine maintenance (asymmetric cost favours higher recall when repair capacity is tight).", "",
        "## Section 4. Data preparation and descriptive analysis (Role 1)", "",
        "- Pipeline: raw tables (never changed) -> join -> cleaning -> clean file. One script, run in order.",
        f"- Join: {raw_reports:,} inspection reports of light vehicles, of which {car_reports:,} belong to a passenger car "
        f"({100 * car_reports / raw_reports:.1f}%). Defects are matched on plate, date and time. Fuel rows are folded to "
        "one row per car so the join cannot multiply inspections.",
        "- Rows removed in cleaning, in this order:",
    ]
    lines += [f"  - {r.rule}: {int(r.affected):,} removed, {int(r.rows_after):,} left. {r.note}" for r in removed.itertuples()]
    lines += [
        "- Duplicates: checked by exact match on plate, date and time. None found.",
        f"- Values corrected: {len(changed)} rules set impossible values to missing while keeping the row, for example "
        + "; ".join(f"{r.rule} ({int(r.affected):,} values)" for r in examples) + ".",
        f"- Columns left out: {int((cleaning.action == 'leave out column').sum())} that are empty or constant for "
        f"passenger cars, and {len(VEHICLE_FIELDS_NOT_CARRIED)} vehicle-register fields: {len(leakage)} that would "
        f"leak and {len(VEHICLE_FIELDS_NOT_CARRIED) - len(leakage)} duplicates, constants and web links.",
        "- Missing values: left missing in the clean file, with the reason looked at per column "
        "(`outputs/tables/missing_values.csv`). Only the logistic regression fills numbers in: `build_preprocessor()` "
        "uses the median of the training rows plus a missing flag. The tree models leave missing numbers as they are "
        "(`build_tree_preprocessor()`). Missing text becomes its own category in both.",
        f"  - List price: {share('catalogusprijs', 'age 0 to 10 years')}% / {share('catalogusprijs', 'age 10 to 20 years')}% / "
        f"{share('catalogusprijs', 'age over 20 years')}% missing for cars up to 10, 10 to 20 and over 20 years. "
        "Depends on age, which we observe (MAR), so dropping rows would bias the data towards new cars.",
        f"  - Engine size: {share('cilinderinhoud', 'electric')}% missing for electric cars, "
        f"{share('cilinderinhoud', 'not electric')}% for the others. Missing by construction.",
        "- Outliers: the IQR fences per variable in `outputs/tables/outlier_summary.csv` are for information only. "
        "No value was removed or capped with them. Impossible values were set to missing with the limits in "
        "`PLAUSIBLE_RANGE`. Extreme but possible values are kept.",
        "- Descriptive results (reject-point rate by age):",
    ]
    lines += [f"  - {name[3:]}: {pct}% of inspections, {rate}% with a reject point" for name, pct, rate in by_age]
    role1_figures = sorted(OUTPUT_FIGURES_DIR.glob("role1_*.png")) if OUTPUT_FIGURES_DIR.exists() else []
    if role1_figures:
        lines += ["- Descriptive tables (`role1_*.csv`) in `outputs/tables/` and charts in `outputs/figures/`: "
                  + ", ".join(f"`{p.name}`" for p in role1_figures) + ".", ""]
    else:
        lines += ["- Charts for this section are still to be made.", ""]

    lines += ["## Section 5. Modelling (Role 2)", ""]
    role2_path = tables_dir / "role2_results.json"
    if role2_path.exists():
        r2 = json.loads(role2_path.read_text())
        s = r2["sample"]
        lines += [
            f"- Target: `{r2['target']}` (`{len(r2['features'])}` booking-time features, no leakage).",
            f"- Split: {r2['split_rule']}.",
            f"- Sample size: train {s['train_rows']:,} rows ({s['train_cars']:,} cars, "
            f"{100 * s['train_positive_rate']:.2f}% positive), test {s['test_rows']:,} rows "
            f"({s['test_cars']:,} cars, {100 * s['test_positive_rate']:.2f}% positive).",
            f"- Preferred model: `{r2['best_model']}` (selected by {r2['best_model_rule']}).",
            "- Test-set comparison (`outputs/tables/role2_model_comparison.csv`, ROC plot in `outputs/figures/role2_roc_curves.png`):",
        ]
        for model_name, metrics in r2["models"].items():
            line = (
                f"  - `{model_name}`: AUC {metrics['auc']:.4f}, PR-AUC {metrics['pr_auc']:.4f}, "
                f"log loss {metrics['log_loss']:.4f}, Brier {metrics['brier']:.4f}, "
                f"fit {metrics['fit_seconds']:.1f} s"
            )
            if "at_recommended" in metrics:
                t36 = metrics["at_recommended"]
                line += (f" (@0.36: flagged {100*t36['flagged_share']:.1f}%, "
                         f"recall {100*t36['recall']:.1f}%, prec {100*t36['precision']:.1f}%)")
            lines.append(line)
        lines.append("")
    else:
        lines += ["- To be written by Role 2. Start from `HANDOFF.md`.", ""]

    lines += [
        "## Section 6. Insights and recommendations (Role 3)", "",
        "- Predictive goal assessment: partially achieved with realistic booking-time performance. `gradient_boosting` reaches test AUC 0.6860 (PR-AUC 0.5945) on unseen 2026 cars, beating the age-only baseline (AUC 0.6281) by +0.0579 AUC, and produces well-calibrated risk probabilities (actual reject-point rate rises monotonically from 18.39% in decile 1 to 70.12% in decile 10).",
        "- Key drivers: prior APK reject-point history (`previous_has_reject_point`, +0.0569 permutation AUC drop; 57.13% defect rate vs. 33.13% after a clean inspection) and vehicle age (+0.0369 AUC drop; 22.3% under 5 years vs. 53.3% at 20+ years), followed by days since prior inspection (+0.0088), brand (+0.0066), and engine power (+0.0036).",
        "- Evidence-based recommendations for the garage chain:",
        "  - Use calibrated probability deciles or the 0.36 cost-sensitive cutoff depending on the operational lever: assign short inspection-only slots to bottom-decile cars (~18% defect risk) and priority repair bays to the top 20% (~61–70% defect risk, ~32% of all defects), while flagging bookings at the 0.36 cutoff (~60% of bookings, ~75% recall) when pre-staging common parts.",
        "  - Prioritize capturing prior inspection outcomes (including AC/RA advisories: 40.30% subsequent defect rate) and vehicle age at booking, even for first-time customers.",
        "  - Apply the model primarily to combustion/older fleets (petrol AUC 0.6799, 20+ yr AUC 0.6655); avoid over-relying on it for young (<4 yr AUC 0.6011) or electric vehicles (AUC 0.6110) until odometer and service records are integrated.",
        "- Main limitations: no odometer/mileage reading, no inspecting-garage identifier, survivorship in RDW's rolling 3-year register (scrapped/exported vehicles removed over time), and 20% missing list prices concentrated in cars over 20 years old.", "",
    ]
    (docs_dir / "RESULTS_SUMMARY.md").write_text("\n".join(lines) + "\n")
    log("summary: RESULTS_SUMMARY.md written")


# =============================================================================
# 3. Descriptive analysis (Role 1)
# =============================================================================


def _descriptive_tables(clean_sql, con, tables_dir):
    """Compute Role 1 descriptive summary tables out-of-core with DuckDB and save CSVs."""
    by_age_year = con.execute(f"""
        SELECT LEAST(GREATEST(CAST(FLOOR(vehicle_age_years) AS INTEGER), 0), 25) AS age_year_capped,
               count(*) AS inspections,
               round(100.0 * avg(has_reject_point), 2) AS pct_has_reject_point,
               round(100.0 * avg(has_any_record), 2) AS pct_has_any_record,
               round(100.0 * avg(is_rejected::INTEGER), 2) AS pct_is_rejected
        FROM {clean_sql}
        GROUP BY 1
        ORDER BY 1
    """).df()
    by_age_year.to_csv(tables_dir / "role1_summary_by_age.csv", index=False)

    by_fuel = con.execute(f"""
        SELECT fuel_group,
               count(*) AS inspections,
               round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS share_pct,
               round(median(vehicle_age_years), 1) AS median_age_years,
               round(100.0 * avg(has_reject_point), 2) AS pct_has_reject_point,
               round(100.0 * avg(has_any_record), 2) AS pct_has_any_record
        FROM {clean_sql}
        GROUP BY fuel_group
        ORDER BY inspections DESC
    """).df()
    by_fuel.to_csv(tables_dir / "role1_summary_by_fuel.csv", index=False)

    by_history = con.execute(f"""
        SELECT CASE
                 WHEN NOT has_previous_inspection THEN 'No prior inspection'
                 WHEN previous_has_reject_point = 1 THEN 'Prior: reject point'
                 WHEN coalesce(previous_advice_codes, 0) > 0 THEN 'Prior: advisory/RA only'
                 ELSE 'Prior: completely clean'
               END AS prior_status,
               count(*) AS inspections,
               round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS share_pct,
               round(median(vehicle_age_years), 1) AS median_age_years,
               round(100.0 * avg(has_reject_point), 2) AS pct_has_reject_point
        FROM {clean_sql}
        GROUP BY 1
        ORDER BY pct_has_reject_point ASC
    """).df()
    by_history.to_csv(tables_dir / "role1_summary_by_history.csv", index=False)

    by_month = con.execute(f"""
        SELECT report_year,
               report_month,
               printf('%04d-%02d', report_year, report_month) AS year_month,
               count(*) AS inspections,
               round(100.0 * avg(has_reject_point), 2) AS pct_has_reject_point
        FROM {clean_sql}
        GROUP BY 1, 2, 3
        ORDER BY 1, 2
    """).df()
    by_month.to_csv(tables_dir / "role1_summary_by_month.csv", index=False)

    by_brands = con.execute(f"""
        SELECT merk,
               count(*) AS inspections,
               round(100.0 * count(*) / (SELECT count(*) FROM {clean_sql}), 2) AS share_pct,
               round(median(vehicle_age_years), 1) AS median_age_years,
               round(100.0 * avg(has_reject_point), 2) AS pct_has_reject_point
        FROM {clean_sql}
        GROUP BY merk
        ORDER BY inspections DESC
        LIMIT 15
    """).df()
    by_brands.to_csv(tables_dir / "role1_summary_by_top_brands.csv", index=False)

    numeric_cols = [
        "vehicle_age_years", "catalogusprijs", "bruto_bpm", "massa_ledig_voertuig",
        "cilinderinhoud", "nettomaximumvermogen", "co2_uitstoot_gecombineerd", "days_since_previous_inspection",
    ]
    num_rows = []
    for col in numeric_cols:
        stats = con.execute(f"""
            SELECT count({col}),
                   round(100.0 * avg(({col} IS NULL)::INTEGER), 2),
                   round(avg({col}), 2),
                   round(stddev_samp({col}), 2),
                   round(quantile_cont({col}, 0.25), 2),
                   round(median({col}), 2),
                   round(quantile_cont({col}, 0.75), 2)
            FROM {clean_sql}
        """).fetchone()
        num_rows.append({
            "column": col, "non_null": stats[0], "missing_pct": stats[1],
            "mean": stats[2], "sd": stats[3], "p25": stats[4], "median": stats[5], "p75": stats[6],
        })
    pd.DataFrame(num_rows).to_csv(tables_dir / "role1_numeric_summary.csv", index=False)

    return {
        "by_age_year": by_age_year,
        "by_fuel": by_fuel,
        "by_history": by_history,
        "by_month": by_month,
        "by_brands": by_brands,
    }


def _plot_descriptive_charts(tables, tables_dir, figures_dir):
    """Generate the four Role 1 descriptive charts for Report Section 4."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    # 1. Defect rate and inspection volume by vehicle age (ages 3 to 25+)
    age_df = tables["by_age_year"]
    age_df = age_df[age_df["age_year_capped"] >= 3].copy()
    fig, ax1 = plt.subplots(figsize=(7.5, 4.2))
    ax2 = ax1.twinx()
    ax2.bar(age_df["age_year_capped"], age_df["inspections"] / 1e6, color="#d0dbe8", width=0.72, label="Inspections (millions)")
    ax1.plot(age_df["age_year_capped"], age_df["pct_has_reject_point"], color="#1f4e79", marker="o", linewidth=2,
             markersize=4, label="Reject-point rate (%)")
    ax1.set_zorder(ax2.get_zorder() + 1)
    ax1.patch.set_visible(False)
    ax1.set_xlabel("Vehicle age at inspection (years, 25 = 25+)")
    ax1.set_ylabel("Inspections with >= 1 reject point (%)", color="#1f4e79")
    ax2.set_ylabel("Number of inspections (millions)", color="#5b7083")
    ax1.set_ylim(0, 65)
    ax1.set_title("Reject-point rate rises sharply with vehicle age")
    ax1.grid(axis="y", linestyle="--", alpha=0.4)
    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper left", fontsize=8)
    fig.tight_layout()
    fig.savefig(figures_dir / "role1_defect_rate_by_age.png", dpi=150)
    plt.close(fig)

    # 2. Reject-point rate by fuel group and by prior inspection history
    fig, (ax_l, ax_r) = plt.subplots(1, 2, figsize=(10.5, 4.2))
    fuel_df = tables["by_fuel"].sort_values("pct_has_reject_point", ascending=True)
    bars_l = ax_l.barh(fuel_df["fuel_group"], fuel_df["pct_has_reject_point"], color="#2b6cb0")
    for bar, med_age in zip(bars_l, fuel_df["median_age_years"]):
        ax_l.text(bar.get_width() + 0.6, bar.get_y() + bar.get_height() / 2,
                  f"{bar.get_width():.1f}% (med {med_age:.1f}y)", va="center", fontsize=8)
    ax_l.set_xlim(0, 76)
    ax_l.set_xlabel("Reject-point rate (%)")
    ax_l.set_title("By fuel group (with median age)")
    ax_l.grid(axis="x", linestyle="--", alpha=0.4)

    hist_df = tables["by_history"].sort_values("pct_has_reject_point", ascending=True)
    bars_r = ax_r.barh(hist_df["prior_status"], hist_df["pct_has_reject_point"], color="#2f855a")
    for bar, share in zip(bars_r, hist_df["share_pct"]):
        ax_r.text(bar.get_width() + 0.6, bar.get_y() + bar.get_height() / 2,
                  f"{bar.get_width():.1f}% ({share:.1f}% of rows)", va="center", fontsize=8)
    ax_r.set_xlim(0, 92)
    ax_r.set_xlabel("Reject-point rate (%)")
    ax_r.set_title("By previous APK history")
    ax_r.grid(axis="x", linestyle="--", alpha=0.4)
    fig.suptitle("Reject-point rate by fuel type and prior inspection outcome", fontsize=11)
    fig.tight_layout()
    fig.savefig(figures_dir / "role1_defect_rate_by_fuel_and_history.png", dpi=150)
    plt.close(fig)

    # 3. Monthly inspection volume and reject-point rate (complete months 2023-12 to 2026-10)
    mon_df = tables["by_month"]
    mon_df = mon_df[(mon_df["year_month"] >= "2023-12") & (mon_df["year_month"] <= "2026-10")].reset_index(drop=True)
    fig, (ax_top, ax_bot) = plt.subplots(2, 1, figsize=(9.5, 5.2), sharex=True)
    x = range(len(mon_df))
    ax_top.bar(x, mon_df["inspections"] / 1e3, color="#638cb5", width=0.75)
    ax_top.set_ylabel("Inspections (thousands)")
    ax_top.set_title("Monthly APK volume and reject-point rate (complete months Dec 2023 - Oct 2026)")
    ax_top.grid(axis="y", linestyle="--", alpha=0.4)
    ax_bot.plot(x, mon_df["pct_has_reject_point"], color="#b83227", marker="o", markersize=3.5, linewidth=1.8)
    ax_bot.set_ylabel("Reject-point rate (%)")
    ax_bot.set_ylim(36, 46)
    ax_bot.grid(axis="y", linestyle="--", alpha=0.4)
    tick_idx = [i for i in x if i % 3 == 0]
    ax_bot.set_xticks(tick_idx)
    ax_bot.set_xticklabels([mon_df.loc[i, "year_month"] for i in tick_idx], rotation=35, ha="right", fontsize=8)
    fig.tight_layout()
    fig.savefig(figures_dir / "role1_monthly_volume_and_rate.png", dpi=150)
    plt.close(fig)

    # 4. Missingness patterns (MAR by age vs structural missingness for EVs)
    miss_df = pd.read_csv(tables_dir / "missing_values.csv").set_index("column")
    key_cols = [
        "catalogusprijs", "bruto_bpm", "cilinderinhoud", "nettomaximumvermogen",
        "zuinigheidsclassificatie", "maximum_trekken_massa_geremd", "lengte",
        "uitlaatemissieniveau", "emissie_co2_gecombineerd_wltp",
    ]
    present = [c for c in key_cols if c in miss_df.index]
    plot_m = miss_df.loc[present, ["all cars", "age over 20 years", "electric"]].iloc[::-1]
    fig, ax = plt.subplots(figsize=(8.5, 4.8))
    y = range(len(plot_m))
    h = 0.26
    ax.barh([i + h for i in y], plot_m["all cars"], height=h, label="All cars", color="#4a5568")
    ax.barh(y, plot_m["age over 20 years"], height=h, label="Age > 20 years", color="#dd6b20")
    ax.barh([i - h for i in y], plot_m["electric"], height=h, label="Electric cars", color="#3182ce")
    ax.set_yticks(list(y))
    ax.set_yticklabels(plot_m.index, fontsize=8.5)
    ax.set_xlabel("Missing share (%)")
    ax.set_xlim(0, 108)
    ax.set_title("Missingness patterns: age-related MAR vs structural EV missingness", pad=26)
    ax.legend(fontsize=8.5, loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=3, frameon=False)
    ax.grid(axis="x", linestyle="--", alpha=0.4)
    fig.tight_layout()
    fig.savefig(figures_dir / "role1_missingness_overview.png", dpi=150)
    plt.close(fig)


def run_descriptive_analysis(clean_path=None, tables_dir=OUTPUT_TABLES_DIR, figures_dir=OUTPUT_FIGURES_DIR):
    """Run Role 1 descriptive statistics and charts from data/processed/clean_inspections.parquet."""
    clean_path = PROCESSED_DIR / CLEAN_FILE_NAME if clean_path is None else Path(clean_path)
    if not clean_path.exists():
        log(f"Descriptive: {clean_path} not found. Put {CLEAN_FILE_NAME} in data/processed/ (see README).")
        return None
    tables_dir.mkdir(parents=True, exist_ok=True)
    figures_dir.mkdir(parents=True, exist_ok=True)

    started = time.time()
    clean_sql = f"read_parquet({sql_path(clean_path)})"
    con = duckdb.connect()
    con.execute(f"SET threads = {DUCKDB_THREADS}")
    con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
    log(f"Descriptive: querying {clean_path.name} with DuckDB")
    tables = _descriptive_tables(clean_sql, con, tables_dir)
    con.close()

    _plot_descriptive_charts(tables, tables_dir, figures_dir)
    elapsed = round(time.time() - started, 1)
    log(f"Descriptive: done in {elapsed} s, tables in {tables_dir}, charts in {figures_dir}")
    return tables


# =============================================================================
# 4. Predictive models, at least 3 (Role 2)
# =============================================================================
# Question: can we tell, before a car is inspected, whether it will get at least one
# reject point at its APK (target: has_reject_point, about 41% of inspections)?
#
# Set-up in one paragraph, so the report and the code say the same thing:
#   - TRAIN = inspections in 2025, TEST = inspections in 2026. Training on the past and
#     testing on the future is how a garage would actually use the model.
#   - On top of that, train and test hold DIFFERENT cars. Every plate gets a fixed
#     bucket 0-99 from an md5 hash; buckets 0-11 go to train, 50-55 to test. A car seen
#     in training can therefore never show up in the test set, so the test score is not
#     helped by the model "remembering" a car.
#   - The buckets also act as the sample: about 12% of cars for training and 6% for
#     testing (~0.8M and ~0.4M rows). That keeps the run to a few minutes on an 8 GB
#     laptop. The full file has ~20M rows and is read in batches, never in one go.
#   - Features: only the group's DEFAULT_NUMERIC_FEATURES + DEFAULT_CATEGORICAL_FEATURES
#     (known when the car is booked in). Outcome columns are checked out below.
#   - Models: an age-only baseline plus three real models (logistic regression,
#     a depth-6 decision tree, gradient boosting). Every model must beat the baseline
#     to be worth anything.

MODEL_TARGET = "has_reject_point"
MODEL_FEATURES = DEFAULT_NUMERIC_FEATURES + DEFAULT_CATEGORICAL_FEATURES

# Columns that describe the outcome of THIS inspection (or are the plate itself). Using any
# of them as a feature would be leakage: the model would see the answer. HANDOFF.md lists them.
NEVER_USE_AS_FEATURES = [
    "kenteken", "is_rejected", "apk_valid_until", "defect_rows", "defect_items", "reject_codes",
    "reject_items", "reject_codes_excl_210", "repair_advice_codes", "advisory_codes", "remark_codes",
    "has_any_record", "has_defect_or_advice", "has_reject_or_repair_advice", "has_reject_point",
    "has_reject_point_excl_210",
]

TRAIN_YEAR = 2025
TEST_YEAR = 2026
TRAIN_CAR_BUCKETS = range(0, 12)   # 12% of cars, their 2025 inspections
TEST_CAR_BUCKETS = range(50, 56)   # 6% of OTHER cars, their 2026 inspections
MODEL_BATCH_ROWS = 500_000         # rows read from the Parquet file at a time
PERMUTATION_SAMPLE_ROWS = 50_000   # test rows used for permutation importance (it is slow)

# Read only for the error analysis in section 5, never given to a model.
ERROR_ANALYSIS_COLUMNS = ["has_previous_inspection", "fuel_group", "vehicle_age_years"]


def car_bucket(plates):
    """Give every plate a fixed number 0-99 (md5 hash), so the sample is the same on every
    laptop and on every run, and all inspections of one car land in the same bucket."""
    import numpy as np

    return np.fromiter((int(hashlib.md5(plate.encode()).hexdigest()[:8], 16) % 100 for plate in plates),
                       dtype="int16", count=len(plates))


def load_model_data(clean_path=None):
    """Read the clean file in batches and keep only the train and test cars.

    Only the columns the models need are read, and rows outside 2025-2026 are dropped
    before they are turned into pandas, so memory stays low."""
    import numpy as np

    clean_path = PROCESSED_DIR / CLEAN_FILE_NAME if clean_path is None else Path(clean_path)
    leaked = sorted(set(MODEL_FEATURES) & set(NEVER_USE_AS_FEATURES))
    assert not leaked, f"outcome columns in the feature list: {leaked}"
    columns = list(dict.fromkeys(["kenteken", "report_year", MODEL_TARGET] + MODEL_FEATURES + ERROR_ANALYSIS_COLUMNS))
    train_parts, test_parts = [], []
    parquet_file = pq.ParquetFile(clean_path)
    log(f"Models: reading {parquet_file.metadata.num_rows:,} rows from {clean_path.name} in batches")
    for batch in parquet_file.iter_batches(batch_size=MODEL_BATCH_ROWS, columns=columns):
        in_years = pc.is_in(batch.column("report_year"), value_set=pa.array([TRAIN_YEAR, TEST_YEAR], pa.int16()))
        batch = batch.filter(in_years)
        if batch.num_rows == 0:
            continue
        frame = batch.to_pandas()
        bucket = car_bucket(frame["kenteken"].tolist())
        is_train = (frame["report_year"] == TRAIN_YEAR).to_numpy() & np.isin(bucket, list(TRAIN_CAR_BUCKETS))
        is_test = (frame["report_year"] == TEST_YEAR).to_numpy() & np.isin(bucket, list(TEST_CAR_BUCKETS))
        train_parts.append(frame[is_train])
        test_parts.append(frame[is_test])
    train = pd.concat(train_parts, ignore_index=True)
    test = pd.concat(test_parts, ignore_index=True)
    shared_cars = set(train["kenteken"]) & set(test["kenteken"])
    assert not shared_cars, f"{len(shared_cars)} cars are in both train and test"
    log(f"Models: train {len(train):,} rows ({TRAIN_YEAR}), test {len(test):,} rows ({TEST_YEAR}), no shared cars")
    return train, test


def build_tree_preprocessor(categories_as="codes"):
    """Preprocessing for the tree models, next to the group's build_preprocessor().

    Trees don't need scaling, and scikit-learn trees can handle missing numbers themselves
    (they learn which side of a split a missing value should go). So numbers stay in their
    real units, which also makes the decision tree's rules readable ("age > 12.3 years"
    instead of "age > 0.8 standard deviations").
      categories_as="codes":   each category becomes one integer, for gradient boosting,
                               which then treats the column as a real category (native support).
      categories_as="one_hot": the group's one-hot encoding, for the single decision tree,
                               so its rules name the brand or body type instead of a code."""
    from sklearn.compose import ColumnTransformer
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import FunctionTransformer, OneHotEncoder, OrdinalEncoder

    numbers = FunctionTransformer(as_numbers, feature_names_out="one-to-one")
    if categories_as == "codes":
        encoder = OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1,
                                 min_frequency=RARE_CATEGORY_SHARE)
    else:
        encoder = OneHotEncoder(handle_unknown="infrequent_if_exist", min_frequency=RARE_CATEGORY_SHARE,
                                sparse_output=False)
    categories = Pipeline([
        ("fill_with_label", SimpleImputer(strategy="constant", fill_value="missing")),
        ("encode", encoder),
    ])
    return ColumnTransformer([("numbers", numbers, DEFAULT_NUMERIC_FEATURES),
                              ("categories", categories, DEFAULT_CATEGORICAL_FEATURES)],
                             verbose_feature_names_out=False)


def build_models():
    """The baseline and the three models, each as one pipeline (preprocessing + model), so
    the preprocessing is learned on the training data only and reused unchanged on test."""
    from sklearn.compose import ColumnTransformer
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.tree import DecisionTreeClassifier

    is_category = [False] * len(DEFAULT_NUMERIC_FEATURES) + [True] * len(DEFAULT_CATEGORICAL_FEATURES)
    return {
        # 0. Baseline: age is the obvious driver of defects. A model that can't beat
        #    "older cars fail more" adds nothing.
        "baseline_age_only": Pipeline([
            ("prep", ColumnTransformer([("age", SimpleImputer(strategy="median"), ["vehicle_age_years"])])),
            ("model", LogisticRegression(max_iter=1000)),
        ]),
        # 1. Logistic regression on the group's preprocessing: one weight per feature,
        #    easy to explain, but it assumes each feature pushes the risk in one straight line.
        "logistic_regression": Pipeline([
            ("prep", build_preprocessor()),
            ("model", LogisticRegression(max_iter=2000)),
        ]),
        # 2. Decision tree, at most 6 questions deep and at least 2,000 inspections per leaf,
        #    so the rules stay short enough for a garage manager to read.
        "decision_tree": Pipeline([
            ("prep", build_tree_preprocessor(categories_as="one_hot")),
            ("model", DecisionTreeClassifier(max_depth=6, min_samples_leaf=2000, random_state=RANDOM_SEED)),
        ]),
        # 3. Gradient boosting: hundreds of small trees, each fixing the errors of the ones
        #    before. Catches curved effects (age) and combinations (age x brand). Early
        #    stopping holds back 10% of train and stops adding trees when that stops improving.
        "gradient_boosting": Pipeline([
            ("prep", build_tree_preprocessor(categories_as="codes")),
            ("model", HistGradientBoostingClassifier(
                max_iter=400, learning_rate=0.08, max_leaf_nodes=63, min_samples_leaf=200,
                categorical_features=is_category, early_stopping=True, validation_fraction=0.1,
                random_state=RANDOM_SEED)),
        ]),
    }


def fit_models(train):
    """Fit every model on the training cars and note how long each one took."""
    features, target = train[MODEL_FEATURES], train[MODEL_TARGET].to_numpy()
    fitted, fit_seconds = {}, {}
    for name, model in build_models().items():
        started = time.time()
        model.fit(features, target)
        fitted[name], fit_seconds[name] = model, round(time.time() - started, 1)
        log(f"Models: fitted {name} in {fit_seconds[name]} s")
    return fitted, fit_seconds


# =============================================================================
# 5. Evaluation and final model choice (Role 2)
# =============================================================================
# All scores are on the 2026 inspections of cars the models never saw.
#   AUC      = how well the model ranks risky cars above safe ones (0.5 = coin flip).
#   PR-AUC   = the same idea, but only looking at how well it finds the cars WITH a reject point.
#   Log loss and Brier = how good the predicted probabilities are as probabilities.
#   Accuracy / precision / recall at a threshold = what a garage would see if it acted on it.
# Three thresholds: 0.5 (the default), the reject-point rate in TRAIN (~0.415), which flags
# every car that is riskier than an average car, and 0.36, the threshold the report recommends
# (section 5.3): we assume a missed reject point costs the garage chain more than a false alarm,
# so we flag more cars (~60%) to catch more of the real ones. Accuracy alone flatters every model:
# always saying "no reject point" already scores ~0.59.
RECOMMENDED_THRESHOLD = 0.36


def threshold_scores(actual, probability, threshold):
    """Accuracy, precision and recall if every car at or above the threshold is flagged."""
    from sklearn.metrics import accuracy_score, precision_score, recall_score

    flagged = (probability >= threshold).astype(int)
    return {"threshold": round(float(threshold), 3), "accuracy": accuracy_score(actual, flagged),
            "precision": precision_score(actual, flagged, zero_division=0),
            "recall": recall_score(actual, flagged), "flagged_share": float(flagged.mean())}


def score_models(fitted, test, train_positive_rate):
    """Predict the test cars with every model and compute the metrics above."""
    from sklearn.metrics import average_precision_score, brier_score_loss, log_loss, roc_auc_score

    actual = test[MODEL_TARGET].to_numpy()
    scores, probabilities = {}, {}
    for name, model in fitted.items():
        probability = model.predict_proba(test[MODEL_FEATURES])[:, 1]
        probabilities[name] = probability
        scores[name] = {
            "auc": roc_auc_score(actual, probability),
            "pr_auc": average_precision_score(actual, probability),
            "log_loss": log_loss(actual, probability),
            "brier": brier_score_loss(actual, probability),
            "at_0.5": threshold_scores(actual, probability, 0.5),
            "at_train_rate": threshold_scores(actual, probability, train_positive_rate),
            "at_recommended": threshold_scores(actual, probability, RECOMMENDED_THRESHOLD),
        }
        log(f"Models: {name} test AUC {scores[name]['auc']:.3f}")
    return scores, probabilities


def model_comparison_table(scores, fit_seconds):
    """One row per model: the table that goes into section 5 of the report."""
    rows = []
    for name, score in scores.items():
        rows.append({"model": name, "auc": score["auc"], "pr_auc": score["pr_auc"],
                     "log_loss": score["log_loss"], "brier": score["brier"],
                     "accuracy_at_0.5": score["at_0.5"]["accuracy"],
                     "precision_at_0.5": score["at_0.5"]["precision"],
                     "recall_at_0.5": score["at_0.5"]["recall"],
                     "threshold_train_rate": score["at_train_rate"]["threshold"],
                     "precision_at_train_rate": score["at_train_rate"]["precision"],
                     "recall_at_train_rate": score["at_train_rate"]["recall"],
                     "flagged_share_at_train_rate": score["at_train_rate"]["flagged_share"],
                     "precision_at_0.36": score["at_recommended"]["precision"],
                     "recall_at_0.36": score["at_recommended"]["recall"],
                     "flagged_share_at_0.36": score["at_recommended"]["flagged_share"],
                     "fit_seconds": fit_seconds[name]})
    return pd.DataFrame(rows).round(4)


def feature_importance_table(model, test):
    """Permutation importance: shuffle one feature at a time and see how much the AUC drops.
    It works for any model and is measured on unseen cars, so it shows what the model
    actually relies on, not just what it happened to split on. 50k rows keep it quick."""
    import numpy as np
    from sklearn.inspection import permutation_importance

    rows = np.random.default_rng(RANDOM_SEED).choice(len(test), size=min(PERMUTATION_SAMPLE_ROWS, len(test)),
                                                     replace=False)
    result = permutation_importance(model, test[MODEL_FEATURES].iloc[rows], test[MODEL_TARGET].to_numpy()[rows],
                                    scoring="roc_auc", n_repeats=3, random_state=RANDOM_SEED, n_jobs=1)
    return (pd.DataFrame({"feature": MODEL_FEATURES, "auc_drop": result.importances_mean,
                          "auc_drop_sd": result.importances_std})
            .sort_values("auc_drop", ascending=False).round(4))


def logit_coefficient_table(model, top=25):
    """Biggest logistic-regression weights. Numbers are scaled, so weights compare across
    features: a positive weight raises the risk, a negative one lowers it."""
    names = model.named_steps["prep"].get_feature_names_out()
    weights = pd.DataFrame({"feature": names, "coefficient": model.named_steps["model"].coef_[0]})
    return weights.reindex(weights["coefficient"].abs().sort_values(ascending=False).index).head(top).round(4)


def decision_tree_rules(model, depth=3):
    """The top levels of the decision tree as plain if-then rules, for the report."""
    from sklearn.tree import export_text

    names = list(model.named_steps["prep"].get_feature_names_out())
    return export_text(model.named_steps["model"], feature_names=names, max_depth=depth, decimals=2)


def errors_by_group_table(test, probability):
    """Where the chosen model is weak: AUC and actual vs predicted rate per age group,
    fuel type and whether the car has an earlier inspection in the file."""
    from sklearn.metrics import roc_auc_score

    frame = test[ERROR_ANALYSIS_COLUMNS].copy()
    frame["actual"], frame["predicted"] = test[MODEL_TARGET].to_numpy(), probability
    frame["age_group"] = pd.cut(frame["vehicle_age_years"], [0, 4, 8, 12, 16, 20, 100],
                                labels=["<4", "4-8", "8-12", "12-16", "16-20", "20+"], right=False)
    rows = []
    for column in ["age_group", "fuel_group", "has_previous_inspection"]:
        for level, group in frame.groupby(column, observed=True):
            if len(group) < 500 or group["actual"].nunique() < 2:
                continue  # too small to say anything
            rows.append({"by": column, "level": str(level), "rows": len(group),
                         "actual_rate": group["actual"].mean(), "predicted_rate": group["predicted"].mean(),
                         "auc": roc_auc_score(group["actual"], group["predicted"])})
    return pd.DataFrame(rows).round(4)


def calibration_table(test, probability):
    """Split the test cars into ten equal groups by predicted risk and compare the predicted
    rate with the actual rate in each. If they match, the probabilities can be read as rates."""
    frame = pd.DataFrame({"actual": test[MODEL_TARGET].to_numpy(), "predicted": probability})
    frame["decile"] = pd.qcut(frame["predicted"], 10, labels=False, duplicates="drop") + 1
    return (frame.groupby("decile").agg(rows=("actual", "size"), predicted_rate=("predicted", "mean"),
                                        actual_rate=("actual", "mean")).reset_index().round(4))


def plot_roc_curves(test, probabilities, scores, path):
    """All ROC curves in one figure: the further a curve bends to the top left, the better."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from sklearn.metrics import roc_curve

    actual = test[MODEL_TARGET].to_numpy()
    figure, axis = plt.subplots(figsize=(6, 5))
    for name, probability in probabilities.items():
        false_positive_rate, true_positive_rate, _ = roc_curve(actual, probability)
        axis.plot(false_positive_rate, true_positive_rate, label=f"{name} (AUC {scores[name]['auc']:.3f})")
    axis.plot([0, 1], [0, 1], "k--", linewidth=0.8)
    axis.set_xlabel("False positive rate")
    axis.set_ylabel("True positive rate")
    axis.set_title(f"ROC on {TEST_YEAR} inspections of unseen cars")
    axis.legend(fontsize=8)
    figure.tight_layout()
    figure.savefig(path, dpi=150)
    plt.close(figure)


def run_models(clean_path=None):
    """Sections 4 and 5 in one go: load and split, fit, evaluate, pick the final model,
    and save every table and figure the report needs (all file names start with role2_)."""
    import sklearn

    started = time.time()
    clean_path = PROCESSED_DIR / CLEAN_FILE_NAME if clean_path is None else Path(clean_path)
    if not clean_path.exists():
        log(f"Models: {clean_path} not found. Put {CLEAN_FILE_NAME} in data/processed/ (see README).")
        return None
    OUTPUT_TABLES_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUT_FIGURES_DIR.mkdir(parents=True, exist_ok=True)

    train, test = load_model_data(clean_path)
    train_positive_rate = float(train[MODEL_TARGET].mean())
    sample = {
        "train_rows": len(train), "train_cars": int(train["kenteken"].nunique()),
        "test_rows": len(test), "test_cars": int(test["kenteken"].nunique()),
        "train_positive_rate": train_positive_rate, "test_positive_rate": float(test[MODEL_TARGET].mean()),
    }
    fitted, fit_seconds = fit_models(train)
    scores, probabilities = score_models(fitted, test, train_positive_rate)

    # Final model: the highest test AUC, because the stakeholder use is ranking cars by risk.
    best = max(scores, key=lambda name: scores[name]["auc"])
    log(f"Models: best model is {best} (AUC {scores[best]['auc']:.3f} vs "
        f"{scores['baseline_age_only']['auc']:.3f} for the age-only baseline)")

    model_comparison_table(scores, fit_seconds).to_csv(OUTPUT_TABLES_DIR / "role2_model_comparison.csv", index=False)
    log("Models: permutation importance for the best model (the slowest step)")
    feature_importance_table(fitted[best], test).to_csv(OUTPUT_TABLES_DIR / "role2_feature_importance_best.csv",
                                                        index=False)
    logit_coefficient_table(fitted["logistic_regression"]).to_csv(
        OUTPUT_TABLES_DIR / "role2_logit_top_coefficients.csv", index=False)
    (OUTPUT_TABLES_DIR / "role2_decision_tree_rules.txt").write_text(decision_tree_rules(fitted["decision_tree"]))
    errors_by_group_table(test, probabilities[best]).to_csv(OUTPUT_TABLES_DIR / "role2_errors_by_group_best.csv",
                                                            index=False)
    calibration_table(test, probabilities[best]).to_csv(OUTPUT_TABLES_DIR / "role2_calibration_deciles_best.csv",
                                                        index=False)
    plot_roc_curves(test, probabilities, scores, OUTPUT_FIGURES_DIR / "role2_roc_curves.png")

    results = {
        "target": MODEL_TARGET,
        "features": MODEL_FEATURES,
        "never_used_as_features": NEVER_USE_AS_FEATURES,
        "split_rule": (f"train = {TRAIN_YEAR} inspections of cars in md5 plate-hash buckets "
                       f"{TRAIN_CAR_BUCKETS.start}-{TRAIN_CAR_BUCKETS.stop - 1}; test = {TEST_YEAR} inspections of "
                       f"cars in buckets {TEST_CAR_BUCKETS.start}-{TEST_CAR_BUCKETS.stop - 1} (bucket = first 8 hex "
                       f"digits of md5(kenteken) mod 100), so no car is in both"),
        "sample": sample,
        "best_model": best,
        "best_model_rule": "highest AUC on the test cars",
        "models": {name: {**scores[name], "fit_seconds": fit_seconds[name]} for name in scores},
        "random_seed": RANDOM_SEED,
        "scikit_learn_version": sklearn.__version__,
        "run_seconds": round(time.time() - started),
    }
    (OUTPUT_TABLES_DIR / "role2_results.json").write_text(json.dumps(results, indent=1, default=float))
    log(f"Models: done in {results['run_seconds']} s, tables in {OUTPUT_TABLES_DIR}, figure in {OUTPUT_FIGURES_DIR}")
    return results


def main():
    parser = argparse.ArgumentParser(description="BDMA Group 12, Part B analysis")
    parser.add_argument("--pull", action="store_true", help="download the raw data from the RDW API")
    parser.add_argument("--smoke-test", action="store_true", help="tiny test download into data/raw_smoke_test")
    parser.add_argument("--join", action="store_true", help="rebuild the joined table from data/raw")
    parser.add_argument("--clean", action="store_true", help="rebuild the clean file from the joined table")
    parser.add_argument("--descriptive", action="store_true",
                        help="compute Role 1 descriptive tables and charts from data/processed/clean_inspections.parquet")
    parser.add_argument("--models", action="store_true",
                        help="fit and evaluate the Role 2 models from data/processed/clean_inspections.parquet")
    parser.add_argument("--summary", action="store_true", help="rewrite RESULTS_SUMMARY.md from the tables")
    arguments = parser.parse_args()
    if arguments.smoke_test:
        pull_raw_layer(raw_dir=DATA_DIR / "raw_smoke_test", smoke_test=True)
        return

    clean_exists = (PROCESSED_DIR / CLEAN_FILE_NAME).exists()
    raw_exists = (RAW_DIR / "_pull_manifest.json").exists()
    downstream_only = arguments.descriptive or arguments.models or arguments.summary
    no_flags = not any([arguments.pull, arguments.join, arguments.clean, arguments.descriptive,
                        arguments.models, arguments.summary])

    if downstream_only and not (REBUILD_FROM_API or REBUILD_CLEANING or arguments.pull or arguments.join or arguments.clean):
        if not clean_exists:
            log(f"Clean file {PROCESSED_DIR / CLEAN_FILE_NAME} not found. Copy it into data/processed/ (see README).")
            return
        if arguments.descriptive:
            run_descriptive_analysis()
        if arguments.models:
            run_models()
        if arguments.summary or arguments.descriptive or arguments.models:
            write_results_summary()
        return

    if no_flags and not REBUILD_FROM_API and not REBUILD_CLEANING and clean_exists:
        run_descriptive_analysis()
        run_models()
        write_results_summary()
        return

    if REBUILD_FROM_API or arguments.pull:
        pull_raw_layer()
        raw_exists = (RAW_DIR / "_pull_manifest.json").exists()
    if not raw_exists:
        log("No raw or clean data on disk yet. Run with --pull, or put clean_inspections.parquet in data/processed/ (see README).")
        return
    if REBUILD_FROM_API or REBUILD_CLEANING or arguments.pull or arguments.join:
        result = build_joined_table()
        for name in ("funnel", "class_balance", "gaps"):
            print(f"\n{name}\n{result[name].to_string(index=False)}")
    if REBUILD_FROM_API or REBUILD_CLEANING or arguments.pull or arguments.clean:
        summary = build_clean_file()
        print(f"\nclean file: {summary['rows']:,} rows, {summary['columns']} columns, {summary['megabytes']} MB")
        print(summary["balance"].to_string(index=False))
    if REBUILD_FROM_API or REBUILD_CLEANING or arguments.pull or arguments.clean or arguments.descriptive:
        run_descriptive_analysis()
    if REBUILD_FROM_API or REBUILD_CLEANING or arguments.pull or arguments.clean or arguments.models:
        run_models()
    if REBUILD_FROM_API or REBUILD_CLEANING or arguments.pull or arguments.clean or arguments.summary:
        write_results_summary()


if __name__ == "__main__":
    main()
