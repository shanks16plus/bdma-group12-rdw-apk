# DATA_VERSION

Written by `part_b_analysis.py`. Do not edit by hand.

- Pull started (UTC): 2026-11-25T11:24:29+00:00
- Pull finished (UTC): 2026-11-25T12:18:51+00:00
- Last report date included: 20261124
- Source: RDW open data, https://opendata.rdw.nl, licence CC0
- Every column of every table is stored as text, exactly as the API sends it.
- RDW refreshes these tables every morning and removes reports of vehicles that
  left the register, so a fresh pull will not match exactly. The files in the shared
  group folder are the single source of truth.

## Raw layer (`data/raw/`)

| Table | RDW dataset | Filter at the API | Rows by count(*) before the pull | Rows on disk | Files | MB | RDW refresh (UTC) |
|---|---|---|---:|---:|---:|---:|---|
| inspections | sgfe-77wx | `soort_erkenning_keuringsinstantie = 'AL' AND meld_datum_door_keuringsinstantie <= 20261124` | 23,556,297 | 23,556,297 | 54 | 235.7 | 2026-11-25T07:52:41+00:00 |
| defects | a34c-vvps | `soort_erkenning_keuringsinstantie = 'AL' AND meld_datum_door_keuringsinstantie <= 20261124` | 22,722,305 | 22,722,305 | 54 | 169.8 | 2026-11-25T07:52:34+00:00 |
| vehicles | m9d7-ebf2 | `voertuigsoort = 'Personenauto'` | 10,841,737 | 10,841,737 | 26 | 535.6 | 2026-11-25T07:38:27+00:00 |
| fuel | 8ys7-d773 | `(none, whole table)` | 17,071,503 | 17,071,503 | 38 | 176.2 | 2026-11-25T07:36:11+00:00 |
| defect_lookup | hx2c-gt7k | `(none, whole table)` | 1,002 | 1,002 | 1 | 0.0 | 2026-09-10T06:32:10+00:00 |

## Exact API queries

Base URL `https://opendata.rdw.nl/resource/<dataset id>.json`. Parameters as sent:

**inspections** (`sgfe-77wx`)

- count before the pull: `{"$select": "meld_datum_door_keuringsinstantie AS report_date, count(*) AS row_count", "$where": "soort_erkenning_keuringsinstantie = 'AL' AND meld_datum_door_keuringsinstantie <= 20261124", "$group": "meld_datum_door_keuringsinstantie", "$order": "meld_datum_door_keuringsinstantie", "$limit": 50000}`
- rows: `{"$where": "soort_erkenning_keuringsinstantie = 'AL' AND meld_datum_door_keuringsinstantie = <YYYYMMDD>", "$limit": 50000}`

**defects** (`a34c-vvps`)

- count before the pull: `{"$select": "meld_datum_door_keuringsinstantie AS report_date, count(*) AS row_count", "$where": "soort_erkenning_keuringsinstantie = 'AL' AND meld_datum_door_keuringsinstantie <= 20261124", "$group": "meld_datum_door_keuringsinstantie", "$order": "meld_datum_door_keuringsinstantie", "$limit": 50000}`
- rows: `{"$where": "soort_erkenning_keuringsinstantie = 'AL' AND meld_datum_door_keuringsinstantie = <YYYYMMDD>", "$limit": 50000}`

**vehicles** (`m9d7-ebf2`)

- count before the pull: `{"$select": "count(*) AS row_count", "$where": "voertuigsoort = 'Personenauto'"}`
- rows: `{"$where": "voertuigsoort = 'Personenauto' AND kenteken > '<last plate>'", "$order": "kenteken", "$limit": 25000}`

**fuel** (`8ys7-d773`)

- count before the pull: `{"$select": "count(*) AS row_count", "$where": ""}`
- rows: `{"$where": "kenteken > '<last plate>'", "$order": "kenteken, brandstof_volgnummer", "$limit": 50000}`

**defect_lookup** (`hx2c-gt7k`)

- count before the pull: `{"$select": "count(*) AS row_count"}`
- rows: `{"$order": "gebrek_identificatie", "$limit": 50000}`

## Processed layer (`data/processed/`)

| File | Rows | Columns | MB | SHA-256 |
|---|---:|---:|---:|---|
| inspections_joined.parquet | 20,975,094 | 137 | 915.0 | `6afe2b62305b12c4ff67b6c7cd2179c4b76b03f22b811b450bf7b741486809b9` |
| clean_inspections.parquet | 20,444,989 | 97 | 912.7 | `51280296ee06d110c8a4c8b77b7501a9c5ae0f0a1cff9d10c998983d2a0c1b8d` |

