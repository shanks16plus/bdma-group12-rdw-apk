# BDMA Group 12, Part B

Group project for Big Data Management and Analytics (BM04BIM), RSM 2026-27.

We predict whether a passenger car gets at least one defect at its periodic APK inspection, using RDW open data.

## Data

Five RDW open data tables (licence CC0), pulled through the API.

- Meldingen Keuringsinstantie (`sgfe-77wx`), one row per inspection report
- Geconstateerde Gebreken (`a34c-vvps`), one row per defect code found
- Gebreken (`hx2c-gt7k`), the description of each defect code
- Gekentekende voertuigen (`m9d7-ebf2`), vehicle details
- Gekentekende voertuigen brandstof (`8ys7-d773`), fuel type

Inspections and defects join on licence plate, report date, report time and approval type. Vehicles and fuel join on licence plate.

The data is too large for GitHub, so the `data/` folder is ignored. `data/DATA_VERSION.md` states exactly which pull the group uses.

## Structure

- `part_b_analysis.py` is the full analysis, in the same order as the report sections
- `part_b_analysis.ipynb` is the modular notebook companion importing `part_b_analysis.py` section by section
- `requirements.txt` lists the Python packages with exact versions
- `DATA_PLAN.md` is the data plan from Phase 0, with its verification
- `HANDOFF.md` describes the clean file for the modelling stage
- `CLEANING_LOG.md` lists every cleaning step
- `outputs/tables/` and `outputs/figures/` hold the tables and charts behind the numbers in the report

## Setup

```
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python part_b_analysis.py
```

## Getting the data (teammates)

1. Download `clean_inspections.parquet` from the shared Google Drive folder "BDMA Group 12 - RDW APK data": https://drive.google.com/drive/folders/1FpiOfiIiIjKbIljoQogaB4HOOW_vEAjz
2. Put it in `data/processed/` inside this repo.
3. Read `HANDOFF.md` first. It explains the columns, the target variants and what must not be used as a feature.

`CLEANING_LOG.md` lists every cleaning step with its counts. `outputs/tables/data_dictionary.csv` describes every column. `data/DATA_VERSION.md` has the checksum of the file, so you can check you hold the same version.

## Rebuilding (not needed for modelling)

- `python part_b_analysis.py --pull` downloads the raw data again from the RDW API (about an hour, about 1 GB), then joins and cleans it. RDW changes its data every day, so a new pull will not match the shared file exactly.
- `python part_b_analysis.py --join` rebuilds the joined table from `data/raw/`.
- `python part_b_analysis.py --clean` rebuilds the clean file from the joined table. The cleaning rules are in the configuration block at the top of `part_b_analysis.py`.
