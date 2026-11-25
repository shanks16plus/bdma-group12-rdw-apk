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
- `requirements.txt` lists the Python packages with exact versions
- `DATA_PLAN.md` is the data plan from Phase 0, with its verification

## Setup

```
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python part_b_analysis.py
```

`python part_b_analysis.py --pull` downloads the raw data again from the RDW API (about an hour, about 2 GB). Teammates do not need to do this. They copy the shared files from the group OneDrive into `data/`. Instructions follow with the handoff file.
