# BDMA Group 12, Part B

Group project for Big Data Management and Analytics (BM04BIM), RSM 2026-27.

We predict whether a car gets a defect at its APK inspection, using RDW open data.

## Data

Three RDW open data tables, pulled through the API and joined on licence plate (kenteken) and inspection date and time.

- Meldingen Keuringsinstantie, one row per APK inspection
- Geconstateerde Gebreken, one row per defect found
- Gekentekende voertuigen, vehicle details

The data is too large for GitHub, so the `data/` folder is ignored. Run the code to pull it locally.

## Structure

- `part_b_analysis.py` is the full analysis, in the same order as the report sections
- `requirements.txt` lists the Python packages

## Setup

```
pip install -r requirements.txt
python part_b_analysis.py
```
