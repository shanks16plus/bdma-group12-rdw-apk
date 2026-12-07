# SOURCES

Everything the data part of this project rests on. Each group member adds what they used for their own part.

## Data

All data comes from RDW open data, https://opendata.rdw.nl, published under the CC0 licence (public domain).
It was pulled through the API on 2026-11-25. The exact queries, row counts and file checksums are in
`data/DATA_VERSION.md`.

| Table | RDW dataset id | Page |
|---|---|---|
| Meldingen Keuringsinstantie (inspection reports) | sgfe-77wx | https://opendata.rdw.nl/d/sgfe-77wx |
| Geconstateerde Gebreken (defects found) | a34c-vvps | https://opendata.rdw.nl/d/a34c-vvps |
| Gebreken (defect codes) | hx2c-gt7k | https://opendata.rdw.nl/d/hx2c-gt7k |
| Gekentekende voertuigen (vehicle register) | m9d7-ebf2 | https://opendata.rdw.nl/d/m9d7-ebf2 |
| Gekentekende voertuigen brandstof (fuel) | 8ys7-d773 | https://opendata.rdw.nl/d/8ys7-d773 |

The shared copy of the cleaned data: https://drive.google.com/drive/folders/1FpiOfiIiIjKbIljoQogaB4HOOW_vEAjz

## Course material

- BM04BIM Big Data Management and Analytics 2026-27, group project description (Project.pdf).
- Lecture slides. Session 1 for CRISP-DM, selection bias and data leakage. Session 2 for the data pipeline
  (raw data, cleaning, transformation, analysis, output). Session 3 for missing values (MCAR, MAR, MNAR),
  duplicates and outliers.

## Existing analyses of this data

The data pull, join and cleaning used no public notebook, article or existing analysis of the RDW data.
Field names and types were read from RDW's own API metadata. The meaning of the defect code families
(reject point, repair advice RA, advisory AC, remark OP) was read from the code descriptions in RDW's
defect table and checked against the data: every rejected inspection carries at least one reject-point code.
It has not been checked against an official RDW document yet.

Anyone in the group who looked at an existing analysis for their part must list it here. The assignment
treats an undisclosed source as plagiarism.

## Software

Python 3.12 with the packages in `requirements.txt`. DuckDB does the joins and the cleaning on disk,
pandas and scikit-learn are used for the tables and the preprocessing step.

## Use of AI

- Gemini (Google) explored the RDW API and wrote the first version of `DATA_PLAN.md`.
- Claude Code (Anthropic) checked that plan against the live API, wrote the download, join and cleaning code
  in `part_b_analysis.py`, and wrote the generated documents (`HANDOFF.md`, `CLEANING_LOG.md`,
  `RESULTS_SUMMARY.md`, the data dictionary).
- Antigravity / Gemini (Google) completed Section 3 descriptive analysis tables and charts (`run_descriptive_analysis()`),
  standalone `--summary` support, the modular `part_b_analysis.ipynb` companion notebook, and the Part B report and deck.
- Antigravity / Gemini (Google) completed Section 3 descriptive analysis tables and charts (`run_descriptive_analysis()`),
  standalone `--summary` support, the modular `part_b_analysis.ipynb` companion notebook, and the Part B report and deck.
- What was checked and corrected in the first plan is listed in `DATA_PLAN.md`, Section 0.
- The group is responsible for the content and must be able to explain every step. The rules that
  decide what is removed or changed are in the configuration block at the top of the code.
