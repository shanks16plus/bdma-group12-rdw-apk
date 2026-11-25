# DATA_PLAN.md — Phase 0 Exploration & Data Acquisition Plan

**Project:** BDMA Group 12, Part B (BM04BIM, RSM, Erasmus University)  
**Research Question:** Predict whether a passenger car (`Personenauto`) will have at least one defect recorded at its periodic APK inspection (`APK Lichte voertuigen`), using RDW Open Data (CC0 Public Domain).  
**Exploration Date:** 2026-11-25 (RDW API snapshots last updated 2026-11-23)

---

## 0. Verification status (read this first)

Gemini (an AI assistant) wrote this plan on 2026-11-25 from a one-day sample. The same day Claude Code (another AI assistant) checked it claim by claim against the live RDW API. The evidence is saved under `data/explore/verify/` (not in git). Where this section and a later section disagree, this section is right.

**Confirmed**

| Claim | Evidence |
|---|---|
| Dataset ids, row counts, column counts (11, 8, 8, 98, 36), licence CC0 | Live metadata and count(*). Every sum in Sections 2 and 3 recomputed |
| Under `AL` the only report type is `periodieke controle` | Group-by on the full table |
| The join key (kenteken, report date, report time, approval type) matches 100% | The sample day and three other dates: no defect row without its inspection, no duplicate key |
| A rejection is coded `vervaldatum_keuring = 0`, never missing, and every rejected report has at least one reject-point code | Column statistics of the full table, the sample day and three other dates |
| The base rates T1 to T6 in Section 5 | Recomputed exactly (N = 26,356) |
| The sample day is typical | 757 days of APK light reports: 42.2% have a reject-point code, pooled and on the sample day |
| Inspections exist only for plates still in the vehicle table | Random samples of 4,000 plates on four dates: 15,999 of 16,000 found |
| No report date needs more than one request | The busiest date (2026-06-03) has 39,875 reports, the limit is 50,000 |
| The numbers in this plan come from code | 222 of 256 appear verbatim in script output. The other 34 are rounded or derived and were recomputed |

**Corrected**

| Was | Is | Why |
|---|---|---|
| `export_indicator = Ja` for 11.1% (mid-2024) and 6.2% (mid-2025) | 8.8% (December 2023), 7.4% (June 2024), 5.0% (June 2025), 1.6% (June 2026) | The first test took the first 1,000 plates in plate order, which are old cars. Random samples correct it. The conclusion stands: the field changes after the inspection and must not be a feature |
| "RDW purges scrapped vehicles", "direct proof" of survivorship bias | Reports of old dates disappear every day, together with their vehicles | That is what the counts show. Why a vehicle left the register is not in the data |
| "Rolling 3-year archive", "about 35 complete months" | Complete from Monday 2023-11-27. 34 complete months (2024-01 to 2026-10). Older rows are remnants | Daily counts |
| 754 active numeric codes, classes adding up to 981 of 1,002 | 753 active three-digit codes. A further 40 codes (two digits, most with a letter) were missed, and two of them (`48A`, `50A`) are real defects in the data | Lookup table and a count per code over the full table |
| T4 = "numeric codes only" | T4 = any code other than AC, RA and OP | Otherwise `48A` and `50A` are lost |
| "39.95% of approved cars have reject-point defects" | 39.84% (10,265 of 25,764) on the first-of-day base | The 39.95% came from a table with a different base |
| The transmission table matches only 32% of cars | Not valid, to be tested again | The test looked up 50 type-approval numbers for 100 cars |
| A brand effect "even at equal age" | Raw rates only | The comparison was not age-controlled |
| Vehicle table read with `$offset` paging | Read in plate order | With `$offset` a page deep in the table took up to 38 seconds. In plate order 50,000 rows take about 5 seconds |

**Still provisional**

- Every share in Section 6.1 and the missing-value labels come from one day. Phase 2 recomputes them on the full data.
- The rule "first inspection per car per calendar year" in Section 3 is untested. Phase 1 measures the gaps between inspections of the same car before the flag is defined.
- The legal names of the code families and the APK interval rules in Section 8 are not sourced yet. They go into `SOURCES.md` with an RDW reference.
- English meanings for the 98 vehicle and 36 fuel fields come with the Phase 2 data dictionary. RDW publishes no descriptions for the vehicle fields in the API metadata.

---

## 1. System Resources & Environment

| Resource | Measured Value | Notes |
|---|---|---|
| **Disk (`df -h ~`)** | **113 GiB available** of 460 GiB (74% used), measured 2026-11-25 after a restart | Earlier readings the same day were 15, 64 and 71 GiB free. The storage cap stays in force (under 8 GB raw, under 10 GB for all of `data/`, over 20 GB free). |
| **RAM (`hw.memsize`)** | **16 GB** (`17,179,869,184` bytes) | All full-table joins and aggregations will run out-of-core via **DuckDB** on compressed Parquet so full tables never sit in RAM at once. |
| **Python Environment** | Python 3.12.13 in `.venv/` | Core packages installed and pinned in `requirements.txt`: `pandas==3.1.1`, `duckdb==2.0.1`, `pyarrow==26.0.1`, `scikit-learn==1.9.1`, `statsmodels==0.15.0`, `matplotlib==3.11.2`, `seaborn==0.13.2`, `requests==2.34.2`, `python-dotenv==1.2.4`. |

---

## 2. Core RDW Datasets & Verified API Schemas

All five dataset IDs were verified directly via `https://opendata.rdw.nl/api/views/<id>.json` and `count(*)` queries (licence: **CC0 / Public Domain**):

| Role | RDW Dataset Name | Dataset ID | Total Rows (API) | Columns | Date Span |
|---|---|---|---:|---:|---|
| Inspections | Meldingen Keuringsinstantie | `sgfe-77wx` | 24,930,571 | 11 | `20220602` – `20261123` (complete from 2023-11-27, older rows are remnants, see 3.2) |
| Defects found | Geconstateerde Gebreken | `a34c-vvps` | 24,612,204 | 8 | `20220602` – `20261123` |
| Defect lookup | Gebreken | `hx2c-gt7k` | 1,002 | 8 | Reference table (790 active, 212 retired codes) |
| Vehicles | Gekentekende_voertuigen | `m9d7-ebf2` | 16,892,752 | 98 | Current register snapshot (10,839,415 `Personenauto`) |
| Fuel & emissions | Gekentekende_voertuigen_brandstof | `8ys7-d773` | 17,067,466 | 36 | Verified ID; multi-row per plate for hybrids/bi-fuel |

### 2.1 Exploration Sample Summary

To inspect every column without guessing field names or downloading bulk exports, we pulled **one complete recent weekday (`2026-11-19`)** across all columns of `sgfe-77wx` and `a34c-vvps`, all matching `m9d7-ebf2` and `8ys7-d773` records for those plates, plus the full `hx2c-gt7k` lookup table, stored as `zstd`-compressed Parquet under `data/explore/` (**2.85 MB total**):

| Exploration File | Rows | Cols | Parquet Size (zstd) | Empirical Bytes/Row |
|---|---:|---:|---:|---:|
| `explore_inspections.parquet` | 31,557 | 11 | 322.5 KB | 10.5 B/row |
| `explore_defects_found.parquet` | 30,952 | 8 | 237.3 KB | 7.9 B/row |
| `explore_defect_lookup.parquet` | 1,002 | 8 | 25.8 KB | 26.4 B/row |
| `explore_vehicles.parquet` | 31,120 | 88* | 1,863.6 KB | 61.3 B/row |
| `explore_fuel.parquet` | 33,532 | 35* | 482.7 KB | 14.7 B/row |

*\*Socrata JSON omits columns that are 100% null across every row in a sample (10 cols in `m9d7-ebf2`, 1 col in `8ys7-d773`); all 98 and 36 schema fields are catalogued in Section 8.*

---

## 3. Unit of Observation, Inspection Types & Historical Window

### 3.1 Exact Values of Inspection Type Fields (`sgfe-77wx`, Full Table)

Across all 24,930,571 rows in `sgfe-77wx`, there are **exactly 9 combinations** of `(soort_erkenning_keuringsinstantie, soort_erkenning_omschrijving, soort_melding_ki_omschrijving)`:

| `soort_erkenning_keuringsinstantie` | `soort_erkenning_omschrijving` | `soort_melding_ki_omschrijving` | Full-Table Rows | Scope Decision |
|---|---|---|---:|---|
| **`AL`** | **APK Lichte voertuigen** | **`periodieke controle`** | **23,527,623** | **KEEP at API** (only report type under `AL`) |
| `AZ` | APK Zware voertuigen | `periodieke controle` | 1,058,273 | Exclude at API (heavy vehicles >3,500 kg) |
| `TA` | Controleapparaten | `periodieke controle` | 161,495 | Exclude at API (tachographs) |
| `TA` | Controleapparaten | `inbouw` | 109,742 | Exclude at API (tachographs) |
| `TA` | Controleapparaten | `manipulatie tacho` | 60,467 | Exclude at API (tachographs) |
| `LP` | Gasinstallaties | `inbouw` | 6,716 | Exclude at API (LPG installation) |
| `TA` | Controleapparaten | `uitbouw` | 3,181 | Exclude at API (tachographs) |
| `TA` | Controleapparaten | `zegelverbreking tacho` | 2,757 | Exclude at API (tachographs) |
| `AT` | APK-Landbouw | `periodieke controle` | 317 | Exclude at API (agricultural vehicles) |

**Key findings from the exploration sample (`2026-11-19`):**
1. Within `AL` (`APK Lichte voertuigen`, 29,741 rows on `2026-11-19`), `soort_melding_ki_omschrijving` is **100% `'periodieke controle'`** — RDW does not put "goedkeuring vs afkeuring" in `soort_melding_ki_omschrijving`. Instead, formal rejection (`afkeuring`) is encoded by **`vervaldatum_keuring == 0`** (2.24% of passenger-car `AL` reports; 100% of those have mandatory numeric defects).
2. `AL` includes **89.1% `Personenauto`** (26,496 rows), **10.9% `Bedrijfsauto`** (light commercial vans ≤3,500 kg, 3,242 rows), and **0.01% `Driewielig motorrijtuig`** (3 rows). Filtering `m9d7-ebf2` to `voertuigsoort = 'Personenauto'` at the API cleanly isolates passenger cars during the join while letting us count and flag non-passenger `AL` rows in the data funnel.
3. **Same-day re-inspections exist:** On `2026-11-19`, 139 passenger cars (279 rows) had 2–3 `AL` inspections on the same day. **87.1% (121/139)** followed the exact rejection-then-pass pattern (`vervaldatum_keuring == 0` at first visit → repaired → passing `vervaldatum_keuring` hours later). This confirms why we must **flag (not delete) the first periodic inspection per car per calendar year** (and flag same-day / short-interval re-inspections) so re-inspections do not double-count or leak into modelling.

### 3.2 RDW Rolling Archive Window (`sgfe-77wx` `AL` by Year)

| Year | `sgfe-77wx` (`AL`) Rows | `a34c-vvps` (`AL`) Rows | Coverage Notes |
|---:|---:|---:|---|
| 2022 | 46,164 | 41,822 | Remnants: two full days in June 2022 and a thin trickle |
| 2023 | 579,414 | 518,840 | Complete from Monday **2023-11-27**. Before that 0 to 4 reports a day |
| **2024** | **7,527,497** | **7,091,795** | **Complete calendar year** (514k–700k/month; August summer dip) |
| **2025** | **7,938,969** | **7,777,119** | **Complete calendar year** (519k–748k/month) |
| **2026** | **7,435,579** | **7,266,631** | **Complete YTD through 2026-11-23** (494k–782k/month) |
| **Total `AL`** | **23,527,623** | **22,696,207** | **34 complete months (`2024-01` to `2026-10`), plus 2023 from 27 November and November 2026 to the 23rd** |

**How the archive behaves.** The data is complete from Monday 2023-11-27 (24,330 reports that day), three years before the pull. Older rows are remnants: two full days (2022-06-02 and 2022-06-03, about 22,700 reports each) and about 1,350 scattered reports up to 2023-11-26, together with about 4,500 defect rows that have no inspection (4,228 of them on 2022-08-23). They are pulled and flagged, not used for modelling by default. Saturdays and Sundays carry almost no reports (fewer than 10 a day).

**Unit of Observation:** One periodic APK inspection (`soort_erkenning_keuringsinstantie = 'AL'`) of a registered passenger car (`voertuigsoort = 'Personenauto'`), with the default modelling filter selecting the **first `AL` inspection per `kenteken` per calendar year** (non-first inspections kept in `data/processed/clean_inspections.parquet` with `is_first_inspection_in_year = False` and `is_same_day_reinspection` flags).

*The calendar-year rule is not tested yet. Phase 1 measures the gaps between consecutive inspections of the same car on the full data and compares it with a rule based on the days since a rejection, before the flag is defined.*

---

## 4. Join Keys, Match Rates & Survivorship/Bias Investigation

| Join | Exact Join Key | Measured Match Rate | Key Format & Edge-Case Findings |
|---|---|---:|---|
| `a34c-vvps` → `sgfe-77wx` | `(kenteken, meld_datum_door_keuringsinstantie, meld_tijd_door_keuringsinstantie, soort_erkenning_keuringsinstantie)` | **100.00%** (30,952 / 30,952) | `meld_tijd` is integer HHMM without leading zero (3 digits before 10:00, e.g. `949`; 4 digits from 10:00, e.g. `1404`). Normalize to 4-char zero-padded string `HHMM`. Including `soort_erkenning_keuringsinstantie` eliminates all 16/31,557 same-minute collisions (all were heavy vehicles getting `AZ` + `TA` simultaneously), yielding **0 duplicates**. Confirmed on three other dates (2024-06-12, 2025-06-11, 2026-06-10): no defect row without its inspection, no duplicate key, no code repeated within a report. Both tables must be normalised the same way (padding only one side loses 12.5% of the matches). |
| `a34c-vvps` → `hx2c-gt7k` | `gebrek_identificatie` | **100.00%** (30,952 / 30,952) | `hx2c-gt7k` has 1,002 unique `gebrek_identificatie` codes (1:1 lookup). |
| `sgfe-77wx` → `m9d7-ebf2` | `kenteken` | **100.00%** on `2026-11-19` (31,557/31,557). On random samples of 4,000 plates per date: 3,999 (2023-12-13), 4,000 (2024-06-12), 4,000 (2025-06-11), 4,000 (2026-06-10) | **Survivorship and leakage.** Inspection reports exist only for plates that are still in the vehicle table, and reports of old dates disappear every day (about 2,000 between the refreshes of 24 and 25 November 2026; 2.4% to 2.8% of mid-2025 reports were gone within 15 months). Exported vehicles stay in the table with `export_indicator = 'Ja'`. That share is **8.8%** for reports of December 2023, **7.4%** for June 2024, **5.0%** for June 2025 and **1.6%** for June 2026, so the field is set after the inspection and must not be a feature. (The 11.1% and 6.2% first reported here came from the first 1,000 plates in plate order, which are old cars.) The data does not say why a vehicle left the register. |
| `sgfe-77wx` (`AL`) → `8ys7-d773` | `kenteken` (pre-aggregated 1 row/plate) | **100.00%** for `AL` (29,741 / 29,741) | Only unpowered heavy trailers under `AZ` lack fuel rows (46.7% match for `AZ`). Among passenger cars, **88.7%** have 1 fuel row, **11.3%** have 2 rows (`Benzine+Elektriciteit` 10.2%, `Benzine+LPG` 0.8%, `Diesel+Elektriciteit` 0.2%), and **0.02%** have 3 rows. We **must aggregate `8ys7-d773` to 1 row per `kenteken`** before joining to avoid multiplying inspection rows. |

---

## 5. Defect Lookup Taxonomy & Target Variable Definition

Inspecting all 1,002 codes in `hx2c-gt7k` and crossing them with `2026-11-19` `AL` passenger-car defects reveals four distinct official RDW code classes:

| Code Class | Count in `hx2c-gt7k` | Meaning in Dutch APK Law | Top Observed Examples (Sample) | Repair Needed at APK? |
|---|---:|---|---|---|
| **Numeric 3-digit (`005`–`999`)** | 753 active (+47 retired) | **APK reject points** (afkeurpunten; the legal reference still has to be sourced). Car cannot pass unless repaired (either repaired during APK before approval, or formally rejected). | `210` tire pressure (2,377), `205` worn tire tread <1.6mm (2,088), `516` headlight aim (1,704), `497` plate light (1,560), `584` side light (990), `391` wipers (827), `203` damaged tire (726), `115` exhaust leak (567), `289` binding brake (515), `178` CV boot (506) | **Yes — mandatory repair/adjustment** (note: `210` is quick tire inflation) |
| **`RA1`–`RA8`** | 7 active (+1 retired) | **Reparatieadviespunten** (Repair Advisory items: dashboard safety warning lights & non-engine fluid leaks). Car may pass APK, but repair is advised promptly. | `RA2` excessive fluid leak (1,308), `RA1` airbag/seatbelt warning light (466), `RA3` ESC light, `RA4` TPMS light, `RA5` electric power steering light | **Usually yes / quoted by garage** |
| **`AC1`–`AC5`** | 5 active | **Adviescodes** (Wear Advisories: components still legal today, approaching limit). | `AC1` tire tread 1.6–2.5 mm (2,017), `AC4` steering/ball joint play ≤1.0 mm (1,027), `AC5` brake mechanical wear (831), `AC2` shock leak, `AC3` rust 1.5–2.0E | **No immediate mandatory repair** (future wear warning) |
| **`OP1`–`OP2`** | 2 active | **Opmerkingcodes** (Inspection remarks: covered part could not be assessed / multi-fuel check not possible). | `OP1` covered component not assessed, `OP2` not all fuels checked (50 total) | **No — not a vehicle defect** |
| Legacy letter codes (`A02`–`O06`) | 147 retired | Codes from before the current system. No rows in APK light data. | — | N/A |
| Two digits, most with a letter (`01A`–`99A`, `31`) | 23 active (+17 retired) | Mostly tachograph and administrative codes of other approval types. **`48A` (towing eye bush cracked) and `50A` (particulate filter not working) do occur in APK light data (764 rows)** and are real defects. | `50A`, `48A` | **Yes.** Count them with the reject points |

### Empirical Base Rates Across Candidate Target Definitions (`N = 26,356` first-per-day `AL` passenger cars, `2026-11-19`)

| Target Option | Definition | Positive Class (`= 1`) Rate | Positive Count | Assessment for Garage Stakeholder |
|---|---|---:|---:|---|
| **T1** `has_any_record` | Any row in `a34c-vvps` (all codes) | **50.09%** | 13,203 | Includes 9 pure `OP*` non-defect remarks (0.03%). |
| **T2** `has_defect_excl_op` | Numeric + `RA*` + `AC*` (excl. `OP*` remarks) | **50.06%** | 13,194 | Cleanest literal match to "at least one defect/advisory found"; nearly 50/50 balanced. |
| **T3** `has_repair_or_ra` | Numeric + `RA*` (excl. `AC*` wear advisories & `OP*`) | **44.46%** | 11,718 | Captures all mandatory APK fixes + active fault/leak repair advisories. |
| **T4** `has_mandatory_defect` | **Mandatory numeric APK codes only** (excl. `AC*`, `RA*`, `OP*`) | **41.19%** | 10,857 | **RECOMMENDED PRIMARY TARGET:** Every positive case represents a legally binding APK defect requiring workshop intervention (either repaired during APK — 39.84% of approved cars — or causing rejection — 2.25%). Still very well balanced (41%/59%). |
| **T5** `has_mandatory_excl_210` | Numeric codes excl. tire-pressure code `210` | **37.28%** | 9,825 | Valuable sensitivity check (excludes trivial air-pump top-up). |
| **T6** `is_formal_rejection` | `vervaldatum_keuring == 0` or NaN | **2.25%** | 592 | Too narrow for garage planning: misses the ~39% of cars repaired *before* passing sign-off. |

**Rule for T4 (corrected).** T4 counts any code other than `AC*`, `RA*` and `OP*`, not "numeric codes". Otherwise the real defects `48A` and `50A` are lost (383 inspections in three years).

**Is the sample day typical?** Yes. Over 757 days (December 2023 to 23 November 2026, all APK light vehicles) the share of reports with a reject-point code is 42.2% pooled and 42.2% on the sample day. The daily 5th to 95th percentile is 40.3% to 43.7%, and the yearly values are 41.9% (2024), 42.6% (2025) and 42.1% (2026).

**Design decision:** Keep **all defect count breakdowns** (`n_defects_total`, `n_defects_mandatory`, `n_defects_ra`, `n_defects_ac`, `n_defects_op`, `n_defects_excl_210`, plus `is_formal_rejection`) in `data/processed/clean_inspections.parquet`. We recommend **T4 (`has_mandatory_defect`, positive class = 1: at least one mandatory numeric APK defect found, 41.2% base rate)** as the primary target because it aligns directly with our APK garage chain's mechanic-time and parts-planning decision, while keeping **T2 (50.1%)** and **T5 (37.3%)** immediately testable if you or the group prefer the broader or stricter definition. *(Please confirm T4 vs T2/T3 before Phase 1.)*

---

## 6. Candidate Features, Missingness Mechanisms & Leakage Exclusions

### 6.1 Primary Candidate Features (Non-Leaking, Known at Booking Time)

*Every share in this table comes from the one-day sample and is provisional. Phase 2 recomputes them on the full data.*

All candidate features are fixed at manufacture/registration or strictly computable as of the inspection date (`meld_datum_door_keuringsinstantie`):

| Feature / Source | Source Table | Sample Miss % (`Personenauto`) | Initial Missingness Diagnosis | Notes / Usefulness |
|---|---|---:|---|---|
| `vehicle_age_years` (from `datum_eerste_toelating`) | `m9d7-ebf2` + `sgfe-77wx` | 0.00% | Complete | Strongest univariate signal: mandatory defect rate rises from **20.5%** (≤4y) to **55.0%** (>20y). |
| `is_imported`, `years_in_nl` (from `datum_eerste_tenaamstelling_in_nederland`) | `m9d7-ebf2` | 0.03% | Negligible (MCAR) | Fixed at first NL registration; captures imported used vehicles. |
| `merk` (brand) | `m9d7-ebf2` | 0.00% | Complete | 120 brands; raw rates differ by brand (e.g. BMW 30.0% against Peugeot 47.2%), not yet controlled for age. Group tail into `OTHER` inside pipeline. |
| `handelsbenaming` (model) | `m9d7-ebf2` | 0.00% | Complete | High cardinality (1,872 in sample); keep in handoff for top-model or out-of-fold reliability features. |
| `inrichting` (body type) | `m9d7-ebf2` | 0.00% | Complete | 12 clean categories (hatchback, MPV, stationwagen, sedan, etc.). |
| `massa_ledig_voertuig`, `massa_rijklaar`, `toegestane_maximum_massa_voertuig`, `technische_max_massa_voertuig` | `m9d7-ebf2` | 0.00%–0.15% | Complete / negligible | Curb & gross weight; allows derived `payload_capacity_kg`. Note: `massa_rijklaar ≈ massa_ledig_voertuig + 100` (collinear — keep both in handoff, select one in modelling). |
| `catalogusprijs` (list price new) | `m9d7-ebf2` | **16.31%** | **MAR (strong!)** | 0.0%–0.2% missing for age ≤16y, **30.0%** for 17–20y, **83.8%** for >20y (RDW introduced systematic recording ~2009–2010). Never listwise-delete; add `catalogusprijs_missing` flag + median/group imputation inside pipeline. |
| `bruto_bpm` (new-car purchase tax) | `m9d7-ebf2` | 13.46% | MAR (age/EV/import) | Proxy for original CO2 & value segment; skewed. |
| `aantal_cilinders`, `cilinderinhoud` | `m9d7-ebf2` | 4.31% / 4.71% | **Structural MAR** | **98.9% / 100.0% missing for BEVs (`Elektriciteit`)**, 0.0%–0.5% for ICE/hybrids! Also 0.05% zero-coded cylinders. Add structural indicator; impute 0 or separate handling inside pipeline. |
| `aantal_deuren`, `aantal_zitplaatsen`, `aantal_wielen` | `m9d7-ebf2` | 2.65% / 0.83% / 0.00% | Low MAR | `aantal_wielen` is near-constant (4 wheels). |
| `wielbasis`, `lengte`, `breedte`, `hoogte_voertuig` | `m9d7-ebf2` | 0.00% / 30.5% / 54.1% / 62.9% | MAR + **zero-as-missing** | `wielbasis` is 0% missing! **Data quality catch:** `lengte` (3.02%) and `breedte` (3.08%) contain impossible `0` values that must be recoded to `NaN` (keeping raw column alongside). |
| `maximum_massa_trekken_ongeremd`, `maximum_trekken_massa_geremd`, `maximum_massa_samenstelling` | `m9d7-ebf2` | 19.5% / 19.9% / 15.4% | Structural MAR | Missing often means vehicle is not type-approved for towing (small city cars / some EVs) → useful `towing_approved` flag + max tow weight. |
| `vermogen_massarijklaar` | `m9d7-ebf2` | 0.00% | Complete | Power-to-weight ratio (kW/kg); 0% missing! |
| `zuinigheidsclassificatie` | `m9d7-ebf2` | 25.42% | MAR (pre-label age) | Energy label A–G (ordinal!). |
| `eerste_kleur` | `m9d7-ebf2` | 0.00% | Complete | 15 colors (weak expected signal, kept in handoff for completeness). |
| `fuel_combo`, `primary_fuel`, `n_fuels`, `is_hybrid`, `is_phev`, `is_bev` (aggregated from `brandstof_omschrijving`, `klasse_hybride_elektrisch_voertuig`) | `8ys7-d773` | 0.00% | Complete | Strong signal: mandatory defect rate is 28.1% (HEV/PHEV), 28.8% (BEV), 43.4% (Benzine/Diesel), 48.8% (LPG). |
| `nettomaximumvermogen` (ICE kW), `netto_max_vermogen_elektrisch` / `nominaal_continu_maximumvermogen` (EV kW) | `8ys7-d773` | 13.6% (ICE) / 88–90% (EV) | Structural MAR | Combine into `total_power_kw` (ICE + EV where present). |
| `emissiecode_omschrijving`, `uitlaatemissieniveau` (Euro 1–6) | `8ys7-d773` | 0.01% / 5.61% | Low MAR | Ordinal emission standard (strongly linked to vehicle era/technology). |
| `co2_uitstoot_gecombineerd` / `emissie_co2_gecombineerd_wltp`, `brandstofverbruik_gecombineerd` / `brandstof_verbruik_gecombineerd_wltp` | `8ys7-d773` | 22.3% / 87.2% (NEDC vs WLTP) | Structural MAR (NEDC→WLTP transition ~2018) | Combining NEDC & WLTP (with measurement-regime flag) covers most ICE/hybrids. |
| `geluidsniveau_stationair`, `geluidsniveau_rijdend`, `toerental_geluidsniveau` | `8ys7-d773` | 14.4% / 40.5% / 14.4% | Structural MAR (absent on EVs/PHEVs) | Engine/NVH proxy; kept in handoff. |
| Inspection calendar fields (`meld_datum_door_keuringsinstantie`, `meld_tijd_door_keuringsinstantie`) | `sgfe-77wx` | 0.00% | Complete | Yields `inspection_month`, `inspection_season`, `inspection_dow` (all known at booking!). Note: `meld_tijd` is report submission time (could reflect repair duration if submitted late in day — treat cautiously as potential subtle leakage; flag for review!). |

### 6.2 Strict Leakage Exclusions (Excluded from Modelling — Documented & Verified)

Because `m9d7-ebf2` is a **current snapshot (as of Nov 2026)** and `sgfe-77wx` records inspection outcomes, the following fields **MUST be excluded from features** (retained in `data/raw/`, excluded from the modelling feature matrix and explicitly documented):

| Excluded Field | Source | Leakage Type & Exact Reason |
|---|---|---|
| `vervaldatum_keuring`, `vervaldatum_keuring_dt` | `sgfe-77wx` | **Direct target outcome:** Set to `0` on rejection and extended +1/+2 years on approval. |
| `vervaldatum_apk`, `vervaldatum_apk_dt` | `m9d7-ebf2` | **Post-inspection outcome:** Current APK expiry date reflects the outcome of this and subsequent inspections. |
| `datum_tenaamstelling`, `datum_tenaamstelling_dt` | `m9d7-ebf2` | **Post-inspection snapshot:** Date the *current* owner registered the car — can change after an inspection (e.g., car sold after passing/failing APK). |
| `export_indicator` | `m9d7-ebf2` | **Post-inspection snapshot (empirically proven!):** 11.1% `'Ja'` for Jun 2024 inspections vs ~0% for Nov 2026 — cars failing APK or ageing are exported *after* inspection. |
| `jaar_laatste_registratie_tellerstand`, `tellerstandoordeel`, `code_toelichting_tellerstandoordeel` | `m9d7-ebf2` | **Post-inspection snapshot:** Current odometer judgement is updated *at* every APK inspection (`jaar = 2026` for 100% of our sample!). |
| `wam_verzekerd` | `m9d7-ebf2` | **Current snapshot:** Current insurance status (can lapse if car is suspended/exported after failing APK). |
| `tenaamstellen_mogelijk` | `m9d7-ebf2` | **Current snapshot:** Current transferability status (changes on export/WOK/theft/scrapping). |
| `openstaande_terugroepactie_indicator` | `m9d7-ebf2` | **Current snapshot:** Reflects recalls open *today*, not whether a recall was open on the historical inspection date. |
| `wacht_op_keuren` | `m9d7-ebf2` | **Current snapshot & constant:** Also currently redacted (`"Geen verstrekking in Open Data"` on 100% of rows). |
| `taxi_indicator` | `m9d7-ebf2` | **Current snapshot (borderline leakage):** Current taxi registration flag can change over a car's lifetime (converted to/from taxi after inspection). Exclude from default features; document clearly. |
| `registratie_datum_goedkeuring_afschrijvingsmoment_bpm` (`_dt`) | `m9d7-ebf2` | **Post-registration / 82% missing:** Can be updated later for BPM recalculation; mostly missing. |
| `api_*` URL columns (7 cols across `sgfe-77wx` & `m9d7-ebf2`) | Both | Static API endpoint URLs (constant, zero information). |

---

## 7. Extra RDW Tables Evaluated

We queried the `opendata.rdw.nl` catalog (100 datasets) and empirically inspected 10 candidate extra tables:

| Extra RDW Table | Dataset ID | Rows | Cols | Join Key & Empirical Test | Recommendation |
|---|---|---:|---:|---|---|
| **Gekentekende_voertuigen_carrosserie** | `vezc-m2t6` | 13,072,092 | 4 | `kenteken` (99.5% match on 200 passenger cars). Gives EU body style (`Hatchback`, `MPV`, `Stationwagen`, `Sedan`). | **Skip for now:** Nearly identical to `inrichting` already in `m9d7-ebf2` (0% missing). |
| **TGK Versnelling Uitvoering** (transmission) | `7rjk-eycs` | 5,821,055 | 8 | `(typegoedkeuringsnummer, variant, uitvoering)`. The 32.0% match rate first reported here is **not valid**. The test looked up only the first 50 type-approval numbers for 100 cars, capped the answer at 5,000 rows, and counted every other car as unmatched. | **Open.** Keep the three keys in the handoff file and test the match properly before deciding. |
| **TGK Aandrijving Uitvoering** | `4by9-ammk` | 6,146,007 | 16 | Same EU TGK key (~32% coverage on older fleet). Motor code & hybrid flags (already mostly in `8ys7-d773`). | **Skip** (low historical coverage, mostly redundant with `8ys7-d773`). |
| **TGK Basis Uitvoering** | `byxc-wwua` | 6,603,016 | 48 | Same EU TGK key (~32% coverage); dimensions/weights already in `m9d7-ebf2`. | **Skip**. |
| **Gekentekende_voertuigen_assen** | `3huj-srit` | 27,539,811 | 16 | `kenteken`; includes `aangedreven_as` (driven axle: FWD/RWD/AWD), track width, max axle load. | **Skip by default:** Largest extra table (27.5M rows, ~450 MB Parquet + ~25 min pull) for modest incremental signal on passenger cars. |
| **Gekentekende_voertuigen_bijzonderheden** | `7ug8-2dtt` | 584,481 | 6 | `kenteken`; special legal exemptions/adaptations (~10 MB). | **Optional / skip by default** (applies to <4% of vehicles). |
| **Gekentekende_voertuigen_carrosserie_specificatie** | `jhie-znh9` | 1,229,950 | 5 | `kenteken`; mostly specialized/commercial bodywork. | **Skip**. |
| **Gekentekende_voertuigen_voertuigklasse** | `kmfi-hrps` | 10,124 | 5 | Buses/coaches only (`Klasse I/II/III`). | **Skip**. |
| **Keuringen** | `vkij-7mwc` | 12,391,627 | 3 | Only `(kenteken, vervaldatum_keuring, _dt)` — already in `sgfe-77wx` and is an outcome/leakage field. | **Skip**. |
| **Erkende Bedrijven** | `5k74-3jha` | 30,946 | 10 | Garage directory (`volgnummer`, address, postcode). **No garage ID exists in `sgfe-77wx`**, so inspections cannot be linked to individual garages. | **Cannot join** (important limitation to document in report Component 2!). |

---

## 8. Thinking Beyond the Obvious: Alternative Targets & Features

| Idea | Type | Why It Is Valuable for the Project / Stakeholder | Kept Possible by Planned Download? | Extra Storage If Currently Ruled Out |
|---|---|---|---|---|
| **1. Vehicle prior-APK defect & advisory history** (`had_defect_prev_apk`, `n_defects_prev_apk`, `prev_had_ac_advisory`, `prev_formal_rejection`, `days_since_prev_apk`) | Unconventional Feature (**High Value!**) | **Huge real-world garage signal:** A car that had an `AC1` (worn tire 1.6–2.5 mm) or `AC5` (brake wear) advisory at its *previous* APK is far more likely to need mandatory repair this year! Strictly computed from inspections with `meld_datum < current_meld_datum` (zero leakage). | **YES under Option 1 (Full ~35-month pull, 2024–2026)** — covers both annual (>8y/diesel) AND biennial (4–8y petrol/EV) APK intervals! Partially possible in Option 2 (annual only); **ruled out in Option 3 (12m)**. | Included in Option 1 (~350 MB extra raw vs 12m). |
| **2. Defect-system sub-targets** (tires/wheels, brakes, lighting, steering/suspension, exhaust/emissions — grouped via `hx2c-gt7k` code ranges) | Alternative Target | Directly helps our APK garage chain **pre-order the right parts** (bulbs vs tires vs brake pads) rather than only reserving generic bay time! | **YES** (we keep full `a34c-vvps` + `hx2c-gt7k` in `data/raw/` and can store system-level counts in `clean_inspections.parquet`). | 0 MB extra. |
| **3. Defect count / heavy-repair target** (`n_defects_mandatory >= 3` or count regression) | Alternative Target | Distinguishes a quick 15-min bulb/tire-pressure fix from a multi-hour major repair job for mechanic scheduling. | **YES** (`n_defects_mandatory`, `n_defects_total`, `n_defects_excl_210` stored in handoff). | 0 MB extra. |
| **4. Excluding trivial tire-pressure defects (`code 210`)** | Sensitivity Target | Code `210` (*bandenspanning*) is the #1 single code (~4 pp of base rate) and costs seconds of air — testing whether model insights hold on non-trivial mechanical repairs strengthens robustness. | **YES** (`n_defects_excl_210` stored in handoff). | 0 MB extra. |
| **5. Inspection calendar & seasonality** (month, winter vs summer, day-of-week, end-of-month rush) | Feature | Lighting/wiper failures peak in winter; August shows a ~25% drop in APK volume (summer holiday). All known at booking. | **YES** (exact `meld_datum` retained in every layer). | 0 MB extra. |
| **6. Import & Dutch tenure features** (`is_imported`, `age_at_import_years`, `years_in_nl`) | Feature | Imported used cars differ systematically in maintenance history and age distribution; strictly fixed before inspection. | **YES** (`datum_eerste_toelating` & `datum_eerste_tenaamstelling_in_nederland` in `m9d7-ebf2`). | 0 MB extra. |
| **7. Engineering stress ratios** (`power_to_weight`, `kw_per_liter` downsizing proxy, `payload_capacity_kg`, `towing_capable`, `bpm_to_price_ratio`) | Feature | Captures mechanical stress (e.g. high-output small turbo engines, heavy EVs/SUVs on suspension/tires) beyond raw mass/age. | **YES** (all inputs in `m9d7-ebf2` + `8ys7-d773`). | 0 MB extra. |
| **8. Out-of-fold Brand & Model reliability** (`merk` / `handelsbenaming` historical defect rate) | Feature | Captures model-specific reliability (e.g. known rust/suspension issues on specific models) — must be computed **inside training folds only** (zero target leakage). | **YES** (`merk` and `handelsbenaming` kept in handoff). | 0 MB extra. |
| **9. Transmission type (manual vs automatic/CVT)** | Extra-Table Feature | Automatic gearboxes / heavier drivetrains may correlate with brake/suspension wear. | **Open** (the 32% match rate was a test artefact, see Section 7). | +~110 MB raw Parquet, +~15 min pull (can be added later via retained TGK keys). |
| **10. Driven axle (FWD / RWD / AWD) & axle load** | Extra-Table Feature | AWD/RWD drivetrain complexity and rear-axle load wear. | **Ruled out by default** (`3huj-srit` has 27.5M rows). | +~450 MB raw Parquet, +~25 min pull. |
| **11. Multi-year history before Nov 2023 & Garage ID & Exact Mileage** | External / Unavailable | Odometer reading, inspection station identity, and pre-Nov-2023 inspections are **not published in RDW Open Data** (privacy / rolling 3-year retention). | **Unavailable in RDW Open Data** — explicitly document as a key limitation in Report Components 2 & 6. | N/A (not available via API). |

---

## 9. Exact Row Filters, Count Queries, Storage & Runtime Estimates

### 9.1 Download method (decided, running since 2026-11-25)

The pull is `pull_raw_layer()` in `part_b_analysis.py`, started with `python part_b_analysis.py --pull`. It runs unattended, can be stopped and started again, and stops with an error if a count does not match.

| Table | Filter at the API | How it is read | Check |
|---|---|---|---|
| `sgfe-77wx` inspections | `soort_erkenning_keuringsinstantie = 'AL' AND meld_datum_door_keuringsinstantie <= 20261124` | One request per report date, one Parquet file per month | Rows received per date must equal the count(*) per date taken before the pull |
| `a34c-vvps` defects | same | same | same |
| `hx2c-gt7k` lookup | none | One request | count(*) |
| `m9d7-ebf2` vehicles | `voertuigsoort = 'Personenauto'` | In plate order, 25,000 rows per request (`kenteken > '<last plate>'` with `$order=kenteken`) | Rows so far must equal count(*) up to the last plate, checked along the way, and the total must equal count(*) |
| `8ys7-d773` fuel | none (the table has no vehicle-type field) | In plate order, 50,000 rows per request. The last plate of a full page is dropped and read again, so the fuel rows of one car are never split | same |

All columns of every table are kept as text, exactly as the API sends them (JSON, no CSV export). Every report date RDW still holds is pulled, back to 2022-06-02, because the extra rows cost almost nothing and give more history. The remnants before 2023-11-27 are flagged later, not dropped.

Count queries, run by the code before each pull:

- per report date: `$select=meld_datum_door_keuringsinstantie AS report_date, count(*) AS row_count`, `$where=<filter>`, `$group=meld_datum_door_keuringsinstantie`, `$limit=50000`
- whole table: `$select=count(*) AS row_count`, `$where=<filter>`

Counts on 2026-11-25: 23,556,297 inspections and 22,722,305 defect rows up to 2026-11-24, 10,841,737 passenger cars, 17,071,503 fuel rows, 1,002 defect codes.

### 9.2 Size and time

Expected raw size is about 1.6 to 2.0 GB. The pull takes about 45 to 75 minutes with three tables read at the same time and no app token. The measured numbers are written to `data/DATA_VERSION.md` when the pull ends.

RDW refreshes the tables between about 07:30 and 10:30 local time. The pull runs outside that window and stops with an error if a refresh happens while it runs. RDW also removes the reports of vehicles that left the register every day, so the same queries return slightly fewer rows on a later date. The shared files are the reference.

### 9.3 Decisions Deliberately Left for Later Stages (Reversible in Code)

1. **Modelling time window & train/test split** (Phase 3): With Option 1 in `data/raw/` and `data/processed/`, the modelling teammate can choose a **chronological split** (e.g. Train on `2025-01`–`2025-12`, Test on `2026-01`–`2026-10`, with `2024` supplying prior-APK history) OR a **plate-grouped split** (`GroupShuffleSplit` on `kenteken`), without re-pulling data.
2. **Exact target variant** (Phase 2/3): All defect count columns (`mandatory`, `ra`, `ac`, `op`, `excl_210`, `formal_rejection`) are kept in `clean_inspections.parquet`, allowing seamless sensitivity analysis.
3. **Imputation, scaling, outlier capping thresholds & category grouping** (Phase 3): Left strictly unfitted during cleaning and fitted on training data only inside an sklearn `Pipeline`/`ColumnTransformer`.
4. **Handoff file size guard** (Phase 2): Under Option 1, `clean_inspections.parquet` is estimated at **~1.69 GB** (under the 2 GB OneDrive threshold); if it lands near or above 2 GB, we will drop the 33 columns that are 99–100% null for passenger cars from the handoff file (while keeping them in `data/raw/`), which trims size to ~1.1–1.3 GB with zero information loss.

---

## 10. Complete Field Inventory (All 5 Core Datasets — 161 Columns)

### 10.1 `sgfe-77wx` — Meldingen Keuringsinstantie (11 columns)
| Field (`fieldName`) | Type | Meaning | Disposition |
|---|---|---|---|
| `kenteken` | text | Licence plate | **Join key** (kept in all layers) |
| `soort_erkenning_keuringsinstantie` | text | Approval type code (`AL`, `AZ`, `TA`, `LP`, `AT`) | **API filter (`='AL'`) & Join key** |
| `meld_datum_door_keuringsinstantie` | number | Report date (`YYYYMMDD`) | **Join key & calendar features** |
| `meld_tijd_door_keuringsinstantie` | number | Report time (`HMM`/`HHMM`) | **Join key** (zero-pad to 4 chars; caution as feature) |
| `soort_erkenning_omschrijving` | text | Approval description (`APK Lichte voertuigen`) | Constant after `AL` filter; metadata |
| `soort_melding_ki_omschrijving` | text | Report type (`periodieke controle` for 100% of `AL`) | Constant after `AL` filter; metadata |
| `vervaldatum_keuring` | number | New APK expiry date (`0` = rejected) | **LEAKAGE / outcome** (used only for `is_formal_rejection` diagnostic flag, never as feature) |
| `meld_datum_door_keuringsinstantie_dt` | calendar_date | ISO report date | Redundant with numeric date |
| `vervaldatum_keuring_dt` | calendar_date | ISO expiry date | **LEAKAGE / outcome** |
| `api_gebrek_constateringen` | text | Static API URL to `a34c-vvps` | Metadata (drop in processed) |
| `api_gebrek_beschrijving` | text | Static API URL to `hx2c-gt7k` | Metadata (drop in processed) |

### 10.2 `a34c-vvps` — Geconstateerde Gebreken (8 columns)
| Field (`fieldName`) | Type | Meaning | Disposition |
|---|---|---|---|
| `kenteken` | text | Licence plate | **Join key** |
| `soort_erkenning_keuringsinstantie` | text | Approval code (`AL`, etc.) | **API filter (`='AL'`) & Join key** |
| `meld_datum_door_keuringsinstantie` | number | Report date (`YYYYMMDD`) | **Join key** |
| `meld_tijd_door_keuringsinstantie` | number | Report time (`HMM`/`HHMM`) | **Join key** |
| `gebrek_identificatie` | text | Defect code (joins to `hx2c-gt7k`) | **Target construction** (mandatory vs `RA` vs `AC` vs `OP` + system categories) |
| `soort_erkenning_omschrijving` | text | Approval description | Redundant metadata |
| `aantal_gebreken_geconstateerd` | number | Count of defects for that code | **Target / severity aggregation** |
| `meld_datum_door_keuringsinstantie_dt` | calendar_date | ISO report date | Redundant |

### 10.3 `hx2c-gt7k` — Gebreken Lookup (8 columns)
| Field (`fieldName`) | Type | Meaning | Disposition |
|---|---|---|---|
| `gebrek_identificatie` | text | Unique defect code (`005`–`999`, `AC*`, `RA*`, `OP*`, legacy `A*`–`O*`) | **Join key** |
| `ingangsdatum_gebrek` / `_dt` | number / date | Code effective start date | Metadata |
| `einddatum_gebrek` / `_dt` | number / date | Code retirement date (null = active) | Metadata |
| `gebrek_paragraaf_nummer` | number | Legal paragraph number (legacy codes only; NaN for modern numeric/AC/RA/OP) | Metadata |
| `gebrek_artikel_nummer` | text | Legal article reference | Reference |
| `gebrek_omschrijving` | text | Dutch defect description | **Target classification & interpretability** |

### 10.4 `m9d7-ebf2` — Gekentekende_voertuigen (98 columns, profiled on `N = 26,363` `Personenauto` sample)
- **Join Key & Scope Filter (2):** `kenteken` (0% miss), `voertuigsoort` (0% miss, API filter `='Personenauto'`).
- **Candidate Non-Leaking Features — Low/Moderate Missingness (28):** `merk` (0%), `handelsbenaming` (0%), `inrichting` (0%), `aantal_zitplaatsen` (0.83%), `eerste_kleur` (0%), `tweede_kleur` (0%), `aantal_cilinders` (4.31%, structural MAR for EVs), `cilinderinhoud` (4.71%, structural MAR for EVs), `massa_ledig_voertuig` (0%), `toegestane_maximum_massa_voertuig` (0.15%), `massa_rijklaar` (0%), `technische_max_massa_voertuig` (0.09%), `maximum_massa_trekken_ongeremd` (19.53%), `maximum_trekken_massa_geremd` (19.86%), `maximum_massa_samenstelling` (15.43%), `datum_eerste_toelating` (0%) & `_dt`, `datum_eerste_tenaamstelling_in_nederland` (0.03%) & `_dt`, `catalogusprijs` (16.31%, strong age-MAR), `bruto_bpm` (13.46%), `aantal_deuren` (2.65%), `aantal_wielen` (0%, near-constant=4), `wielbasis` (0%), `vermogen_massarijklaar` (0%), `zuinigheidsclassificatie` (25.42%), `lengte` (30.49% + 3.02% zero-coded), `breedte` (54.11% + 3.08% zero-coded).
- **Candidate / Reference Technical Fields — High Missingness or Identifier (10):** `hoogte_voertuig` (62.88%), `maximale_constructiesnelheid` (72.48%), `plaats_chassisnummer` (33.35%, free text, non-predictive), `type` (17.77%), `typegoedkeuringsnummer` (3.99%, TGK join key), `variant` (3.99%, TGK join key), `uitvoering` (3.99%, TGK join key), `volgnummer_wijziging_eu_typegoedkeuring` (4.15%), `europese_voertuigcategorie` (0%, constant `M1`), `type_gasinstallatie` (99.16%, only LPG/CNG cars — useful binary flag!).
- **Strict Leakage / Post-Inspection Current-Snapshot Exclusions (16):** `vervaldatum_apk`, `vervaldatum_apk_dt`, `datum_tenaamstelling`, `datum_tenaamstelling_dt`, `wacht_op_keuren`, `wam_verzekerd`, `export_indicator`, `openstaande_terugroepactie_indicator`, `taxi_indicator`, `jaar_laatste_registratie_tellerstand`, `tellerstandoordeel`, `code_toelichting_tellerstandoordeel`, `tenaamstellen_mogelijk`, `registratie_datum_goedkeuring_afschrijvingsmoment_bpm`, `registratie_datum_goedkeuring_afschrijvingsmoment_bpm_dt`, `vervaldatum_tachograaf` (+ `_dt`, also 100% null).
- **Near-Empty / Commercial-Only Columns (≥91% missing on `Personenauto`, 37):** `laadvermogen` (100%), `oplegger_geremd` (100%), `aanhangwagen_autonoom_geremd` (100%), `aanhangwagen_middenas_geremd` (100%), `aantal_staanplaatsen` (100%), `afstand_hart_koppeling_tot_achterzijde_voertuig` (96.9%), `afstand_voorzijde_voertuig_tot_hart_koppeling` (96.9%), `afwijkende_maximum_snelheid` (100%), `europese_voertuigcategorie_toevoeging` (100%), `europese_uitvoeringcategorie_toevoeging` (99.0%), `aantal_rolstoelplaatsen` (91.4%), `maximum_ondersteunende_snelheid` (99.98%), `maximum_last_onder_de_vooras_sen_tezamen_koppeling` (96.6%), `type_remsysteem_voertuig_code` (100%), `rupsonderstelconfiguratiecode` (100%), `wielbasis_voertuig_minimum` / `maximum` (100%), `lengte_voertuig_minimum` / `maximum` (100%), `breedte_voertuig_minimum` / `maximum` (100%), `hoogte_voertuig_minimum` / `maximum` (100%), `massa_bedrijfsklaar_minimaal` / `maximaal` (99.99%), `technisch_toelaatbaar_massa_koppelpunt` (100%), `maximum_massa_technisch_maximaal` / `minimaal` (100%), `subcategorie_nederland` (100%), `verticale_belasting_koppelpunt_getrokken_voertuig` (99.2%), `gem_lading_wrde` (100%), `aerodyn_voorz` (99.3%), `massa_alt_aandr` (100%), `verl_cab_ind` (99.3%), `aantal_passagiers_zitplaatsen_wettelijk` (100%), `aanwijzingsnummer` (100%). *(Kept in `data/raw/`; excluded from handoff/modelling with reasons documented in the data dictionary.)*
- **Static API URL Columns (5):** `api_gekentekende_voertuigen_assen`, `_brandstof`, `_carrosserie`, `_carrosserie_specifiek`, `_voertuigklasse` (drop in processed).

### 10.5 `8ys7-d773` — Gekentekende_voertuigen_brandstof (36 columns, profiled on passenger-car sample)
- **Join Key & Multiplicity (2):** `kenteken` (0%), `brandstof_volgnummer` (0%, values `1`, `2`, `3`).
- **Core Candidate Fuel/Power/Emissions Features (11):** `brandstof_omschrijving` (0%), `emissiecode_omschrijving` (0.01%), `uitlaatemissieniveau` (5.61%), `milieuklasse_eg_goedkeuring_licht` (9.80%), `nettomaximumvermogen` (13.61%, ICE kW), `geluidsniveau_stationair` (14.37%), `toerental_geluidsniveau` (14.40%), `co2_uitstoot_gecombineerd` (22.32%), `brandstofverbruik_gecombineerd` (27.98%), `geluidsniveau_rijdend` (40.50%), `uitstoot_deeltjes_licht` (78.77%).
- **EV / PHEV / WLTP Specific Fields (20 — structural missingness on older/ICE cars, combined cleanly during aggregation):** `klasse_hybride_elektrisch_voertuig` (81.23%, `OVC-HEV`/`NOVC-HEV`), `emissie_co2_gecombineerd_wltp` (87.24%), `nominaal_continu_maximumvermogen` (88.09%, EV continuous kW), `netto_max_vermogen_elektrisch` (89.61%, EV peak kW), `brandstof_verbruik_gecombineerd_wltp` (89.88%), `actieradius_extern_oplaadbaar` (90.78%), `actieradius` (91.27%), `emis_deeltjes_type1_wltp` (91.56%), `co2_uitstoot_gewogen` (96.94%), `actie_radius_enkel_elektrisch_wltp` (97.01%), `emis_co2_gewogen_gecombineerd_wltp` (97.07%), `elektrisch_verbruik_enkel_elektrisch_wltp` (97.23%), `brandstofverbruik_gewogen_gecombineerd` (97.71%), `brandstof_verbruik_gewogen_gecombineerd_wltp` (98.11%), `elektriciteitsverbruik_gewogen_gecombineerd` (98.24%), `elektrisch_verbruik_extern_opladen_wltp` (98.67%), `elektriciteitsverbruik_volledig_elektrisch` (98.80%), `actie_radius_extern_opladen_wltp` (98.90%), `milieuklasse_eg_goedkeuring_zwaar` (99.83%), `uitstoot_deeltjes_zwaar` (99.98%).
- **100% Empty on Passenger Cars (3):** `max_vermogen_15_minuten`, `opgegeven_maximum_snelheid`, `co2_emissieklasse`.

---

## 11. Decisions (2026-11-25)

1. **Scope.** Pull everything RDW holds for APK light vehicles (Section 9.1). Approved by Shashank.
2. **Method.** One standalone Python run without an app token. A token is only needed if RDW starts throttling.
3. **Target.** Left open until modelling. The handoff file keeps the defect counts per code family, so T1 to T6 can all be built. Phase 1 reports the class balance for each.
4. **Location.** The repo lives in `~/Documents/bdma-group12-rdw-apk`.
5. **GitHub.** Push once this corrected plan is committed.
