# HANDOFF

For the modelling stage. Written by `part_b_analysis.py`, so every number here comes from the code.

## The file

- `data/processed/clean_inspections.parquet`: 20,444,989 rows, 97 columns, 912.7 MB.
- SHA-256: `51280296ee06d110c8a4c8b77b7501a9c5ae0f0a1cff9d10c998983d2a0c1b8d`
- One row is one periodic APK inspection of one passenger car. The key is `kenteken`, `report_date`, `report_time`.
- `data/processed/clean_inspections_sample.csv`: a random 200,000 rows of the same file (91.8 MB, seed 42), for a quick look. Model on the Parquet file.
- Column meanings, types, units and missing shares are in `outputs/tables/data_dictionary.csv`.

Load it in Python with

```python
import pandas as pd
columns = ["kenteken", "report_date", "has_reject_point", "vehicle_age_years", "merk", "fuel_group"]
data = pd.read_parquet("data/processed/clean_inspections.parquet", columns=columns)
```

The file has 20.4 million rows. Read only the columns you need, or model on a random sample of cars and
state its size in the report.

## What was removed

The joined table had 20,975,094 rows. These rules removed rows, in this order.

| Rule | Rows removed | Why |
|---|---|---|
| report date inside the complete archive | 35,812 | RDW's archive is complete from 2023-11-27. Older rows are leftovers without full coverage. |
| first report of the car on that day | 129,021 | A second report on the same day corrects or re-tests the first one. It is not a new inspection. |
| not a re-test after a rejection | 365,171 | A report within 60 days after a rejection finishes the same inspection and often lists the same defects again. |
| first registration not after the inspection | 10 | A car cannot be inspected before it is first registered, so these are registration errors. |
| a rejection has at least one recorded defect | 91 | A rejection without any defect row contradicts itself, so its label cannot be trusted. |

No row filter is left for you to apply. `is_first_inspection_in_calendar_year` is there if you want the
stricter rule of one inspection per car per calendar year. It also drops real inspections of cars that
were tested twice in one year, so it is not the default.

## Target

Five variants of the target are in the file, so the group can choose and can test the others.

| Column | Positive class means | Positive (%) |
|---|---|---|
| has_any_record | any defect, advice or remark row | 50.21 |
| has_defect_or_advice | a reject point, repair advice or advisory | 50.17 |
| has_reject_or_repair_advice | a reject point or repair advice | 44.44 |
| has_reject_point | at least one defect that must be repaired to pass | 41.17 |
| has_reject_point_excl_210 | the same, not counting tyre pressure | 37.66 |

A reject point is any code other than AC (advisory), RA (repair advice) and OP (remark).
`is_rejected` (2.42% of rows) marks a formal rejection. Most cars with a reject point
are repaired during the inspection and pass.

## Columns you must not use as features

- `is_rejected`, `apk_valid_until`, `defect_rows`, `defect_items`, `reject_codes`, `reject_items`,
  `reject_codes_excl_210`, `repair_advice_codes`, `advisory_codes`, `remark_codes` and the other target
  variants. They are outcomes of the same inspection.
- `kenteken` identifies the car. Use it to group, never as a feature.
- The `previous_` columns, `inspection_number` and `days_since_previous_inspection` are safe. They describe
  the car's earlier inspection, which is known when the car is booked in.

## Train and test

The same car appears more than once. Either split by time or keep all rows of a car on one side
(`GroupShuffleSplit` or `GroupKFold` on `kenteken`), otherwise the test set contains cars the model has seen.

| Year | Inspections | From | To | With a reject point (%) |
|---|---|---|---|---|
| 2023 | 501,859 | 2023-11-27 | 2023-12-29 | 39.68 |
| 2024 | 6,525,314 | 2024-01-02 | 2024-12-31 | 40.85 |
| 2025 | 6,902,874 | 2025-01-02 | 2025-12-31 | 41.57 |
| 2026 | 6,514,942 | 2026-01-02 | 2026-11-24 | 41.17 |

A time split that works: train on 2024 and 2025, test on 2026. History columns are empty for a car's first
inspection in the file (`has_previous_inspection` is False).

## Missing values

Missing values are left missing. Nothing was imputed, scaled or encoded, because those steps learn from the
data and belong inside the model pipeline, fitted on the training rows only (an sklearn `Pipeline` with a
`ColumnTransformer`). `outputs/tables/missing_values.csv` shows the missing share per column for all cars,
by age and for electric cars. The main patterns, and a sensible default per group of columns:

| Columns | Missing for whom (share missing) | Default in the pipeline |
|---|---|---|
| `catalogusprijs` | Recorded for newer cars only: 0.21% up to 10 years old, 17.83% from 10 to 20, 93.42% over 20. Depends on age, which is observed (MAR) | Median imputation with `add_indicator=True`. Dropping the rows would remove the old cars |
| `bruto_bpm` | 99.56% for electric cars, 10.2% for the others, no clear age pattern | Median with an indicator, or leave out |
| `aantal_cilinders`, `cilinderinhoud`, `nettomaximumvermogen`, `geluidsniveau_stationair`, `toerental_geluidsniveau` | Electric cars have no combustion engine: 100.0% for electric cars, 0.58% for the others (cilinderinhoud). Missing by construction | Impute 0 or the median and keep `fuel_group` in the model |
| `brandstofverbruik_gecombineerd`, `co2_uitstoot_gecombineerd` | Empty for electric cars and for 24.69% of cars up to 10 years old (fuel consumption) | Median with an indicator |
| `lengte`, `breedte`, `hoogte_voertuig` | Recorded mainly for newer cars. `lengte` is empty for 19.33%, 46.49% and 53.82% of the three age groups | Leave out, or median with an indicator |
| `zuinigheidsclassificatie` | 99.98% for electric cars, 34.26% up to 10 years, 37.4% over 20 | Treat missing as its own category |
| `uitlaatemissieniveau`, `type`, the type-approval fields | More often empty for old cars: 18.8% over 20 years against 0.89% up to 10 (uitlaatemissieniveau) | Treat missing as its own category |
| Towing fields (`maximum_trekken_massa_geremd` and similar) | 19.51% overall and 62.25% for electric cars | An indicator for "has a towing mass" is more useful than the number |
| WLTP and electric fields (`emissie_co2_gecombineerd_wltp` and similar) | Exist for newer cars or cars with a plug only: 89.25% empty overall | Leave out, or use only in a model for those cars |
| Fields missing for well under 1% of rows | No pattern looked for (treated as MCAR) | Median or most frequent value |

## Ready-made step for missing values and encoding

`build_preprocessor()` in `part_b_analysis.py` does the above in one step that goes in front of any model.
It is fitted on the training rows only, so nothing leaks. Change the feature lists or the step as you like.

```python
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline

features = DEFAULT_NUMERIC_FEATURES + DEFAULT_CATEGORICAL_FEATURES
model = Pipeline([("prepare", build_preprocessor()), ("model", LogisticRegression(max_iter=1000))])
model.fit(train[features], train["has_reject_point"])
```

`train` is the training part of the clean file. `DEFAULT_NUMERIC_FEATURES` and `DEFAULT_CATEGORICAL_FEATURES`
are a starting set of features at the top of the code. Add or drop features there.

## Encoding

- Nominal: `merk`, `inrichting`, `eerste_kleur`, `fuel_group`, `brandstof_omschrijving`. One-hot encode.
  `merk` has a long tail, so group rare brands into "other" inside the pipeline.
- High cardinality: `handelsbenaming` (model name), `type`, `variant`, `uitvoering`. Leave out at first.
- Ordinal: `zuinigheidsclassificatie` (A to G), `uitlaatemissieniveau` (Euro standard).
- Numeric and skewed: `catalogusprijs`, `bruto_bpm`. A log transform helps logistic regression.
- `massa_rijklaar` is `massa_ledig_voertuig` plus 100 kg. Use one of them.

## Outliers

Impossible values were set to missing (see CLEANING_LOG.md). Extreme but possible values were kept.
`outputs/tables/outlier_summary.csv` lists the IQR fences and how many values fall outside them. Capping or
a log transform is a modelling choice and must be fitted on the training rows.

## Known limits of the data

- RDW keeps inspection reports only for cars that are still registered. Reports of cars that left the
  register are gone, so older inspections may under-represent cars in poor condition.
- Cars too young for a first APK are not in the data.
- The vehicle fields describe the car as it is today. Fields that change after an inspection were left out.
- The inspecting garage is not in the data, and garages that inspect also repair.
- There is no mileage.

## If you need more

- `data/processed/inspections_joined.parquet` has every report before cleaning, with the flags used above.
- `data/raw/` has the five RDW tables exactly as pulled, including the individual defect codes per inspection.
- To change a cleaning rule, edit the configuration block in `part_b_analysis.py` and run
  `python part_b_analysis.py --clean`.

