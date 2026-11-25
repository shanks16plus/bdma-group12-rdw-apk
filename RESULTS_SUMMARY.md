# RESULTS_SUMMARY

Facts and numbers for the report, per report section. Bullets, not finished text: write the report in
your own words. Written by `write_results_summary()` in `part_b_analysis.py`, so every number here is
read from the tables in `outputs/tables/` or counted from the clean file.

- Data link for the top of the report: https://drive.google.com/drive/folders/1FpiOfiIiIjKbIljoQogaB4HOOW_vEAjz
- Code: https://github.com/shanks16plus/bdma-group12-rdw-apk
- Data pulled from RDW on 2026-11-25. RDW changes its data every day, so the shared
  files are the reference, not a new pull.

## Section 1. Data selection (Role 5)

- Source: RDW open data (the Dutch vehicle authority), https://opendata.rdw.nl, licence CC0 (public domain).
- Five tables, pulled through the API and joined by us. Nothing was downloaded ready-made.
  - Meldingen Keuringsinstantie `sgfe-77wx`, inspection reports: 23,556,297 rows (APK for light vehicles only)
  - Geconstateerde Gebreken `a34c-vvps`, defects found: 22,722,305 rows
  - Gebreken `hx2c-gt7k`, description of each defect code: 1,002 rows
  - Gekentekende voertuigen `m9d7-ebf2`, vehicle register: 10,841,737 passenger cars
  - Gekentekende voertuigen brandstof `8ys7-d773`, fuel: 17,071,503 rows
- Why these: the inspection table gives the unit of observation, the defect table gives the target, the
  vehicle and fuel tables give the features. Fuel type is not in the vehicle table, hence the fifth table.
- Unit of observation: one periodic APK inspection of one passenger car.
- Target: whether at least one defect was recorded at that inspection. Five variants are kept (see Section 3
  and `HANDOFF.md`). Positive class = a defect was found.
- Size after cleaning: 20,444,989 inspections of 8,580,792 cars, 97 columns, report dates 2023-11-27 to 2026-11-24.
- Rich enough for real preparation: five tables to join, a target that had to be built from defect codes,
  missing values with a clear pattern, repeated reports of the same inspection to remove.
- Existing analyses: the data pipeline used none. It rests on RDW's API metadata only (see `SOURCES.md`).
  Anyone in the group who looked at a notebook or article must add it there, the assignment requires it.

## Section 2. Data description (Role 5)

- What a row is: one inspection report sent to RDW by an APK garage, with the car's plate, the date and time,
  and what was found.
- Main variable groups (97 columns, all described in `outputs/tables/data_dictionary.csv`):
  - inspection: date, month, weekday
  - outcome: defect counts per family (reject point, repair advice, advisory, remark), formal rejection
  - car: brand, model, body type, age, mass, engine size, power, seats, colour, list price, purchase tax
  - fuel and emissions: fuel group, CO2, Euro standard, energy label
  - history: the result of the same car's previous inspection
- Cars: 833 brands and 51,622 model names. The five largest brands: VOLKSWAGEN 11.9%, TOYOTA 7.8%, OPEL 6.8%, PEUGEOT 6.6%, FORD 6.4%.
- Age at inspection: median 12.3 years, middle half 8.5 to 16.3, oldest 106 years.
- Fuel (share of inspections, share with a reject point): petrol 80.7% (42.6%), diesel 8.6% (41.3%), hybrid 7.3% (27.2%), electric 2.3% (30.2%), gas 1.0% (48.3%), other 0.1% (46.3%).
- 27.9% of inspections are of cars first registered abroad. 58.0% have an earlier inspection of the same car in the data.
- Class balance: 41.17% of inspections have at least one reject point, 50.21% have any record, 2.42% end in a formal rejection.
  Per year (reject point): 2023 39.68%, 2024 40.85%, 2025 41.57%, 2026 41.17%.
- Stakeholder in our plan: an APK garage chain that wants to know, when a car is booked, whether repair work
  is likely, to plan mechanic time and parts. (Role 3 owns the objective, check the wording with them.)
- Limitations and biases:
  - Survivorship. RDW keeps inspection reports only for cars still in the register, and removes old reports
    every day. Older inspections therefore miss cars that have since left the register. Evidence and numbers
    are in `DATA_PLAN.md`, Section 0.
  - Young cars are missing. A first APK is only due after some years. Only 0.35% of inspections are of
    cars under 3 years old, so the model says nothing about new cars.
  - The vehicle table shows each car as it is today, not on the inspection date. 17 fields that an inspection sets or that change afterwards were left out to avoid leakage (owner date, export flag, odometer judgement, insurance, recall, current APK expiry).
  - No garage and no mileage. The inspecting garage is not in the open data, and garages that inspect also
    repair, which may influence what gets recorded. The odometer reading is not published.
  - Three years only: 2023-11-27 to 2026-11-24. RDW's archive does not go further back.
  - The list price is missing for 19.55% of inspections, almost all of them old cars (93.42% missing over 20 years, 0.21% up to 10 years).
  - Reports carry working days only: 29 of the 20,444,989 fall on a Saturday or Sunday.
  - What counts as a defect is partly the inspector's judgement, and a small item such as tyre pressure
    counts the same as a serious one (37.66% have a reject point when
    tyre pressure is not counted).
- Data dictionary for the appendix: take the rows of `outputs/tables/data_dictionary.csv` for the variables
  the models use.

## Section 3. Objective and prediction goal (Role 3)

- To be written by Role 3. Useful numbers: the class balance above. For the cost of errors, a false
  negative is a car that needs repair without a planned slot, a false positive is a reserved slot not used.

## Section 4. Data preparation and descriptive analysis (Role 1)

- Pipeline: raw tables (never changed) -> join -> cleaning -> clean file. One script, run in order.
- Join: 23,556,297 inspection reports of light vehicles, of which 20,975,094 belong to a passenger car (89.0%). Defects are matched on plate, date and time. Fuel rows are folded to one row per car so the join cannot multiply inspections.
- Rows removed in cleaning, in this order:
  - report date inside the complete archive: 35,812 removed, 20,939,282 left. RDW's archive is complete from 2023-11-27. Older rows are leftovers without full coverage.
  - first report of the car on that day: 129,021 removed, 20,810,261 left. A second report on the same day corrects or re-tests the first one. It is not a new inspection.
  - not a re-test after a rejection: 365,171 removed, 20,445,090 left. A report within 60 days after a rejection finishes the same inspection and often lists the same defects again.
  - first registration not after the inspection: 10 removed, 20,445,080 left. A car cannot be inspected before it is first registered, so these are registration errors.
  - a rejection has at least one recorded defect: 91 removed, 20,444,989 left. A rejection without any defect row contradicts itself, so its label cannot be trusted.
- Duplicates: checked by exact match on plate, date and time. None found.
- Values corrected: 31 rules set impossible values to missing while keeping the row, for example lengte: 0 set to missing (757,055 values); lengte: outside 200 to 1200, set to missing (66 values); catalogusprijs: outside 1000 to 1000000, set to missing (455 values).
- Columns left out: 45 that are empty or constant for passenger cars, 25 that would leak or carry no information.
- Missing values: left missing in the clean file, with the reason looked at per column (`outputs/tables/missing_values.csv`). Filling them in happens in `build_preprocessor()`, fitted on the training rows only: median plus a missing flag for numbers, an own category for text.
  - List price: 0.21% / 17.83% / 93.42% missing for cars up to 10, 10 to 20 and over 20 years. Depends on age, which we observe (MAR), so dropping rows would bias the data towards new cars.
  - Engine size: 100.0% missing for electric cars, 0.58% for the others. Missing by construction.
- Outliers: IQR fences per variable in `outputs/tables/outlier_summary.csv`. Extreme but possible values are kept, capping is left to the model pipeline.
- Descriptive results (reject-point rate by age):
  - under 5 years: 8.1% of inspections, 22.3% with a reject point
  - 5 to 10 years: 27.7% of inspections, 30.8% with a reject point
  - 10 to 15 years: 31.9% of inspections, 43.1% with a reject point
  - 15 to 20 years: 21.6% of inspections, 52.7% with a reject point
  - 20 years and older: 10.7% of inspections, 53.3% with a reject point
- Charts for this section are still to be made.

## Section 5. Modelling (Role 2)

- To be written by Role 2. Start from `HANDOFF.md`.

## Section 6. Insights and recommendations (Role 3)

- To be written by Role 3. The data limitations above belong here as well.

