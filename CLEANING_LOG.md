# CLEANING_LOG

Written by `build_clean_file()` in `part_b_analysis.py`. Do not edit by hand. The same steps are in
`outputs/tables/cleaning_log.csv`. All rules sit in the configuration block at the top of the code.

Input: `data/processed/inspections_joined.parquet`, 20,975,094 rows.
Output: `data/processed/clean_inspections.parquet`, 20,444,989 rows, 97 columns.

## Steps in order

"Affected" is the number of rows removed, or the number of values changed for a value rule.

Steps 39 to 83 each leave out one column. They are listed in the next section instead of in this table.

| Step | Action | Rule | Affected | Rows before | Rows after | Why |
|---|---|---|---|---|---|---|
| 1 | check | duplicate reports (same car, date and time) | 0 | 20,975,094 | 20,975,094 | Exact match on the key fields. Rows found would be flagged in has_duplicate_key. |
| 2 | remove rows | report date inside the complete archive | 35,812 | 20,975,094 | 20,939,282 | RDW's archive is complete from 2023-11-27. Older rows are leftovers without full coverage. |
| 3 | remove rows | first report of the car on that day | 129,021 | 20,939,282 | 20,810,261 | A second report on the same day corrects or re-tests the first one. It is not a new inspection. |
| 4 | remove rows | not a re-test after a rejection | 365,171 | 20,810,261 | 20,445,090 | A report within 60 days after a rejection finishes the same inspection and often lists the same defects again. |
| 5 | remove rows | first registration not after the inspection | 10 | 20,445,090 | 20,445,080 | A car cannot be inspected before it is first registered, so these are registration errors. |
| 6 | remove rows | a rejection has at least one recorded defect | 91 | 20,445,080 | 20,444,989 | A rejection without any defect row contradicts itself, so its label cannot be trusted. |
| 7 | change values | aantal_cilinders: 0 set to missing | 7,731 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 8 | change values | aantal_cilinders: outside 1 to 16, set to missing | 1 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 9 | change values | cilinderinhoud: outside 50 to 10000, set to missing | 32 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 10 | change values | massa_ledig_voertuig: outside 300 to 3500, set to missing | 22 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 11 | change values | massa_rijklaar: outside 400 to 3600, set to missing | 22 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 12 | change values | catalogusprijs: outside 1000 to 1000000, set to missing | 455 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 13 | change values | aantal_deuren: 0 set to missing | 17,545 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 14 | change values | aantal_deuren: outside 1 to 6, set to missing | 23 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 15 | change values | afstand_hart_koppeling_tot_achterzijde_voertuig: 0 set to missing | 779,488 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 16 | change values | afstand_voorzijde_voertuig_tot_hart_koppeling: 0 set to missing | 779,540 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 17 | change values | lengte: 0 set to missing | 757,055 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 18 | change values | lengte: outside 200 to 1200, set to missing | 66 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 19 | change values | breedte: 0 set to missing | 779,535 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 20 | change values | breedte: outside 100 to 260, set to missing | 15 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 21 | change values | technische_max_massa_voertuig: 0 set to missing | 25,260 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 22 | change values | vermogen_massarijklaar: 0 set to missing | 306,895 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 23 | change values | wielbasis: outside 120 to 700, set to missing | 300 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 24 | change values | maximum_massa_samenstelling: 0 set to missing | 486,009 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 25 | change values | maximum_ondersteunende_snelheid: 0 set to missing | 5,422 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 26 | change values | maximum_last_onder_de_vooras_sen_tezamen_koppeling: 0 set to missing | 779,539 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 27 | change values | hoogte_voertuig: outside 90 to 400, set to missing | 343 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 28 | change values | brandstofverbruik_gecombineerd: 0 set to missing | 167 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 29 | change values | co2_uitstoot_gecombineerd: outside 10 to 700, set to missing | 41 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 30 | change values | geluidsniveau_rijdend: outside 30 to 130, set to missing | 436 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 31 | change values | geluidsniveau_stationair: outside 30 to 130, set to missing | 311 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 32 | change values | nettomaximumvermogen: outside 1 to 1500, set to missing | 4 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 33 | change values | netto_max_vermogen_elektrisch: 0 set to missing | 449 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 34 | change values | elektriciteitsverbruik_gewogen_gecombineerd: 0 set to missing | 1,184 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 35 | change values | actieradius_extern_oplaadbaar: 0 set to missing | 1,873,535 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 36 | change values | actieradius: 0 set to missing | 1,842,620 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 37 | change values | elektriciteitsverbruik_volledig_elektrisch: 0 set to missing | 77,180 | 20,444,989 | 20,444,989 | The row stays, the value becomes missing. |
| 38 | recompute | history columns among the kept rows | 20,444,989 | 20,444,989 | 20,444,989 | inspection_number, days_since_previous_inspection and the previous_ columns now refer to the car's previous kept inspection, so a re-test can no longer be mistaken for it. |
| 84 | result | clean_inspections.parquet | 0 | 20,444,989 | 20,444,989 | 97 columns, 0.91 GB |

## Columns left out because they carry no information

A column is left out when it is empty for more than 99% of the kept rows
or holds one value only. They remain in `data/raw/` and in the joined table.

| Column | Reason |
|---|---|
| laadvermogen | empty for 100.00% of the rows |
| oplegger_geremd | empty for 100.00% of the rows |
| aanhangwagen_autonoom_geremd | empty for 100.00% of the rows |
| aanhangwagen_middenas_geremd | empty for 100.00% of the rows |
| aantal_staanplaatsen | empty for 100.00% of the rows |
| afstand_hart_koppeling_tot_achterzijde_voertuig | empty for 100.00% of the rows |
| afstand_voorzijde_voertuig_tot_hart_koppeling | empty for 100.00% of the rows |
| afwijkende_maximum_snelheid | empty for 100.00% of the rows |
| europese_voertuigcategorie | the same value in every row (M1) |
| europese_voertuigcategorie_toevoeging | empty for 100.00% of the rows |
| europese_uitvoeringcategorie_toevoeging | empty for 99.12% of the rows |
| type_gasinstallatie | empty for 99.06% of the rows |
| maximum_ondersteunende_snelheid | empty for 100.00% of the rows |
| maximum_last_onder_de_vooras_sen_tezamen_koppeling | empty for 99.99% of the rows |
| type_remsysteem_voertuig_code | empty for 100.00% of the rows |
| rupsonderstelconfiguratiecode | empty for 100.00% of the rows |
| wielbasis_voertuig_minimum | empty for 100.00% of the rows |
| wielbasis_voertuig_maximum | empty for 100.00% of the rows |
| lengte_voertuig_minimum | empty for 100.00% of the rows |
| lengte_voertuig_maximum | empty for 100.00% of the rows |
| breedte_voertuig_minimum | empty for 100.00% of the rows |
| breedte_voertuig_maximum | empty for 100.00% of the rows |
| hoogte_voertuig_minimum | empty for 100.00% of the rows |
| hoogte_voertuig_maximum | empty for 100.00% of the rows |
| massa_bedrijfsklaar_minimaal | empty for 100.00% of the rows |
| massa_bedrijfsklaar_maximaal | empty for 100.00% of the rows |
| technisch_toelaatbaar_massa_koppelpunt | empty for 100.00% of the rows |
| maximum_massa_technisch_maximaal | empty for 100.00% of the rows |
| maximum_massa_technisch_minimaal | empty for 100.00% of the rows |
| subcategorie_nederland | empty for 100.00% of the rows |
| gem_lading_wrde | empty for 100.00% of the rows |
| aerodyn_voorz | empty for 99.66% of the rows |
| massa_alt_aandr | empty for 100.00% of the rows |
| verl_cab_ind | empty for 99.66% of the rows |
| aantal_passagiers_zitplaatsen_wettelijk | empty for 100.00% of the rows |
| aanwijzingsnummer | empty for 100.00% of the rows |
| milieuklasse_eg_goedkeuring_zwaar | empty for 99.82% of the rows |
| uitstoot_deeltjes_zwaar | empty for 99.90% of the rows |
| elektrisch_verbruik_extern_opladen_wltp | empty for 99.30% of the rows |
| actie_radius_extern_opladen_wltp | empty for 99.36% of the rows |
| max_vermogen_15_minuten | empty for 100.00% of the rows |
| opgegeven_maximum_snelheid | empty for 100.00% of the rows |
| co2_emissieklasse | empty for 100.00% of the rows |
| actieradius | empty for 99.34% of the rows |
| elektriciteitsverbruik_volledig_elektrisch | empty for 99.39% of the rows |

## Vehicle fields left out of the join

25 fields of the vehicle register are not carried into the joined table. 17 would leak, because the vehicle table shows each car as it is today, not as it was on the inspection date. 8 are duplicates, constants or web links.

| Column | Reason |
|---|---|
| vervaldatum_apk | outcome: the current APK expiry date is set by this and later inspections |
| vervaldatum_apk_dt | outcome: same field as a date |
| datum_tenaamstelling | today's snapshot: registration date of the current owner, changes when the car is sold |
| datum_tenaamstelling_dt | today's snapshot: same field as a date |
| export_indicator | today's snapshot: set when a car is exported, which happens after the inspection |
| jaar_laatste_registratie_tellerstand | updated at each inspection: year of the last odometer registration |
| tellerstandoordeel | updated at each inspection: current odometer judgement |
| code_toelichting_tellerstandoordeel | updated at each inspection: explanation of the odometer judgement |
| wam_verzekerd | today's snapshot: current insurance status |
| tenaamstellen_mogelijk | today's snapshot: whether the car can be transferred now |
| openstaande_terugroepactie_indicator | today's snapshot: recall open today, not on the inspection date |
| wacht_op_keuren | today's snapshot, and withheld by RDW in the open data |
| taxi_indicator | today's snapshot: current taxi registration |
| registratie_datum_goedkeuring_afschrijvingsmoment_bpm | can be updated after registration, mostly empty |
| registratie_datum_goedkeuring_afschrijvingsmoment_bpm_dt | same field as a date |
| vervaldatum_tachograaf | outcome of a tachograph inspection, empty for passenger cars |
| vervaldatum_tachograaf_dt | same field as a date |
| datum_eerste_toelating_dt | duplicate of datum_eerste_toelating |
| datum_eerste_tenaamstelling_in_nederland_dt | duplicate of datum_eerste_tenaamstelling_in_nederland |
| voertuigsoort | constant: only passenger cars are pulled |
| api_gekentekende_voertuigen_assen | web link, no information |
| api_gekentekende_voertuigen_brandstof | web link, no information |
| api_gekentekende_voertuigen_carrosserie | web link, no information |
| api_gekentekende_voertuigen_carrosserie_specifiek | web link, no information |
| api_gekentekende_voertuigen_voertuigklasse | web link, no information |

