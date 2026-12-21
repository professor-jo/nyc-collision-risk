# P4 — Gold Layer and SQL Analysis Findings

What the Redshift warehouse says about NYC collisions across four domains: time, place, severity and contributing factors. It also covers how each dbt layer is materialized and why.

Every number here comes from the `dbt build` of 2026-12-21 (29 of 29 models and tests passed). Rerun any section with `dbt show -s <analysis>` from `dbt/nyc_collision_analytics`, using the files in [`analyses/`](../dbt/nyc_collision_analytics/analyses/).

## Data covered

- **18,598 collisions**, one per `collision_id`, at every layer: Silver, `stg_collisions` and `fact_collision`.
- **Crash dates 2026-10-01 to 2026-12-17** (78 days, about 240 collisions a day), plus 10 late-filed records with crash dates from 2013 to 2025.
- That is about 11 weeks of autumn data. Nothing here describes seasonality or year-over-year trends, and the `crash_year` breakdowns in `mart_collision_severity` aren't meaningful yet. P6.1 backfill is what widens the window.

## 1. Temporal — `analyses/p4_temporal.sql`

| Time of day | Collisions | Injury or fatal | Deaths |
|---|---:|---:|---:|
| Morning (06–11) | 4,949 | 45.3% | 9 |
| Afternoon (12–17) | 6,277 | 50.1% | 10 |
| Evening (18–21) | 3,548 | 51.0% | 5 |
| Night (22–05) | 3,824 | 42.7% | 16 |

- **Collisions peak at 17:00** (1,210) and bottom out at 03:00 (301). There is a smaller morning-commute peak at 08:00 (1,092).
- **Night is when collisions turn deadly.** Night has 21% of collisions but 16 of the 40 deaths. That's 0.42 deaths per 100 collisions, against 0.16 in the afternoon. Night collisions are the least likely to cause an injury (42.7%), so the risk is concentrated in a few very severe crashes.
- **Weekdays have more collisions, and more of them hurt someone.** Thursday is the busiest day (2,891) and Sunday the quietest (2,374). Weekday injury-or-fatal shares are 47.6–49.4%, against 44.0% on Sunday and 44.7% on Saturday.

## 2. Spatial — `analyses/p4_spatial.sql`

- **18,054 collisions (97%) have a usable H3 cell.** They fall across 4,671 resolution-9 cells, each about 0.1 km².
- **Collisions are spread thinly at this resolution.** The busiest 1% of cells hold 4.9% of located collisions, the top 5% hold 17.9% and the top 10% hold 29.9%. 1,240 cells (27%) have exactly one collision.
- **The busiest cell has only 31 collisions** (Manhattan, 10128). The next are Queens 11103, Brooklyn 11217 and Queens 11429.
- **What this means for P6:** with 11 weeks of data, most res-9 cells are too sparse to rank reliably or to model on their own. Roll up to `h3_res8`, or wait for backfilled history, before treating a cell as a hotspot.

## 3. Severity — `analyses/p4_severity.sql`

| Borough | Collisions | Injury or fatal | Deaths | Pedestrian casualties | Cyclist casualties |
|---|---:|---:|---:|---:|---:|
| Brooklyn | 5,724 | 49.4% | 6 | 767 | 411 |
| Queens | 4,999 | 47.7% | 9 | 648 | 210 |
| Manhattan | 3,348 | 43.7% | 7 | 472 | 347 |
| Bronx | 2,738 | 49.0% | 10 | 394 | 118 |
| Staten Island | 682 | 45.0% | 1 | 86 | 12 |
| Unknown | 1,107 | 45.6% | 7 | 112 | 40 |
| **All** | **18,598** | **47.5%** | **40** | **2,479** | **1,138** |

- **Almost half of all collisions hurt someone.** 39 collisions (0.2%) were fatal, killing 40 people, and 8,790 more injured someone. In total, 11,596 people were injured.
- **The Bronx has the most deaths** (10) on half of Brooklyn's collision count.
- **Manhattan has the lowest injury share (43.7%) but the most cyclist exposure.** It has 10.4 cyclist casualties per 100 collisions, against 7.2 in Brooklyn and about 4 in Queens and the Bronx.
- **Pedestrians account for 17 of the 40 deaths**, as many as motorists (17), while cyclists account for 3.
- **"Unknown" is 544 collisions with no usable location plus 563 in cells that have no borough.** Those cells have no borough because the source left it blank on every collision in them.

## 4. Contributing factors — `analyses/p4_factors.sql`

A collision can list up to five factors, one per vehicle, and averages 1.54 distinct factors. Factor rows overlap, so they don't add up to the city total.

| Factor | Collisions | Injury or fatal | Deaths |
|---|---:|---:|---:|
| Driver Inattention/Distraction | 4,790 | 48.0% | 7 |
| Failure to Yield Right-of-Way | 1,405 | 77.2% | 4 |
| Following Too Closely | 1,102 | 45.2% | 0 |
| Traffic Control Disregarded | 456 | 69.3% | 3 |
| Unsafe Speed | 436 | 56.4% | 7 |
| Alcohol Involvement | 379 | 39.1% | 4 |
| Pedestrian/Bicyclist/Other Pedestrian Error/Confusion | 266 | 86.8% | 0 |
| Passing Too Closely | 614 | 15.8% | 0 |
| Backing Unsafely | 463 | 20.1% | 0 |

- **Driver inattention is the most common real cause**, listed on 26% of collisions.
- **Unsafe speed is the deadliest.** It has as many deaths (7) as driver inattention on one-eleventh of the collisions: 1.6 deaths per 100 collisions.
- **Right-of-way and signal violations hurt people.** Failure to yield (77%) and disregarding traffic control (69%) are the high-volume factors most likely to end in an injury.
- **Some common factors are mostly fender-benders.** Passing too closely (15.8%) and backing unsafely (20.1%) rarely injure anyone.

## Data quality findings

- **`Does Not Apply` is the top "factor", on 14,010 collisions (75%).** It's a placeholder, not a cause, and in this period it has almost entirely replaced `Unspecified`, which appears on only 6 collisions. The comment in `mart_collision_factors` still names only `Unspecified`. Rankings and P6 features should exclude both. `p4_factors.sql` flags them with `is_placeholder`.
- **Factor names come from the source as-is**, typos included (`Illnes`), so near-duplicates aren't merged.
- **Victim categories don't fully add up to the person totals.** Pedestrian, cyclist and motorist deaths sum to 37, against 40 for `number_of_persons_killed`. Use the person totals for headline counts.
- **10 records carry crash dates from 2013–2025.** They're real late filings that appear in the data now, not parsing errors.

## Materialization

| Layer | Schema in dev | Materialized as | Why |
|---|---|---|---|
| Staging: `stg_collisions` | `dbt_dev_staging` | View, `bind: false` | A thin rename-and-cast over the Silver Spectrum table. Redshift only allows views over external tables as late-binding views (`WITH NO SCHEMA BINDING`), hence `bind: false`. Storing nothing means it's never stale. |
| Gold: `fact_collision`, `dim_time`, `dim_location`, `dim_factor`, `bridge_collision_factor` | `dbt_dev_gold` | Tables | Every mart and every P6 feature query joins these. As tables, Redshift reads Spectrum and S3 once per build instead of on every query, and joins run on local storage. A full rebuild takes about 25 s per table at 4 RPU. |
| Marts: `mart_collision_{temporal,hotspots,severity,factors}` | `dbt_dev_marts` | Views | Single GROUP BYs over local Gold tables, so they're quick to compute and always match the Gold build they sit on. Promote one to a table only if a dashboard queries it heavily. |

- **Schema names** follow dbt's default `generate_schema_name`: target schema `dbt_dev` plus the layer's `+schema`.
- **Builds are manual for now.** A full `dbt build` (10 models, 19 tests) takes about 1.5–2.5 minutes, and it needs the Redshift public endpoint (`-c redshift_public=true`). Nothing rebuilds Gold after the daily pipeline runs, so Gold is only as fresh as the last manual build.
- **Tests cover keys and relationships, not the marts.** The 19 tests check that keys are not null and unique, and that the fact and bridge rows point at existing dimension and fact rows. The mart reconciliations in this document were run by hand: temporal total = 18,598 timed collisions, hotspot total = 18,054 located collisions, severity totals = 18,598 collisions and 40 deaths, and each borough-year's severity shares sum to 100%. Adding them as dbt tests is a follow-up.
