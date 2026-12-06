# Findings

## Data
8 cities, hourly, Aug 2022 (air) and Jan 2022 (weather) to 30 Nov 2026. After joining on city and hour: 303,936 rows. Gold has 12,664 city-days (1,583 per city). PM2.5 is strongly right skewed (skew 2.8), so medians and rank tests are used.

## Which cities
Days with US AQI at or above 151, October to January:

| City | 2022 | 2023 | 2024 | 2025 | 2026 (Oct to Nov) |
| --- | --- | --- | --- | --- | --- |
| Faisalabad | 115 | 116 | 121 | 120 | 59 |
| Lahore | 118 | 111 | 117 | 116 | 53 |
| Multan | 103 | 109 | 113 | 115 | 50 |
| Peshawar | 55 | 26 | 48 | 58 | 18 |
| Islamabad | 51 | 32 | 44 | 56 | 11 |
| Rawalpindi | 51 | 32 | 44 | 56 | 11 |
| Karachi | 71 | 26 | 12 | 20 | 3 |
| Quetta | 0 | 0 | 1 | 4 | 0 |

Faisalabad, Lahore and Multan form a clear top group of roughly 110 to 120 unhealthy days per season. Mean PM2.5 over the whole period: Faisalabad 75.8, Lahore 70.8, Multan 65.3, Rawalpindi and Islamabad 38.5, Peshawar 37.6, Karachi 30.2, Quetta 18.9 ug/m3. The 2022 season is Aug to Jan for air quality only from August, and the 2026 column covers two months, so it is not comparable.

## Lahore against Karachi, November
Median hourly PM2.5 97.3 against 35.5 ug/m3. Mann-Whitney p below machine precision, Welch t = 71.4, Cliff's delta 0.83 (large). With 700 plus hourly values per city per November the p value is not informative on its own, and hours are autocorrelated, so the effect size is the number to quote.

## Drivers
Spearman correlation with PM2.5 over Nov to Jan: relative humidity 0.51, wind speed -0.08, temperature -0.05. Humidity is the only meaningful hourly association here. It is a co-occurrence (cool, still, humid winter nights trap pollution), not proof that humidity causes smog. Wind speed at 10 m is a weak predictor, which fits a coarse model grid.

## Next-day model
Time split: train before 2025-07-01 (8,480 rows), test after (4,136 rows).

| | Precision | Recall | AUC |
| --- | --- | --- | --- |
| Logistic regression | 0.814 | 0.862 | 0.930 |
| Tomorrow equals today | 0.846 | 0.844 | n/a |

The model does not beat the persistence baseline. It trades a little precision for a little recall, and the differences are within what a single test period can show. Smog episodes last several days, so "same as today" is hard to beat with five daily features. A fair conclusion is that the model is useful as a probability (AUC 0.93) but not better as a yes/no rule.

## Storage
Raw CSV 33 MB. Bronze Delta 6.7 MB, silver 7.4 MB, gold 0.25 MB. Query timings were not recorded.

## Caveats
- Modelled values on a 45 km grid. Islamabad and Rawalpindi are identical, and city-level numbers are regional, not street-level.
- Karachi is coastal and Quetta is high and dry, so their low counts partly reflect the model's coarse resolution and the 151 threshold chosen for the US scale.
- Only one test period for the model. No cross-validation across winters.

## Not done yet
- Databricks Free Edition run (Job, dashboard, screenshots) and Snowflake stream and task. Scripts are ready, see README step 7 and 8. T7 for Snowflake is open.
- Power BI report (needs Windows).
- Kafka demo not executed.
- Slides and the classmate README test.
