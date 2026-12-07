# KPI report

Queried with Trino.

## Business KPIs

| source | kpi | value | unit |
|---|---|---|---|
| screening | names matching the list | 32 | count |
| screening | other names flagged | 9 | count |
| screening | payee names checked | 3,466 | count |
| screening | planted names found | 23 | count |
| screening | planted names placed | 25 | count |
| transfers | duplicates removed | 0 | count |
| transfers | fraud payments | 151 | count |
| transfers | fraud rate | 0.625 | % |
| transfers | fraud value | 279,079.81 | GBP |
| transfers | payment value | 5,260,733.56 | GBP |
| transfers | payments | 24,176 | count |
| transfers | rows quarantined | 0 | count |
| transfers | test PR-AUC | 0.956 | score |
| transfers | test period: cost with model | 897.275 | GBP |
| transfers | test period: cost without model | 56,306.12 | GBP |
| transfers | test period: fraud value flagged | 56,306.12 | GBP |
| transfers | test period: fraud value missed | 0 | GBP |
| transfers | test period: payments blocked | 34 | count |
| transfers | test period: payments reviewed | 48 | count |
| transfers | test period: precision (blocked or reviewed) | 40.244 | % |
| transfers | test period: recall (blocked or reviewed) | 100 | % |
| ulb | duplicates removed | 1,081 | count |
| ulb | fraud payments | 473 | count |
| ulb | fraud rate | 0.167 | % |
| ulb | fraud value | 49,871.93 | GBP |
| ulb | payment value | 21,361,220.51 | GBP |
| ulb | payments | 283,726 | count |
| ulb | rows quarantined | 0 | count |
| ulb | test PR-AUC | 0.78 | score |
| ulb | test period: cost with model | 2,444.877 | GBP |
| ulb | test period: cost without model | 6,551.07 | GBP |
| ulb | test period: fraud value flagged | 4,484.53 | GBP |
| ulb | test period: fraud value missed | 2,066.54 | GBP |
| ulb | test period: payments blocked | 66 | count |
| ulb | test period: payments reviewed | 71 | count |
| ulb | test period: precision (blocked or reviewed) | 42.336 | % |
| ulb | test period: recall (blocked or reviewed) | 78.378 | % |

## Models

| source | model | validation_pr_auc | test_pr_auc | chosen |
|---|---|---|---|---|
| transfers | gradient_boosting | 0.939 | 0.956 | 1 |
| transfers | random_forest | 0.916 | 0.947 | 0 |
| transfers | logistic_regression | 0.877 | 0.922 | 0 |
| ulb | random_forest | 0.762 | 0.78 | 1 |
| ulb | gradient_boosting | 0.759 | 0.797 | 0 |
| ulb | logistic_regression | 0.638 | 0.695 | 0 |

## Data checks

| check_name | passed | detail |
|---|---|---|
| kafka: nothing left unread | 1 | 0 |
| screening: finds at least 80% of planted names | 1 | 23 of 25 |
| transfers: every message accounted for | 1 | 24176 |
| transfers: has fraud examples | 1 | 151 |
| transfers: no repeated ids | 1 | 0 |
| transfers: quarantine under 1.0% | 1 | 0.000% |
| transfers: table is not empty | 1 | 24176 |
| ulb: every message accounted for | 1 | 284807 |
| ulb: has fraud examples | 1 | 473 |
| ulb: no repeated ids | 1 | 0 |
| ulb: quarantine under 1.0% | 1 | 0.000% |
| ulb: table is not empty | 1 | 283726 |

## System: pipeline steps

| step | finished_at | seconds | rows_in | rows_out | status |
|---|---|---|---|---|---|
| kpis | 2026-12-07 16:34:45 | 24.8 | 0 | 37 | ok |
| quality | 2026-12-07 16:33:54 | 50.3 | 12 | 12 | ok |
| train | 2026-12-07 16:32:12 | 187.7 | 307902 | 61582 | ok |
| screening | 2026-12-07 16:28:42 | 39.8 | 3466 | 32 | ok |
| features | 2026-12-07 16:27:18 | 48.1 | 307902 | 307902 | ok |
| silver | 2026-12-07 16:24:58 | 293.1 | 308983 | 307902 | ok |
| bronze | 2026-12-07 16:19:47 | 41.2 | 308983 | 308983 | ok |
| produce | 2026-12-07 16:17:55 | 93.2 | 308983 | 308983 | ok |
| download | 2026-12-07 16:15:55 | 0 | 0 | 6 | ok |
| setup | 2026-12-07 16:14:11 | 7.3 | 0 | 0 | ok |
