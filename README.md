<div align="center">

# 🔮 MetricFlow — Modern Analytics Intelligence Platform

### Production-Grade Analytics Engineering • ML-Powered Insights • Real-Time Dashboards

[![dbt](https://img.shields.io/badge/dbt-Core%201.9-FF694B?logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![DuckDB](https://img.shields.io/badge/DuckDB-1.1-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)
[![Python](https://img.shields.io/badge/Python-3.11+-3776AB?logo=python&logoColor=white)](https://python.org/)
[![Evidence](https://img.shields.io/badge/Evidence.dev-Dashboards-4F46E5)](https://evidence.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![CI](https://github.com/mekala27-45/metricflow-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/mekala27-45/metricflow-analytics/actions/workflows/ci.yml)

<br/>

**MetricFlow** is an end-to-end analytics project built on a simulated SaaS company. A Python generator writes the raw data, dbt models it in DuckDB, five ML models score it, and Evidence.dev pages present it. The generator defaults to 50,000 users.

[Architecture](#-architecture) · [Data Models](#-data-models) · [ML Pipeline](#-ml-pipeline) · [Dashboards](#-dashboards) · [Quick Start](#-quick-start)

</div>

---

## 🏗 Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                     MetricFlow Analytics Platform                    │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────────┐  │
│  │  Data     │    │  DuckDB  │    │   dbt    │    │  Evidence.dev│  │
│  │Generator  │───▶│Warehouse │───▶│  Core    │───▶│  Dashboards  │  │
│  │(Python)   │    │(Parquet) │    │(31 mdls) │    │  (6 pages)   │  │
│  └──────────┘    └──────────┘    └──────────┘    └──────────────┘  │
│       │                               │                             │
│       │          ┌──────────┐         │          ┌──────────────┐  │
│       │          │   ML     │◀────────┘          │   Data       │  │
│       └─────────▶│ Pipeline │                    │   Quality    │  │
│                  │(5 models)│───────────────────▶│   Layer      │  │
│                  └──────────┘                    └──────────────┘  │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### Data Flow

```
Raw Events (10M+ rows)
    │
    ▼
┌─ Staging Layer ─────────────────────────────┐
│  stg_users · stg_events · stg_subscriptions │
│  stg_payments · stg_sessions · stg_marketing│
└─────────────────┬───────────────────────────┘
                  ▼
┌─ Intermediate Layer ────────────────────────┐
│  int_sessions_enriched · int_revenue_calc   │
│  int_user_lifecycle · int_event_enriched    │
│  int_marketing_attributed                   │
└─────────────────┬───────────────────────────┘
                  ▼
┌─ Marts Layer ───────────────────────────────┐
│  Product │ Revenue │ Growth │ Marketing     │
│  Health  │ Experimentation                  │
└─────────────────┬───────────────────────────┘
                  ▼
┌─ Advanced Analytics ────────────────────────┐
│  Cohort Retention · Funnel Analysis · LTV   │
│  Segmentation · Survival · Anomaly Detect   │
└─────────────────────────────────────────────┘
```

## 📊 Data Models

**31 dbt models** across 4 layers:

| Layer | Models | Purpose |
|-------|--------|---------|
| **Staging** (6) | `stg_users`, `stg_events`, `stg_subscriptions`, `stg_payments`, `stg_sessions`, `stg_marketing_touches` | Clean, typed, deduplicated source data |
| **Intermediate** (6) | `int_sessions_enriched`, `int_revenue_normalized`, `int_events_enriched`, `int_user_lifecycle`, `int_marketing_attributed`, `int_subscription_periods` | Business logic, joins, enrichment |
| **Marts** (11) | `dim_users`, `fct_signups`, `fct_activation`, `fct_daily_active_users`, `fct_feature_adoption`, `fct_mrr`, `fct_mrr_waterfall`, `fct_payments`, `fct_channel_performance`, `fct_health_scores`, `fct_experiment_results` | Business-ready fact & dimension tables |
| **Advanced** (8) | `cohort_retention`, `funnel_analysis`, `rfm_segmentation`, `subscription_survival`, `north_star_metrics`, `anomaly_flags`, `churn_features`, `ltv_features` | Analysis tables and ML feature tables |

### Key Metrics Computed
- **MRR/ARR** with expansion, contraction, new, churned decomposition
- **Cohort retention** curves by signup month
- **Customer LTV** features from early activity
- **Funnel conversion** with stage-level drop-off analysis
- **Feature adoption** tracking across user segments
- **North Star Metric** tracking

## 🤖 ML Pipeline

Five models, run with `python -m ml_pipeline.run_all`. Each writes its metrics to `ml_pipeline/outputs/` and its scores back to DuckDB.

Results from one run on generated data with 5,000 users (19.1M rows), Dec 12, 2026:

| Model | Algorithm | Metric the code reports | Result | Purpose |
|-------|-----------|-------------------------|--------|---------|
| **Churn Prediction** | XGBoost | 5-fold CV ROC-AUC, CV average precision | 0.95 AUC, 0.66 AP at a 1.0% churn rate | Flag active users likely to go quiet next month |
| **LTV Regression** | Gradient Boosting | 5-fold CV R² | 0.82 | Predict first-year revenue from the first 30 days |
| **User Segmentation** | K-Means + PCA | Silhouette score | 0.52 with 5 clusters | Behavioral customer segments |
| **Revenue Anomaly** | Isolation Forest | Share of days flagged | 3.0% (43 of 1,434 days) | Flag unusual revenue days |
| **User Forecasting** | Prophet | MAPE on the last 30 days | 1.1% | Forecast daily active users |

Both supervised models keep features and labels apart in time. Churn features stop 30 days before the as-of date, and the label is whether a user who was active in the month before that cutoff had no events in the 30 days after it. The LTV model sees only a user's first 30 days and predicts revenue in their first 365, for users who signed up at least a year before the as-of date. The churn run had 38 churners among 3,757 users, so its AUC moves by about 0.03 between folds. The anomaly model has no labels, so it reports how many days it flags, not a precision. The data is synthetic, so the numbers will move with the user count and the generator settings.

## 📈 Dashboards

Six Evidence.dev analytics storytelling dashboards:

1. **Executive Growth** — North star metrics, MRR trends, user growth
2. **Retention Intelligence** — Cohort heatmaps, retention curves, churn signals
3. **Revenue Deep-Dive** — MRR waterfall, ARPU trends, plan mix analysis
4. **Funnel Diagnostics** — Conversion funnels, drop-off analysis, A/B impact
5. **Product Adoption** — Feature usage, adoption curves, engagement scoring
6. **Churn Early Warning** — Risk scores, intervention triggers

## 🚀 Quick Start

### Prerequisites
- Python 3.11+
- Node.js 18+ (for Evidence.dev)

### Setup

```bash
# Clone the repository
git clone https://github.com/mekala27-45/metricflow-analytics.git
cd metricflow-analytics

# Install dependencies
pip install -e ".[dev]"

# Generate synthetic data and load it into DuckDB
# The default 50,000 users needs more than 16 GB of memory.
# CI_NUM_USERS=5000 gives 19.1M rows in about 3 minutes and peaks near 9 GB.
# CI uses CI_NUM_USERS=500.
export CI_NUM_USERS=5000
python -m data_generator.generate
python scripts/load_to_duckdb.py

# Run dbt pipeline
cd dbt_metricflow
dbt deps
dbt seed
dbt run
dbt test

# Run ML pipeline (from the repo root)
cd ..
python -m ml_pipeline.run_all

# Launch dashboards
cd evidence_dashboards
npm install
npm run dev
```

### Docker

```bash
docker-compose up --build
# Dashboard available at http://localhost:3000
```

## 🛡 Data Quality

- **67 dbt tests** across schema tests, 3 singular tests and 2 custom generic tests
- **CI** generates data, builds every model, runs every dbt test, runs the ML pipeline and runs the Python tests on each pull request
- **Anomaly detection** on daily revenue

## 📁 Project Structure

```
metricflow-analytics/
├── data_generator/           # Realistic SaaS data generation
│   ├── generate.py           # Main generator (50K users by default)
│   └── config.py             # Generation parameters
├── dbt_metricflow/           # dbt project (31 models)
│   ├── models/
│   │   ├── staging/          # Source cleaning & typing
│   │   ├── intermediate/     # Business logic & enrichment
│   │   ├── marts/            # Business-ready analytics
│   │   └── advanced/         # Deep analytical models
│   ├── macros/               # Reusable SQL macros
│   ├── tests/                # Custom data tests
│   └── seeds/                # Reference data
├── ml_pipeline/              # Predictive models
│   ├── churn_model.py        # XGBoost churn prediction
│   ├── ltv_model.py          # LTV regression
│   ├── segmentation.py       # K-Means clustering
│   ├── anomaly_detection.py  # Isolation Forest
│   └── forecasting.py        # Prophet time-series
├── evidence_dashboards/      # BI dashboards
│   └── pages/                # 6 analytics pages
├── docs/                     # Documentation
└── scripts/                  # Automation scripts
```

## 🎯 Interview Talking Points

This project demonstrates proficiency in:

- **Analytics Engineering**: dbt modeling best practices, staging, intermediate and marts layers, star schema
- **Product Analytics**: Funnel analysis, feature adoption, engagement scoring, north star metrics
- **Revenue Intelligence**: MRR decomposition, cohort LTV, subscription economics
- **Predictive Analytics**: Churn prediction, first-year LTV prediction and anomaly detection, with features split in time from labels
- **Data Quality**: 67 dbt tests, run in CI on every pull request
- **Modern Data Stack**: DuckDB, dbt, Evidence.dev, Parquet columnar storage
- **Software Engineering**: Type hints, tests, Docker, CI/CD, pre-commit hooks

## 📝 Resume Bullet Points

> • Architected MetricFlow, an analytics platform with 31 dbt models across staging, intermediate, marts and advanced layers, processing 19M+ rows of synthetic SaaS data with 67 automated dbt tests and full documentation
>
> • Built a churn prediction pipeline (XGBoost, 0.95 cross-validated AUC) and a first-year LTV regression model (0.82 cross-validated R²), with features split in time from labels, integrated into the dbt DAG for proactive customer retention
>
> • Built Evidence.dev dashboards with MRR waterfall decomposition, cohort retention heatmaps, and funnel diagnostics; implemented CI via GitHub Actions that builds every dbt model, runs every test and runs the ML pipeline

---

<div align="center">

**Built by [Ajay Mekala](https://linkedin.com/in/ajaymekala)** · M.S. Data Science, Montclair State University

</div>
