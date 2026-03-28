# FinLakehouse on SoloLakehouse — Complete Deployment Specification

> **Audience:** This document is written for a code agent. Every section is a concrete instruction. When in doubt, implement exactly what is described. Do not invent new abstractions unless explicitly asked.

---

## 0. Mental Model — Read This First

### The Layering Principle

FinLakehouse (FLH) is **not** a fork or copy of SoloLakehouse (SLH). It is a **separate business application** that runs on top of SLH as if SLH were a managed platform.

```
┌─────────────────────────────────────────────┐
│         FinLakehouse (business layer)        │
│  - EU Macro Risk Intelligence Platform       │
│  - owns: collectors, assets, ML models       │
│  - repo: finlakehouse/ (separate directory)  │
└────────────────┬────────────────────────────┘
                 │  connects via env vars
┌────────────────▼────────────────────────────┐
│         SoloLakehouse (platform layer)       │
│  - owns: MinIO, Trino, Dagster, MLflow       │
│  - started with: make up                     │
│  - never modified by FLH code                │
└─────────────────────────────────────────────┘
```

**Key rules that must never be violated:**

1. FLH code **never** modifies any file inside the SoloLakehouse directory.
2. FLH connects to SLH services exclusively via environment variables — no hardcoded `localhost` or ports anywhere in business logic.
3. All FLH data in MinIO lives under the `finlakehouse/` prefix (e.g., `bronze/finlakehouse/...`).
4. All FLH schemas in Trino use the `finlakehouse_` prefix (e.g., `hive.finlakehouse_gold`).
5. All FLH experiments in MLflow use the `finlakehouse/` namespace (e.g., `finlakehouse/macro_risk`).
6. FLH Dagster schedules run at 07:00 UTC, one hour after SLH's default 06:00 UTC, to ensure upstream platform assets are already fresh.

### Why this layering matters for job interviews

When asked "what did you build?", you can say: *"SoloLakehouse is the platform — it handles storage, compute, orchestration, and experiment tracking. FinLakehouse is the first business application deployed on that platform. They are separate repos connected by environment variables, the same way a real microservice connects to a managed data platform."* This directly demonstrates understanding of platform reusability, which is the core value proposition of a Platform Engineer title.

---

## 1. Prerequisites

Before writing any FLH code, verify the following:

### 1.1 SoloLakehouse is running

```bash
# From the SoloLakehouse directory
make up

# Verify all services are healthy
docker ps --format "table {{.Names}}\t{{.Status}}"
```

Expected output should show these containers in `healthy` or `running` state:

- `slh-minio` — port 9000 (S3 API), 9001 (Console)
- `slh-trino` — port 8080
- `slh-dagster-webserver` — port 3000
- `slh-mlflow` — port 5000
- `slh-postgres` — port 5432

### 1.2 MinIO buckets exist

FLH assumes the following buckets already exist in SLH's MinIO. If they do not, create them:

```bash
# Using MinIO client (mc) — assumes mc is installed and alias 'slh' is configured
mc alias set slh http://localhost:9000 minioadmin minioadmin

mc mb slh/bronze --ignore-existing
mc mb slh/silver --ignore-existing
mc mb slh/gold   --ignore-existing
```

### 1.3 Python environment

FLH requires Python 3.11+. Create a dedicated virtual environment inside the FLH directory:

```bash
cd finlakehouse
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

---

## 2. Repository Structure

Create the following directory layout. Every file listed here must exist. Do not add extra layers of nesting.

```
finlakehouse/
├── .env                          # local secrets, never committed
├── .env.example                  # template committed to git
├── requirements.txt
├── README.md
├── Makefile
│
├── collectors/                   # raw data fetchers — one file per source
│   ├── __init__.py
│   ├── base.py                   # BaseCollector abstract class
│   ├── euribor_collector.py
│   ├── ecb_hicp_collector.py
│   └── ecb_m3_collector.py
│
├── schemas/                      # Pydantic v2 models — one file per layer
│   ├── __init__.py
│   ├── bronze.py
│   ├── silver.py
│   └── gold.py
│
├── assets/                       # Dagster software-defined assets
│   ├── __init__.py
│   ├── bronze_assets.py
│   ├── silver_assets.py
│   ├── gold_assets.py
│   └── ml_assets.py
│
├── ml/                           # ML model training logic (pure functions)
│   ├── __init__.py
│   ├── regime_classifier.py
│   └── market_predictor.py
│
├── resources/                    # Dagster resource definitions
│   ├── __init__.py
│   └── platform_resources.py    # wraps MinIO, Trino, MLflow connections
│
├── definitions.py                # Dagster Definitions object — entry point
├── workspace.yaml                # tells SLH's Dagster where to find FLH
│
└── tests/
    ├── __init__.py
    ├── test_collectors.py
    └── test_assets.py
```

---

## 3. Environment Variables

### 3.1 `.env.example` (commit this to git)

```bash
# ── SoloLakehouse Platform Connection ──────────────────────────────────────
# These point to the running SoloLakehouse services.
# In development, all services are on localhost with Docker port mappings.

MINIO_ENDPOINT=http://localhost:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
MINIO_BRONZE_BUCKET=bronze
MINIO_SILVER_BUCKET=silver
MINIO_GOLD_BUCKET=gold

TRINO_HOST=localhost
TRINO_PORT=8080
TRINO_USER=finlakehouse
TRINO_CATALOG=hive

MLFLOW_TRACKING_URI=http://localhost:5000

# ── FinLakehouse Application Config ────────────────────────────────────────
APP_PREFIX=finlakehouse

# ── External Data Sources ───────────────────────────────────────────────────
# ECB Statistical Data Warehouse — no API key required, public access
ECB_SDW_BASE_URL=https://sdw-wsrest.ecb.europa.eu/service/data
```

### 3.2 `.env` (never commit, add to `.gitignore`)

Copy `.env.example` to `.env` and fill in any values that differ from defaults (usually nothing changes in local dev).

### 3.3 Path Convention

Every path written to MinIO must follow this pattern:

```
{bucket}/{APP_PREFIX}/{source_name}/ingestion_date={YYYY-MM-DD}/{source_name}.parquet
```

Examples:

```
bronze/finlakehouse/euribor_3m/ingestion_date=2024-01-15/euribor_3m.parquet
silver/finlakehouse/macro_rates_daily/ingestion_date=2024-01-15/macro_rates_daily.parquet
gold/finlakehouse/macro_state_daily/ingestion_date=2024-01-15/macro_state_daily.parquet
```

The `APP_PREFIX` must be read from the environment variable, never hardcoded as the string `"finlakehouse"` inside business logic. This is so the same code can run under a different prefix in a staging environment.

---

## 4. Platform Resources

This file wraps all SoloLakehouse service connections into typed Dagster resources. All assets must use these resources — they must never instantiate boto3, trino, or mlflow clients directly.

### `resources/platform_resources.py`

```python
import os
import boto3
import trino
import mlflow
from dagster import ConfigurableResource
from pydantic import Field


class MinIOResource(ConfigurableResource):
    """S3-compatible object storage client pointing at SoloLakehouse MinIO."""
    endpoint_url: str = Field(default_factory=lambda: os.environ["MINIO_ENDPOINT"])
    access_key: str = Field(default_factory=lambda: os.environ["MINIO_ACCESS_KEY"])
    secret_key: str = Field(default_factory=lambda: os.environ["MINIO_SECRET_KEY"])

    def get_client(self):
        return boto3.client(
            "s3",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
        )

    def put_parquet(self, bucket: str, key: str, df) -> None:
        """Write a pandas DataFrame as Parquet to MinIO."""
        import io
        client = self.get_client()
        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False, engine="pyarrow")
        buffer.seek(0)
        client.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())

    def read_parquet(self, bucket: str, key: str):
        """Read a Parquet file from MinIO into a pandas DataFrame."""
        import io
        import pandas as pd
        client = self.get_client()
        obj = client.get_object(Bucket=bucket, Key=key)
        return pd.read_parquet(io.BytesIO(obj["Body"].read()), engine="pyarrow")


class TrinoResource(ConfigurableResource):
    """Trino query engine connection for reading Gold layer tables."""
    host: str = Field(default_factory=lambda: os.environ["TRINO_HOST"])
    port: int = Field(default_factory=lambda: int(os.environ["TRINO_PORT"]))
    user: str = Field(default_factory=lambda: os.environ["TRINO_USER"])
    catalog: str = Field(default_factory=lambda: os.environ["TRINO_CATALOG"])

    def execute(self, query: str) -> list[dict]:
        conn = trino.dbapi.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            catalog=self.catalog,
        )
        cursor = conn.cursor()
        cursor.execute(query)
        columns = [desc[0] for desc in cursor.description]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]


class MLflowResource(ConfigurableResource):
    """MLflow tracking server connection for logging experiments."""
    tracking_uri: str = Field(default_factory=lambda: os.environ["MLFLOW_TRACKING_URI"])

    def setup(self, experiment_name: str) -> None:
        mlflow.set_tracking_uri(self.tracking_uri)
        mlflow.set_experiment(experiment_name)

    def log_run(self, params: dict, metrics: dict, tags: dict = None) -> str:
        with mlflow.start_run(tags=tags or {}) as run:
            mlflow.log_params(params)
            mlflow.log_metrics(metrics)
            return run.info.run_id
```

---

## 5. Data Collectors

Each collector is responsible for one external data source. Collectors are pure Python classes — they have no Dagster dependencies. This separation makes them independently testable.

### 5.1 `collectors/base.py`

```python
from abc import ABC, abstractmethod
import pandas as pd


class BaseCollector(ABC):
    """
    All collectors implement this interface.
    fetch() must return a pandas DataFrame with at minimum a 'date' column
    and one or more value columns. The DataFrame must not contain nulls in
    the 'date' column.
    """

    @abstractmethod
    def fetch(self, start_date: str, end_date: str) -> pd.DataFrame:
        """
        Fetch raw data for the given date range.

        Args:
            start_date: ISO format date string, e.g. '2000-01-01'
            end_date:   ISO format date string, e.g. '2024-12-31'

        Returns:
            pandas DataFrame with at minimum columns: ['date', <value_column>]
        """
        raise NotImplementedError
```

### 5.2 `collectors/euribor_collector.py`

Fetches EURIBOR 3-month rate from ECB Statistical Data Warehouse. This is daily frequency data. The ECB SDW API returns data in XML (SDMX-ML format) — parse the JSON format instead by passing `format=json` in the request.

```python
import os
import requests
import pandas as pd
from .base import BaseCollector


class EuriborCollector(BaseCollector):
    """
    Fetches EURIBOR 3-month interbank rate from ECB SDW.

    ECB series key: FM.D.U2.EUR.DS.MM.EURIBOR3MD_.HSTA
    Frequency: Daily (business days only)
    Unit: Percent per annum
    """

    BASE_URL = os.environ.get(
        "ECB_SDW_BASE_URL",
        "https://sdw-wsrest.ecb.europa.eu/service/data"
    )
    SERIES_KEY = "FM/D.U2.EUR.DS.MM.EURIBOR3MD_.HSTA"

    def fetch(self, start_date: str, end_date: str) -> pd.DataFrame:
        url = f"{self.BASE_URL}/{self.SERIES_KEY}"
        params = {
            "startPeriod": start_date,
            "endPeriod": end_date,
            "format": "jsondata",
            "detail": "dataonly",
        }
        headers = {"Accept": "application/json"}

        response = requests.get(url, params=params, headers=headers, timeout=30)
        response.raise_for_status()

        data = response.json()

        # ECB JSON structure: dataSets[0].series["0:0:0:0:0:0:0"].observations
        series = data["dataSets"][0]["series"]
        # There is exactly one series key in this response
        series_key = list(series.keys())[0]
        observations = series[series_key]["observations"]

        # time_periods is a list of date strings in the structure section
        time_periods = (
            data["structure"]["dimensions"]["observation"][0]["values"]
        )

        records = []
        for idx, period in enumerate(time_periods):
            obs = observations.get(str(idx))
            if obs and obs[0] is not None:
                records.append({
                    "date": pd.to_datetime(period["id"]),
                    "euribor_3m": float(obs[0]),
                })

        df = pd.DataFrame(records)
        df = df.sort_values("date").reset_index(drop=True)
        return df
```

### 5.3 `collectors/ecb_hicp_collector.py`

Fetches German HICP (Harmonised Index of Consumer Prices) year-on-year inflation from ECB SDW. This is **monthly** frequency data — this is important because the Silver layer must handle the monthly-to-daily alignment.

```python
import os
import requests
import pandas as pd
from .base import BaseCollector


class EcbHicpCollector(BaseCollector):
    """
    Fetches German HICP inflation (year-on-year rate) from ECB SDW.

    ECB series key: ICP.M.DE.N.000000.4.ANR
    Frequency: Monthly
    Unit: Annual rate of change (%)
    Note: Returns one observation per month. Silver layer must forward-fill
          to daily frequency.
    """

    BASE_URL = os.environ.get(
        "ECB_SDW_BASE_URL",
        "https://sdw-wsrest.ecb.europa.eu/service/data"
    )
    SERIES_KEY = "ICP/M.DE.N.000000.4.ANR"

    def fetch(self, start_date: str, end_date: str) -> pd.DataFrame:
        url = f"{self.BASE_URL}/{self.SERIES_KEY}"
        params = {
            "startPeriod": start_date[:7],  # ECB monthly format is YYYY-MM
            "endPeriod": end_date[:7],
            "format": "jsondata",
            "detail": "dataonly",
        }
        headers = {"Accept": "application/json"}

        response = requests.get(url, params=params, headers=headers, timeout=30)
        response.raise_for_status()

        data = response.json()
        series = data["dataSets"][0]["series"]
        series_key = list(series.keys())[0]
        observations = series[series_key]["observations"]
        time_periods = (
            data["structure"]["dimensions"]["observation"][0]["values"]
        )

        records = []
        for idx, period in enumerate(time_periods):
            obs = observations.get(str(idx))
            if obs and obs[0] is not None:
                # Monthly periods arrive as "2024-01" — parse as first of month
                records.append({
                    "date": pd.to_datetime(period["id"] + "-01"),
                    "hicp_de_yoy": float(obs[0]),
                })

        df = pd.DataFrame(records)
        df = df.sort_values("date").reset_index(drop=True)
        return df
```

### 5.4 `collectors/ecb_m3_collector.py`

Fetches M3 broad money supply for the Euro Area from ECB SDW. Monthly frequency, same alignment challenge as HICP.

```python
import os
import requests
import pandas as pd
from .base import BaseCollector


class EcbM3Collector(BaseCollector):
    """
    Fetches Euro Area M3 money supply (year-on-year growth) from ECB SDW.

    ECB series key: BSI.M.U2.Y.V.M30.X.1.U2.2300.Z01.E
    Frequency: Monthly
    Unit: Annual growth rate (%)
    """

    BASE_URL = os.environ.get(
        "ECB_SDW_BASE_URL",
        "https://sdw-wsrest.ecb.europa.eu/service/data"
    )
    SERIES_KEY = "BSI/M.U2.Y.V.M30.X.1.U2.2300.Z01.E"

    def fetch(self, start_date: str, end_date: str) -> pd.DataFrame:
        url = f"{self.BASE_URL}/{self.SERIES_KEY}"
        params = {
            "startPeriod": start_date[:7],
            "endPeriod": end_date[:7],
            "format": "jsondata",
            "detail": "dataonly",
        }
        headers = {"Accept": "application/json"}

        response = requests.get(url, params=params, headers=headers, timeout=30)
        response.raise_for_status()

        data = response.json()
        series = data["dataSets"][0]["series"]
        series_key = list(series.keys())[0]
        observations = series[series_key]["observations"]
        time_periods = (
            data["structure"]["dimensions"]["observation"][0]["values"]
        )

        records = []
        for idx, period in enumerate(time_periods):
            obs = observations.get(str(idx))
            if obs and obs[0] is not None:
                records.append({
                    "date": pd.to_datetime(period["id"] + "-01"),
                    "m3_yoy_growth": float(obs[0]),
                })

        df = pd.DataFrame(records)
        df = df.sort_values("date").reset_index(drop=True)
        return df
```

---

## 6. Pydantic Schemas

Schemas enforce data contracts at each layer boundary. Every DataFrame written to MinIO must be validated against its schema before writing.

### `schemas/bronze.py`

```python
from pydantic import BaseModel, field_validator
from datetime import date


class EuriborBronzeRecord(BaseModel):
    """One row of raw EURIBOR 3M data as received from ECB SDW."""
    date: date
    euribor_3m: float

    @field_validator("euribor_3m")
    @classmethod
    def rate_in_plausible_range(cls, v: float) -> float:
        # EURIBOR has historically ranged from about -0.6% to 5.5%
        if not (-2.0 <= v <= 15.0):
            raise ValueError(f"euribor_3m={v} is outside plausible range [-2, 15]")
        return v


class EcbHicpBronzeRecord(BaseModel):
    """One row of raw German HICP data as received from ECB SDW."""
    date: date           # always the first of the month
    hicp_de_yoy: float   # annual rate of change, e.g. 8.7 means 8.7%


class EcbM3BronzeRecord(BaseModel):
    """One row of raw M3 money supply growth as received from ECB SDW."""
    date: date           # always the first of the month
    m3_yoy_growth: float
```

### `schemas/silver.py`

```python
from pydantic import BaseModel
from datetime import date


class MacroRatesDailyRecord(BaseModel):
    """
    One row of the macro_rates_daily Silver table.
    Monthly ECB data has been forward-filled to daily frequency.
    All dates are trading days (weekends and EU holidays excluded).
    """
    date: date
    ecb_mro_rate: float     # ECB Main Refinancing Operations rate (from SLH)
    euribor_3m: float       # EURIBOR 3-month rate
    rate_spread: float      # euribor_3m - ecb_mro_rate (liquidity stress signal)


class MacroInflationDailyRecord(BaseModel):
    """
    One row of the macro_inflation_daily Silver table.
    Monthly HICP and M3 forward-filled to daily frequency.
    """
    date: date
    hicp_de_yoy: float      # German HICP year-on-year %
    m3_yoy_growth: float    # Euro Area M3 year-on-year %
    inflation_gap: float    # hicp_de_yoy - 2.0 (deviation from ECB 2% target)
```

### `schemas/gold.py`

```python
from pydantic import BaseModel
from datetime import date
from typing import Literal


class MacroStateDailyRecord(BaseModel):
    """
    One row of the macro_state_daily Gold table.
    One row per trading day. This is the primary ML feature table.
    """
    date: date

    # Monetary policy signals
    ecb_mro_rate: float
    euribor_3m: float
    rate_spread: float       # euribor_3m - ecb_mro_rate

    # Inflation signals
    hicp_de_yoy: float
    m3_yoy_growth: float
    inflation_gap: float     # hicp_de_yoy - 2.0

    # Market signals
    dax_close: float
    dax_return_1d: float     # log return
    dax_return_5d: float     # 5-day rolling log return
    dax_vol_20d: float       # 20-day rolling realised volatility

    # ML outputs (null until models are trained)
    macro_regime: Literal["tightening", "easing", "neutral"] | None = None
    market_direction_pred: Literal["up", "down"] | None = None
    market_direction_prob: float | None = None  # probability of predicted class
```

---

## 7. Dagster Assets

### 7.1 `assets/bronze_assets.py`

```python
import os
import pandas as pd
from datetime import date, timedelta
from dagster import asset, AssetExecutionContext, MetadataValue

from collectors.euribor_collector import EuriborCollector
from collectors.ecb_hicp_collector import EcbHicpCollector
from collectors.ecb_m3_collector import EcbM3Collector
from schemas.bronze import EuriborBronzeRecord, EcbHicpBronzeRecord, EcbM3BronzeRecord
from resources.platform_resources import MinIOResource


APP_PREFIX = os.environ.get("APP_PREFIX", "finlakehouse")
BRONZE_BUCKET = os.environ.get("MINIO_BRONZE_BUCKET", "bronze")
START_DATE = "2000-01-01"


def _validate_dataframe(df: pd.DataFrame, schema_class, date_col: str = "date") -> None:
    """Validate every row of a DataFrame against a Pydantic schema. Raises on first failure."""
    for _, row in df.iterrows():
        schema_class(**row.to_dict())


def _make_bronze_key(source_name: str, ingestion_date: str) -> str:
    return f"{APP_PREFIX}/{source_name}/ingestion_date={ingestion_date}/{source_name}.parquet"


@asset(
    group_name="bronze",
    compute_kind="python",
    description="Raw EURIBOR 3M daily rate from ECB SDW",
)
def euribor_3m_bronze(context: AssetExecutionContext, minio: MinIOResource) -> None:
    end_date = date.today().isoformat()
    df = EuriborCollector().fetch(START_DATE, end_date)
    _validate_dataframe(df, EuriborBronzeRecord)

    key = _make_bronze_key("euribor_3m", date.today().isoformat())
    minio.put_parquet(BRONZE_BUCKET, key, df)

    context.add_output_metadata({
        "row_count": MetadataValue.int(len(df)),
        "date_range": MetadataValue.text(f"{df['date'].min()} → {df['date'].max()}"),
        "latest_value": MetadataValue.float(df["euribor_3m"].iloc[-1]),
        "minio_key": MetadataValue.text(f"{BRONZE_BUCKET}/{key}"),
    })


@asset(
    group_name="bronze",
    compute_kind="python",
    description="Raw German HICP inflation (monthly) from ECB SDW",
)
def ecb_hicp_bronze(context: AssetExecutionContext, minio: MinIOResource) -> None:
    end_date = date.today().isoformat()
    df = EcbHicpCollector().fetch(START_DATE, end_date)
    _validate_dataframe(df, EcbHicpBronzeRecord)

    key = _make_bronze_key("ecb_hicp", date.today().isoformat())
    minio.put_parquet(BRONZE_BUCKET, key, df)

    context.add_output_metadata({
        "row_count": MetadataValue.int(len(df)),
        "date_range": MetadataValue.text(f"{df['date'].min()} → {df['date'].max()}"),
        "latest_hicp_yoy": MetadataValue.float(round(df["hicp_de_yoy"].iloc[-1], 2)),
        "minio_key": MetadataValue.text(f"{BRONZE_BUCKET}/{key}"),
    })


@asset(
    group_name="bronze",
    compute_kind="python",
    description="Raw Euro Area M3 money supply growth (monthly) from ECB SDW",
)
def ecb_m3_bronze(context: AssetExecutionContext, minio: MinIOResource) -> None:
    end_date = date.today().isoformat()
    df = EcbM3Collector().fetch(START_DATE, end_date)
    _validate_dataframe(df, EcbM3BronzeRecord)

    key = _make_bronze_key("ecb_m3", date.today().isoformat())
    minio.put_parquet(BRONZE_BUCKET, key, df)

    context.add_output_metadata({
        "row_count": MetadataValue.int(len(df)),
        "date_range": MetadataValue.text(f"{df['date'].min()} → {df['date'].max()}"),
        "latest_m3_growth": MetadataValue.float(round(df["m3_yoy_growth"].iloc[-1], 2)),
        "minio_key": MetadataValue.text(f"{BRONZE_BUCKET}/{key}"),
    })
```

### 7.2 `assets/silver_assets.py`

The most technically important file. Monthly data must be aligned to daily frequency using **forward-fill** (carry last known value forward). The alignment logic must produce a daily calendar that only includes trading days — weekends are excluded, but for v1 EU holidays are acceptable to include (add holiday filtering in v2).

```python
import os
import pandas as pd
from datetime import date
from dagster import asset, AssetExecutionContext, MetadataValue

from schemas.silver import MacroRatesDailyRecord, MacroInflationDailyRecord
from resources.platform_resources import MinIOResource


APP_PREFIX = os.environ.get("APP_PREFIX", "finlakehouse")
BRONZE_BUCKET = os.environ.get("MINIO_BRONZE_BUCKET", "bronze")
SILVER_BUCKET = os.environ.get("MINIO_SILVER_BUCKET", "silver")


def _read_latest_bronze(minio: MinIOResource, source_name: str) -> pd.DataFrame:
    """Read the most recently written bronze parquet for a given source."""
    ingestion_date = date.today().isoformat()
    key = f"{APP_PREFIX}/{source_name}/ingestion_date={ingestion_date}/{source_name}.parquet"
    return minio.read_parquet(BRONZE_BUCKET, key)


def _forward_fill_monthly_to_daily(
    monthly_df: pd.DataFrame,
    date_col: str,
    value_cols: list[str],
    start_date: str,
    end_date: str,
) -> pd.DataFrame:
    """
    Align monthly-frequency data to a daily calendar using forward-fill.

    Strategy:
    1. Build a full daily calendar (weekdays only) from start_date to end_date.
    2. Left-join the monthly data onto this calendar (matching on first-of-month dates).
    3. Forward-fill: each trading day takes the value of the most recent monthly release.

    This is the correct approach for lagged macro data — the HICP value released
    in January applies to every trading day until the February release.
    """
    daily_index = pd.date_range(start=start_date, end=end_date, freq="B")  # B = business days
    daily_df = pd.DataFrame({date_col: daily_index})

    monthly_df[date_col] = pd.to_datetime(monthly_df[date_col])
    merged = daily_df.merge(monthly_df[[date_col] + value_cols], on=date_col, how="left")
    merged[value_cols] = merged[value_cols].ffill()
    merged = merged.dropna(subset=value_cols)
    return merged


@asset(
    group_name="silver",
    compute_kind="pandas",
    deps=["euribor_3m_bronze"],
    description="Daily macro rates table: ECB MRO rate, EURIBOR 3M, rate spread",
)
def macro_rates_silver(context: AssetExecutionContext, minio: MinIOResource) -> None:
    # Read EURIBOR (already daily)
    euribor_df = _read_latest_bronze(minio, "euribor_3m")
    euribor_df["date"] = pd.to_datetime(euribor_df["date"])

    # Read ECB MRO rate from SoloLakehouse's own silver layer
    # SLH stores ECB rate at silver/ecb_rates/... — read from there
    # If SLH silver key format differs, adjust accordingly
    try:
        ecb_mro_df = minio.read_parquet(
            SILVER_BUCKET,
            f"ecb_interest_rates/ingestion_date={date.today().isoformat()}/ecb_interest_rates.parquet"
        )
        ecb_mro_df = ecb_mro_df.rename(columns={"rate": "ecb_mro_rate"})
        ecb_mro_df["date"] = pd.to_datetime(ecb_mro_df["date"])
    except Exception as e:
        context.log.warning(f"Could not read SLH ECB rates: {e}. Using EURIBOR only.")
        ecb_mro_df = None

    if ecb_mro_df is not None:
        df = euribor_df.merge(ecb_mro_df[["date", "ecb_mro_rate"]], on="date", how="inner")
        df["rate_spread"] = df["euribor_3m"] - df["ecb_mro_rate"]
    else:
        df = euribor_df.copy()
        df["ecb_mro_rate"] = None
        df["rate_spread"] = None

    df = df.sort_values("date").reset_index(drop=True)

    key = f"{APP_PREFIX}/macro_rates_daily/ingestion_date={date.today().isoformat()}/macro_rates_daily.parquet"
    minio.put_parquet(SILVER_BUCKET, key, df)

    context.add_output_metadata({
        "row_count": MetadataValue.int(len(df)),
        "date_range": MetadataValue.text(f"{df['date'].min()} → {df['date'].max()}"),
        "latest_spread_bps": MetadataValue.text(
            f"{round(df['rate_spread'].iloc[-1] * 100, 1)} bps" if df['rate_spread'].iloc[-1] else "N/A"
        ),
    })


@asset(
    group_name="silver",
    compute_kind="pandas",
    deps=["ecb_hicp_bronze", "ecb_m3_bronze"],
    description="Daily macro inflation table: HICP, M3, inflation gap — monthly data forward-filled to daily",
)
def macro_inflation_silver(context: AssetExecutionContext, minio: MinIOResource) -> None:
    hicp_df = _read_latest_bronze(minio, "ecb_hicp")
    m3_df = _read_latest_bronze(minio, "ecb_m3")

    # Merge monthly series
    monthly_df = hicp_df.merge(m3_df, on="date", how="outer").sort_values("date")

    start = monthly_df["date"].min().isoformat()
    end = date.today().isoformat()

    # Forward-fill monthly → daily
    df = _forward_fill_monthly_to_daily(
        monthly_df,
        date_col="date",
        value_cols=["hicp_de_yoy", "m3_yoy_growth"],
        start_date=start,
        end_date=end,
    )

    df["inflation_gap"] = df["hicp_de_yoy"] - 2.0  # deviation from ECB 2% target

    key = f"{APP_PREFIX}/macro_inflation_daily/ingestion_date={date.today().isoformat()}/macro_inflation_daily.parquet"
    minio.put_parquet(SILVER_BUCKET, key, df)

    context.add_output_metadata({
        "row_count": MetadataValue.int(len(df)),
        "latest_hicp": MetadataValue.float(round(df["hicp_de_yoy"].iloc[-1], 2)),
        "latest_inflation_gap": MetadataValue.float(round(df["inflation_gap"].iloc[-1], 2)),
        "forward_fill_method": MetadataValue.text("business day calendar, carry-forward"),
    })
```

### 7.3 `assets/gold_assets.py`

```python
import os
import numpy as np
import pandas as pd
from datetime import date
from dagster import asset, AssetExecutionContext, MetadataValue

from schemas.gold import MacroStateDailyRecord
from resources.platform_resources import MinIOResource


APP_PREFIX = os.environ.get("APP_PREFIX", "finlakehouse")
SILVER_BUCKET = os.environ.get("MINIO_SILVER_BUCKET", "silver")
GOLD_BUCKET = os.environ.get("MINIO_GOLD_BUCKET", "gold")


@asset(
    group_name="gold",
    compute_kind="pandas",
    deps=["macro_rates_silver", "macro_inflation_silver"],
    description="Primary Gold table: one row per trading day with all macro + market features",
)
def macro_state_daily(context: AssetExecutionContext, minio: MinIOResource) -> None:
    today = date.today().isoformat()

    # Read Silver tables
    rates_df = minio.read_parquet(
        SILVER_BUCKET,
        f"{APP_PREFIX}/macro_rates_daily/ingestion_date={today}/macro_rates_daily.parquet"
    )
    inflation_df = minio.read_parquet(
        SILVER_BUCKET,
        f"{APP_PREFIX}/macro_inflation_daily/ingestion_date={today}/macro_inflation_daily.parquet"
    )

    # Read DAX prices from SoloLakehouse's Silver layer
    # Adjust the key to match SLH's actual path convention
    try:
        dax_df = minio.read_parquet(
            SILVER_BUCKET,
            f"dax_prices/ingestion_date={today}/dax_prices.parquet"
        )
        dax_df = dax_df[["date", "close"]].rename(columns={"close": "dax_close"})
        dax_df["date"] = pd.to_datetime(dax_df["date"])
    except Exception as e:
        context.log.warning(f"Could not read SLH DAX prices: {e}. DAX columns will be null.")
        dax_df = None

    # Merge all Silver sources on date
    rates_df["date"] = pd.to_datetime(rates_df["date"])
    inflation_df["date"] = pd.to_datetime(inflation_df["date"])

    df = rates_df.merge(inflation_df, on="date", how="inner")

    if dax_df is not None:
        df = df.merge(dax_df, on="date", how="left")
        # Compute market features
        df = df.sort_values("date")
        df["dax_return_1d"] = np.log(df["dax_close"] / df["dax_close"].shift(1))
        df["dax_return_5d"] = np.log(df["dax_close"] / df["dax_close"].shift(5))
        df["dax_vol_20d"] = df["dax_return_1d"].rolling(20).std() * np.sqrt(252)
    else:
        df["dax_close"] = None
        df["dax_return_1d"] = None
        df["dax_return_5d"] = None
        df["dax_vol_20d"] = None

    # ML output columns are null until ml_assets run
    df["macro_regime"] = None
    df["market_direction_pred"] = None
    df["market_direction_prob"] = None

    df = df.sort_values("date").dropna(subset=["date"]).reset_index(drop=True)

    key = f"{APP_PREFIX}/macro_state_daily/ingestion_date={today}/macro_state_daily.parquet"
    minio.put_parquet(GOLD_BUCKET, key, df)

    context.add_output_metadata({
        "row_count": MetadataValue.int(len(df)),
        "date_range": MetadataValue.text(f"{df['date'].min()} → {df['date'].max()}"),
        "columns": MetadataValue.text(", ".join(df.columns.tolist())),
    })
```

### 7.4 `assets/ml_assets.py`

```python
import os
import pandas as pd
from datetime import date
from dagster import asset, AssetExecutionContext, MetadataValue

from ml.regime_classifier import RegimeClassifier
from ml.market_predictor import MarketPredictor
from resources.platform_resources import MinIOResource, MLflowResource


APP_PREFIX = os.environ.get("APP_PREFIX", "finlakehouse")
GOLD_BUCKET = os.environ.get("MINIO_GOLD_BUCKET", "gold")


@asset(
    group_name="ml",
    compute_kind="sklearn",
    deps=["macro_state_daily"],
    description="K-Means macro regime classifier: labels each trading day as tightening/easing/neutral",
)
def regime_model(
    context: AssetExecutionContext,
    minio: MinIOResource,
    mlflow_resource: MLflowResource,
) -> None:
    today = date.today().isoformat()
    df = minio.read_parquet(
        GOLD_BUCKET,
        f"{APP_PREFIX}/macro_state_daily/ingestion_date={today}/macro_state_daily.parquet"
    )

    classifier = RegimeClassifier(n_clusters=3)
    labels, metrics = classifier.fit_predict(df)

    mlflow_resource.setup("finlakehouse/macro_risk")
    run_id = mlflow_resource.log_run(
        params={"n_clusters": 3, "features": str(classifier.feature_cols)},
        metrics=metrics,
        tags={"model_type": "regime_classifier", "data_date": today},
    )

    # Write labels back into the Gold table
    df["macro_regime"] = labels
    key = f"{APP_PREFIX}/macro_state_daily/ingestion_date={today}/macro_state_daily.parquet"
    minio.put_parquet(GOLD_BUCKET, key, df)

    context.add_output_metadata({
        "mlflow_run_id": MetadataValue.text(run_id),
        "regime_distribution": MetadataValue.md(
            df["macro_regime"].value_counts().to_markdown()
        ),
    })


@asset(
    group_name="ml",
    compute_kind="sklearn",
    deps=["regime_model"],
    description="Logistic regression market direction predictor using macro features",
)
def market_predictor(
    context: AssetExecutionContext,
    minio: MinIOResource,
    mlflow_resource: MLflowResource,
) -> None:
    today = date.today().isoformat()
    df = minio.read_parquet(
        GOLD_BUCKET,
        f"{APP_PREFIX}/macro_state_daily/ingestion_date={today}/macro_state_daily.parquet"
    )

    predictor = MarketPredictor()
    preds, probs, metrics = predictor.fit_predict(df)

    mlflow_resource.setup("finlakehouse/macro_risk")
    run_id = mlflow_resource.log_run(
        params={"model": "LogisticRegression", "features": str(predictor.feature_cols)},
        metrics=metrics,
        tags={"model_type": "market_predictor", "data_date": today},
    )

    df["market_direction_pred"] = preds
    df["market_direction_prob"] = probs
    key = f"{APP_PREFIX}/macro_state_daily/ingestion_date={today}/macro_state_daily.parquet"
    minio.put_parquet(GOLD_BUCKET, key, df)

    context.add_output_metadata({
        "mlflow_run_id": MetadataValue.text(run_id),
        "test_accuracy": MetadataValue.float(metrics.get("test_accuracy", 0.0)),
    })
```

---

## 8. ML Model Implementations

### `ml/regime_classifier.py`

```python
import pandas as pd
import numpy as np
from sklearn.preprocessing import StandardScaler
from sklearn.cluster import KMeans


class RegimeClassifier:
    """
    Unsupervised K-Means classifier that assigns each trading day
    to one of three macro regimes: tightening, easing, or neutral.

    Feature selection rationale:
    - rate_spread: most direct signal of monetary tightening pressure
    - inflation_gap: how far inflation deviates from ECB target
    - dax_vol_20d: market stress signal
    - m3_yoy_growth: money supply expansion/contraction
    """

    REGIME_LABELS = {0: "tightening", 1: "easing", 2: "neutral"}

    def __init__(self, n_clusters: int = 3, random_state: int = 42):
        self.n_clusters = n_clusters
        self.random_state = random_state
        self.feature_cols = ["rate_spread", "inflation_gap", "dax_vol_20d", "m3_yoy_growth"]
        self.scaler = StandardScaler()
        self.model = KMeans(n_clusters=n_clusters, random_state=random_state, n_init=10)

    def fit_predict(self, df: pd.DataFrame) -> tuple[list[str], dict]:
        feature_df = df[self.feature_cols].dropna()
        X = self.scaler.fit_transform(feature_df)
        cluster_ids = self.model.fit_predict(X)

        # Map cluster IDs to regime labels by interpreting cluster centroids.
        # The cluster with the highest rate_spread centroid is "tightening",
        # the one with the lowest is "easing", the middle is "neutral".
        centroids = self.scaler.inverse_transform(self.model.cluster_centers_)
        rate_spread_col_idx = self.feature_cols.index("rate_spread")
        sorted_clusters = np.argsort(centroids[:, rate_spread_col_idx])
        # sorted_clusters[0] = lowest spread = easing
        # sorted_clusters[1] = middle = neutral
        # sorted_clusters[2] = highest spread = tightening
        label_map = {
            sorted_clusters[0]: "easing",
            sorted_clusters[1]: "neutral",
            sorted_clusters[2]: "tightening",
        }
        labels = [label_map[c] for c in cluster_ids]

        # Pad with None for rows that had NaN features
        full_labels = [None] * len(df)
        valid_indices = feature_df.index.tolist()
        for i, idx in enumerate(valid_indices):
            full_labels[df.index.get_loc(idx)] = labels[i]

        metrics = {
            "inertia": float(self.model.inertia_),
            "n_clusters": self.n_clusters,
            "n_samples": len(feature_df),
        }

        return full_labels, metrics
```

### `ml/market_predictor.py`

```python
import pandas as pd
import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler
from sklearn.model_selection import TimeSeriesSplit
from sklearn.metrics import accuracy_score


class MarketPredictor:
    """
    Supervised logistic regression that predicts next-day DAX direction
    (up or down) from macro features.

    Uses TimeSeriesSplit for cross-validation — never uses future data
    to predict past, which is critical for financial time series.
    """

    def __init__(self):
        self.feature_cols = [
            "rate_spread", "inflation_gap", "dax_return_1d", "dax_return_5d",
            "dax_vol_20d", "euribor_3m", "m3_yoy_growth",
        ]
        self.scaler = StandardScaler()
        self.model = LogisticRegression(max_iter=1000, random_state=42)

    def fit_predict(self, df: pd.DataFrame) -> tuple[list, list, dict]:
        # Target: 1 if next day return is positive, 0 otherwise
        df = df.copy().sort_values("date")
        df["target"] = (df["dax_return_1d"].shift(-1) > 0).astype(int)

        feature_df = df[self.feature_cols + ["target"]].dropna()
        X = self.scaler.fit_transform(feature_df[self.feature_cols])
        y = feature_df["target"].values

        # TimeSeriesSplit cross-validation
        tscv = TimeSeriesSplit(n_splits=5)
        fold_accuracies = []
        for train_idx, test_idx in tscv.split(X):
            self.model.fit(X[train_idx], y[train_idx])
            preds = self.model.predict(X[test_idx])
            fold_accuracies.append(accuracy_score(y[test_idx], preds))

        # Final fit on all data
        self.model.fit(X, y)
        all_preds = self.model.predict(X)
        all_probs = self.model.predict_proba(X)[:, 1]

        pred_labels = ["up" if p == 1 else "down" for p in all_preds]

        metrics = {
            "test_accuracy": float(np.mean(fold_accuracies)),
            "test_accuracy_std": float(np.std(fold_accuracies)),
            "n_samples": len(X),
        }

        # Align predictions back to full df length
        full_preds = [None] * len(df)
        full_probs = [None] * len(df)
        valid_indices = feature_df.index.tolist()
        for i, idx in enumerate(valid_indices):
            full_preds[df.index.get_loc(idx)] = pred_labels[i]
            full_probs[df.index.get_loc(idx)] = float(all_probs[i])

        return full_preds, full_probs, metrics
```

---

## 9. Dagster Definitions and Workspace Integration

### `definitions.py`

```python
import os
from dotenv import load_dotenv
from dagster import Definitions, ScheduleDefinition, define_asset_job

from assets.bronze_assets import euribor_3m_bronze, ecb_hicp_bronze, ecb_m3_bronze
from assets.silver_assets import macro_rates_silver, macro_inflation_silver
from assets.gold_assets import macro_state_daily
from assets.ml_assets import regime_model, market_predictor
from resources.platform_resources import MinIOResource, TrinoResource, MLflowResource

load_dotenv()

all_assets = [
    euribor_3m_bronze,
    ecb_hicp_bronze,
    ecb_m3_bronze,
    macro_rates_silver,
    macro_inflation_silver,
    macro_state_daily,
    regime_model,
    market_predictor,
]

finlakehouse_daily_job = define_asset_job(
    name="finlakehouse_daily_refresh",
    selection=all_assets,
)

finlakehouse_daily_schedule = ScheduleDefinition(
    job=finlakehouse_daily_job,
    cron_schedule="0 7 * * 1-5",  # 07:00 UTC, Monday–Friday (one hour after SLH)
    name="finlakehouse_daily_schedule",
)

defs = Definitions(
    assets=all_assets,
    resources={
        "minio": MinIOResource(),
        "trino": TrinoResource(),
        "mlflow_resource": MLflowResource(),
    },
    jobs=[finlakehouse_daily_job],
    schedules=[finlakehouse_daily_schedule],
)
```

### `workspace.yaml`

This file is placed in the FLH root directory. It tells SoloLakehouse's Dagster webserver where to find FLH's code location. When you register this with SLH's workspace, both code locations appear in `localhost:3000` under the left-side dropdown — this is the visual proof of platform/application separation.

```yaml
# finlakehouse/workspace.yaml
# Register this with SoloLakehouse's Dagster by copying or symlinking into
# SoloLakehouse's workspace directory, or by adding it to SLH's workspace.yaml.

load_from:
  - python_file:
      relative_path: definitions.py
      working_directory: .
      executable_path: .venv/bin/python
      location_name: finlakehouse
```

To register FLH with SLH's Dagster instance, append the following to SoloLakehouse's `workspace.yaml`:

```yaml
  - python_file:
      relative_path: ../finlakehouse/definitions.py
      working_directory: ../finlakehouse
      executable_path: ../finlakehouse/.venv/bin/python
      location_name: finlakehouse
```

After adding this, restart the SLH Dagster webserver:

```bash
# From the SoloLakehouse directory
docker restart slh-dagster-webserver slh-dagster-daemon
```

Then open `http://localhost:3000` and verify that two code locations appear in the top-left dropdown: the original SLH location and the new `finlakehouse` location.

---

## 10. Apache Superset Integration (Optional — Add After Gold Layer is Populated)

> **Important:** Do not set up Superset until `macro_state_daily` has real data. An empty dashboard connected to a non-existent table is worse than no dashboard.

### 10.1 Add Superset to SoloLakehouse as an Optional Profile

Create `docker/docker-compose.superset.yml` inside the SoloLakehouse repository:

```yaml
services:
  superset-redis:
    profiles: ["superset"]
    image: redis:7-alpine
    container_name: slh-superset-redis
    networks:
      - slh-network

  superset:
    profiles: ["superset"]
    image: apache/superset:3.1.0
    container_name: slh-superset
    depends_on:
      slh-postgres:
        condition: service_healthy
    environment:
      DATABASE_URL: postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@slh-postgres:5432/superset
      REDIS_URL: redis://superset-redis:6379/0
      SECRET_KEY: "change-this-in-production-minimum-32-chars"
    ports:
      - "8088:8088"
    networks:
      - slh-network
    command: >
      sh -c "
        superset db upgrade &&
        superset fab create-admin
          --username admin --firstname Admin
          --lastname User --email admin@example.com
          --password admin || true &&
        superset init &&
        superset run -h 0.0.0.0 -p 8088 --with-threads
      "
```

Add to SoloLakehouse `Makefile`:

```makefile
up-superset:
	docker compose -f $(COMPOSE_FILE) -f docker/docker-compose.superset.yml \
		--profile superset up -d
	@echo "Waiting 30s for Superset to initialize..."
	@sleep 30
	@echo "Superset UI: http://localhost:8088 (admin / admin)"
```

### 10.2 Create the `superset` Database in PostgreSQL

Add to SoloLakehouse's `config/postgres/init.sql`:

```sql
CREATE DATABASE superset;
```

### 10.3 Connect Superset to Trino

After `make up-superset` completes:

1. Open `http://localhost:8088`, log in as `admin / admin`.
2. Go to **Settings → Database Connections → + Database**.
3. Choose **Trino** from the supported databases list.
4. Enter the SQLAlchemy URI:
   ```
   trino://finlakehouse@slh-trino:8080/hive
   ```
   Use `slh-trino` (the Docker container name), not `localhost` — Superset runs inside the Docker network.
5. Click **Test Connection** — it should return `Connection looks good!`.
6. Save as `SoloLakehouse Trino`.

### 10.4 Required Trino Tables

Before building Superset dashboards, verify these tables exist and return data in Trino. Run from a Trino CLI or DBeaver connected to `localhost:8080`:

```sql
-- Verify FLH Gold table exists and has rows
SELECT COUNT(*), MIN(date), MAX(date)
FROM hive.finlakehouse_gold.macro_state_daily;

-- Spot check the key columns
SELECT date, ecb_mro_rate, euribor_3m, rate_spread,
       hicp_de_yoy, inflation_gap, macro_regime
FROM hive.finlakehouse_gold.macro_state_daily
ORDER BY date DESC
LIMIT 10;
```

If these queries return results, proceed to dashboard creation.

### 10.5 Three Dashboards to Create

**Dashboard 1: ECB Rate Policy Corridor**

Create a Chart of type **Line Chart**. Query:

```sql
SELECT
    date,
    ecb_mro_rate,
    euribor_3m,
    rate_spread
FROM hive.finlakehouse_gold.macro_state_daily
WHERE date >= DATE '2000-01-01'
ORDER BY date
```

Configure: X-axis = `date`, Y-axis metrics = `ecb_mro_rate` and `euribor_3m` as two separate lines. Title: *ECB MRO Rate vs EURIBOR 3M (2000–Present)*.

**Dashboard 2: Inflation Gap Monitor**

Create a Chart of type **Big Number with Trendline**. Query:

```sql
SELECT date, inflation_gap
FROM hive.finlakehouse_gold.macro_state_daily
ORDER BY date DESC
LIMIT 365
```

Configure: metric = latest `inflation_gap`, trendline = 12-month window. Title: *German Inflation Gap vs ECB 2% Target*.

**Dashboard 3: Macro Regime Distribution**

Create a Chart of type **Pie Chart**. Query:

```sql
SELECT
    macro_regime,
    COUNT(*) AS trading_days
FROM hive.finlakehouse_gold.macro_state_daily
WHERE macro_regime IS NOT NULL
GROUP BY macro_regime
```

Title: *Macro Regime Distribution (Historical)*. This is the ML model output as a business-readable insight.

Combine all three charts into one Dashboard titled **EU Macro Risk Intelligence**.

---

## 11. `requirements.txt`

```
# Orchestration
dagster>=1.7.0
dagster-webserver>=1.7.0

# Data
pandas>=2.1.0
pyarrow>=14.0.0
numpy>=1.26.0

# Storage
boto3>=1.34.0

# Query
trino>=0.327.0

# ML
scikit-learn>=1.4.0
mlflow>=2.11.0

# Validation
pydantic>=2.6.0

# HTTP
requests>=2.31.0

# Utilities
python-dotenv>=1.0.0
```

---

## 12. `Makefile`

```makefile
.PHONY: install run test lint clean

# Install all dependencies into the virtual environment
install:
	python3 -m venv .venv
	.venv/bin/pip install --upgrade pip
	.venv/bin/pip install -r requirements.txt

# Start FLH's Dagster as standalone (uses its own port 3001)
# Use this during development before registering with SLH
run-standalone:
	source .venv/bin/activate && \
	dagster dev -f definitions.py -p 3001

# Run the full daily pipeline once (non-scheduled, manual trigger)
materialize-all:
	source .venv/bin/activate && \
	dagster asset materialize --select '*' -f definitions.py

# Run tests
test:
	source .venv/bin/activate && \
	pytest tests/ -v

# Lint
lint:
	source .venv/bin/activate && \
	ruff check . && mypy .

clean:
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -name "*.pyc" -delete
```

---

## 13. Development Sequence

Execute steps in this exact order. Do not skip ahead.

**Step 1** — Verify SoloLakehouse is running (`make up` from SLH directory, all containers healthy).

**Step 2** — Create the FLH directory structure from Section 2.

**Step 3** — Copy `.env.example` to `.env`, verify all defaults are correct for your local setup.

**Step 4** — Run `make install` and verify the virtual environment is created without errors.

**Step 5** — Test collectors in isolation:
```bash
source .venv/bin/activate
python -c "from collectors.euribor_collector import EuriborCollector; df = EuriborCollector().fetch('2024-01-01', '2024-12-31'); print(df.tail())"
```
All three collectors must return non-empty DataFrames before proceeding.

**Step 6** — Run `make run-standalone` and open `http://localhost:3001`. Verify all 8 assets appear in the asset graph.

**Step 7** — Materialize Bronze assets manually from the Dagster UI. Verify Parquet files appear in MinIO Console under `bronze/finlakehouse/`.

**Step 8** — Materialize Silver assets. Verify the `_forward_fill_monthly_to_daily` logic produces ~6000+ rows from ~300 monthly records.

**Step 9** — Materialize Gold asset. Verify `macro_state_daily` has all expected columns.

**Step 10** — Materialize ML assets. Verify MLflow experiments appear at `http://localhost:5000` under `finlakehouse/macro_risk`.

**Step 11** — Register FLH with SLH's Dagster (Section 9, `workspace.yaml` update). Restart SLH Dagster. Verify two code locations appear at `http://localhost:3000`.

**Step 12** — Only after Step 9 is confirmed working: run `make up-superset` from the SLH directory, connect Superset to Trino, and build the three dashboards from Section 10.

---

## 14. Interview Narrative Summary

When demonstrating this project in a job interview, use the following framing:

> *"SoloLakehouse is a self-hosted data lakehouse platform — it handles object storage with MinIO, SQL compute with Trino, pipeline orchestration with Dagster, and ML experiment tracking with MLflow. FinLakehouse is the first business application I deployed on top of that platform. The two are completely separate code bases connected by environment variables. This is the same separation you'd see between a managed cloud platform and a workload running on it. The asset dependency graph in Dagster shows the complete data lineage from ECB API → Bronze Parquet → Silver daily alignment → Gold feature table → trained models. The Superset dashboard shows those ML outputs as business-readable insights — a risk analyst could look at it and immediately understand the current macro regime without knowing anything about the underlying pipeline."*

This framing directly addresses the core competency of a Senior Platform Engineer: understanding that a platform's value is measured by the business applications it enables, not by its internal technical sophistication.
