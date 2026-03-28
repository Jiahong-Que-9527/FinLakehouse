# FinLakehouse 部署在 SoloLakehouse 之上 — 完整实施规范

> **目标读者：** 本文档面向 code agent 编写，每个章节都是具体的操作指令。如有疑问，请严格按照文档描述实施，不得自行发明新的抽象层，除非文档明确要求。

---

## 0. 核心心智模型 — 请先阅读本节

### 分层原则

FinLakehouse（FLH）**不是** SoloLakehouse（SLH）的复制品或分支，它是一个**独立的业务应用层**，运行在 SLH 之上，就像 SLH 是一个托管平台一样。

```
┌─────────────────────────────────────────────┐
│         FinLakehouse（业务层）               │
│  - EU 宏观风险智能平台                       │
│  - 负责：数据采集器、资产、ML 模型           │
│  - 仓库：finlakehouse/（独立目录）           │
└────────────────┬────────────────────────────┘
                 │  通过环境变量连接
┌────────────────▼────────────────────────────┐
│         SoloLakehouse（平台层）              │
│  - 负责：MinIO、Trino、Dagster、MLflow       │
│  - 启动命令：make up                         │
│  - FLH 代码永远不修改 SLH 内部文件          │
└─────────────────────────────────────────────┘
```

**以下规则绝对不能违反：**

第一条，FLH 代码**永远不**修改 SoloLakehouse 目录下的任何文件。

第二条，FLH 只通过环境变量连接 SLH 服务，业务逻辑代码中不得出现任何硬编码的 `localhost` 或端口号。

第三条，FLH 在 MinIO 中的所有数据必须以 `finlakehouse/` 为前缀（例如 `bronze/finlakehouse/...`）。

第四条，FLH 在 Trino 中的所有 schema 必须带 `finlakehouse_` 前缀（例如 `hive.finlakehouse_gold`）。

第五条，FLH 在 MLflow 中的所有实验必须使用 `finlakehouse/` 命名空间（例如 `finlakehouse/macro_risk`）。

第六条，FLH 的 Dagster 调度时间为 UTC 07:00，比 SLH 默认的 UTC 06:00 晚一小时，确保上游平台资产已刷新完毕。

### 这种分层对求职面试的意义

当面试官问"你构建了什么"时，你可以这样回答：*"SoloLakehouse 是平台层，负责存储、计算、编排和实验追踪。FinLakehouse 是部署在这个平台上的第一个业务应用。两者是独立的代码库，通过环境变量连接，就像真实的微服务连接到托管数据平台一样。"* 这个回答直接展示了你对平台可复用性的理解，而平台可复用性正是 Platform Engineer 职位的核心价值主张。

---

## 1. 前置条件

在编写任何 FLH 代码之前，请先验证以下条件：

### 1.1 SoloLakehouse 正在运行

```bash
# 从 SoloLakehouse 目录执行
make up

# 验证所有服务均健康
docker ps --format "table {{.Names}}\t{{.Status}}"
```

以下容器应处于 `healthy` 或 `running` 状态：

- `slh-minio` — 端口 9000（S3 API）、9001（控制台）
- `slh-trino` — 端口 8080
- `slh-dagster-webserver` — 端口 3000
- `slh-mlflow` — 端口 5000
- `slh-postgres` — 端口 5432

### 1.2 MinIO 存储桶已存在

FLH 假设 SLH 的 MinIO 中已存在以下存储桶，如不存在请先创建：

```bash
# 使用 MinIO 客户端（mc）— 假设 mc 已安装并配置了别名 'slh'
mc alias set slh http://localhost:9000 minioadmin minioadmin

mc mb slh/bronze --ignore-existing
mc mb slh/silver --ignore-existing
mc mb slh/gold   --ignore-existing
```

### 1.3 Python 环境

FLH 需要 Python 3.11 及以上版本。在 FLH 目录下创建独立的虚拟环境：

```bash
cd finlakehouse
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

---

## 2. 仓库目录结构

按照以下目录结构创建所有文件。列出的每个文件都必须存在，不要添加额外的嵌套层级。

```
finlakehouse/
├── .env                          # 本地密钥，永远不提交 git
├── .env.example                  # 模板文件，提交到 git
├── requirements.txt
├── README.md
├── Makefile
│
├── collectors/                   # 原始数据采集器 — 每个数据源一个文件
│   ├── __init__.py
│   ├── base.py                   # BaseCollector 抽象基类
│   ├── euribor_collector.py
│   ├── ecb_hicp_collector.py
│   └── ecb_m3_collector.py
│
├── schemas/                      # Pydantic v2 数据模型 — 每层一个文件
│   ├── __init__.py
│   ├── bronze.py
│   ├── silver.py
│   └── gold.py
│
├── assets/                       # Dagster 软件定义资产
│   ├── __init__.py
│   ├── bronze_assets.py
│   ├── silver_assets.py
│   ├── gold_assets.py
│   └── ml_assets.py
│
├── ml/                           # ML 模型训练逻辑（纯函数）
│   ├── __init__.py
│   ├── regime_classifier.py
│   └── market_predictor.py
│
├── resources/                    # Dagster 资源定义
│   ├── __init__.py
│   └── platform_resources.py    # 封装 MinIO、Trino、MLflow 连接
│
├── definitions.py                # Dagster Definitions 对象 — 入口文件
├── workspace.yaml                # 告知 SLH 的 Dagster 如何找到 FLH
│
└── tests/
    ├── __init__.py
    ├── test_collectors.py
    └── test_assets.py
```

---

## 3. 环境变量

### 3.1 `.env.example`（提交到 git）

```bash
# ── SoloLakehouse 平台连接 ──────────────────────────────────────────────────
# 这些变量指向正在运行的 SoloLakehouse 服务。
# 开发环境中，所有服务都在 localhost 上通过 Docker 端口映射访问。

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

# ── FinLakehouse 应用配置 ───────────────────────────────────────────────────
APP_PREFIX=finlakehouse

# ── 外部数据源 ──────────────────────────────────────────────────────────────
# ECB 统计数据仓库 — 无需 API 密钥，公开访问
ECB_SDW_BASE_URL=https://sdw-wsrest.ecb.europa.eu/service/data
```

### 3.2 `.env`（永远不提交，加入 `.gitignore`）

将 `.env.example` 复制为 `.env`，填入与默认值不同的配置（本地开发通常无需修改）。

### 3.3 路径规范

写入 MinIO 的每条路径必须遵循以下格式：

```
{bucket}/{APP_PREFIX}/{source_name}/ingestion_date={YYYY-MM-DD}/{source_name}.parquet
```

示例：

```
bronze/finlakehouse/euribor_3m/ingestion_date=2024-01-15/euribor_3m.parquet
silver/finlakehouse/macro_rates_daily/ingestion_date=2024-01-15/macro_rates_daily.parquet
gold/finlakehouse/macro_state_daily/ingestion_date=2024-01-15/macro_state_daily.parquet
```

`APP_PREFIX` 必须从环境变量中读取，**绝对不能**在业务逻辑中硬编码字符串 `"finlakehouse"`。这样做的好处是：同一套代码在 staging 环境下只需将 `APP_PREFIX=finlakehouse_staging` 即可完全隔离数据，无需修改任何业务代码。

---

## 4. 平台资源封装

这个文件将所有 SoloLakehouse 服务连接封装成有类型的 Dagster 资源。所有资产必须使用这些资源，**绝对不能**在资产代码中直接实例化 boto3、trino 或 mlflow 客户端。

### `resources/platform_resources.py`

```python
import os
import boto3
import trino
import mlflow
from dagster import ConfigurableResource
from pydantic import Field


class MinIOResource(ConfigurableResource):
    """指向 SoloLakehouse MinIO 的 S3 兼容对象存储客户端。"""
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
        """将 pandas DataFrame 以 Parquet 格式写入 MinIO。"""
        import io
        client = self.get_client()
        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False, engine="pyarrow")
        buffer.seek(0)
        client.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())

    def read_parquet(self, bucket: str, key: str):
        """从 MinIO 读取 Parquet 文件并返回 pandas DataFrame。"""
        import io
        import pandas as pd
        client = self.get_client()
        obj = client.get_object(Bucket=bucket, Key=key)
        return pd.read_parquet(io.BytesIO(obj["Body"].read()), engine="pyarrow")


class TrinoResource(ConfigurableResource):
    """用于读取 Gold 层表的 Trino 查询引擎连接。"""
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
    """用于记录实验的 MLflow 追踪服务器连接。"""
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

## 5. 数据采集器

每个采集器负责一个外部数据源。采集器是纯 Python 类，**不依赖 Dagster**。这种设计使它们可以独立测试。

### 5.1 `collectors/base.py`

```python
from abc import ABC, abstractmethod
import pandas as pd


class BaseCollector(ABC):
    """
    所有采集器都实现这个接口。
    fetch() 必须返回一个至少包含 'date' 列和一个或多个值列的 pandas DataFrame。
    'date' 列不得包含空值。
    """

    @abstractmethod
    def fetch(self, start_date: str, end_date: str) -> pd.DataFrame:
        """
        获取指定日期范围内的原始数据。

        参数:
            start_date: ISO 格式日期字符串，例如 '2000-01-01'
            end_date:   ISO 格式日期字符串，例如 '2024-12-31'

        返回:
            至少包含 ['date', <值列>] 的 pandas DataFrame
        """
        raise NotImplementedError
```

### 5.2 `collectors/euribor_collector.py`

从 ECB 统计数据仓库获取 EURIBOR 3 个月利率。这是**日频**数据。ECB SDW API 默认返回 XML（SDMX-ML 格式），通过在请求中传入 `format=json` 改用 JSON 格式。

```python
import os
import requests
import pandas as pd
from .base import BaseCollector


class EuriborCollector(BaseCollector):
    """
    从 ECB SDW 获取 EURIBOR 3 个月银行间利率。

    ECB 系列键：FM.D.U2.EUR.DS.MM.EURIBOR3MD_.HSTA
    频率：日频（仅工作日）
    单位：年化百分比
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

        # ECB JSON 结构：dataSets[0].series["0:0:0:0:0:0:0"].observations
        series = data["dataSets"][0]["series"]
        # 该响应中只有一个系列键
        series_key = list(series.keys())[0]
        observations = series[series_key]["observations"]

        # time_periods 是 structure 部分中的日期字符串列表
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

从 ECB SDW 获取德国 HICP（调和消费者物价指数）同比通胀率。这是**月频**数据 — Silver 层需要处理月频到日频的对齐问题。

```python
import os
import requests
import pandas as pd
from .base import BaseCollector


class EcbHicpCollector(BaseCollector):
    """
    从 ECB SDW 获取德国 HICP 通胀率（同比）。

    ECB 系列键：ICP.M.DE.N.000000.4.ANR
    频率：月频
    单位：年度变化率（%）
    注意：每月返回一条数据，Silver 层需前向填充至日频。
    """

    BASE_URL = os.environ.get(
        "ECB_SDW_BASE_URL",
        "https://sdw-wsrest.ecb.europa.eu/service/data"
    )
    SERIES_KEY = "ICP/M.DE.N.000000.4.ANR"

    def fetch(self, start_date: str, end_date: str) -> pd.DataFrame:
        url = f"{self.BASE_URL}/{self.SERIES_KEY}"
        params = {
            "startPeriod": start_date[:7],  # ECB 月频格式为 YYYY-MM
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
                # 月频数据格式为 "2024-01"，解析为当月第一天
                records.append({
                    "date": pd.to_datetime(period["id"] + "-01"),
                    "hicp_de_yoy": float(obs[0]),
                })

        df = pd.DataFrame(records)
        df = df.sort_values("date").reset_index(drop=True)
        return df
```

### 5.4 `collectors/ecb_m3_collector.py`

从 ECB SDW 获取欧元区 M3 广义货币供应量。月频数据，与 HICP 面临同样的对齐挑战。

```python
import os
import requests
import pandas as pd
from .base import BaseCollector


class EcbM3Collector(BaseCollector):
    """
    从 ECB SDW 获取欧元区 M3 货币供应量（同比增速）。

    ECB 系列键：BSI.M.U2.Y.V.M30.X.1.U2.2300.Z01.E
    频率：月频
    单位：年度增长率（%）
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

## 6. Pydantic Schema

Schema 在每层边界强制执行数据契约。每个写入 MinIO 的 DataFrame 在写入之前必须先通过对应的 schema 校验。

### `schemas/bronze.py`

```python
from pydantic import BaseModel, field_validator
from datetime import date


class EuriborBronzeRecord(BaseModel):
    """从 ECB SDW 获取的原始 EURIBOR 3M 数据的单行记录。"""
    date: date
    euribor_3m: float

    @field_validator("euribor_3m")
    @classmethod
    def rate_in_plausible_range(cls, v: float) -> float:
        # EURIBOR 历史范围约为 -0.6% 至 5.5%，设置宽松的合理性检查
        if not (-2.0 <= v <= 15.0):
            raise ValueError(f"euribor_3m={v} 超出合理范围 [-2, 15]")
        return v


class EcbHicpBronzeRecord(BaseModel):
    """从 ECB SDW 获取的原始德国 HICP 数据的单行记录。"""
    date: date           # 始终为当月第一天
    hicp_de_yoy: float   # 年度变化率，例如 8.7 表示 8.7%


class EcbM3BronzeRecord(BaseModel):
    """从 ECB SDW 获取的原始 M3 货币供应量增速的单行记录。"""
    date: date           # 始终为当月第一天
    m3_yoy_growth: float
```

### `schemas/silver.py`

```python
from pydantic import BaseModel
from datetime import date


class MacroRatesDailyRecord(BaseModel):
    """
    macro_rates_daily Silver 表的单行记录。
    ECB 月频数据已前向填充至日频。
    所有日期均为交易日（已排除周末和欧盟节假日）。
    """
    date: date
    ecb_mro_rate: float     # ECB 主要再融资操作利率（来自 SLH）
    euribor_3m: float       # EURIBOR 3 个月利率
    rate_spread: float      # euribor_3m - ecb_mro_rate（流动性压力信号）


class MacroInflationDailyRecord(BaseModel):
    """
    macro_inflation_daily Silver 表的单行记录。
    月频 HICP 和 M3 数据已前向填充至日频。
    """
    date: date
    hicp_de_yoy: float      # 德国 HICP 同比 %
    m3_yoy_growth: float    # 欧元区 M3 同比 %
    inflation_gap: float    # hicp_de_yoy - 2.0（偏离 ECB 2% 目标的程度）
```

### `schemas/gold.py`

```python
from pydantic import BaseModel
from datetime import date
from typing import Literal


class MacroStateDailyRecord(BaseModel):
    """
    macro_state_daily Gold 表的单行记录。
    每个交易日一行，是 ML 模型的主特征表。
    """
    date: date

    # 货币政策信号
    ecb_mro_rate: float
    euribor_3m: float
    rate_spread: float       # euribor_3m - ecb_mro_rate

    # 通胀信号
    hicp_de_yoy: float
    m3_yoy_growth: float
    inflation_gap: float     # hicp_de_yoy - 2.0

    # 市场信号
    dax_close: float
    dax_return_1d: float     # 对数收益率
    dax_return_5d: float     # 5 日滚动对数收益率
    dax_vol_20d: float       # 20 日滚动已实现波动率

    # ML 输出（模型训练前为空）
    macro_regime: Literal["tightening", "easing", "neutral"] | None = None
    market_direction_pred: Literal["up", "down"] | None = None
    market_direction_prob: float | None = None  # 预测类别的概率
```

---

## 7. Dagster 资产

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
    """对 DataFrame 的每一行进行 Pydantic schema 校验，首次失败即抛出异常。"""
    for _, row in df.iterrows():
        schema_class(**row.to_dict())


def _make_bronze_key(source_name: str, ingestion_date: str) -> str:
    return f"{APP_PREFIX}/{source_name}/ingestion_date={ingestion_date}/{source_name}.parquet"


@asset(
    group_name="bronze",
    compute_kind="python",
    description="来自 ECB SDW 的原始 EURIBOR 3M 日频利率",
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
    description="来自 ECB SDW 的原始德国 HICP 通胀率（月频）",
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
    description="来自 ECB SDW 的原始欧元区 M3 货币供应量增速（月频）",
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

这是技术上最重要的文件。月频数据必须通过**前向填充**（carry last known value forward）对齐到日频。对齐逻辑必须生成一个只包含交易日的日历 — 周末要排除，v1 阶段欧盟节假日可以保留（v2 阶段再添加节假日过滤）。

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
    """读取指定数据源最近一次写入的 bronze parquet 文件。"""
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
    使用前向填充将月频数据对齐到日历日频。

    处理策略：
    1. 从 start_date 到 end_date 构建完整的工作日日历（B = business days）。
    2. 将月频数据通过左连接合并到日历上（以每月第一天的日期匹配）。
    3. 前向填充：每个交易日取最近一次月度发布的值。

    这是处理滞后宏观数据的正确方式 — 1 月发布的 HICP 值适用于
    到 2 月发布之前的每一个交易日。
    """
    # freq="B" 表示工作日（business days），自动排除周末
    daily_index = pd.date_range(start=start_date, end=end_date, freq="B")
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
    description="日频宏观利率表：ECB MRO 利率、EURIBOR 3M、利差",
)
def macro_rates_silver(context: AssetExecutionContext, minio: MinIOResource) -> None:
    # 读取 EURIBOR（已为日频）
    euribor_df = _read_latest_bronze(minio, "euribor_3m")
    euribor_df["date"] = pd.to_datetime(euribor_df["date"])

    # 从 SoloLakehouse 的 Silver 层读取 ECB MRO 利率
    # SLH 将 ECB 利率存储在 silver/ecb_rates/... — 从那里读取
    # 如果 SLH 的 silver key 格式不同，请相应调整
    try:
        ecb_mro_df = minio.read_parquet(
            SILVER_BUCKET,
            f"ecb_interest_rates/ingestion_date={date.today().isoformat()}/ecb_interest_rates.parquet"
        )
        ecb_mro_df = ecb_mro_df.rename(columns={"rate": "ecb_mro_rate"})
        ecb_mro_df["date"] = pd.to_datetime(ecb_mro_df["date"])
    except Exception as e:
        context.log.warning(f"无法读取 SLH ECB 利率：{e}。仅使用 EURIBOR。")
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
    description="日频宏观通胀表：HICP、M3、通胀缺口 — 月频数据前向填充至日频",
)
def macro_inflation_silver(context: AssetExecutionContext, minio: MinIOResource) -> None:
    hicp_df = _read_latest_bronze(minio, "ecb_hicp")
    m3_df = _read_latest_bronze(minio, "ecb_m3")

    # 合并月频序列
    monthly_df = hicp_df.merge(m3_df, on="date", how="outer").sort_values("date")

    start = monthly_df["date"].min().isoformat()
    end = date.today().isoformat()

    # 月频 → 日频前向填充
    df = _forward_fill_monthly_to_daily(
        monthly_df,
        date_col="date",
        value_cols=["hicp_de_yoy", "m3_yoy_growth"],
        start_date=start,
        end_date=end,
    )

    df["inflation_gap"] = df["hicp_de_yoy"] - 2.0  # 偏离 ECB 2% 目标的程度

    key = f"{APP_PREFIX}/macro_inflation_daily/ingestion_date={date.today().isoformat()}/macro_inflation_daily.parquet"
    minio.put_parquet(SILVER_BUCKET, key, df)

    context.add_output_metadata({
        "row_count": MetadataValue.int(len(df)),
        "latest_hicp": MetadataValue.float(round(df["hicp_de_yoy"].iloc[-1], 2)),
        "latest_inflation_gap": MetadataValue.float(round(df["inflation_gap"].iloc[-1], 2)),
        "forward_fill_method": MetadataValue.text("工作日日历，前向填充"),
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
    description="主 Gold 表：每个交易日一行，包含所有宏观+市场特征",
)
def macro_state_daily(context: AssetExecutionContext, minio: MinIOResource) -> None:
    today = date.today().isoformat()

    # 读取 Silver 层数据
    rates_df = minio.read_parquet(
        SILVER_BUCKET,
        f"{APP_PREFIX}/macro_rates_daily/ingestion_date={today}/macro_rates_daily.parquet"
    )
    inflation_df = minio.read_parquet(
        SILVER_BUCKET,
        f"{APP_PREFIX}/macro_inflation_daily/ingestion_date={today}/macro_inflation_daily.parquet"
    )

    # 从 SoloLakehouse 的 Silver 层读取 DAX 价格
    # 请根据 SLH 的实际路径约定调整 key
    try:
        dax_df = minio.read_parquet(
            SILVER_BUCKET,
            f"dax_prices/ingestion_date={today}/dax_prices.parquet"
        )
        dax_df = dax_df[["date", "close"]].rename(columns={"close": "dax_close"})
        dax_df["date"] = pd.to_datetime(dax_df["date"])
    except Exception as e:
        context.log.warning(f"无法读取 SLH DAX 价格：{e}。DAX 相关列将为空。")
        dax_df = None

    # 在日期上合并所有 Silver 数据源
    rates_df["date"] = pd.to_datetime(rates_df["date"])
    inflation_df["date"] = pd.to_datetime(inflation_df["date"])

    df = rates_df.merge(inflation_df, on="date", how="inner")

    if dax_df is not None:
        df = df.merge(dax_df, on="date", how="left")
        # 计算市场特征
        df = df.sort_values("date")
        df["dax_return_1d"] = np.log(df["dax_close"] / df["dax_close"].shift(1))
        df["dax_return_5d"] = np.log(df["dax_close"] / df["dax_close"].shift(5))
        df["dax_vol_20d"] = df["dax_return_1d"].rolling(20).std() * np.sqrt(252)
    else:
        df["dax_close"] = None
        df["dax_return_1d"] = None
        df["dax_return_5d"] = None
        df["dax_vol_20d"] = None

    # ML 输出列在 ml_assets 运行之前为空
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
    description="K-Means 宏观周期分类器：为每个交易日标注紧缩/宽松/中性标签",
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

    # 将标签写回 Gold 表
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
    description="基于宏观特征的 Logistic Regression 市场方向预测器",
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

## 8. ML 模型实现

### `ml/regime_classifier.py`

```python
import pandas as pd
import numpy as np
from sklearn.preprocessing import StandardScaler
from sklearn.cluster import KMeans


class RegimeClassifier:
    """
    无监督 K-Means 分类器，将每个交易日分配到三个宏观周期之一：
    紧缩（tightening）、宽松（easing）或中性（neutral）。

    特征选择依据：
    - rate_spread：货币紧缩压力的最直接信号
    - inflation_gap：通胀偏离 ECB 目标的程度
    - dax_vol_20d：市场压力信号
    - m3_yoy_growth：货币供应扩张/收缩信号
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

        # 通过解读聚类中心将聚类 ID 映射到周期标签。
        # rate_spread 中心值最高的聚类 = "tightening"
        # rate_spread 中心值最低的聚类 = "easing"
        # 中间的 = "neutral"
        centroids = self.scaler.inverse_transform(self.model.cluster_centers_)
        rate_spread_col_idx = self.feature_cols.index("rate_spread")
        sorted_clusters = np.argsort(centroids[:, rate_spread_col_idx])
        label_map = {
            sorted_clusters[0]: "easing",
            sorted_clusters[1]: "neutral",
            sorted_clusters[2]: "tightening",
        }
        labels = [label_map[c] for c in cluster_ids]

        # 对含有 NaN 特征的行填充 None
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
    有监督 Logistic Regression，根据宏观特征预测次日 DAX 涨跌方向（up/down）。

    使用 TimeSeriesSplit 进行交叉验证 — 绝不用未来数据预测过去，
    这对金融时间序列至关重要，违反此原则会导致严重的数据泄露。
    """

    def __init__(self):
        self.feature_cols = [
            "rate_spread", "inflation_gap", "dax_return_1d", "dax_return_5d",
            "dax_vol_20d", "euribor_3m", "m3_yoy_growth",
        ]
        self.scaler = StandardScaler()
        self.model = LogisticRegression(max_iter=1000, random_state=42)

    def fit_predict(self, df: pd.DataFrame) -> tuple[list, list, dict]:
        # 目标变量：次日收益率为正则为 1，否则为 0
        df = df.copy().sort_values("date")
        df["target"] = (df["dax_return_1d"].shift(-1) > 0).astype(int)

        feature_df = df[self.feature_cols + ["target"]].dropna()
        X = self.scaler.fit_transform(feature_df[self.feature_cols])
        y = feature_df["target"].values

        # TimeSeriesSplit 交叉验证（时序数据必须使用此方法，不得使用随机分割）
        tscv = TimeSeriesSplit(n_splits=5)
        fold_accuracies = []
        for train_idx, test_idx in tscv.split(X):
            self.model.fit(X[train_idx], y[train_idx])
            preds = self.model.predict(X[test_idx])
            fold_accuracies.append(accuracy_score(y[test_idx], preds))

        # 在全量数据上做最终拟合
        self.model.fit(X, y)
        all_preds = self.model.predict(X)
        all_probs = self.model.predict_proba(X)[:, 1]

        pred_labels = ["up" if p == 1 else "down" for p in all_preds]

        metrics = {
            "test_accuracy": float(np.mean(fold_accuracies)),
            "test_accuracy_std": float(np.std(fold_accuracies)),
            "n_samples": len(X),
        }

        # 将预测结果对齐回完整 DataFrame 长度
        full_preds = [None] * len(df)
        full_probs = [None] * len(df)
        valid_indices = feature_df.index.tolist()
        for i, idx in enumerate(valid_indices):
            full_preds[df.index.get_loc(idx)] = pred_labels[i]
            full_probs[df.index.get_loc(idx)] = float(all_probs[i])

        return full_preds, full_probs, metrics
```

---

## 9. Dagster Definitions 与 Workspace 注册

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
    cron_schedule="0 7 * * 1-5",  # UTC 07:00，周一至周五（比 SLH 晚一小时）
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

这个文件放在 FLH 根目录。它告知 SoloLakehouse 的 Dagster Webserver 在哪里找到 FLH 的代码位置。将其注册到 SLH 的 workspace 之后，`localhost:3000` 左上角的下拉菜单中会出现两个 code location — 这是平台层/应用层分离最直观的视觉证明。

```yaml
# finlakehouse/workspace.yaml
load_from:
  - python_file:
      relative_path: definitions.py
      working_directory: .
      executable_path: .venv/bin/python
      location_name: finlakehouse
```

将以下内容追加到 SoloLakehouse 的 `workspace.yaml` 中：

```yaml
  - python_file:
      relative_path: ../finlakehouse/definitions.py
      working_directory: ../finlakehouse
      executable_path: ../finlakehouse/.venv/bin/python
      location_name: finlakehouse
```

追加之后，重启 SLH 的 Dagster 服务：

```bash
# 从 SoloLakehouse 目录执行
docker restart slh-dagster-webserver slh-dagster-daemon
```

然后打开 `http://localhost:3000`，验证左上角下拉菜单中出现了两个 code location：原来的 SLH 位置和新的 `finlakehouse` 位置。

---

## 10. Apache Superset 集成（可选 — 待 Gold 层有数据后再添加）

> **重要提示：** 在 `macro_state_daily` 有真实数据之前，不要部署 Superset。一个连接到不存在的表的空仪表盘，比没有仪表盘更有害于可信度。

### 10.1 将 Superset 作为可选 Profile 加入 SoloLakehouse

在 SoloLakehouse 仓库中创建 `docker/docker-compose.superset.yml`：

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
      # Superset 使用 SoloLakehouse 已有的 PostgreSQL 存储自己的元数据
      DATABASE_URL: postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@slh-postgres:5432/superset
      REDIS_URL: redis://superset-redis:6379/0
      SECRET_KEY: "生产环境请替换为至少32位的随机字符串"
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

在 SoloLakehouse 的 `Makefile` 中添加：

```makefile
up-superset:
	docker compose -f $(COMPOSE_FILE) -f docker/docker-compose.superset.yml \
		--profile superset up -d
	@echo "等待 Superset 初始化（约 30 秒）..."
	@sleep 30
	@echo "Superset UI：http://localhost:8088 (admin / admin)"
```

### 10.2 在 PostgreSQL 中创建 superset 数据库

在 SoloLakehouse 的 `config/postgres/init.sql` 中添加：

```sql
CREATE DATABASE superset;
```

### 10.3 连接 Superset 到 Trino

`make up-superset` 完成后：

第一步，打开 `http://localhost:8088`，用 `admin / admin` 登录。

第二步，进入 **Settings → Database Connections → + Database**，从支持的数据库列表中选择 **Trino**。

第三步，输入 SQLAlchemy URI：

```
trino://finlakehouse@slh-trino:8080/hive
```

注意这里使用的是 Docker 容器名 `slh-trino`，而不是 `localhost` — 因为 Superset 和 Trino 都在同一个 Docker 网络内。

第四步，点击 **Test Connection**，应返回 `Connection looks good!`。

第五步，保存为 `SoloLakehouse Trino`。

### 10.4 验证 Trino 表是否存在

在构建 Superset 仪表盘之前，通过 Trino CLI 或 DBeaver（连接 `localhost:8080`）验证以下查询能返回数据：

```sql
-- 验证 FLH Gold 表存在且有数据行
SELECT COUNT(*), MIN(date), MAX(date)
FROM hive.finlakehouse_gold.macro_state_daily;

-- 抽查关键列
SELECT date, ecb_mro_rate, euribor_3m, rate_spread,
       hicp_de_yoy, inflation_gap, macro_regime
FROM hive.finlakehouse_gold.macro_state_daily
ORDER BY date DESC
LIMIT 10;
```

如果这些查询有返回结果，才可以开始创建仪表盘。

### 10.5 三个必建仪表盘

**仪表盘一：ECB 利率政策走廊**

图表类型选 **Line Chart**，查询语句：

```sql
SELECT date, ecb_mro_rate, euribor_3m, rate_spread
FROM hive.finlakehouse_gold.macro_state_daily
WHERE date >= DATE '2000-01-01'
ORDER BY date
```

X 轴配置为 `date`，Y 轴配置 `ecb_mro_rate` 和 `euribor_3m` 为两条折线。图表标题：*ECB MRO 利率 vs EURIBOR 3M（2000 年至今）*。

**仪表盘二：通胀缺口监控**

图表类型选 **Big Number with Trendline**，查询语句：

```sql
SELECT date, inflation_gap
FROM hive.finlakehouse_gold.macro_state_daily
ORDER BY date DESC
LIMIT 365
```

指标配置为最新 `inflation_gap` 值，趋势线显示 12 个月窗口。图表标题：*德国通胀缺口（vs ECB 2% 目标）*。

**仪表盘三：宏观周期分布**

图表类型选 **Pie Chart**，查询语句：

```sql
SELECT macro_regime, COUNT(*) AS trading_days
FROM hive.finlakehouse_gold.macro_state_daily
WHERE macro_regime IS NOT NULL
GROUP BY macro_regime
```

图表标题：*宏观周期历史分布*。这张图将 ML 模型输出转化为可直接解读的业务洞察。

将以上三个图表组合到一个仪表盘，命名为 **EU Macro Risk Intelligence**。

---

## 11. `requirements.txt`

```
# 编排
dagster>=1.7.0
dagster-webserver>=1.7.0

# 数据处理
pandas>=2.1.0
pyarrow>=14.0.0
numpy>=1.26.0

# 对象存储
boto3>=1.34.0

# 查询引擎
trino>=0.327.0

# 机器学习
scikit-learn>=1.4.0
mlflow>=2.11.0

# 数据校验
pydantic>=2.6.0

# HTTP 请求
requests>=2.31.0

# 工具
python-dotenv>=1.0.0
```

---

## 12. `Makefile`

```makefile
.PHONY: install run test lint clean

# 安装所有依赖到虚拟环境
install:
	python3 -m venv .venv
	.venv/bin/pip install --upgrade pip
	.venv/bin/pip install -r requirements.txt

# 以独立模式启动 FLH 的 Dagster（使用独立端口 3001）
# 在注册到 SLH 之前的开发阶段使用此命令
run-standalone:
	source .venv/bin/activate && \
	dagster dev -f definitions.py -p 3001

# 手动触发一次完整的每日流水线（非调度触发）
materialize-all:
	source .venv/bin/activate && \
	dagster asset materialize --select '*' -f definitions.py

# 运行测试
test:
	source .venv/bin/activate && \
	pytest tests/ -v

# 代码检查
lint:
	source .venv/bin/activate && \
	ruff check . && mypy .

clean:
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -name "*.pyc" -delete
```

---

## 13. 开发顺序

**必须严格按以下顺序执行，不得跳过任何步骤。**

**第 1 步** — 从 SLH 目录执行 `make up`，验证所有容器均健康。

**第 2 步** — 按照第 2 章节的结构创建 FLH 目录。

**第 3 步** — 将 `.env.example` 复制为 `.env`，验证本地默认配置是否正确。

**第 4 步** — 运行 `make install`，验证虚拟环境创建成功无报错。

**第 5 步** — 独立测试采集器：

```bash
source .venv/bin/activate
python -c "from collectors.euribor_collector import EuriborCollector; df = EuriborCollector().fetch('2024-01-01', '2024-12-31'); print(df.tail())"
```

三个采集器都必须返回非空 DataFrame 才能继续。

**第 6 步** — 运行 `make run-standalone`，打开 `http://localhost:3001`，验证所有 8 个资产出现在资产图中。

**第 7 步** — 在 Dagster UI 中手动触发 Bronze 资产的物化。验证 Parquet 文件出现在 MinIO Console 的 `bronze/finlakehouse/` 路径下。

**第 8 步** — 物化 Silver 资产。验证 `_forward_fill_monthly_to_daily` 逻辑能从约 300 条月频记录生成 6000+ 条日频记录。

**第 9 步** — 物化 Gold 资产。验证 `macro_state_daily` 包含所有预期的列。

**第 10 步** — 物化 ML 资产。验证 `http://localhost:5000` 的 MLflow 界面在 `finlakehouse/macro_risk` 命名空间下出现实验记录。

**第 11 步** — 将 FLH 注册到 SLH 的 Dagster（按第 9 章 `workspace.yaml` 的说明操作）。重启 SLH Dagster，验证 `http://localhost:3000` 左上角出现两个 code location。

**第 12 步** — 仅在第 9 步确认有真实数据之后：从 SLH 目录运行 `make up-superset`，按第 10 章的步骤连接 Trino 并创建三个仪表盘。

---

## 14. 面试叙事摘要

在求职面试中展示这个项目时，使用以下表述框架：

> *"SoloLakehouse 是一个自托管的数据湖仓平台，负责处理对象存储（MinIO）、SQL 计算引擎（Trino）、Pipeline 编排（Dagster）和 ML 实验追踪（MLflow）。FinLakehouse 是我部署在这个平台上的第一个业务应用，两者完全独立，通过环境变量连接，就像真实的工作负载连接到托管云平台一样。Dagster 中的资产依赖图展示了从 ECB API 到 Bronze Parquet、Silver 日频对齐、Gold 特征表、到训练好的模型的完整数据血缘。Superset 仪表盘将 ML 输出转化为可被风险分析师直接解读的宏观周期洞察，无需他们了解底层 Pipeline 的任何细节。"*

这个表述框架直接回答了 Senior Platform Engineer 职位的核心能力要求：理解平台的价值在于它所赋能的业务应用，而不仅仅是其内部的技术复杂性。
