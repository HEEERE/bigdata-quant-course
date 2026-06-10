# A 股量化研究大数据平台

基于 Hadoop HDFS、Apache Spark 和 Apache Hive 的研究型 A 股数据流水线。

项目从真实数据采集开始，完成 RAW、ODS、DWD、DWS、ADS 五层处理，最终生成超短期与中短期研究建议。所有建议仅用于课程研究和工程验证，不执行自动下单，也不构成投资建议。

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Hadoop](https://img.shields.io/badge/Hadoop-3.5.0-66CCFF?logo=apachehadoop&logoColor=black)
![Spark](https://img.shields.io/badge/Spark-3.5.6-E25A1C?logo=apachespark&logoColor=white)
![Hive](https://img.shields.io/badge/Hive-4.1.0-FDEE21?logo=apachehive&logoColor=black)
![License](https://img.shields.io/badge/license-MIT-green)

## 系统架构

![系统架构](docs/assets/architecture.png)

数据处理链路：

```text
TuShare / AKShare
        |
        v
Python Collector
        |
        v
HDFS: RAW -> ODS -> DWD -> DWS -> ADS
              |       |      |
              +--- Apache Spark ---+
                         |
                         v
                 Apache Hive / SQL
                         |
                         v
              双周期量化研究建议
```

## 核心能力

- 使用 TuShare 和 AKShare 获取股票行情、指数、复权因子、交易状态与交易日历。
- 使用 HDFS 保存按日期分区的 Parquet 数据。
- 使用 Spark 完成标准化、去重、前复权、状态对齐、滚动窗口因子和横截面排名。
- 使用 Hive 注册外部表并通过 SQL 复核记录数、主键和建议分布。
- 维护 RAW、ODS、DWD、DWS、ADS 五层数据仓库。
- 输出两种研究周期：
  - `ultra_short`：1 至 5 个交易日，每日复核。
  - `medium_short`：10 至 20 个交易日，每周复核。
- 通过波动率、最大回撤、ST、停牌和上市时间等规则进行风险过滤。

## 真实运行结果

最近一次完整运行覆盖 `2025-11-03` 至 `2026-06-08`：

| 指标 | 结果 |
| --- | ---: |
| A 股样本 | 50 |
| 交易日 | 144 |
| 股票日行情 | 7,169 |
| 指数日行情 | 288 |
| DWD 清洗行情 | 7,169 |
| DWS 因子记录 | 7,169 |
| ADS 策略建议 | 14,338 |
| 空主键行 | 0 |
| 重复主键组 | 0 |

![分层记录数](docs/assets/layer-row-counts.png)

在 `2026-06-08` 的最新截面中，超短期策略产生 7 个研究候选，中短期策略产生 6 个研究候选。风险规则会优先于高分候选，例如高波动或大回撤标的会被标记为 `WATCH_RISK`。

![建议分布](docs/assets/action-distribution.png)

## 策略流程

![双周期策略流程](docs/assets/strategy-flow.png)

建议动作包括：

- `RESEARCH_CANDIDATE`
- `WATCH`
- `WATCH_RISK`
- `AVOID`
- `EXCLUDE`
- `INSUFFICIENT_DATA`

策略权重与门槛位于 [`config/strategy_suggestions.v1.yaml`](config/strategy_suggestions.v1.yaml)。

## 项目结构

```text
.
├── bin/                     # 环境、服务和流水线脚本
├── config/                  # 数据契约、分层与策略配置
├── docs/
│   ├── assets/              # README 图表
│   ├── design/              # 系统与数据工程设计
│   └── runbooks/            # 生产任务运行手册
├── sql/hive/                # Hive 外部表与分层 DDL
├── src/quant_pipeline/
│   ├── collectors/          # TuShare / AKShare 采集器
│   ├── common/              # 标识、RAW IO、Spark 公共逻辑
│   └── spark_jobs/          # ODS、DWD、DWS、ADS 作业
├── .env.example
├── requirements.txt
└── README.md
```

## 环境要求

- Linux 或 WSL2 Ubuntu
- Python 3.12+
- OpenJDK 17
- Hadoop 3.5+
- Spark 3.5+
- Hive 4.1+

## 快速开始

### 1. 安装 Python 依赖

```bash
./bin/bootstrap-python-env.sh
```

### 2. 配置数据源

```bash
cp .env.example .env
export TUSHARE_TOKEN="your_token_here"
```

`.env` 已被 Git 忽略。请勿提交真实令牌。

### 3. 启动服务

```bash
./bin/start-hdfs.sh
./bin/start-hive.sh
./bin/init-quant-warehouse.sh
./bin/create-hive-tables.sh
./bin/healthcheck.sh
```

### 4. 运行完整流水线

```bash
export TUSHARE_TOKEN="your_token_here"

./bin/run-v1-daily-pipeline.sh \
  2025-11-03 \
  2026-06-08 \
  --limit 50
```

也可以逐个运行任务：

```bash
./bin/run-task-a-market-raw.sh \
  --start-date 2025-11-03 \
  --end-date 2026-06-08 \
  --stock-daily-source tushare \
  --limit 50

./bin/run-task-b-fundamental-raw.sh \
  --start-date 2025-11-03 \
  --end-date 2026-06-08 \
  --limit 50

./bin/run-task-ods.sh --job all
./bin/run-task-c-build-dwd.sh --end-date 2026-06-08
./bin/run-task-d-build-factor-panel.sh \
  --start-date 2025-11-03 \
  --end-date 2026-06-08
./bin/run-task-e-strategy-suggestions.sh \
  --start-date 2025-11-03 \
  --end-date 2026-06-08
```

TuShare 权限受限时：

```bash
export TUSHARE_PERMISSION_MODE=restricted
```

受限模式会跳过不可用的高级财务接口，下游质量字段保持可空，策略置信度会相应降低。

## 本地烟雾测试

烟雾测试使用合成数据，不需要外部 API：

```bash
./bin/run-smoke-test.sh
```

预期末尾输出：

```text
smoke factor_panel files=80 rows=160
smoke strategy_suggestion partitions=80 files=160 rows=320
```

## 数据与安全

- 原始数据、Parquet 文件、Hive 元数据、日志和密钥不会提交到 Git。
- RAW 层按采集批次保留来源、端点、时间戳和哈希等审计字段。
- DWD 与 ADS 写入前检查空主键和重复主键。
- 财务事件使用可用日期进行 point-in-time 对齐，降低未来数据泄漏风险。

## 风险声明

本项目用于大数据工程课程设计与量化研究验证。输出结果没有经过完整的滚动回测、交易成本、滑点、涨跌停和容量检验，不应直接用于真实交易。

## License

[MIT](LICENSE)
