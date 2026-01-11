sequenceDiagram
autonumber
participant EX as Exchange/Vendor
participant GW as Ingestion Gateway
participant SR as Schema Registry
participant K as Kafka Topics
participant SP as Stream Proc (Flink/Spark)
participant RT as Realtime OLAP (Pinot/ClickHouse)
participant DL as Lakehouse (Delta/Iceberg)
participant AF as Airflow
participant DBT as dbt
participant WH as Warehouse
participant API as Internal APIs
participant BI as BI Dashboards


EX->>GW: Ticks/Quotes/OrderBook/Orders
GW->>SR: Validate schema (Avro/Protobuf)
GW->>K: Produce events (partition by symbol)
K->>SP: Consume with watermark & state
SP->>RT: Upsert real‑time aggregates (p95<500ms)
SP->>DL: MERGE/Append to Bronze/Silver
AF->>DL: Batch jobs, compaction, backfill
AF->>DBT: Trigger transformations & tests
DBT->>WH: Build marts (daily/intraday)
DL->>API: Offline features for signals/risk
RT->>API: Low‑latency serving for apps
WH->>BI: Dashboards/Reports