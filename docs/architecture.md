# Architecture

```mermaid
flowchart LR
  G[Python generator] --> M[(MongoDB replica set)]
  M --> D[Debezium CDC on EC2]
  D --> K[Confluent Kafka]
  K --> B[Bronze: raw Kafka records]
  B --> S[Silver: AUTO CDC SCD1 / SCD2]
  S -.-> Gold[Gold: dbt, planned]
  Gold -.-> A[AI agent, planned]
```

## Debezium envelope

`op` (c, u, d, r), `source.ts_ms`, `source.ord`, `before`/`after` as MongoDB Extended JSON strings. ObjectIds appear as `{"$oid": ...}` and dates as `{"$date": ...}`; Silver unwraps both. Tombstone messages (null value) are filtered first.

## Silver per-table flow

`bronze.<table>` (stream) -> `<table>_prepared` view with expectations -> `create_auto_cdc_flow` -> `silver.<table>`.
