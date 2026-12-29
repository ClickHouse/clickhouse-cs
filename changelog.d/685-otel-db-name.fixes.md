* Fixed the OpenTelemetry `db.name` span tag reporting the client's configured database when a request
  selects a different one ([#685](https://github.com/ClickHouse/clickhouse-cs/issues/685)): with
  `QueryOptions.Database` / `InsertOptions.Database`, `ClickHouseConnection.ChangeDatabase`, a `database`
  custom setting, or an `X-ClickHouse-Database` custom header.
