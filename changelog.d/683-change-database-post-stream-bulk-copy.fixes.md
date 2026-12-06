* Fixed `ClickHouseConnection.PostStreamAsync` and `ClickHouseBulkCopy` ignoring the database
  selected with `ChangeDatabase` ([#683](https://github.com/ClickHouse/clickhouse-cs/issues/683)).
  An unqualified table name now resolves in that database, and `ClickHouseBulkCopy` uses the current
  `Settings` of the connection at each write.
