* Fixed `ClickHouseConnection.ConnectionString`, `ClickHouseDataSource.ConnectionString`,
  Dapper queries, and tracing-enabled queries throwing `ArgumentException` when a
  `CustomSettings` value does not implement `IConvertible` (for example `Guid`,
  `TimeSpan`, `DateTimeOffset`, arrays, or application classes). The connection
  string now contains each value as the text the client sends to the server. (#837)
