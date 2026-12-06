* Binary inserts now accept `string` values in ISO 8601 form (for example `2024-01-15` or
  `2024-01-15 14:30:00+01:00`) for `Date`, `Date32`, `DateTime` and `DateTime64` columns, including
  `Map(Date, V)` keys, which previously threw a `NotSupportedException` with no message ([#614](https://github.com/ClickHouse/clickhouse-cs/issues/614)).
