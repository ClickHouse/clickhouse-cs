* Fixed binary writes of `string` values into `Date`, `Date32`, `DateTime` and `DateTime64` columns,
  which previously threw a `NotSupportedException` with no message. A string is read as `yyyy-MM-dd` or
  `yyyy-MM-dd HH:mm:ss` (or with `T` in place of the space), with optional fractional seconds (digits
  beyond 7 are truncated) and an optional `Z` or `±hh:mm` offset. This also unblocks `Map(Date, V)` /
  `Map(DateTime, V)` columns with string keys. An unsupported value now reports its type and the target
  column type ([#614](https://github.com/ClickHouse/clickhouse-cs/issues/614)).
