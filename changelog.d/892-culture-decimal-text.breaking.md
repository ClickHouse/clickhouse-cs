* `ClickHouseDecimal.Parse(string)` and `ClickHouseDecimal.ToString()` now use the invariant form instead of
  the culture of the machine; pass a culture to `Parse(text, provider)` and `ToString(provider)` to read or
  write the text of that culture. Text that was read as a different number with no error now gives the right
  number or throws: `"1,5"` was read as `15` by `ClickHouseDecimal.Parse`, by a `string` value of a `Decimal`
  parameter and by `InsertBinaryAsync` into a `Decimal` or float column, and the TCP client sent `"1e-30"` as
  `0`. ([#892](https://github.com/ClickHouse/clickhouse-cs/issues/892))