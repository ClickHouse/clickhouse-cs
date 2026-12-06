* `InsertRawStreamAsync` now treats each entry of `columns` as a column name and encloses it in
  backticks, unless the entry is already quoted with backticks or double quotes. An entry that is
  other SQL, such as `*` or `COLUMNS('regex')`, is no longer sent as SQL; quote such an entry
  yourself or leave `columns` out. ([#602](https://github.com/ClickHouse/clickhouse-cs/issues/602))
