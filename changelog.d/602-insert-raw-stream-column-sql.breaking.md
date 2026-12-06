* `InsertBinaryAsync` and `InsertRawStreamAsync` now treat `table` as a table name (or a table
  function, `FUNCTION name(...)`), and each entry of the `columns` of `InsertRawStreamAsync` as a
  column name: each part of a dotted name is enclosed in backticks, unless it is already quoted.
  Other SQL in these arguments is no longer sent as SQL: for example a comment, a `TABLE` keyword
  before a table name, a column list or `SETTINGS` after the table name, a query parameter such as
  `{tbl:Identifier}`, a quoted function name or a comment after `FUNCTION`, and `*`,
  `COLUMNS('regex')` or a comma-separated list in one `columns` entry.
  ([#602](https://github.com/ClickHouse/clickhouse-cs/issues/602))
