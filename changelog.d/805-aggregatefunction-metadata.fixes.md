* Fixed reading the metadata of an `AggregateFunction` column: `GetDataTypeName`, `GetFieldType`,
  `GetSchemaTable`, and `GetSchema("Columns")` now describe the column with its `AggregateFunction(...)`
  type name and `object` as the CLR type instead of throwing `AggregateFunctionException`. A Tuple that
  contains an `AggregateFunction` element now opens at `ExecuteReaderAsync`. The error message for a value
  read now names a working merge query, including the state version and function parameters the server
  reports (#805).
