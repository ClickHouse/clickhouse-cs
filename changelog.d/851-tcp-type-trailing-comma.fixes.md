* Fixed the native TCP client rejecting a type name whose argument list ends with a comma, such as
  `Array(Int8,)` or `Enum8('a' = 1, 'b' = 2,)`, with `FormatException: Malformed type string`. The
  parser now drops the trailing comma, as the server does, so `{name:Type}` parameters,
  `ClickHouseTcpTypes.CanRead` and `ClickHouseTcpTypes.CanWrite` accept the column type of the
  application's own DDL (#851).
