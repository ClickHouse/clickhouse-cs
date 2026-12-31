* Fixed sending an empty or whitespace-only string as a `Decimal` query parameter over HTTP. Such a
  value was parsed as zero and sent to the server as `0`; it now throws an `ArgumentException` with
  the parameter name instead. `null` and `DBNull` still send `NULL`. (#893)
