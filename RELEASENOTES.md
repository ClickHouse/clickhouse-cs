v1.6.0
---

**New Features:**
* Added `ClickHouseConnection.GetClient()`, which returns the `IClickHouseClient` that the connection
  uses. Libraries that get a `ClickHouseConnection`, such as ORMs, can now call `InsertBinaryAsync` with
  the settings and the HTTP connection pool of that connection. ([#768](https://github.com/ClickHouse/clickhouse-cs/pull/768))
* Added the `BearerToken` connection string key, so a JWT or other bearer token can be set in the
  connection string. `ClickHouseConnection.ConnectionString` and `ClickHouseDataSource.ConnectionString`
  now keep a token that was set in `ClickHouseClientSettings`.

**Improvements:**
* Faster rewriting of `@name` parameter placeholders in queries with many parameters, such as large multi-row `INSERT` queries. The rewrite time grew quadratically with the number of parameters; it now grows linearly ([#696](https://github.com/ClickHouse/clickhouse-cs/issues/696)).

**Bug Fixes:**
* Fixed `ClickHouseDataReader` to report a server error sent after the start of the result as the server's `ClickHouseServerException`, instead of returning error bytes as rows or throwing another exception. This also covers clean response endings after the error and messages longer than 4 KiB (#750, #751).
* Fixed errors that the server reports after it has started the response: the `ClickHouseServerException`
  now has the server's code and message (#752), and `ExecuteNonQueryAsync`, `InsertBinaryAsync` and
  `ClickHouseRawResult` now throw it (#333, #705, #475). `ExecuteNonQueryAsync` now reads the whole response,
  and `ClickHouseRawResult` finds the error in a transport-compressed body only through
  `ReadDecompressedStreamAsync`.
* Fixed `ClickHouseConnection` not disposing the client that it owns when it was disposed through
  `DbConnection.Dispose()` or `DisposeAsync()` (`await using`), as ORMs such as EF Core do. The client
  and its HTTP connections stayed open after the connection was disposed. A disposed connection is now
  closed, and a `Clone()` of a connection that owns its client stops working when the original is
  disposed. ([#768](https://github.com/ClickHouse/clickhouse-cs/pull/768))
* Fixed `ClickHouseCommand.CommandTimeout` being ignored ([#618](https://github.com/ClickHouse/clickhouse-cs/issues/618)).
  A positive value is now sent as `max_execution_time`, unless the command's `CustomSettings`
  sets it. Zero (the default) and negative values send nothing.
* Fixed the connection string silently replacing a value it cannot read with the default, so that, for example, `Compression=1` or `Compression=yes` turned compression off. Such a value (also `Port=abc`, `JsonReadMode=bogus`) now throws an `ArgumentException` that names the key; boolean keys accept `true`, `false`, `1` and `0` (#732).
* Fixed scalar `ClickHouseDecimal` query parameters without an explicit type: they were always sent as `Decimal128(9)`, so the server silently truncated digits after the 9th decimal place and rejected values with more than 29 integer digits. The driver now uses a type that holds the value, and throws `ArgumentOutOfRangeException` if it needs more than 76 digits. ([#637](https://github.com/ClickHouse/clickhouse-cs/issues/637))
* Fixed scalar `decimal` and `ClickHouseDecimal` values written to a `Dynamic` column (or an unhinted `JSON` path in `JsonWriteMode.Binary`) being truncated to 9 fractional digits. Such a value is now stored as the narrowest `Decimal32`/`Decimal64`/`Decimal128`/`Decimal256` that holds it, with the largest scale that width allows. Reading a `Decimal128`/`Decimal256` value as `decimal` (with `UseCustomDecimals=false` or through `GetDecimal`) no longer overflows when the value fits `decimal` but is stored with a scale above 28 or more than 29 digits (issue #466).
* Fix DateTime64 HTTP parameter formatting to use invariant culture, preventing incorrect date values when applications run under cultures with non-Gregorian calendars. (#714)
* Fixed binary inserts into a non-`Nullable` `Enum8`/`Enum16` column sending a value the enum does not declare, which made text reads of the row fail. A `null`, or a number that is not a declared ordinal, now fails the insert with a `ClickHouseBulkCopySerializationException` (inner `ArgumentException`). This includes a `null` into an enum that declares the ordinal `0`, which was stored as that member before (issue #718).
* Native TCP client: fixed distributed queries (`clusterAllReplicas`, `remote`, a `Distributed` table) failing on ClickHouse 26.8 and later with "Sending a distributed query with unknown (zero) client version". The client reported version 0.0.0; it now reports the driver version, which `system.query_log` and `system.processes` also show.
* Fixed `Decimal` values read as `decimal` losing the column's scale: `7` in a `Decimal(18, 4)` column was returned as `7` instead of `7.0000`. This affected reads with `UseCustomDecimals=false` and `decimal` properties read through `QueryAsync<T>` with any setting. The `decimal` now keeps the column's scale wherever `decimal` can hold it (issue #654).
* Fixed binary inserts silently storing a different timestamp for `DateTime64(9)` values before 1677-09-21 or
  after 2262-04-11 UTC, and for `DateTime64(8)` values after 4892-10-07 UTC. These values now throw
  `ArgumentOutOfRangeException` ([#711](https://github.com/ClickHouse/clickhouse-cs/issues/711)).
* Fixed queries with SQL text larger than 128 KiB failing with `HTML Form Exception: Field value too long` when `UseFormDataParameters` is enabled (issue #700).
* Fixed a binary insert crashing the process with a stack overflow when a `Dynamic` column (or an unhinted `JSON` path in `JsonWriteMode.Binary`) gets a value of type exactly `System.Object`, also inside a collection. The insert now throws `ClickHouseBulkCopySerializationException`, the same as for other unsupported types ([#644](https://github.com/ClickHouse/clickhouse-cs/issues/644)).
* Fixed `Convert` conversions of `ClickHouseDecimal` ([#646](https://github.com/ClickHouse/clickhouse-cs/issues/646)).
  `InsertBinaryAsync` now stores the correct value in an `Int32` column, conversions to smaller
  integer types throw `OverflowException` instead of wrapping, and `Convert.ChangeType` to an
  unsupported type throws `InvalidCastException` instead of crashing the process.
* Fixed ADO.NET reading of date/time offsets and enum ordinals from wrapped columns. Schema metadata
  now includes the underlying column type's precision, scale, and size where available (#518).
* Fixed reading and inserting a column with a named `Tuple` element of type `JSON`, such as `Tuple(x JSON)`, or a `Nested` element of type `JSON(...)`, which threw `ArgumentException: Unknown type`. A named `Tuple` element in a query parameter type hint can now use a type alias, such as `{p:Tuple(x DOUBLE PRECISION)}` ([#543](https://github.com/ClickHouse/clickhouse-cs/issues/543)).
* Fixed `ClickHouseDecimal.NumberOfDigits` returning one digit too few for powers of ten and for some
  large values just above them ([#642](https://github.com/ClickHouse/clickhouse-cs/issues/642)).
  `Truncate()` and conversion to `BigInteger` now return `0` for values such as `0.1`, `0.01` and
  `0.100`. `Truncate(precision)` and division now determine the same number of digits for such
  values as for any other value.
* Fixed `ClickHouseDecimal` division throwing `ArgumentException` ("Scale cannot be <0") for some quotients with more
  integer digits than `MaxDivisionPrecision` when the divisor has more fractional digits than the dividend, for
  example `10^60 / 0.3` ([#650](https://github.com/ClickHouse/clickhouse-cs/issues/650)). The quotient now keeps its
  full integer part.
