* Fixed server errors that come after the server has started to write the response:
  - With compression on, the `ClickHouseServerException` now has the server's error code and message, not a number and rows from the result (#752).
  - A query that fails after a progress header (`send_progress_in_http_headers`) now throws; before, `ExecuteNonQueryAsync` and `InsertBinaryAsync` returned as if the statement succeeded (#333, #705).
  - `ExecuteNonQueryAsync` now reads the response to its end, so a statement that fails after its first rows throws (#333).
  - `ClickHouseRawResult` now throws the `ClickHouseServerException` when the query fails after the start of the result, instead of an `HttpIOException` or a body with the server's exception block in it (#475).
