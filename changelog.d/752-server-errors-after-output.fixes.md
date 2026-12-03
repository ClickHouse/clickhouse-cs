* Fixed errors that the server reports after it has started the response: the `ClickHouseServerException`
  now has the server's code and message (#752), and `ExecuteNonQueryAsync`, `InsertBinaryAsync` and
  `ClickHouseRawResult` now throw it (#333, #705, #475). `ExecuteNonQueryAsync` now reads the whole response,
  and `ClickHouseRawResult` finds the error in a transport-compressed body only through
  `ReadDecompressedStreamAsync`.
