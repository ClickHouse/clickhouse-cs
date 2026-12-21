* Fixed `ExecuteReader` misreading responses when a query contains a `FORMAT` clause. The reader now
  checks the server's `X-ClickHouse-Format` header and throws a clear error naming the actual format
  and pointing to `ExecuteRawResultAsync` instead of decoding a non-RowBinary body as RowBinary
  headers; a zero-column header can no longer produce an endless stream of empty rows (#736).
