* Read `DateTime(P[, tz])` as `DateTime64(P[, tz])` and `Time(P)` as `Time64(P)` for P greater than 0, as the
  server does, in both clients. `InsertOptions.ColumnTypes` with `DateTime(P)` no longer writes the wrong row
  count, and `{name:DateTime(P)}` / `{name:Time(P)}` parameters keep their fractional seconds instead of
  whole-second values or an `Unknown type` error. `DateTime(0)` and `Time(0)` stay the whole-second types the
  server reads them as.
