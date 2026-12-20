* Fixed reading a `NaN`, `Inf` or `-Inf` in a `JSON` float path with `JsonReadMode.Binary`: the returned
  `JsonObject` now serializes, so `ToJsonString()`, `JsonSerializer.Serialize` and re-inserting the row
  with `InsertBinaryAsync` no longer throw. The non-finite value is read as the named literal `"NaN"`,
  `"Infinity"` or `"-Infinity"`, which the server reads back into `Float64`. Affects `Float64`,
  `Float32`, `Nullable(Float64)`, `Variant(Float64, String)`, the elements of `Array(Float64)` and
  `Map(String, Float64)` paths, and dynamic paths; normal float values and `JsonReadMode.String` are
  unchanged. (#839)
