v1.7.0
---

**New Features:**
* Added the `JsonNullPathMode` setting (connection string key `JsonNullPathMode`). With `Omit`, a typed
  `JSON` path whose value is null is left out of the returned `JsonObject`, as before 1.4.0, so
  `JSON(sub.a Nullable(Int64))` holding a null reads as `{}` instead of `{"sub":{"a":null}}`. The
  default, `Include`, keeps the current behavior. ([#800](https://github.com/ClickHouse/clickhouse-cs/pull/800))
