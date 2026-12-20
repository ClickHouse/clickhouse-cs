* `ClickHouseCommand.ExecuteReader` with `CommandBehavior.SingleRow` or `SchemaOnly` no longer
  appends a `LIMIT` clause to `INSERT` statements. For `INSERT ... FORMAT <name>` this previously
  changed the inline data (a trailing `;` was removed and a `LIMIT` row was stored) or made the
  server reject the insert (#868).
