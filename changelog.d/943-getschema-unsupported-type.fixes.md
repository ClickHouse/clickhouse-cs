* Fixed `ClickHouseConnection.GetSchema("Columns")` throwing `ArgumentException` ("Unknown type") when one
  column on the server has a type that the client does not support, for example `IntervalDay`. That column
  now has the type name from the server as its `ProviderType` and `Object` as its `DataType`.
