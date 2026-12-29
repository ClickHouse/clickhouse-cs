* Added `CredentialsProvider` to `ClickHouseClientSettings` (HTTP) and `ClickHouseTcpClientOptions` (TCP), for tokens
  that expire and passwords that rotate. The client reads the expiry of a JWT from its `exp` claim and calls the
  provider, an implementation of the new interface `IClickHouseCredentialsProvider`, for a new token up to 1 minute
  before the token expires. It also asks for new credentials after the server rejects the current ones
  (ClickHouse/clickhouse-java#3145).
* Added JWT authentication to the native TCP client: `ClickHouseTcpClientOptions.BearerToken` and the
  `BearerToken` connection string key.
