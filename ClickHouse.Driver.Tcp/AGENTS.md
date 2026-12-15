# Native TCP client (ClickHouse.Driver.Tcp)

These rules add to the root [`AGENTS.md`](../AGENTS.md). They apply to `ClickHouse.Driver.Tcp/` and
`ClickHouse.Driver.Tcp.Tests/`.

## Project Context
- **Primary API**: `ClickHouseTcpClient`. It speaks the ClickHouse native protocol, and data moves as
  columnar Native-format blocks, not as RowBinary rows.
- **Experimental**: the entry points (client, data source, session, operations interfaces, and the
  dependency-injection extensions) carry `[Experimental("CHTCP0001")]`. A new entry point of that
  kind carries it too. The test, benchmark and examples projects suppress the warning.
- **Targets**: `net8.0`, `net9.0`, `net10.0`. There is no `net6.0` build.
- **Standalone**: this project references `ClickHouse.Driver.Common` only, never `ClickHouse.Driver`.
  `ClickHouse.Driver` packs this assembly into its NuGet package.
- **Reference sources**: the ClickHouse server source is the authority for wire behavior.
  [clickhouse-go](https://github.com/ClickHouse/clickhouse-go) already implements the native
  protocol and is a useful second reference.

### Structure
```
ClickHouse.Driver.Tcp/
├── Client/               # ClickHouseTcpClient, options, data source, sessions, connection pool
├── Protocol/             # Connection, handshake, packets, ReadBuffer, binary reader/writer
├── Format/               # Native-format blocks: BlockReader, BlockWriter
├── Types/                # Column types; Types/Codecs/ has one codec per ClickHouse type
├── Poco/                 # POCO read/write mapping
├── Parameters/           # Query parameter type inference and formatting
├── Compression/          # Compressed frames (the codecs are in ClickHouse.Driver.Common)
├── Diagnostic/, Logging/ # OpenTelemetry and ILogger integration
├── DependencyInjection/  # IServiceCollection extensions
├── Exceptions/, Numerics/
└── PublicAPI/            # Public API files, checked by an analyzer
```

---

## Development Guidelines

### Configuration & Parameters
- **Client configuration**: `ClickHouseTcpClientOptions`, or a connection string through
  `ClickHouseTcpConnectionStringBuilder`.
- **Per-call options**: `ClickHouseTcpQueryOptions` and `ClickHouseTcpInsertOptions`.
- **Parameters**: `ClickHouseTcpParameterCollection`, passed in `ClickHouseTcpQueryOptions.Parameters`.
  Only ClickHouse-native `{name:Type}` placeholders are supported. The client does not rewrite
  ADO.NET-style `@name` placeholders.

### Protocol versions
- Every version-conditional read or write asks `NegotiatedProtocol.Supports(ProtocolFeature.X)`
  (`Protocol/`). Do not compare against an inline revision number. `ProtocolFeature` mirrors the
  server's `DBMS_MIN_REVISION_WITH_*` constants; add a member there for a new version-gated field.

### Types
When you add or change a type, consider every path that touches it:
- the codec's read (`ReadColumnAsync`) and write (`WriteColumn`), including the dense write path
  that re-sends a column read from the server;
- `Nullable(T)`: its null map and the codec's `NullPlaceholder`;
- POCO mapping in `Poco/`;
- parameter formatting in `Parameters/TcpParameterFormatter.cs`. It duplicates the HTTP client's
  `HttpParameterFormatter`, because the two assemblies cannot share a type tree. Keep the shared
  cases aligned.

### Performance
This library is highly performance-sensitive. Minimize allocations and copies, most of all on the
hot paths: wire reading and writing (`Protocol/`, `Format/`) and column (de)serialization (`Types/`).
Prefer pooled buffers, `Span`/`Memory`, and zero-copy access. Do not bulk-copy an array where a
better data structure avoids it.

The read path uses a linear `ReadBuffer` (`Protocol/ReadBuffer.cs`, which documents its design). A
ring buffer was considered and rejected: this access pattern rarely pays the compaction cost that a
ring buffer removes, and a ring buffer adds a scratch copy on every read that crosses the end, split
reads from the socket, and more edge cases.

### Public API surface
- **Default new types to `internal`**, especially wire plumbing (buffers, readers/writers,
  packet/block encoders, connection internals). Make something `public` only when it is part of the
  user-facing contract: the client, options, exceptions, and the CLR value types users receive (such
  as `Int256`/`UInt256`). It is much easier to widen accessibility later than to take back a public
  API.
- The test project sees internals through `InternalsVisibleTo` in `AssemblyInfo.cs`. The assembly is
  strong-named, so the declaration carries the full public key.
- `Microsoft.CodeAnalysis.PublicApiAnalyzers` checks the surface. Add each new public symbol to
  `PublicAPI/PublicAPI.Unshipped.txt`. `.editorconfig` makes RS0016, RS0017, RS0024 and RS0048
  errors, but `--property WarningLevel=0` hides them. To check the surface, build without it:

  ```bash
  dotnet build ClickHouse.Driver.Tcp --framework net9.0 2>&1 | grep -E '(error|warning) RS[0-9]+'
  ```

- The analyzer reads exactly one `PublicAPI.Shipped.txt` + `PublicAPI.Unshipped.txt` pair. Do not add
  a second pair (for example a per-framework folder): the checks then stop without an error.

---

## Testing

### Running tests

```bash
dotnet test ClickHouse.Driver.Tcp.Tests --framework net9.0 --property WarningLevel=0
```

Tests outside the `Integration` namespace need no server. `Integration/TcpServerFixture.cs` finds a
server for the integration tests, in this order:

1. `CLICKHOUSE_TCP_CONNECTION`: a whole native connection string (TLS options included).
2. `CLICKHOUSE_TCP_HOST`, with `CLICKHOUSE_TCP_PORT` (default 9000), `CLICKHOUSE_TCP_USER` (default
   `default`) and `CLICKHOUSE_TCP_PASSWORD` (default `clickhouse`). A local server usually has an
   empty password:

   ```bash
   CLICKHOUSE_TCP_HOST=localhost CLICKHOUSE_TCP_PASSWORD="" dotnet test ClickHouse.Driver.Tcp.Tests --framework net9.0 --property WarningLevel=0
   ```

3. A Testcontainers container, which needs Docker. `CLICKHOUSE_VERSION` selects the image tag.

`CLICKHOUSE_VERSION` is also the version the version gates use (`Utilities/TcpServerFeatures.cs`).
The suite asks the server for its version only when the variable does not hold a version number.
Do not set it to a version other than that of the server you point the suite at.

The `PostQuantumTls` tests use a local `openssl s_server`. The tests that start a server skip on an
OS other than Linux, on a runtime OpenSSL with no TLS 1.3 (1.0 and 1.1.0), and when there is no
`openssl` command. A table in `Utilities/OpenSslTestServer.cs` says whether the client offers
`X25519MLKEM768`, by the version of the runtime OpenSSL (3.5 and later: yes; 1.1.1 to 3.4: no). One
test reads the offer from the ClientHello and fails when it does not agree with the table: update
the table then (or check the `Groups` line or crypto policy of the machine). A number that the table
has no row for fails every test that reads the table: add a row for it, or, for a number that does
not have the form of an OpenSSL 1.1.1 or 3.0 (and later) release, change the check of the form. On a
runtime that the table marks "no", the hybrid cases check that the client does not connect to a
server that accepts only `X25519MLKEM768`, and that it gets X25519 from a server that also accepts
classical groups. The hybrid cases skip when the `openssl` command is older than 3.5. The options of
the client come from `ClickHouseTcpConnectionStringBuilder.ToOptions()`. Each case runs with
`TlsCaCertificatePath`, and with no CA option (the trust of the machine, as on ClickHouse Cloud) and
a `ConfigureTls` callback that trusts only the certificate of the test server (it checks first that
the client set no certificate validation callback), and with `TlsAllowInvalidCertificates`. Two
cases check that `TlsCaCertificatePath` also refuses a server: one with a CA file of another
authority with the same subject and names, and one with a server name that the certificate does not
have. A `ConfigureTls` callback that allows only TLS 1.3 must reach a TLS 1.3 server and be refused
by a TLS 1.2 server. The tests that read the handshake trace of `openssl s_server -trace` skip when
the command has no trace. One test checks the reader of that trace: `openssl s_client` connects with
known group lists, and the test expects each ClientHello exactly. Another test reads an excerpt of
an OpenSSL 3.0 trace with a group that the command does not know (`UNKNOWN (4588)`). One case uses
the client with no TLS option: it must refuse the certificate of the test server after the key
exchange, which the trace shows. Another case runs it against a TLS 1.2 server, where it must refuse
the certificate too where a client of the runtime connects (see below). Servers that accept only one
other group that the default offers of OpenSSL 3.0 and 3.5 share (X448, P-384, P-521, ffdhe2048,
ffdhe3072), or only TLS 1.2 with one classical group, check that the client connects to them. The
test server reads an empty OpenSSL configuration file (`OPENSSL_CONF`), so the TLS policy of the
machine applies only to the client: a policy that removes `X25519MLKEM768` or `X25519`, or the key
share of either, fails the cases that need them. The cases whose server accepts only `P-256` or one
other classical group, or only TLS 1.2, expect what a client of the runtime with the default TLS
options does on the machine (`OpenSslTestServer.RuntimeConnectsAsync`): where it does not connect
(for example with `MinProtocol = TLSv1.3`, or a `Groups` line without the group), the client must
fail in the handshake too, and a CI lane that sets `CLICKHOUSE_TEST_REQUIRE_PQ_TLS` fails there.
After a failed handshake, the same client connects again and must fail in the same way. The fixture
runs with the host `127.0.0.1` and with `localhost`; the tests of the table and of the trace reader
are in `PostQuantumTlsTableAndTraceTests` and run once. With `CLICKHOUSE_TEST_REQUIRE_PQ_TLS=true`,
these tests fail instead of a skip, and so do the hybrid cases on a runtime that the table marks
"no". With `classical`, only the cases whose server needs an ML-KEM group that the `openssl` command
cannot set skip; `reusable-tcp.yml` sets it on its OpenSSL 3.0 runner. That lane checks the "no" row
of the table, so with `classical` the tests that read the table also fail on a runtime that the
table marks "yes". `tests-cloud-tcp.yml` and the `post-quantum-tls-tcp` job of `tests-tcp.yml` set
it to `true`.

### ClickHouse Cloud
- `CLICKHOUSE_TEST_ENVIRONMENT=cloud` marks a Cloud run (`TcpServerFixture.IsCloud`). Without it,
  `SkipIfCloudLocksASetting` does nothing.
- The Cloud workflow runs only fixtures marked `[Category("Cloud")]`. The standard matrix runs them
  too. The category is for behavior that a Cloud service changes (a load balancer, several
  replicas, TLS, locked settings), not for coverage. Mark a new fixture with it if it tests such
  behavior.
- The Cloud workflow also runs the `PostQuantumTls` tests (`Client/PostQuantumTlsTests.cs`). They use
  a local `openssl s_server`, not the suite's server.
- Read the summary of `TcpServerFixture` before you write a test that runs on Cloud. `Memory` tables
  are local to one replica, so some test shapes read an empty table there.
- Cloud refuses some query settings. Call `TcpServerFixture.SkipIfCloudLocksASetting` for a test that
  sets them. The refusal also ends the connection, so the tests after it fail with
  `ObjectDisposedException`. Look at the first failure.

### Suite conventions
- **Table names**: give each test its own name with a `Guid` suffix, as the fixtures'
  `UniqueTableName()` helpers do (`$"tcp_insert_test_{Guid.NewGuid():N}"`), and drop it in a
  `finally`.
- **Server version gating**: `[RequiresServerFeature(TcpFeature.X)]`. `TcpFeature` mirrors the HTTP
  client's `ClickHouse.Driver.ADO.Feature`; keep the shared versions aligned.
- **`system.query_log`**: `Utilities/QueryLog.cs` (`QueryLog.ScalarAsync`). In the lookup SQL, write
  `QueryLog.Table` in place of `system.query_log`. Each replica keeps its own log, so on a server
  with a cluster (Cloud and the fixture's container) it reads every replica.

### Codec test layering

Per-type coverage is split between two layers. A test in the wrong layer passes while it proves
nothing the other layer did not already prove.

**`InsertRoundTripCase` owns per-type values.** Adding a type means adding cases to
`InsertRoundTripCase.Cases()`: each creates a one-column table, inserts the column, selects it back,
and compares. That exercises the real `WriteColumn` → server → `ReadColumnAsync` path, so it
subsumes any unit test that writes an ergonomic column and reads it back.

Add a bare `T` case *and* a `Nullable(T)` case, with nulls between present values, for every type
that `Nullable` accepts. `Nullable` has its own write path (the null map plus a per-type placeholder)
that the bare type never exercises. If the type needs an enabling setting or a non-default
placeholder, the `Nullable` case is where that gets proven.

**A codec unit test should only assert what no server round-trip can reach:**

- exact wire bytes: encodings, offsets, discriminators, dictionary key widths, state prefixes;
- error paths: type-resolution `FormatException`/`NotSupportedException`, and exceptions thrown by a
  direct `WriteColumn` call;
- API surface: `CanWrite` (especially rejections), `ElementType`, `WritableElementTypes`,
  `NullPlaceholderAs`, `TypeName`, field/label metadata;
- `internal` column shapes no integration case constructs;
- zero-row columns, bounds behavior past `RowCount`, and `Dispose`/pooling;
- anything the server normalizes away, so a round-trip could not observe it (duplicate map keys,
  client-side dictionary construction, which precision or key width the client chose).

Two subtleties decide whether an accessor needs unit coverage:

- **`.Values` sometimes needs it, sometimes not.** It depends on whether `GetValue` delegates to it.
  For `ArrayColumn<T>`, `GetValue(row) => Values[row]`, so the per-row comparison in integration
  already covers it. For the `Nullable`, `LowCardinality`, `Map`, `Nested`, and `Tuple` columns,
  `GetValue` reads its own state directly, and `Values` is a separate pooled cache that integration
  never touches. Cover those.
- **Dense write paths are covered by integration.**
  `InsertAsync_DenseReadbackReinserted_RoundTripsThroughSelect` re-inserts the dense read-back of
  every case, so a unit test for "the dense column writes without rebuilding" is redundant unless it
  builds a shape the server cannot produce.

`VariantColumnCodecTests` is the reference: no `RoundTripAsync` calls at all, wire bytes and error
paths only.

### Slices: always test a non-zero `start`

An insert larger than `maxRowsPerBlock` (default `ClickHouseTcpConnection.DefaultMaxRowsPerBlock`)
goes out as several blocks, so the codec writes a slice. A slice at `start = 0` does not exercise
the slice logic: every child run starts at offset 0, so a codec that ignores `start` still passes.
Only a non-zero `start` shows that the codec rebases its child offsets, run starts and element
ranges.

- **Ergonomic write path**: `InsertSlicingIntegrationTests` inserts every `InsertRoundTripCase` one
  row per block, so a new case gets this coverage.
- **Dense write path**: it computes the slice differently, and no matrix test slices it. A codec with
  its own dense path needs an integration test that inserts with `maxRowsPerBlock` less than the
  row count and reads back every row. Follow
  `InsertAsync_DenseVariantColumnSplitAcrossBlocks_RoundTripsEveryRow`. Add an `id` column to pin the
  read-back order; the `Memory` engine does not guarantee it across blocks.
- **Codec unit test**: for each write path, write a slice with `start > 0` and assert the exact bytes.
  Put the slice after earlier values of the same type, so the expected child offset is not 0. Follow
  `VariantColumnCodecTests.WriteColumn_DenseColumnSliceAfterEarlierValues_StartsEachRunAtItsSliceOffset`.

---

## Documentation

User-facing behavior of this client is documented in `docs/tcp.mdx`. The TCP examples are in
`examples/Tcp/`.
