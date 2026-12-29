using System;
using System.Data;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Tests.Utilities;
using ClickHouse.Driver.Utility;
using Dapper;
using NSubstitute;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.ADO;

[Category("Cloud")]
public class ConnectionTests : AbstractConnectionTestFixture
{
    [Test]
    public async Task ShouldCreateConnectionWithProvidedHttpClient()
    {
        using var httpClientHandler = new HttpClientHandler() { AutomaticDecompression = DecompressionMethods.GZip | DecompressionMethods.Deflate };
        using var httpClient = new HttpClient(httpClientHandler);
        using var conn = new ClickHouseConnection(TestUtilities.GetConnectionStringBuilder().ToString(), httpClient);
        await conn.OpenAsync();
        Assert.That(conn.State, Is.EqualTo(ConnectionState.Open));
    }

    /// <summary>
    /// The driver decodes gzip, deflate and br itself, from the response's <c>Content-Encoding</c>, so a
    /// caller-supplied <see cref="HttpClient"/> with no <c>AutomaticDecompression</c> is fine — which also
    /// means these three are decoded by the driver here rather than by .NET, since a plain handler neither
    /// advertises nor strips them. Against a real server, so the payload is whatever ClickHouse actually
    /// emits: notably its <c>deflate</c> is zlib-wrapped (RFC 1950), which a bare <c>DeflateStream</c>
    /// cannot read.
    /// </summary>
    [TestCase("gzip")]
    [TestCase("deflate")]
    [TestCase("br")]
    public async Task ExecuteReaderAsync_WithAnHttpClientThatCannotDecodeTheCodec_DecodesItInTheDriver(string acceptEncoding)
    {
        using var httpClient = new HttpClient(); // No decompression handler
        using var conn = new ClickHouseConnection(TestUtilities.GetConnectionStringBuilder().ToString(), httpClient);
        await conn.OpenAsync();

        using var command = conn.CreateCommand();
        command.CommandText = "SELECT count() FROM numbers(100)";
        command.AcceptEncoding = acceptEncoding;

        var count = await command.ExecuteScalarAsync(CancellationToken.None);

        Assert.That(Convert.ToInt64(count, CultureInfo.InvariantCulture), Is.EqualTo(100));
    }

    /// <summary>
    /// A codec the driver cannot decode must fail loudly, naming it, rather than parsing compressed bytes
    /// as the result format. The <see cref="HttpClient"/> is incidental here — nothing decodes
    /// <c>snappy</c> either way. Thrown when executing, not on <c>OpenAsync</c>, which no longer makes
    /// requests.
    /// <para>
    /// This asserted <c>zstd</c> until the driver gained a zstd decoder; <c>snappy</c> is the codec
    /// ClickHouse names in its preference scan that the driver still cannot read.
    /// </para>
    /// </summary>
    [Test]
    public async Task ExecuteReaderAsync_WithACodecTheDriverCannotDecode_ThrowsNamingTheCodec()
    {
        using var httpClient = new HttpClient();
        using var conn = new ClickHouseConnection(TestUtilities.GetConnectionStringBuilder().ToString(), httpClient);
        await conn.OpenAsync();

        using var command = conn.CreateCommand();
        command.CommandText = "SELECT number FROM numbers(100)";
        command.AcceptEncoding = "snappy";

        // Two loud failures are possible and which one happens is the server's choice, not the
        // driver's: the driver refusing to decode the body (NotSupportedException naming the codec), or
        // the server refusing to produce it — 26.5.1.882 answers 501 Not Implemented for snappy, since
        // it recognizes the token in its preference scan but has no snappy writer. Accept either rather
        // than pinning one server build. What must not happen is a silent success, which is what this
        // guarded before: the compressed bytes being parsed as the result format.
        var ex = Assert.CatchAsync(() => command.ExecuteScalarAsync(CancellationToken.None));

        Assert.That(ex, Is.InstanceOf<NotSupportedException>().Or.InstanceOf<ClickHouseServerException>());
        if (ex is NotSupportedException)
            Assert.That(ex.Message, Does.Contain("snappy"), "the driver's own error must name the codec");
    }

    /// <summary>
    /// The other half of the same story, now that zstd is decodable: the codec the framework cannot
    /// decode at all still reads correctly through a plain <see cref="HttpClient"/>, because the driver
    /// decodes it itself.
    /// </summary>
    [Test]
    public async Task ExecuteScalarAsync_WithZstdOverAPlainHttpClient_DecodesItInTheDriver()
    {
        using var httpClient = new HttpClient();
        using var conn = new ClickHouseConnection(TestUtilities.GetConnectionStringBuilder().ToString(), httpClient);
        await conn.OpenAsync();

        using var command = conn.CreateCommand();
        command.CommandText = "SELECT count() FROM numbers(100)";
        command.AcceptEncoding = "zstd";

        var count = await command.ExecuteScalarAsync(CancellationToken.None);

        Assert.That(Convert.ToInt64(count, CultureInfo.InvariantCulture), Is.EqualTo(100));
    }

    [Test]
    public async Task ShouldCreateConnectionWithSkipServerCertificateValidation()
    {
        var connectionString = TestUtilities.GetConnectionStringBuilder().ToString();
        using var conn = new ClickHouseConnection(connectionString, skipServerCertificateValidation: true);
        await conn.OpenAsync();

        Assert.That(conn.State, Is.EqualTo(ConnectionState.Open));
        Assert.That(conn.SkipServerCertificateValidation, Is.True);
    }

    [Test]
    public async Task ShouldBeAbleToSetConnectionStringAfterCreation() // Necessary to support this for some scenarios involving ClickHouseConnectionFactory
    {
        var conn = new ClickHouseConnection();
        conn.ConnectionString = TestUtilities.GetConnectionStringBuilder().ToString();
        await conn.OpenAsync();

        Assert.That(conn.State, Is.EqualTo(ConnectionState.Open));
    }

    [Test]
    public async Task ShouldNotBeAbleToSetConnectionStringWhileOpen()
    {
        using var conn = new ClickHouseConnection(TestUtilities.GetConnectionStringBuilder().ToString());
        await conn.OpenAsync();

        Assert.That(conn.State, Is.EqualTo(ConnectionState.Open));
        Assert.Throws<InvalidOperationException>(() => conn.ConnectionString = "Host=otherhost");
    }

    [Test]
    public void ShouldParseCustomParameter()
    {
        using var conn = new ClickHouseConnection("set_my_parameter=aaa");
        Assert.That(conn.CustomSettings["my_parameter"], Is.EqualTo("aaa"));
    }

    [Test]
    public void ShouldEmitCustomParameter()
    {
        using var conn = new ClickHouseConnection();
        conn.CustomSettings.Add("my_parameter", "aaa");
        Assert.That(conn.ConnectionString, Contains.Substring("set_my_parameter=aaa"));
    }

    [Test]
    public void ShouldConnectToServer()
    {
        using var conn = TestUtilities.GetTestClickHouseConnection();
        Assert.That(conn.State, Is.EqualTo(ConnectionState.Open));
        conn.Close();
        Assert.That(conn.State, Is.EqualTo(ConnectionState.Closed));
    }

    [Test]
    public async Task TimeoutShouldCancelConnection()
    {
        var builder = TestUtilities.GetConnectionStringBuilder();
        builder.UseSession = false;
        builder.Compression = true;
        builder.Timeout = TimeSpan.FromMilliseconds(5);
        var conn = new ClickHouseConnection(builder.ToString());
        try
        {
            var task = conn.ExecuteScalarAsync("SELECT sleep(1)");
            _ = await task;
            Assert.Fail("The task should have been cancelled before completion");
        }
        catch (TaskCanceledException)
        {
            /* Expected: task cancelled */
        }
    }

    [Test]
    public async Task ShouldAutoGenerateQueryIdWhenNull()
    {
        var command = connection.CreateCommand();
        command.CommandText = "SELECT 1";
        ClassicAssert.IsNull(command.QueryId);
        await command.ExecuteScalarAsync();
        ClassicAssert.IsFalse(string.IsNullOrWhiteSpace(command.QueryId));
        Assert.That(Guid.TryParse(command.QueryId, out _), Is.True, "Auto-generated QueryId should be a valid GUID");
    }

    [Test]
    public async Task ShouldAutoGenerateQueryIdWhenEmpty()
    {
        var command = connection.CreateCommand();
        command.CommandText = "SELECT 1";
        command.QueryId = string.Empty;
        await command.ExecuteScalarAsync();
        ClassicAssert.IsFalse(string.IsNullOrWhiteSpace(command.QueryId));
        Assert.That(Guid.TryParse(command.QueryId, out _), Is.True, "Auto-generated QueryId should be a valid GUID");
    }

    [Test]
    public async Task ShouldGenerateUniqueQueryIdsForDifferentCommands()
    {
        var command1 = connection.CreateCommand();
        command1.CommandText = "SELECT 1";
        await command1.ExecuteScalarAsync();

        var command2 = connection.CreateCommand();
        command2.CommandText = "SELECT 2";
        await command2.ExecuteScalarAsync();

        Assert.That(command1.QueryId, Is.Not.EqualTo(command2.QueryId), "Different commands should have different auto-generated QueryIds");
    }

    [Test]
    public async Task ClientShouldSetQueryId()
    {
        string queryId = "MyQueryId123456";
        var command = connection.CreateCommand();
        command.CommandText = "SELECT query_id()";
        command.QueryId = queryId;
        string returnedQueryId = (string)await command.ExecuteScalarAsync();
        Assert.That(command.QueryId, Is.EqualTo(queryId));
        Assert.That(returnedQueryId, Is.EqualTo(queryId));
    }

    [Test]
    public async Task ClientShouldSetUserAgent()
    {
        var headers = new HttpRequestMessage().Headers;
        client.AddDefaultHttpHeaders(headers);
        // Build assembly version defaults to 1.0.0
        Assert.That(headers.UserAgent.ToString().Contains("ClickHouse.Driver/1.0.0"), Is.True);
    }

    [Test]
    public async Task Request_WithoutBearerToken_ShouldUseBasicAuth()
    {
        var fakeResponse = new HttpResponseMessage(HttpStatusCode.OK)
        {
            Content = new StringContent("25.10\tUTC")
        };
        var trackingHandler = new TrackingHandler(fakeResponse);
        using var httpClient = new HttpClient(trackingHandler);

        var settings = new ClickHouseClientSettings
        {
            Host = "localhost",
            Username = "testuser",
            Password = "testpass",
            HttpClient = httpClient
        };
        using var conn = new ClickHouseConnection(settings);
        await conn.OpenAsync();
        await conn.ExecuteStatementAsync("SELECT version() FORMAT TSV");

        Assert.That(trackingHandler.Requests, Has.Count.GreaterThan(0));
        var request = trackingHandler.Requests[0];
        Assert.That(request.Headers.Authorization, Is.Not.Null);
        Assert.That(request.Headers.Authorization.Scheme, Is.EqualTo("Basic"));
        var expectedCredentials = Convert.ToBase64String(Encoding.UTF8.GetBytes("testuser:testpass"));
        Assert.That(request.Headers.Authorization.Parameter, Is.EqualTo(expectedCredentials));
    }

    [Test]
    public async Task Request_WithBearerToken_ShouldUseBearerAuth()
    {
        var fakeResponse = new HttpResponseMessage(HttpStatusCode.OK)
        {
            Content = new StringContent("25.10\tUTC")
        };
        var trackingHandler = new TrackingHandler(fakeResponse);
        using var httpClient = new HttpClient(trackingHandler);

        var settings = new ClickHouseClientSettings
        {
            Host = "localhost",
            Username = "testuser",
            Password = "testpass",
            BearerToken = "my-jwt-token-here",
            HttpClient = httpClient
        };
        using var conn = new ClickHouseConnection(settings);
        await conn.OpenAsync();
        await conn.ExecuteStatementAsync("SELECT version() FORMAT TSV");

        Assert.That(trackingHandler.Requests, Has.Count.GreaterThan(0));
        var request = trackingHandler.Requests[0];
        Assert.That(request.Headers.Authorization, Is.Not.Null);
        Assert.That(request.Headers.Authorization.Scheme, Is.EqualTo("Bearer"));
        Assert.That(request.Headers.Authorization.Parameter, Is.EqualTo("my-jwt-token-here"));
    }

    [Test]
    public async Task Command_WithBearerTokenOverride_ShouldUseCommandToken()
    {
        var fakeResponse = new HttpResponseMessage(HttpStatusCode.OK)
        {
            Content = new StringContent("25.10\tUTC")
        };
        var trackingHandler = new TrackingHandler(fakeResponse);
        using var httpClient = new HttpClient(trackingHandler);

        var settings = new ClickHouseClientSettings
        {
            Host = "localhost",
            BearerToken = "connection-level-token",
            HttpClient = httpClient
        };
        using var conn = new ClickHouseConnection(settings);
        await conn.OpenAsync();

        // Execute a command with a different bearer token
        var command = conn.CreateCommand();
        command.CommandText = "SELECT version() FORMAT TSV";
        command.BearerToken = "command-level-token";
        await command.ExecuteNonQueryAsync();

        Assert.That(trackingHandler.RequestCount, Is.GreaterThan(0));
        var request = trackingHandler.Requests[0];
        Assert.That(request.Headers.Authorization, Is.Not.Null);
        Assert.That(request.Headers.Authorization.Scheme, Is.EqualTo("Bearer"));
        Assert.That(request.Headers.Authorization.Parameter, Is.EqualTo("command-level-token"));
    }

    [Test]
    public async Task ConnectionString_WithBearerTokenFromSettings_ShouldKeepTokenWhenReapplied()
    {
        var settings = new ClickHouseClientSettings
        {
            Host = "localhost",
            Username = "testuser",
            Password = "testpass",
            BearerToken = "settings-level-token",
        };
        string connectionString;
        using (var original = new ClickHouseConnection(settings))
        {
            connectionString = original.ConnectionString;
        }

        var trackingHandler = new TrackingHandler(_ => new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("1") });
        using var httpClient = new HttpClient(trackingHandler);
        using var reapplied = new ClickHouseConnection(connectionString, httpClient);
        await reapplied.ExecuteStatementAsync("SELECT 1");

        var authorization = trackingHandler.Requests.Single().Headers.Authorization;
        Assert.That(authorization?.Scheme, Is.EqualTo("Bearer"));
        Assert.That(authorization?.Parameter, Is.EqualTo("settings-level-token"));
    }

    [Test]
    [Explicit("This test takes 3s, and can be flaky on loaded server")]
    public async Task ReplaceRunningQuerySettingShouldReplace()
    {
        connection.CustomSettings.Add("replace_running_query", 1);
        string queryId = "MyQueryId123456";

        var command1 = connection.CreateCommand();
        var command2 = connection.CreateCommand();

        command1.CommandText = "SELECT sleep(3) FROM system.numbers LIMIT 100";
        command2.CommandText = "SELECT 1";

        command1.QueryId = queryId;
        command2.QueryId = queryId;

        var asyncResult1 = command1.ExecuteScalarAsync();
        var asyncResult2 = command2.ExecuteScalarAsync();

        try
        {
            await asyncResult1;
            Assert.Fail("Query was not cancelled as expected");
        }
        catch (ClickHouseServerException ex) when (ex.ErrorCode == 394)
        {
            // Expected exception as next query replaced this one
        }
        await asyncResult2;
    }

    [Test]
    [Ignore("TODO")]
    public void ShouldFetchSchema()
    {
        var schema = connection.GetSchema();
        ClassicAssert.NotNull(schema);
    }

    [Test]
    [Ignore("TODO")]
    public void ShouldFetchSchemaTables()
    {
        var schema = connection.GetSchema("Tables");
        ClassicAssert.NotNull(schema);
    }

    [Test]
    public void ShouldFetchSchemaDatabaseColumns()
    {
        var schema = connection.GetSchema("Columns", ["system"]);
        ClassicAssert.NotNull(schema);
        Assert.That(new[] { "Database", "Table", "DataType", "ProviderType" }, Is.SubsetOf(GetColumnNames(schema)));
    }

    [Test]
    public void ShouldFetchSchemaTableColumns()
    {
        var schema = connection.GetSchema("Columns", ["system", "functions"]);
        ClassicAssert.NotNull(schema);
        Assert.That(new[] { "Database", "Table", "DataType", "ProviderType" }, Is.SubsetOf(GetColumnNames(schema)));
    }

    private static readonly TestCaseData[] UnsupportedColumnRestrictions =
    [
        new TestCaseData((object)new[] { "system", "functions", "name" }),
        new TestCaseData((object)new[] { "system", "functions", string.Empty }),
        new TestCaseData((object)new[] { null, null, "name" }),
        new TestCaseData((object)new[] { "system", "functions", null, "name" }),
    ];

    [Test]
    [TestCaseSource(nameof(UnsupportedColumnRestrictions))]
    public void GetSchema_ColumnsWithRestrictionBeyondDatabaseAndTable_ThrowsArgumentException(string[] restrictions)
    {
        var exception = Assert.Throws<ArgumentException>(() => connection.GetSchema("Columns", restrictions));
        Assert.That(exception.Message, Does.Contain("Columns").And.Contain("database, table"));
    }

    [Test]
    public void GetSchema_ColumnsWithEmptySupportedRestriction_FiltersOnTheEmptyValue()
    {
        var schema = connection.GetSchema("Columns", ["system", string.Empty]);
        Assert.That(schema.Rows, Is.Empty);
    }

    [Test]
    public void GetSchema_ColumnsWithUnspecifiedRestrictionsBeyondTable_AppliesSupportedRestrictions()
    {
        var schema = connection.GetSchema("Columns", ["system", "functions", null, null]);
        var rows = schema.Rows.Cast<DataRow>().ToList();
        Assert.That(rows, Is.Not.Empty);
        Assert.That(rows.Select(r => (string)r["Database"]), Is.All.EqualTo("system"));
        Assert.That(rows.Select(r => (string)r["Table"]), Is.All.EqualTo("functions"));
    }

    [Test]
    public void GetSchema_ColumnsWithTableRestrictionOnly_FiltersByTableAcrossAllDatabases()
    {
        // "columns" exists in system, information_schema and INFORMATION_SCHEMA, so an
        // unrestricted database matches several of them.
        var schema = connection.GetSchema("Columns", [null, "columns"]);
        var rows = schema.Rows.Cast<DataRow>().ToList();
        Assert.That(rows, Is.Not.Empty);
        Assert.That(rows.Select(r => (string)r["Table"]), Is.All.EqualTo("columns"));
        Assert.That(rows.Select(r => (string)r["Database"]).Distinct().Count(), Is.GreaterThan(1));
    }

    private static readonly TestCaseData[] EmptyColumnRestrictions =
    [
        new TestCaseData((object)null),
        new TestCaseData((object)new string[] { }),
        new TestCaseData((object)new string[] { null }),
        new TestCaseData((object)new string[] { null, null }),
    ];

    [Test]
    [TestCaseSource(nameof(EmptyColumnRestrictions))]
    public void GetSchema_ColumnsWithoutRestrictions_ReturnsColumnsFromMultipleTables(string[] restrictions)
    {
        var schema = connection.GetSchema("Columns", restrictions);
        var rows = schema.Rows.Cast<DataRow>().ToList();
        Assert.That(rows, Is.Not.Empty);
        Assert.That(rows.Select(r => (string)r["Table"]).Distinct().Count(), Is.GreaterThan(1));
    }

    [Test]
    public async Task GetSchema_ColumnsOfTableWithEmptyTupleColumn_DescribesThatColumn()
    {
        // Describing columns parses every type reported by system.columns, so a single Tuple()
        // column anywhere in the described scope has to be parseable.
        var targetTable = CreateTableName();
        await connection.ExecuteStatementAsync($"CREATE TABLE {targetTable} (t Tuple(), value Int32) ENGINE Memory");

        var schema = connection.GetSchema("Columns", [TestUtilities.TestDatabase, TestUtilities.BareTableName(targetTable)]);

        var rows = schema.Rows.Cast<DataRow>().ToList();
        Assert.That(rows.Select(r => (string)r["Name"]), Is.EquivalentTo(new[] { "t", "value" }));
        Assert.That(rows.Single(r => (string)r["Name"] == "t")["ProviderType"], Is.EqualTo("Tuple()"));
    }

    // The client has no Interval type.
    [Test]
    [TestCase("IntervalDay")]
    [TestCase("Array(IntervalDay)")]
    public async Task GetSchema_ColumnsOfTableWithUnsupportedType_DescribesAllColumns(string type)
    {
        var targetTable = CreateTableName();
        await connection.ExecuteStatementAsync($"CREATE TABLE {targetTable} (unsupported {type}, value Int32) ENGINE Memory");

        var schema = connection.GetSchema("Columns", [TestUtilities.TestDatabase, TestUtilities.BareTableName(targetTable)]);

        var columns = schema.Rows.Cast<DataRow>().Select(r => ((string)r["Name"], (string)r["ProviderType"], (string)r["DataType"]));
        Assert.That(columns, Is.EquivalentTo(new[] { ("unsupported", type, "Object"), ("value", "Int32", "Int32") }));
    }

    [Test]
    public void ChangeDatabaseShouldChangeDatabase()
    {
        // Using separate connection instance here to avoid conflicting with other tests
        using var conn = TestUtilities.GetTestClickHouseConnection();
        conn.ChangeDatabase("system");
        Assert.That(conn.Database, Is.EqualTo("system"));
        conn.ChangeDatabase("default");
        Assert.That(conn.Database, Is.EqualTo("default"));
    }

    [Test]
    [TestCase("https")]
    [TestCase("http")]
    public void ShouldSaveProtocolAtConnectionString(string protocol)
    {
        string protocolPart = $"Protocol={protocol}";
        string connString = new ClickHouseConnectionStringBuilder(protocolPart).ToString();
        using var conn = new ClickHouseConnection(connString);
        Assert.That(conn.ConnectionString, Contains.Substring(protocolPart));
    }

    [Test]
    public async Task ShouldPostDynamicallyGeneratedRawStream()
    {
        var targetTable = CreateTableName();

        await connection.ExecuteStatementAsync($"CREATE TABLE {targetTable} (value Int32) ENGINE Null");
        await connection.PostStreamAsync($"INSERT INTO {targetTable} FORMAT CSV", async (stream, ct) =>
        {

            foreach (var i in Enumerable.Range(1, 1000))
            {
                var line = $"{i}\n";
                var bytes = Encoding.UTF8.GetBytes(line);
                await stream.WriteAsync(bytes, 0, bytes.Length, ct);
            }
        }, false, CancellationToken.None);
    }

    [Test]
    public async Task ShouldUseQueryIdForRawStream()
    {
        var queryId = Guid.NewGuid().ToString();
        var httpResponseMessage = await connection.PostStreamAsync("SELECT version()", (_, _) => Task.CompletedTask, false, CancellationToken.None, queryId);
        var queryResult = new QueryResult(httpResponseMessage);
        Assert.That(queryResult.QueryId, Is.EqualTo(queryId));
    }

    [Test]
    public async Task PostStreamAsync_AfterChangeDatabase_RunsInSelectedDatabase([Values] bool useCallback, [Values] bool withQueryId)
    {
        // Start in another database and get a plain-text body, whatever the fixture's connection string sets.
        using var startClient = new ClickHouseClient(new ClickHouseClientSettings(client.Settings) { Database = "default", AcceptEncoding = null });
        using var conn = startClient.CreateConnection();
        conn.ChangeDatabase("system");
        const string sql = "SELECT currentDatabase() FORMAT TabSeparated";
        var queryId = withQueryId ? Guid.NewGuid().ToString() : null;

        using var response = useCallback
            ? await conn.PostStreamAsync(sql, (_, _) => Task.CompletedTask, false, CancellationToken.None, queryId)
            : await conn.PostStreamAsync(sql, new MemoryStream(), false, CancellationToken.None, queryId);

        Assert.That(await response.Content.ReadAsStringAsync(), Is.EqualTo("system\n"));
    }

    private static string[] GetColumnNames(DataTable table) => table.Columns.Cast<DataColumn>().Select(dc => dc.ColumnName).ToArray();

    [Test]
    public void Constructor_WithValidSettings_ShouldCreateConnection()
    {
        var settings = new ClickHouseClientSettings
        {
            Host = "localhost",
            Port = 8123,
            Protocol = "http",
            Database = "default",
            Username = "default",
            Password = ""
        };

        using var conn = new ClickHouseConnection(settings);

        Assert.That(conn, Is.Not.Null);
        Assert.That(conn.State, Is.EqualTo(ConnectionState.Closed));
    }

    [Test]
    public void Constructor_WithNullSettings_ShouldThrowArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>(() => new ClickHouseConnection((ClickHouseClientSettings)null));
    }

    [Test]
    public void Constructor_WithInvalidSettings_ShouldThrowInvalidOperationException()
    {
        var settings = new ClickHouseClientSettings
        {
            Host = "" // Invalid: empty host
        };

        Assert.Throws<InvalidOperationException>(() => new ClickHouseConnection(settings));
    }

    [Test]
    public void Constructor_WithSettings_ShouldApplyAllProperties()
    {
        var settings = new ClickHouseClientSettings
        {
            Host = "testhost",
            Port = 9000,
            Protocol = "https",
            Database = "testdb",
            Username = "testuser",
            Password = "testpass",
            Path = "/custom",
            UseCompression = false,
            UseCustomDecimals = false,
            Timeout = TimeSpan.FromMinutes(5)
        };

        using var conn = new ClickHouseConnection(settings);

        // Verify settings were applied by checking connection string
        var connString = conn.ConnectionString;
        Assert.Multiple(() =>
        {
            Assert.That(connString, Does.Contain("Host=testhost"));
            Assert.That(connString, Does.Contain("Port=9000"));
            Assert.That(connString, Does.Contain("Protocol=https"));
            Assert.That(connString, Does.Contain("Database=testdb"));
            Assert.That(connString, Does.Contain("Username=testuser"));
            Assert.That(connString, Does.Contain("Password=testpass"));
            Assert.That(connString, Does.Contain("Path=/custom"));
            Assert.That(connString, Does.Contain("Compression=False"));
            Assert.That(connString, Does.Contain("UseCustomDecimals=False"));
            Assert.That(connString, Does.Contain("Timeout=300"));
        });
    }

    [Test]
    public void Constructor_WithSettingsWithCustomSettings_ShouldApplyCustomSettings()
    {
        var settings = new ClickHouseClientSettings
        {
            Host = "localhost"
        };
        settings.CustomSettings["max_threads"] = 4;
        settings.CustomSettings["readonly"] = 1;

        using var conn = new ClickHouseConnection(settings);

        Assert.Multiple(() =>
        {
            Assert.That(conn.CustomSettings, Is.Not.Null);
            Assert.That(conn.CustomSettings.Count, Is.EqualTo(2));
            Assert.That(conn.CustomSettings["max_threads"], Is.EqualTo(4));
            Assert.That(conn.CustomSettings["readonly"], Is.EqualTo(1));
        });
    }

    [Test]
    public async Task Constructor_WithSettingsWithHttpClient_ShouldUseProvidedHttpClient()
    {
        // Use a tracking handler to verify our HttpClient is actually used
        var trackingHandler = new TrackingHandler(new HttpClientHandler
        {
            AutomaticDecompression = DecompressionMethods.GZip | DecompressionMethods.Deflate
        });
        using var httpClient = new HttpClient(trackingHandler);

        var builder = TestUtilities.GetConnectionStringBuilder();
        var settings = new ClickHouseClientSettings(builder)
        {
            HttpClient = httpClient,
        };

        using var conn = new ClickHouseConnection(settings);

        // Open connection and execute a query to use the provided HttpClient
        await conn.OpenAsync();
        await conn.ExecuteStatementAsync("SELECT version() FORMAT TSV");

        Assert.That(trackingHandler.RequestCount, Is.GreaterThan(0), "HttpClient should have been used");
        Assert.That(conn.State, Is.EqualTo(ConnectionState.Open));
    }

    [Test]
    public async Task Constructor_WithSettingsWithHttpClientFactory_ShouldUseProvidedFactory()
    {
        var factory = new TestHttpClientFactory();

        var builder = TestUtilities.GetConnectionStringBuilder();
        var settings = new ClickHouseClientSettings(builder)
        {
            HttpClientFactory = factory,
            HttpClientName = "test-client",
        };

        using var conn = new ClickHouseConnection(settings);

        // Verify factory not called yet
        Assert.That(factory.CreateClientCallCount, Is.EqualTo(0));

        // Open connection and execute a query to use the provided factory
        await conn.OpenAsync();
        await conn.ExecuteStatementAsync("SELECT version() FORMAT TSV");

        // Verify the provided factory was actually used
        Assert.Multiple(() =>
        {
            Assert.That(factory.CreateClientCallCount, Is.GreaterThan(0), "Provided HttpClientFactory was not used");
            Assert.That(factory.LastRequestedClientName, Is.EqualTo("test-client"));
            Assert.That(conn.State, Is.EqualTo(ConnectionState.Open));
        });
    }

    [Test]
    public void Constructor_WithSettingsWithBothHttpClientAndFactory_ShouldThrow()
    {
        using var httpClient = new HttpClient();
        var factory = new TestHttpClientFactory();

        var settings = new ClickHouseClientSettings
        {
            Host = "localhost",
            HttpClient = httpClient,
            HttpClientFactory = factory
        };

        Assert.Throws<InvalidOperationException>(() => new ClickHouseConnection(settings));
    }

    [Test]
    public async Task Constructor_WithSettings_ShouldConnectToServer()
    {
        var builder = TestUtilities.GetConnectionStringBuilder();
        var settings = builder.ToSettings();

        using var conn = new ClickHouseConnection(settings);
        await conn.OpenAsync();

        Assert.That(conn.State, Is.EqualTo(ConnectionState.Open));
    }

    [Test]
    public async Task Constructor_WithSettingsWithTimeout_ShouldRespectTimeout()
    {
        var builder = TestUtilities.GetConnectionStringBuilder();
        builder.UseSession = false;
        builder.Compression = true;
        builder.Timeout = TimeSpan.FromMilliseconds(5);

        var settings = builder.ToSettings();
        using var conn = new ClickHouseConnection(settings);

        try
        {
            var task = conn.ExecuteScalarAsync("SELECT sleep(2)");
            _ = await task;
            Assert.Fail("The task should have been cancelled before completion");
        }
        catch (TaskCanceledException)
        {
            /* Expected: task cancelled */
        }
    }

    [Test]
    public void Constructor_WithSettingsFromConnectionString_ShouldMatchDirectConnectionString()
    {
        var connectionString = "Host=myhost;Port=9000;Database=mydb;Username=myuser;Password=mypass";

        // Create connection from connection string
        using var connection1 = new ClickHouseConnection(connectionString);

        // Create connection from settings parsed from same connection string
        var settings = ClickHouseClientSettings.FromConnectionString(connectionString);
        using var connection2 = new ClickHouseConnection(settings);

        // Both should have same effective configuration
        Assert.Multiple(() =>
        {
            Assert.That(connection2.ConnectionString, Does.Contain("Host=myhost"));
            Assert.That(connection2.ConnectionString, Does.Contain("Port=9000"));
            Assert.That(connection2.ConnectionString, Does.Contain("Database=mydb"));
            Assert.That(connection2.ConnectionString, Does.Contain("Username=myuser"));
            Assert.That(connection2.ConnectionString, Does.Contain("Password=mypass"));
        });
    }

    [Test]
    public void Constructor_WithSettingsWithSessionId_ShouldApplySessionId()
    {
        var settings = new ClickHouseClientSettings
        {
            Host = "localhost",
            UseSession = true,
            SessionId = "test-session-123"
        };

        using var conn = new ClickHouseConnection(settings);

        var connString = conn.ConnectionString;
        Assert.Multiple(() =>
        {
            Assert.That(connString, Does.Contain("UseSession=True"));
            Assert.That(connString, Does.Contain("SessionId=test-session-123"));
        });
    }

    [Test]
    public async Task Constructor_WithSettingsWithPath_ShouldApplyPath()
    {
        // Use a fake response so we don't need a real server at the custom path
        var fakeResponse = new HttpResponseMessage(HttpStatusCode.OK)
        {
            Content = new StringContent("25.10\tUTC")
        };
        var trackingHandler = new TrackingHandler(fakeResponse);
        using var httpClient = new HttpClient(trackingHandler);

        var builder = TestUtilities.GetConnectionStringBuilder();
        var settings = new ClickHouseClientSettings(builder)
        {
            Path = "/custom/reverse/proxy/path",
            HttpClient = httpClient,
        };

        using var conn = new ClickHouseConnection(settings);

        // Open connection and execute a query to make a request
        await conn.OpenAsync();
        await conn.ExecuteStatementAsync("SELECT version() FORMAT TSV");

        // Verify the path was used in the request
        Assert.That(trackingHandler.Requests, Has.Count.GreaterThan(0), "HttpClient should have been used");
        Assert.That(trackingHandler.Requests[0].RequestUri.AbsolutePath, Does.StartWith("/custom/reverse/proxy/path"), "Path was not applied to request");
    }

    [Test]
    public void Dispose_WithOwnedClient_ShouldDisposeClient()
    {
        // Arrange - connection created from connection string owns its client
        var conn = new ClickHouseConnection("Host=localhost");
        var client = conn.ClickHouseClient;

        // Act
        conn.Dispose();

        // Assert - client should be disposed (calling Dispose again should be safe but we can't easily verify)
        // We verify indirectly by checking that a new connection with the same client would fail
        // after the original connection disposed it
        Assert.DoesNotThrow(() => client.Dispose()); // Dispose should be idempotent
    }

    [Test]
    public void Dispose_WithSharedClient_ShouldNotDisposeClient()
    {
        // Arrange - create a shared client
        using var sharedClient = new ClickHouseClient("Host=localhost");

        // Create two connections sharing the same client
        var conn1 = new ClickHouseConnection(sharedClient);
        var conn2 = new ClickHouseConnection(sharedClient);

        // Act - dispose both connections
        conn1.Dispose();
        conn2.Dispose();

        // Assert - shared client should still be usable (not disposed)
        // Ping will fail since there's no server, but it shouldn't throw ObjectDisposedException
        Assert.DoesNotThrowAsync(async () => await sharedClient.PingAsync());
    }

    [Test]
    public void ApplySettings_WithSharedClient_ShouldNotDisposeOriginalClient()
    {
        // Arrange - create a shared client
        using var sharedClient = new ClickHouseClient("Host=localhost");
        var conn = new ClickHouseConnection(sharedClient);

        // Act - change connection string (which calls ApplySettings internally)
        conn.ConnectionString = "Host=otherhost";

        // Assert - shared client should still be usable (not disposed)
        Assert.DoesNotThrowAsync(async () => await sharedClient.PingAsync());
    }

    [Test]
    public void ApplySettings_AfterChange_ShouldOwnNewClient()
    {
        // Arrange - start with shared client
        using var sharedClient = new ClickHouseClient("Host=localhost");
        var conn = new ClickHouseConnection(sharedClient);

        // Act - change connection string creates a new owned client
        conn.ConnectionString = "Host=otherhost";
        var newClient = conn.ClickHouseClient;

        // Assert - new client should be different from shared client
        Assert.That(newClient, Is.Not.SameAs(sharedClient));

        // Dispose connection - should dispose the new client (not the shared one)
        conn.Dispose();
        Assert.DoesNotThrowAsync(async () => await sharedClient.PingAsync());
    }

    [Test]
    public void ChangeDatabase_ShouldBePerConnection()
    {
        // Arrange - create shared client with default database
        using var sharedClient = new ClickHouseClient("Host=localhost;Database=default");
        using var conn1 = new ClickHouseConnection(sharedClient);
        using var conn2 = new ClickHouseConnection(sharedClient);

        // Act - change database on conn1 only
        conn1.ChangeDatabase("other_db");

        // Assert - conn1 should have new database, conn2 should still have default
        Assert.That(conn1.Database, Is.EqualTo("other_db"));
        Assert.That(conn2.Database, Is.EqualTo("default"));
    }

    [Test]
    public void ChangeDatabase_ShouldNotAffectClientSettings()
    {
        // Arrange
        using var sharedClient = new ClickHouseClient("Host=localhost;Database=default");
        using var conn = new ClickHouseConnection(sharedClient);

        // Act
        conn.ChangeDatabase("other_db");

        // Assert - client settings should be unchanged
        Assert.That(conn.Database, Is.EqualTo("other_db"));
        Assert.That(sharedClient.Settings.Database, Is.EqualTo("default"));
    }
}
