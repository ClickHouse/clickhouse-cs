using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Web;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.ExternalTables;
using ClickHouse.Driver.Tests.Logging;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.SQL;

public class ExternalTableValidationTests : AbstractConnectionTestFixture
{
    private readonly string tableName = TestUtilities.CreateTableName(database: null);

    private ClickHouseExternalTable Empty(string type = "UInt64") =>
        new(tableName, [ClickHouseExternalColumn.Create("id", type, Array.Empty<ulong>())]);

    [TestCase("")]
    [TestCase("1bad")]
    [TestCase("a.b")]
    [TestCase("query")]
    [TestCase("param")]
    [TestCase("Param")]
    [TestCase("param_id")]
    [TestCase("default")]
    [TestCase("Default")]
    [TestCase("QUERY")]
    [TestCase("Param_id")]
    [TestCase("input")]
    [TestCase("output")]
    public void Constructor_InvalidTableName_RejectsName(string invalid)
    {
        Assert.Throws<ArgumentException>(() => new ClickHouseExternalTable(invalid, Empty().Columns));
    }

    [Test]
    public void Create_InvalidInputs_RejectsBeforeExecution()
    {
        Assert.Throws<ArgumentNullException>(() => ClickHouseExternalColumn.Create("id", "UInt64", (ulong[])null));
        Assert.Throws<ArgumentNullException>(() => ClickHouseExternalColumn.Create("id", "UInt64", (IEnumerable<ulong>)null));
        Assert.Throws<ArgumentException>(() => ClickHouseExternalColumn.Create("id", "UInt64", default(ArraySegment<ulong>)));
        Assert.Throws<ArgumentException>(() => ClickHouseExternalColumn.Create("id", "UInt64", (IEnumerable<ulong>)default(ArraySegment<ulong>)));
        Assert.Throws<ArgumentException>(() => ClickHouseExternalColumn.Create(" ", "UInt64", Array.Empty<ulong>()));
        Assert.Throws<ArgumentException>(() => Empty(" "));
        Assert.Throws<ArgumentException>(() => Empty("UInt64\uD800"));
        Assert.Throws<ArgumentException>(() => ClickHouseExternalColumn.Create("id\uD800", "UInt64", Array.Empty<ulong>()));

        Assert.Throws<ArgumentException>(() => new ClickHouseExternalTable(tableName, []));
        Assert.Throws<ArgumentException>(() => new ClickHouseExternalTable(tableName, [null]));
        var id = Empty().Columns[0];
        Assert.Throws<ArgumentException>(() => new ClickHouseExternalTable(tableName, [id, id]));
        Assert.Throws<ArgumentException>(() => new ClickHouseExternalTable(tableName, [id, ClickHouseExternalColumn.Create("x", "UInt8", new byte[] { 1 })]));
    }

    [TestCase("Array(UInt64", typeof(ArgumentException))]
    [TestCase("Array(foo UInt64)", typeof(ArgumentException))]
    [TestCase("foo UInt64", typeof(ArgumentException))]
    [TestCase("UInt64, extra UInt8", typeof(ArgumentException))]
    [TestCase("UInt64 /* ignored */", typeof(ArgumentException))]
    [TestCase("Array(UInt64) UInt8", typeof(ArgumentException))]
    [TestCase("Tuple(UInt8,,String)", typeof(ArgumentException))]
    [TestCase("Tuple(UInt8,)", typeof(ArgumentException))]
    [TestCase("Unknown", typeof(ArgumentException))]
    [TestCase("Enum8('a = 1)", typeof(ArgumentException))]
    [TestCase("Enum8('a'=1,'b'=257)", typeof(ArgumentException))]
    [TestCase("Enum('a'=32768)", typeof(ArgumentException))]
    [TestCase("Array(Enum16('a'=-32769))", typeof(ArgumentException))]
    [TestCase("DateTime('Invalid/Zone')", typeof(ArgumentException))]
    [TestCase("DateTime('UTC'(1))", typeof(ArgumentException))]
    [TestCase("DateTime(UTC)", typeof(ArgumentException))]
    [TestCase("Array(DateTime64(3, 'Invalid/Zone'))", typeof(ArgumentException))]
    [TestCase("DateTime64(10)", typeof(ArgumentException))]
    [TestCase("DateTime64(-1)", typeof(ArgumentException))]
    [TestCase("DateTime64(3(4))", typeof(ArgumentException))]
    [TestCase("DateTime64(3(Variant(String, UInt8)))", typeof(ArgumentException))]
    [TestCase("Time64(3, 4)", typeof(ArgumentException))]
    [TestCase("Decimal(9, 2, 1)", typeof(ArgumentException))]
    [TestCase("Decimal(9, 2(3))", typeof(ArgumentException))]
    [TestCase("Decimal(9(1), 2)", typeof(ArgumentException))]
    [TestCase("Decimal(3,5)", typeof(ArgumentException))]
    [TestCase("Decimal32(10)", typeof(ArgumentException))]
    [TestCase("Decimal32(1000000)", typeof(ArgumentException))]
    [TestCase("Decimal(9, 1000000)", typeof(ArgumentException))]
    [TestCase("FixedString(0)", typeof(ArgumentException))]
    [TestCase("FixedString(2(3))", typeof(ArgumentException))]
    [TestCase("Array(FixedString(-1))", typeof(ArgumentException))]
    [TestCase("Enum8('a'=1(2))", typeof(ArgumentException))]
    [TestCase("QBit(Float32, 4(5))", typeof(ArgumentException))]
    [TestCase("SimpleAggregateFunction(sum(1), UInt64)", typeof(ArgumentException))]
    [TestCase("Object('json'(1))", typeof(ArgumentException))]
    [TestCase("Object(UInt64, String)", typeof(ArgumentException))]
    [TestCase("Map(String, UInt64, String)", typeof(ArgumentException))]
    [TestCase("JSON(bad)", typeof(ArgumentException))]
    [TestCase("JSON(a foo UInt64)", typeof(ArgumentException))]
    [TestCase("JSON(max_dynamic_paths=1(2))", typeof(ArgumentException))]
    [TestCase("JSON(max_dynamic_types = 1(2))", typeof(ArgumentException))]
    [TestCase("Tuple(v JSON(max_dynamic_paths=1(2)))", typeof(ArgumentException))]
    [TestCase("JSON(a Variant(String, UInt8))", typeof(NotSupportedException))]
    [TestCase("Array(Identifier)", typeof(NotSupportedException))]
    [TestCase("Object(Variant(String, UInt8))", typeof(NotSupportedException))]
    [TestCase("Map(UInt8, Variant(String, UInt8))", typeof(NotSupportedException))]
    [TestCase("AggregateFunction(sum, UInt64)", typeof(NotSupportedException))]
    [TestCase("Variant(String, UInt8)", typeof(NotSupportedException))]
    [TestCase("Tuple(item Array(Variant(String, UInt8)))", typeof(NotSupportedException))]
    public void ExecuteScalarAsync_InvalidEmptySchema_FailsBeforeSend(string type, Type expectedException)
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);
        var options = new QueryOptions { ExternalTables = [Empty(type)] };

        var error = Assert.ThrowsAsync(expectedException, () => db.ExecuteScalarAsync("SELECT 1", options: options));

        if (expectedException == typeof(ArgumentException))
            Assert.That(error.Message, Does.Contain("id"));
        Assert.That(handler.Requests, Is.Zero);
    }

    [Test]
    public void ExecuteNonQueryAsync_InvalidSchemaWithSiblingStreamCell_DoesNotConsumeStream()
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);
        using var stream = new MemoryStream("ABC"u8.ToArray());
        var table = new ClickHouseExternalTable(tableName,
        [
            ClickHouseExternalColumn.Create("payload", "String", new[] { stream }),
            ClickHouseExternalColumn.Create("price", "Decimal(9, 2, 1)", new[] { 12.34m }),
        ]);
        var options = new QueryOptions { ExternalTables = [table] };

        var error = Assert.ThrowsAsync<ArgumentException>(() => db.ExecuteNonQueryAsync("SELECT 1", options: options));

        Assert.That(error.Message, Does.Contain("price"));
        Assert.That(stream.Position, Is.Zero);
        Assert.That(handler.Requests, Is.Zero);
    }

    [TestCase("FixedString(2)")]
    [TestCase("Time64(3)")]
    [TestCase("Object('json')")]
    [TestCase("SimpleAggregateFunction(sum, UInt64)")]
    [TestCase("QBit(Float32, 4)")]
    [TestCase("Geometry")]
    public async Task ExecuteNonQueryAsync_ValidEmptySchema_SendsRequest(string type)
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);
        var options = new QueryOptions { ExternalTables = [Empty(type)] };

        await db.ExecuteNonQueryAsync("SELECT 1", options: options);

        Assert.That(handler.Requests, Is.EqualTo(1));
    }

#if !NET10_0_OR_GREATER
    [Test]
    public void ExecuteScalarAsync_SchemaExceedsUriLimit_FailsBeforeSend()
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);
        var column = ClickHouseExternalColumn.Create(new string('x', 70000), "UInt64", Array.Empty<ulong>());
        var options = new QueryOptions { ExternalTables = [new ClickHouseExternalTable(tableName, [column])] };

        var error = Assert.ThrowsAsync<InvalidOperationException>(() => db.ExecuteScalarAsync("SELECT 1", options: options));

        Assert.That(error.InnerException, Is.TypeOf<UriFormatException>());
        Assert.That(handler.Requests, Is.Zero);
    }
#endif

    [Test]
    public void ExecuteScalarAsync_BorrowedListLengthChanged_FailsBeforeSend()
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);
        var values = new List<ulong> { 5 };
        IEnumerable<ulong> input = values;
        var table = new ClickHouseExternalTable(tableName, [ClickHouseExternalColumn.Create("id", "UInt64", input)]);
        var options = new QueryOptions { ExternalTables = [table] };
        values.Add(9);

        Assert.ThrowsAsync<InvalidOperationException>(() => db.ExecuteScalarAsync($"SELECT sum(id) FROM {tableName}", options: options));

        Assert.That(handler.Requests, Is.Zero);
    }

    [Test]
    public void ExecuteScalarAsync_NullOrDuplicateTable_FailsBeforeSend()
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);
        var table = Empty();

        Assert.ThrowsAsync<ArgumentException>(() => db.ExecuteScalarAsync("SELECT 1", options: new QueryOptions { ExternalTables = [table, null] }));
        Assert.ThrowsAsync<ArgumentException>(() => db.ExecuteScalarAsync("SELECT 1", options: new QueryOptions { ExternalTables = [table, table] }));

        Assert.That(handler.Requests, Is.Zero);
    }

    [TestCase("_format", true)]
    [TestCase("_types", false)]
    [TestCase("_structure", true)]
    [TestCase("_structure", false)]
    [TestCase("_STRUCTURE", true)]
    [TestCase("_FORMAT", false)]
    public void ExecuteScalarAsync_ConflictingNames_FailsBeforeSend(string suffix, bool atClient)
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);
        var table = Empty();
        var conflict = new ClickHouseExternalTable(tableName + suffix, table.Columns);

        Assert.ThrowsAsync<ArgumentException>(() => db.ExecuteScalarAsync("SELECT 1", options: new QueryOptions { ExternalTables = [table, conflict] }));
        Assert.ThrowsAsync<ArgumentException>(() => db.ExecuteScalarAsync("SELECT 1", options: new QueryOptions { ExternalTables = [conflict, table] }));

        var settings = new Dictionary<string, object>();
        (atClient ? db.Settings.CustomSettings : settings)[tableName + suffix] = "unexpected";
        var options = new QueryOptions { ExternalTables = [table], CustomSettings = settings };

        Assert.ThrowsAsync<ArgumentException>(() => db.ExecuteScalarAsync("SELECT 1", options: options));

        Assert.That(handler.Requests, Is.Zero);
    }

    [TestCase(false)]
    [TestCase(true)]
    public void ExecuteScalarAsync_TableNamesDifferOnlyByCase_FailsBeforeSend(bool reverse)
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);
        var first = new ClickHouseExternalTable(tableName, [ClickHouseExternalColumn.Create("id", "UInt8", new byte[] { 3 })]);
        var second = new ClickHouseExternalTable(tableName.ToUpperInvariant(), [ClickHouseExternalColumn.Create("id", "UInt16", new ushort[] { 513 })]);
        var options = new QueryOptions { ExternalTables = reverse ? [second, first] : [first, second] };

        Assert.ThrowsAsync<ArgumentException>(() => db.ExecuteScalarAsync("SELECT 1", options: options));

        Assert.That(handler.Requests, Is.Zero);
    }

    [Test]
    public async Task ExecuteNonQueryAsync_QueryCacheEnabledInSql_IsolatesCacheAcrossExecutions()
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);
        var settings = new Dictionary<string, object> { ["query_cache_tag"] = "shared" };
        var options = new QueryOptions { ExternalTables = [Empty()], QueryId = tableName, CustomSettings = settings };
        async Task<string> GetTag()
        {
            await db.ExecuteNonQueryAsync($"SELECT count() FROM {tableName} SETTINGS use_query_cache=1", options: options);
            return HttpUtility.ParseQueryString(handler.Request.RequestUri.Query)["query_cache_tag"];
        }

        var first = await GetTag();
        var second = await GetTag();

        Assert.That(first, Is.Not.Null.And.Not.Empty.And.Not.EqualTo("shared"));
        Assert.That(second, Is.Not.Null.And.Not.Empty.And.Not.EqualTo(first));
        Assert.That(settings["query_cache_tag"], Is.EqualTo("shared"));
    }

    [TestCase("client")]
    [TestCase("query")]
    [TestCase("clientSetting")]
    [TestCase("querySetting")]
    [TestCase("clientSettingUpper")]
    [TestCase("querySettingUpper")]
    [TestCase("clientUpperClearedByLower")]
    [TestCase("clientSessionClearedByUpper")]
    public void ExecuteScalarAsync_EffectiveSessionId_FailsBeforeSend(string source)
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http, session: source is "client" or "clientSessionClearedByUpper");
        var settings = new Dictionary<string, object>();
        switch (source)
        {
            case "clientSetting":
                db.Settings.CustomSettings["session_id"] = tableName;
                break;
            case "querySetting":
                settings["session_id"] = tableName;
                break;
            case "clientSettingUpper":
                db.Settings.CustomSettings["SESSION_ID"] = tableName;
                break;
            case "querySettingUpper":
                settings["SESSION_ID"] = tableName;
                break;
            case "clientUpperClearedByLower":
                db.Settings.CustomSettings["SESSION_ID"] = tableName;
                settings["session_id"] = string.Empty;
                break;
            case "clientSessionClearedByUpper":
                settings["SESSION_ID"] = string.Empty;
                break;
        }
        var options = new QueryOptions
        {
            ExternalTables = [Empty()],
            UseSession = source == "query" ? true : null,
            SessionId = tableName,
            CustomSettings = settings,
        };

        var error = Assert.ThrowsAsync<InvalidOperationException>(() => db.ExecuteScalarAsync("SELECT 1", options: options));

        Assert.That(error.Message, Does.Contain("session_id"));
        Assert.That(handler.Requests, Is.Zero);
    }

    [Test]
    public async Task ExecuteNonQueryAsync_UppercaseSessionIdClearedWithSameKey_AllowsSend()
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);
        db.Settings.CustomSettings["SESSION_ID"] = tableName;
        var options = new QueryOptions
        {
            ExternalTables = [Empty()],
            CustomSettings = new Dictionary<string, object> { ["SESSION_ID"] = string.Empty },
        };

        await db.ExecuteNonQueryAsync("SELECT 1", options: options);

        Assert.That(handler.Requests, Is.EqualTo(1));
    }

    [Test]
    public void InsertBinaryAsync_ExternalTables_RejectsAllDataBodiesBeforeReading()
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);
        db.RegisterBinaryInsertType<Row>();
        var options = new InsertOptions { ExternalTables = [Empty()] };
        using var data = new MemoryStream(new byte[8]);
        var rows = Enumerable.Range(1, 1).Select<int, object[]>(i => throw new AssertionException("Read input"));
        var poco = rows.Select(_ => new Row());
        var target = CreateTableName();
        Func<Task>[] operations =
        [
            () => db.InsertBinaryAsync(target, ["id"], rows, options),
            () => db.InsertBinaryAsync(target, poco, options),
            () => db.InsertRawStreamAsync(target, data, "RowBinary", options: options),
            () => db.PostStreamAsync("SELECT 1", data, false, default, options),
            () => db.PostStreamAsync("SELECT 1", (_, _) => throw new AssertionException("Read input"), false, default, options),
        ];

        foreach (var operation in operations)
        {
            var error = Assert.ThrowsAsync<NotSupportedException>(async () => await operation());
            Assert.That(error.Message, Does.Contain("ExecuteNonQueryAsync"));
        }

        Assert.That(data.Position, Is.Zero);
        Assert.That(handler.Requests, Is.Zero);
    }

    [Test]
    public async Task ExecuteNonQueryAsync_FactoryWithOverrides_PreservesHeadersAndRoles()
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http, session: true);
        var options = new QueryOptions
        {
            ExternalTables = [Empty()],
            UseSession = false,
            Roles = ["reader", "analyst"],
            QueryId = tableName,
            CustomHeaders = new Dictionary<string, string> { ["X-Test"] = tableName },
            BearerToken = tableName,
            MaxExecutionTime = TimeSpan.FromSeconds(4),
        }.WithQueryId(tableName);

        await db.ExecuteNonQueryAsync("SELECT 1", options: options);

        var request = handler.Request;
        var query = HttpUtility.ParseQueryString(request.RequestUri.Query);
        Assert.That(query.GetValues("role"), Is.EqualTo(new[] { "reader", "analyst" }));
        Assert.That(query["session_id"], Is.Null);
        Assert.That(query["query_id"], Is.EqualTo(tableName));
        Assert.That(query["max_execution_time"], Is.EqualTo("4"));
        Assert.That(query[tableName + "_format"], Is.EqualTo("RowBinary"));
        Assert.That(request.Headers.GetValues("X-Test").Single(), Is.EqualTo(tableName));
        Assert.That(request.Headers.Authorization.ToString(), Is.EqualTo($"Bearer {tableName}"));
    }

    [Test]
    public async Task PingAsync_WithExternalTables_SendsGetWithoutBody()
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);
        var options = new QueryOptions { ExternalTables = [Empty()] };

        var ok = await db.PingAsync(options);

        Assert.That(ok, Is.True);
        Assert.That(handler.Request.Method, Is.EqualTo(HttpMethod.Get));
        Assert.That(handler.Request.Content, Is.Null);
    }

    [Test]
    public async Task ExecuteNonQueryAsync_EmptyExternalTables_DoesNotUseMultipart()
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);

        await db.ExecuteNonQueryAsync("SELECT 1", options: new QueryOptions { ExternalTables = [] });

        Assert.That(handler.Request.Content, Is.Not.InstanceOf<MultipartFormDataContent>());
    }

    [Test]
    public async Task ExecuteScalarAsync_InvalidValueAfterFirstBlock_ReportsColumnAndRowAndAllowsReuse()
    {
        var table = new ClickHouseExternalTable(tableName,
        [
            ClickHouseExternalColumn.Create("payload", "String", new[] { new string('a', 270000), "sensitive" }),
            ClickHouseExternalColumn.Create("stamp", "DateTime", new[] { DateTime.UnixEpoch, DateTime.MinValue }),
        ]);
        var options = new QueryOptions { ExternalTables = [table] };

        var error = Assert.ThrowsAsync<InvalidOperationException>(() => client.ExecuteScalarAsync($"SELECT count() FROM {tableName}", options: options));

        Assert.That(error.Message, Does.Contain(tableName).And.Contain("stamp").And.Contain("DateTime").And.Contain("row index 1"));
        Assert.That(error.ToString(), Does.Not.Contain("sensitive"));
        Assert.That(error.InnerException, Is.TypeOf<ArgumentOutOfRangeException>());
        Assert.That(await client.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1));
    }

    [Test]
    public void ExecuteScalarAsync_ConversionError_LogsCoordinatesWithoutCellValue()
    {
        using var factory = new CapturingLoggerFactory();
        using var db = new ClickHouseClient(new ClickHouseClientSettings(TestUtilities.GetTestClickHouseClientSettings())
        {
            LoggerFactory = factory,
        });
        const string marker = "private-value";
        var column = ClickHouseExternalColumn.Create("bad_id", "UInt64", new[] { marker });
        var queryId = Guid.NewGuid().ToString();
        var options = new QueryOptions { ExternalTables = [new ClickHouseExternalTable(tableName, [column])], QueryId = queryId };

        var error = Assert.ThrowsAsync<InvalidOperationException>(() => db.ExecuteScalarAsync($"SELECT bad_id FROM {tableName}", options: options));

        Assert.That(error.InnerException, Is.TypeOf<FormatException>());
        var logs = factory.Loggers.Values.SelectMany(logger => logger.Logs).ToList();
        var entry = logs.Single(log => log.LogLevel == LogLevel.Error);
        Assert.That(string.Join("\n", logs.Select(log => $"{log.Message} {log.Exception}")), Does.Not.Contain(marker));
        Assert.That(entry.Message, Does.Contain(queryId).And.Contain(tableName).And.Contain("bad_id").And.Contain("row index 0").And.Contain(nameof(FormatException)));
    }

    private static IEnumerable<TestCaseData> NullInNonNullableElementCases()
    {
        yield return new TestCaseData("Tuple(id UInt8)", Tuple.Create<byte?>(null));
        yield return new TestCaseData("Tuple(UInt8)", new object[] { DBNull.Value });
        yield return new TestCaseData("Array(UInt8)", new byte?[] { null, 1 });
        yield return new TestCaseData("Array(Array(UInt8))", new byte?[,] { { 1, null } }).SetArgDisplayNames("Array(Array(UInt8))_rectangular");
        yield return new TestCaseData("Array(Array(UInt8))", new byte[][] { [1], null }).SetArgDisplayNames("Array(Array(UInt8))_jagged");
        yield return new TestCaseData("Map(String, UInt8)", new Dictionary<string, object> { ["key"] = null });
        yield return new TestCaseData("Map(UInt8, String)", new[] { new KeyValuePair<byte?, string>(null, "value") });
    }

    [TestCaseSource(nameof(NullInNonNullableElementCases))]
    public void ExecuteScalarAsync_NullInNonNullableElement_RejectsValue(string type, object value)
    {
        var column = ClickHouseExternalColumn.Create("items", type, new[] { value });
        var options = new QueryOptions { ExternalTables = [new ClickHouseExternalTable(tableName, [column])] };

        var error = Assert.ThrowsAsync<InvalidOperationException>(() => client.ExecuteScalarAsync($"SELECT count() FROM {tableName}", options: options));

        Assert.That(error.InnerException, Is.TypeOf<ArgumentException>());
        Assert.That(error.Message, Does.Contain("items").And.Contain("row index 0"));
    }

    [Test]
    public void ExecuteScalarAsync_NullInTypedJsonArray_RejectsValue()
    {
        using var db = TestUtilities.GetTestClickHouseClient(jsonWriteMode: JsonWriteMode.Binary);
        db.RegisterJsonSerializationType<JsonRow>();
        var column = ClickHouseExternalColumn.Create("data", "JSON(Ids Array(UInt8))", new[] { new JsonRow { Ids = [null] } });
        var options = new QueryOptions { ExternalTables = [new ClickHouseExternalTable(tableName, [column])] };

        var error = Assert.ThrowsAsync<InvalidOperationException>(() => db.ExecuteScalarAsync($"SELECT count() FROM {tableName}", options: options));

        Assert.That(error.InnerException, Is.TypeOf<ArgumentException>());
        Assert.That(error.InnerException.Message, Does.Contain("UInt8"));
    }

    [TestCase(true)]
    [TestCase(false)]
    public void ExecuteScalarAsync_NullInNonNullableColumn_RejectsValue(bool dbNull)
    {
        var column = ClickHouseExternalColumn.Create("id", "UInt64", new object[] { dbNull ? DBNull.Value : null });
        var options = new QueryOptions { ExternalTables = [new ClickHouseExternalTable(tableName, [column])] };

        var error = Assert.ThrowsAsync<InvalidOperationException>(() => client.ExecuteScalarAsync($"SELECT id FROM {tableName}", options: options));

        Assert.That(error.InnerException, Is.TypeOf<ArgumentException>());
        Assert.That(error.Message, Does.Contain("UInt64").And.Contain("row index 0"));
    }

    private static IEnumerable<TestCaseData> InvalidTupleCases()
    {
        yield return new TestCaseData("Tuple(UInt64, String)", new object[] { (3UL, "ok"), 1, 2 });
        yield return new TestCaseData("Array(Tuple(UInt64, String))", new object[] { new object[] { (3UL, "ok") }, new object[] { 1 }, new object[] { 2 } });
        yield return new TestCaseData("Nested(id UInt64, label String)", new object[] { new object[] { (3UL, "ok") }, new object[] { 1 }, new object[] { 2 } });
        yield return new TestCaseData("Point", new object[] { new System.Drawing.Point(3, 4), 1, 2 });
        yield return new TestCaseData("Ring", new object[] { new object[] { new System.Drawing.Point(3, 4) }, new object[] { 1 }, new object[] { 2 } });
    }

    [TestCaseSource(nameof(InvalidTupleCases))]
    public void ExecuteScalarAsync_InvalidTuple_ReportsFirstInvalidRow(string type, object[] rows)
    {
        var column = ClickHouseExternalColumn.Create("pair", type, rows);
        var options = new QueryOptions { ExternalTables = [new ClickHouseExternalTable(tableName, [column])] };

        var error = Assert.ThrowsAsync<InvalidOperationException>(() => client.ExecuteScalarAsync($"SELECT count() FROM {tableName}", options: options));

        Assert.That(error.Message, Does.Contain("pair").And.Contain("row index 1"));
        Assert.That(error.InnerException, Is.TypeOf<ArgumentException>());
    }

    [TestCase("Nothing")]
    [TestCase("Tuple(Nothing)")]
    [TestCase("Tuple(id Tuple(Nothing))")]
    public void ExecuteScalarAsync_NonemptyNothingColumn_FailsBeforeSend(string type)
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        using var db = CreateClient(http);
        var column = ClickHouseExternalColumn.Create("id", type, new[] { DBNull.Value });
        var options = new QueryOptions { ExternalTables = [new ClickHouseExternalTable(tableName, [column])] };

        Assert.ThrowsAsync<NotSupportedException>(() => db.ExecuteScalarAsync("SELECT 1", options: options));

        Assert.That(handler.Requests, Is.Zero);
    }

    private static IEnumerable<TestCaseData> NestedNothingValueCases()
    {
        yield return new TestCaseData("Nullable(Nothing)", new object[] { null, 123 });
        yield return new TestCaseData("Array(Nothing)", new object[] { Array.Empty<object>(), new object[] { 11, 99 } });
        yield return new TestCaseData("Tuple(Nullable(Nothing))", new object[] { Tuple.Create<object>(DBNull.Value), Tuple.Create<object>(123) });
    }

    [TestCaseSource(nameof(NestedNothingValueCases))]
    public void ExecuteScalarAsync_NonNullValueInNestedNothing_ReportsRowIndex(string type, object[] rows)
    {
        var column = ClickHouseExternalColumn.Create("missing", type, rows);
        var options = new QueryOptions { ExternalTables = [new ClickHouseExternalTable(tableName, [column])] };

        var error = Assert.ThrowsAsync<InvalidOperationException>(() => client.ExecuteScalarAsync($"SELECT count() FROM {tableName}", options: options));

        Assert.That(error.Message, Does.Contain(tableName).And.Contain("missing").And.Contain("row index 1"));
        Assert.That(error.InnerException, Is.TypeOf<NotSupportedException>());
    }

    [Test]
    public void Execute_NullCommandTextWithExternalTables_ThrowsArgumentNullExceptionBeforeSend()
    {
        using var handler = new CapturingMessageHandler();
        using var http = new HttpClient(handler);
        var settings = new ClickHouseClientSettings(TestUtilities.GetTestClickHouseClientSettings())
        {
            HttpClientFactory = new Factory(http),
        };
        using var conn = new ClickHouseConnection(settings);
        using var command = conn.CreateCommand();
        command.ExternalTables.Add(Empty());

        var nonQueryError = Assert.ThrowsAsync<ArgumentNullException>(() => command.ExecuteNonQueryAsync());
        var rawResultError = Assert.ThrowsAsync<ArgumentNullException>(() => command.ExecuteRawResultAsync(CancellationToken.None));

        Assert.That(nonQueryError.ParamName, Is.EqualTo("sql"));
        Assert.That(rawResultError.ParamName, Is.EqualTo("sql"));
        Assert.That(handler.Requests, Is.Zero);
    }

    [TestCase(307, true)]
    [TestCase(307, false)]
    [TestCase(308, true)]
    [TestCase(308, false)]
    public async Task ExecuteNonQueryAsync_RedirectedPostWithStreamCell_RejectsReplay(int statusCode, bool seekable)
    {
        await using var server = new RedirectLoopbackServer(statusCode);
        using var db = new ClickHouseClient(new ClickHouseClientSettings
        {
            Host = "127.0.0.1",
            Port = (ushort)server.Port,
            Protocol = "http",
        });
        using Stream stream = seekable
            ? new MemoryStream("ABC"u8.ToArray())
            : new NonSeekableStream("ABC"u8.ToArray());
        var table = new ClickHouseExternalTable(tableName, [ClickHouseExternalColumn.Create("payload", "String", new[] { stream })]);
        var options = new QueryOptions { ExternalTables = [table] };

        var error = Assert.ThrowsAsync<InvalidOperationException>(() => db.ExecuteNonQueryAsync($"SELECT payload FROM {tableName}", options: options));

        Assert.That(error.Message, Does.Contain(tableName).And.Contain("more than once"));
        Assert.That(server.SecondRequestCompleted, Is.False);
    }

    [TestCase("timeout")]
    [TestCase("cancel")]
    [TestCase("noTransportToken")]
    [TestCase("disconnect")]
    public async Task ExecuteNonQueryAsync_UploadInterrupted_PreservesCauseAndAllowsReuse(string fault)
    {
        using var caller = new CancellationTokenSource();
        using var destination = new InterruptedStream(fault, caller);
        using var handler = new CapturingMessageHandler { Destination = destination, OmitToken = fault == "noTransportToken" };
        using var http = new HttpClient(handler) { Timeout = TimeSpan.FromMilliseconds(500) };
        using var db = CreateClient(http);
        var table = new ClickHouseExternalTable(tableName, [ClickHouseExternalColumn.Create("id", "UInt64", new ulong[] { 1 })]);
        var options = new QueryOptions { ExternalTables = [table] };
        Task Send() => db.ExecuteNonQueryAsync("SELECT 1", options: options, cancellationToken: caller.Token);

        if (fault == "disconnect")
            Assert.ThrowsAsync<HttpRequestException>(() => Send());
        else
            Assert.CatchAsync<OperationCanceledException>(() => Send());

        Assert.That(destination.Attempted, Is.True);
        Assert.That(caller.IsCancellationRequested, Is.EqualTo(fault is "cancel" or "noTransportToken"));
        Assert.That(handler.Requests, Is.EqualTo(1));
        await db.ExecuteNonQueryAsync("SELECT 1");
    }

    private static ClickHouseClient CreateClient(HttpClient http, bool session = false) =>
        new(new ClickHouseClientSettings(TestUtilities.GetTestClickHouseClientSettings(session: session))
        {
            HttpClientFactory = new Factory(http),
        });

    private sealed class JsonRow
    {
        public byte?[] Ids { get; set; }
    }

    private sealed class Row
    {
        [ClickHouseColumn(Type = "UInt64")]
        public ulong Id { get; set; }
    }

    private sealed class Factory(HttpClient http) : IHttpClientFactory
    {
        public HttpClient CreateClient(string name) => http;
    }

    private sealed class CapturingMessageHandler : HttpMessageHandler
    {
        public int Requests { get; private set; }
        public HttpRequestMessage Request { get; private set; }
        public Stream Destination { get; init; }
        public bool OmitToken { get; init; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Requests++;
            Request = request;
            if (Destination != null && request.Content is MultipartFormDataContent form)
            {
                var file = form.Single(part => part.Headers.ContentDisposition.FileName != null);
                await file.CopyToAsync(Destination, OmitToken ? default : cancellationToken);
            }

            return new HttpResponseMessage(HttpStatusCode.OK);
        }
    }

    private sealed class InterruptedStream(string fault, CancellationTokenSource caller) : Stream
    {
        public bool Attempted { get; private set; }

        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            Attempted = true;
            if (fault == "disconnect")
                throw new IOException("Connection lost");
            if (fault is "cancel" or "noTransportToken")
                caller.Cancel();

            await Task.Delay(TimeSpan.FromSeconds(5), cancellationToken);
            Assert.Fail("The upload did not receive cancellation.");
        }
    }

    private sealed class NonSeekableStream(byte[] data) : Stream
    {
        private int position;

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override int Read(byte[] buffer, int offset, int count)
        {
            var available = Math.Min(count, data.Length - position);
            if (available <= 0)
                return 0;

            Buffer.BlockCopy(data, position, buffer, offset, available);
            position += available;
            return available;
        }
    }

    private sealed class RedirectLoopbackServer : IAsyncDisposable
    {
        private readonly TcpListener listener;
        private readonly CancellationTokenSource cts = new();
        private readonly Task acceptLoop;
        private readonly int redirectStatusCode;
        private int requestCount;

        public RedirectLoopbackServer(int redirectStatusCode)
        {
            this.redirectStatusCode = redirectStatusCode;
            listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            Port = ((IPEndPoint)listener.LocalEndpoint).Port;
            acceptLoop = Task.Run(AcceptLoopAsync);
        }

        public int Port { get; }

        public bool SecondRequestCompleted { get; private set; }

        private async Task AcceptLoopAsync()
        {
            try
            {
                while (!cts.IsCancellationRequested)
                {
                    using var tcp = await listener.AcceptTcpClientAsync(cts.Token).ConfigureAwait(false);
                    await HandleClientAsync(tcp, cts.Token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException)
            {
            }
            catch (ObjectDisposedException)
            {
            }
        }

        private async Task HandleClientAsync(TcpClient tcp, CancellationToken token)
        {
            try
            {
                using var stream = tcp.GetStream();
                var (target, isChunked, contentLength, bodyRemainder) = await ReadHeadersAsync(stream, token).ConfigureAwait(false);
                if (target == null)
                    return;

                var completed = isChunked
                    ? await DrainChunkedBodyAsync(stream, bodyRemainder, token).ConfigureAwait(false)
                    : await DrainFixedBodyAsync(stream, contentLength, bodyRemainder.Length, token).ConfigureAwait(false);
                if (!completed)
                    return;

                var requestNumber = Interlocked.Increment(ref requestCount);
                string response;
                if (requestNumber == 1)
                {
                    var reason = redirectStatusCode == 307 ? "Temporary Redirect" : "Permanent Redirect";
                    response = $"HTTP/1.1 {redirectStatusCode} {reason}\r\nLocation: http://127.0.0.1:{Port}{target}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                }
                else
                {
                    SecondRequestCompleted = true;
                    response = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                }

                var bytes = Encoding.ASCII.GetBytes(response);
                await stream.WriteAsync(bytes, token).ConfigureAwait(false);
            }
            catch (IOException)
            {
            }
            catch (SocketException)
            {
            }
        }

        private static async Task<(string Target, bool IsChunked, int ContentLength, byte[] Remainder)> ReadHeadersAsync(Stream stream, CancellationToken token)
        {
            using var buffer = new MemoryStream();
            var chunk = new byte[4096];
            while (true)
            {
                var read = await stream.ReadAsync(chunk, token).ConfigureAwait(false);
                if (read == 0)
                    return (null, false, 0, Array.Empty<byte>());

                buffer.Write(chunk, 0, read);
                var data = buffer.ToArray();
                var headerEnd = FindHeaderEnd(data);
                if (headerEnd < 0)
                    continue;

                var headerText = Encoding.ASCII.GetString(data, 0, headerEnd);
                var lines = headerText.Split("\r\n");
                var target = lines[0].Split(' ')[1];
                var isChunked = lines.Any(line => line.StartsWith("Transfer-Encoding:", StringComparison.OrdinalIgnoreCase) &&
                    line.Contains("chunked", StringComparison.OrdinalIgnoreCase));
                var contentLength = 0;
                foreach (var line in lines)
                {
                    if (line.StartsWith("Content-Length:", StringComparison.OrdinalIgnoreCase))
                        contentLength = int.Parse(line[(line.IndexOf(':') + 1)..].Trim(), System.Globalization.CultureInfo.InvariantCulture);
                }

                var remainder = data[(headerEnd + 4)..];
                return (target, isChunked, contentLength, remainder);
            }
        }

        private static int FindHeaderEnd(byte[] data)
        {
            for (var i = 0; i <= data.Length - 4; i++)
            {
                if (data[i] == '\r' && data[i + 1] == '\n' && data[i + 2] == '\r' && data[i + 3] == '\n')
                    return i;
            }

            return -1;
        }

        private static async Task<bool> DrainFixedBodyAsync(Stream stream, int contentLength, int alreadyRead, CancellationToken token)
        {
            var remaining = contentLength - alreadyRead;
            var scratch = new byte[4096];
            while (remaining > 0)
            {
                var read = await stream.ReadAsync(scratch.AsMemory(0, Math.Min(scratch.Length, remaining)), token).ConfigureAwait(false);
                if (read == 0)
                    return false;
                remaining -= read;
            }

            return true;
        }

        private static async Task<bool> DrainChunkedBodyAsync(Stream stream, byte[] initial, CancellationToken token)
        {
            var pending = new List<byte>(initial);
            var scratch = new byte[4096];
            var offset = 0;

            async Task<bool> EnsureBytesAsync(int count)
            {
                while (pending.Count - offset < count)
                {
                    var read = await stream.ReadAsync(scratch, token).ConfigureAwait(false);
                    if (read == 0)
                        return false;
                    for (var i = 0; i < read; i++)
                        pending.Add(scratch[i]);
                }

                return true;
            }

            async Task<string> ReadLineAsync()
            {
                while (true)
                {
                    for (var i = offset; i <= pending.Count - 2; i++)
                    {
                        if (pending[i] == '\r' && pending[i + 1] == '\n')
                        {
                            var line = Encoding.ASCII.GetString(pending.GetRange(offset, i - offset).ToArray());
                            offset = i + 2;
                            return line;
                        }
                    }

                    var read = await stream.ReadAsync(scratch, token).ConfigureAwait(false);
                    if (read == 0)
                        return null;
                    for (var i = 0; i < read; i++)
                        pending.Add(scratch[i]);
                }
            }

            while (true)
            {
                var sizeLine = await ReadLineAsync().ConfigureAwait(false);
                if (sizeLine == null)
                    return false;

                var semicolon = sizeLine.IndexOf(';');
                if (semicolon >= 0)
                    sizeLine = sizeLine[..semicolon];
                var chunkSize = int.Parse(sizeLine.Trim(), System.Globalization.NumberStyles.HexNumber, System.Globalization.CultureInfo.InvariantCulture);
                if (chunkSize == 0)
                {
                    while (true)
                    {
                        var trailer = await ReadLineAsync().ConfigureAwait(false);
                        if (trailer == null)
                            return false;
                        if (trailer.Length == 0)
                            return true;
                    }
                }

                if (!await EnsureBytesAsync(chunkSize + 2).ConfigureAwait(false))
                    return false;
                offset += chunkSize + 2;
            }
        }

        public async ValueTask DisposeAsync()
        {
            cts.Cancel();
            listener.Stop();
            try
            {
                await acceptLoop.ConfigureAwait(false);
            }
            catch
            {
            }

            cts.Dispose();
        }
    }
}
