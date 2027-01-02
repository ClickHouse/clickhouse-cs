using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using System.Web;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.ADO.Parameters;
using ClickHouse.Driver.ExternalTables;
using ClickHouse.Driver.Tests.Attributes;
using ClickHouse.Driver.Utility;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.SQL;

[Category("Cloud")]
public class ExternalTableTests : AbstractConnectionTestFixture
{
    [TestCase(false, false)]
    [TestCase(false, true)]
    [TestCase(true, false)]
    [TestCase(true, true)]
    public async Task ExecuteReaderAsync_JoinWithParameters_SendsOneMultipartRequest(bool useFormDataParameters, bool compression)
    {
        var ids = CreateTableName(database: null);
        var labels = CreateTableName(database: null);
        var capture = new CaptureHandler();
        using var http = new HttpClient(capture);
        using var db = new ClickHouseClient(new ClickHouseClientSettings(TestUtilities.GetTestClickHouseClientSettings(compression, useFormDataParameters: useFormDataParameters))
        {
            HttpClient = http,
        });
        var options = new QueryOptions
        {
            ExternalTables =
            [
                Ids(ids, 1, 2, 3),
                new ClickHouseExternalTable(labels,
                [
                    ClickHouseExternalColumn.Create("id", "UInt64", new ulong[] { 1, 3 }),
                    ClickHouseExternalColumn.Create("label", "String", new[] { "one", "three" }),
                ]),
            ],
            ParameterTypeResolver = capture,
            ParameterFormatter = capture,
            AcceptEncoding = compression ? "gzip" : null,
        };
        var parameters = new ClickHouseParameterCollection();
        parameters.AddParameter("minimum", 0);
        parameters.AddParameter("maximum", 3);
        var padding = string.Concat(Enumerable.Repeat("😀", 34000));
        var sql = $"SELECT id, label FROM {ids} INNER JOIN {labels} USING id WHERE id > @minimum AND id <= {{maximum:UInt64}} ORDER BY id /*{padding}*/";

        using var reader = await db.ExecuteReaderAsync(sql, parameters, options);
        var rows = new List<(ulong, string)>();
        while (reader.Read())
            rows.Add(((ulong)reader.GetValue(0), reader.GetString(1)));

        Assert.That(rows, Is.EqualTo(new[] { (1UL, "one"), (3UL, "three") }));
        Assert.That(capture.Requests, Is.EqualTo(1));
        Assert.That(capture.Resolutions, Is.EqualTo(1));
        Assert.That(capture.Formats, Is.EqualTo(2));
        Assert.That(capture.Fields.Count(f => f == "query"), Is.EqualTo(2));
        Assert.That(capture.Fields.Contains("param_minimum"), Is.EqualTo(useFormDataParameters));
        Assert.That(capture.Fields.Contains("param_maximum"), Is.EqualTo(useFormDataParameters));
        var query = HttpUtility.ParseQueryString(capture.Uri.Query);
        Assert.That(query["param_minimum"], Is.EqualTo(useFormDataParameters ? null : "0"));
        Assert.That(query["param_maximum"], Is.EqualTo(useFormDataParameters ? null : "3"));
        Assert.That(query[ids + "_format"], Is.EqualTo("RowBinary"));
        Assert.That(query[labels + "_structure"], Is.EqualTo("`id` UInt64, `label` String"));
        Assert.That(capture.Files, Is.EqualTo(new[] { ids, labels }));
        Assert.That(capture.Encoding, Is.EqualTo(compression ? "gzip" : string.Empty));
    }

    [Test]
    public async Task ExecuteScalarAsync_CommandReused_ReplacesAndClearsTables()
    {
        var name = CreateTableName(database: null);
        using var conn = client.CreateConnection();
        conn.ChangeDatabase(TestUtilities.TestDatabase);
        using var command = conn.CreateCommand($"SELECT sum(number) FROM numbers(6) WHERE number IN (SELECT id FROM {name})");

        command.ExternalTables.Add(Ids(name, 1, 3));
        Assert.That(await command.ExecuteScalarAsync(), Is.EqualTo(4));

        command.ExternalTables[0] = Ids(name, 2, 3);
        Assert.That(await command.ExecuteScalarAsync(), Is.EqualTo(5));

        command.ExternalTables[0] = Ids(name);
        command.CommandText = $"SELECT currentDatabase() FROM (SELECT count() FROM {name})";
        Assert.That(await command.ExecuteScalarAsync(), Is.EqualTo(TestUtilities.TestDatabase));

        command.ExternalTables.Clear();
        command.CommandText = $"EXISTS TABLE {name}";
        Assert.That(await command.ExecuteScalarAsync(), Is.EqualTo(0));
    }

    [Test]
    public async Task ExecuteScalarAsync_StreamCell_ReadsFromCurrentPositionOnEachExecution()
    {
        var name = CreateTableName(database: null);
        using var stream = new MemoryStream(new byte[] { 65, 66, 67 });
        using var command = connection.CreateCommand($"SELECT payload FROM {name}");
        command.ExternalTables.Add(new ClickHouseExternalTable(name, [ClickHouseExternalColumn.Create("payload", "String", new[] { stream })]));

        Assert.That(await command.ExecuteScalarAsync(), Is.EqualTo("ABC"));
        Assert.That(await command.ExecuteScalarAsync(), Is.EqualTo(string.Empty));

        stream.Position = 1;
        Assert.That(await command.ExecuteScalarAsync(), Is.EqualTo("BC"));
    }

    [TestCase("Nullable(UInt8)")]
    [TestCase("Dynamic")]
    public async Task ExecuteReaderAsync_NullableArrayElements_PreservesNullAndZero(string elementType)
    {
        var name = CreateTableName(database: null);
        var items = ClickHouseExternalColumn.Create("items", $"Array({elementType})", new[] { new byte?[] { null, 0, 1 } });
        var options = new QueryOptions { ExternalTables = [new ClickHouseExternalTable(name, [items])] };

        using var reader = await client.ExecuteReaderAsync($"SELECT items FROM {name}", options: options);

        Assert.That(reader.GetEnsureSingleRow()[0], Is.EqualTo(new byte?[] { null, 0, 1 }));
    }

    [Test]
    public async Task ExecuteNonQueryAsync_InsertSelect_PersistsOnlySelectedRows()
    {
        var target = CreateTableName();
        var source = CreateTableName(database: null);
        await client.ExecuteNonQueryAsync($"CREATE TABLE {target} (id UInt64) ENGINE = Memory");
        var options = new QueryOptions { ExternalTables = [Ids(source, 1, 2, 3)] };

        await client.ExecuteNonQueryAsync($"INSERT INTO {target} SELECT id FROM {source} WHERE id > 1", options: options);

        using var result = await client.ExecuteRawResultAsync($"SELECT id FROM {target} ORDER BY id FORMAT TSV");
        Assert.That(await result.ReadAsStringAsync(), Is.EqualTo("2\n3\n"));
    }

    [TestCase("client")]
    [TestCase("query")]
    [TestCase("sql")]
    public async Task ExecuteScalarAsync_QueryCacheEnabled_ReturnsCurrentValues(string scope)
    {
        var name = CreateTableName(database: null);
        var settings = TestUtilities.GetTestClickHouseClientSettings();
        var overrides = new Dictionary<string, object> { ["query_cache_min_query_duration"] = 0 };
        var sql = $"SELECT sum(id) FROM {name}";
        if (scope == "sql")
            sql += " SeTtInGs use_query_cache=1";
        else
            (scope == "client" ? settings.CustomSettings : overrides)["use_query_cache"] = 1;

        using var db = new ClickHouseClient(settings);
        var values = new List<ulong> { 5 };
        IEnumerable<ulong> input = values;
        var options = new QueryOptions
        {
            CustomSettings = overrides,
            ExternalTables = [new ClickHouseExternalTable(name, [ClickHouseExternalColumn.Create("id", "UInt64", input)])],
        };

        Assert.That(await db.ExecuteScalarAsync(sql, options: options), Is.EqualTo(5));

        values[0] = 7;
        Assert.That(await db.ExecuteScalarAsync(sql, options: options), Is.EqualTo(7));

        Assert.That(settings.CustomSettings.ContainsKey("use_query_cache"), Is.EqualTo(scope == "client"));
        Assert.That(overrides.ContainsKey("use_query_cache"), Is.EqualTo(scope == "query"));
        Assert.That(overrides.Keys, Has.None.EqualTo(name + "_format"));
        if (scope != "sql")
            Assert.That((scope == "client" ? settings.CustomSettings : overrides)["use_query_cache"], Is.EqualTo(1));
    }

    [Test]
    public async Task ExecuteScalarAsync_ConcurrentCommandsWithSameName_IsolatesData()
    {
        var name = CreateTableName(database: null);

        var tasks = Enumerable.Range(1, 8).Select(async i =>
        {
            using var command = connection.CreateCommand($"SELECT sum(id) FROM {name}");
            command.ExternalTables.Add(Ids(name, (ulong)i));
            return await command.ExecuteScalarAsync();
        });

        Assert.That(await Task.WhenAll(tasks), Is.EqualTo(Enumerable.Range(1, 8)));
    }

    [Test]
    public async Task ExecuteRawResultAsync_CompositeTypesAndEscapedNames_PreservesValues()
    {
        var name = CreateTableName(database: null);
        var table = new ClickHouseExternalTable(name,
        [
            ClickHouseExternalColumn.Create("a\\` b", "LowCardinality(String)", new[] { "one" }),
            ClickHouseExternalColumn.Create("n", "Nullable(Int32)", new int?[] { null }),
            ClickHouseExternalColumn.Create("items", "Array(UInt64)", new[] { new ulong[] { 7, 9 } }),
            ClickHouseExternalColumn.Create("price", "Decimal(9, 2)", new[] { 12.34m }),
            ClickHouseExternalColumn.Create("state", "Enum8('Variant\\'s, (ok)' = 1)", new[] { "Variant's, (ok)" }),
            ClickHouseExternalColumn.Create("pair", "Tuple(Variant Nullable(UInt8) , label String)", new[] { ((byte)3, "three") }),
            ClickHouseExternalColumn.Create("missing", "Nullable(Nothing)", new[] { DBNull.Value }),
            ClickHouseExternalColumn.Create("empty", "Array(Nothing)", new[] { Array.Empty<DBNull>() }),
            ClickHouseExternalColumn.Create("alias", "BIGINT UNSIGNED", new ulong[] { 11 }),
        ]);
        var options = new QueryOptions { ExternalTables = [table] };

        using var result = await client.ExecuteRawResultAsync($"SELECT `a\\\\\\` b`, isNull(n), items, price, state, pair.label, isNull(missing), empty, alias FROM {name} FORMAT TSVRaw", options);

        Assert.That(await result.ReadAsStringAsync(), Is.EqualTo("one\t1\t[7,9]\t12.34\tVariant's, (ok)\tthree\t1\t[]\t11\n"));
    }

    [Test]
    public async Task ExecuteScalarAsync_SessionDisabledForQuery_LeavesTemporaryTableUnchanged()
    {
        var name = CreateTableName(database: null);
        using var db = TestUtilities.GetTestClickHouseClient(session: true);
        await db.ExecuteNonQueryAsync($"CREATE TEMPORARY TABLE {name} AS SELECT toUInt64(99) AS id");
        var sql = $"SELECT sum(id) FROM {name}";
        var tables = new[] { Ids(name, 15) };

        Assert.ThrowsAsync<InvalidOperationException>(() => db.ExecuteScalarAsync(sql, options: new QueryOptions { ExternalTables = tables }));

        var options = new QueryOptions { ExternalTables = tables, UseSession = false };
        Assert.That(await db.ExecuteScalarAsync(sql, options: options), Is.EqualTo(15));
        Assert.That(await db.ExecuteScalarAsync(sql), Is.EqualTo(99));
    }

    [TestCase(127, "Enum8")]
    [TestCase(-128, "Enum8")]
    [TestCase(128, "Enum16")]
    [TestCase(-129, "Enum16")]
    [TestCase(257, "Enum16")]
    public async Task ExecuteReaderAsync_InferredEnumWidth_PreservesEachRowAndNestedField(int ordinal, string width)
    {
        var name = CreateTableName(database: null);
        var type = FormattableString.Invariant($"Enum('a'=1,'b'={ordinal})");
        var table = new ClickHouseExternalTable(name,
        [
            ClickHouseExternalColumn.Create("state", type, new[] { "a", "a" }),
            ClickHouseExternalColumn.Create("pair", $"Tuple(id UInt8, state {type})", new[] { ((byte)1, "b"), ((byte)2, "a") }),
        ]);
        var options = new QueryOptions { ExternalTables = [table] };
        var sql = $"SELECT toTypeName(state), toString(state), toString(pair.state) FROM {name} ORDER BY pair.id";

        using var reader = await client.ExecuteReaderAsync(sql, options: options);
        var rows = new List<(string, string)>();
        while (reader.Read())
        {
            Assert.That(reader.GetString(0), Does.StartWith(width));
            rows.Add((reader.GetString(1), reader.GetString(2)));
        }

        Assert.That(rows, Is.EqualTo(new[] { ("a", "b"), ("a", "a") }));
    }

    [TestCase("DateTime", 0)]
    [TestCase("DateTime64(3, 'Asia/Tokyo')", 9)]
    public async Task ExecuteScalarAsync_UnspecifiedDateTime_UsesColumnZoneOrUtc(string type, int offset)
    {
        var name = CreateTableName(database: null);
        var value = new DateTime(2025, 1, 1, 12, 0, 0, DateTimeKind.Unspecified);
        var options = new QueryOptions
        {
            ExternalTables = [new ClickHouseExternalTable(name, [ClickHouseExternalColumn.Create("stamp", type, new[] { value })])],
            CustomSettings = new Dictionary<string, object> { ["session_timezone"] = "Europe/Paris" },
        };
        var expected = new DateTimeOffset(value, TimeSpan.FromHours(offset)).ToUnixTimeSeconds();

        var result = await client.ExecuteScalarAsync($"SELECT toUnixTimestamp(stamp) FROM {name}", options: options);

        Assert.That(result, Is.EqualTo(expected));
    }

    [Test]
    public async Task ExecuteReaderAsync_MultipleBlocksAndOversizedRow_PreservesBoundaries()
    {
        var name = CreateTableName(database: null);
        var data = new[] { "skip", new string('a', 262140), "b", new string('c', 300000), "d", "skip" };
        IEnumerable<string> slice = new ArraySegment<string>(data, 1, 4);
        var iterations = 0;
        IEnumerable<int> Generate()
        {
            iterations++;
            for (var i = 1; i <= 4; i++)
                yield return i;
        }

        var columns = new List<ClickHouseExternalColumn>
        {
            ClickHouseExternalColumn.Create("id", "Int32", Generate()),
            ClickHouseExternalColumn.Create("s", "String", slice),
        };
        var table = new ClickHouseExternalTable(name, columns);
        columns.Clear();
        data[2] = "changed";
        var options = new QueryOptions { ExternalTables = [table] };

        for (var i = 0; i < 2; i++)
        {
            using var reader = await client.ExecuteReaderAsync($"SELECT s FROM {name} ORDER BY id", options: options);
            var results = new List<string>();
            while (reader.Read())
                results.Add(reader.GetString(0));
            Assert.That(results, Is.EqualTo(data[1..5]));
        }

        Assert.That(iterations, Is.EqualTo(1));
    }

    [Test]
    public async Task QueryAsync_ExternalTable_MaterializesRows()
    {
        var labels = CreateTableName(database: null);
        using var db = TestUtilities.GetTestClickHouseClient();
        db.RegisterPocoType<LabelRow>();
        var table = new ClickHouseExternalTable(labels,
        [
            ClickHouseExternalColumn.Create("number", "UInt64", new ulong[] { 1, 3 }),
            ClickHouseExternalColumn.Create("label", "String", new[] { "one", "three" }),
        ]);
        var options = new QueryOptions { ExternalTables = [table] };

        var rows = new List<LabelRow>();
        await foreach (var row in db.QueryAsync<LabelRow>($"SELECT number, label FROM {labels} ORDER BY number", options: options))
            rows.Add(row);

        Assert.That(rows.Select(r => (r.Number, r.Label)), Is.EqualTo(new[] { (1UL, "one"), (3UL, "three") }));
    }

    [Test]
    [RequiredFeature(Feature.Json)]
    public async Task ExecuteRawResultAsync_JsonSkipSettingWithTypeNames_PreservesOtherFields()
    {
        var name = CreateTableName(database: null);
        var column = ClickHouseExternalColumn.Create("doc", "JSON(skip Variant, skip Array, max_dynamic_paths = 10, max_dynamic_paths Array(UInt32), ok UInt64)", new[] { """{"Variant":1,"Array":2,"max_dynamic_paths":[4],"ok":3}""" });
        var options = new QueryOptions { ExternalTables = [new ClickHouseExternalTable(name, [column])] };

        using var result = await client.ExecuteRawResultAsync($"SELECT doc.ok, doc.max_dynamic_paths, has(JSONAllPaths(doc), 'Variant'), has(JSONAllPaths(doc), 'Array') FROM {name} FORMAT TSVRaw", options);

        Assert.That(await result.ReadAsStringAsync(), Is.EqualTo("3\t[4]\t0\t0\n"));
    }

    [Test]
    public async Task ExecuteScalarAsync_ReadOnlyProfile_AllowsWhenCacheOffAndRejectsWhenCacheLockedOn()
    {
        if (TestUtilities.TestEnvironment != TestEnv.LocalSingleNode)
            Assert.Ignore("Requires local_single_node environment with access storage.");

        var suffix = Guid.NewGuid().ToString("N");
        var roUser = $"clickhousecs__ext_ro_{suffix}";
        var roCacheUser = $"clickhousecs__ext_ro_cache_{suffix}";
        var password = $"CHCS_{suffix}";
        var tableName = CreateTableName(database: null);

        try
        {
            await client.ExecuteNonQueryAsync($"CREATE USER {roUser} IDENTIFIED WITH sha256_password BY '{password}' SETTINGS readonly = 1");
            await client.ExecuteNonQueryAsync($"CREATE USER {roCacheUser} IDENTIFIED WITH sha256_password BY '{password}' SETTINGS readonly = 1, use_query_cache = 1");

            var options = new QueryOptions { ExternalTables = [Ids(tableName, 2, 3)] };
            var sql = $"SELECT sum(id) FROM {tableName}";

            using (var roClient = CreateReadOnlyClient(roUser, password))
            {
                Assert.That(await roClient.ExecuteScalarAsync(sql, options: options), Is.EqualTo(5));
            }

            using (var roCacheClient = CreateReadOnlyClient(roCacheUser, password))
            {
                var error = Assert.ThrowsAsync<ClickHouseServerException>(() => roCacheClient.ExecuteScalarAsync(sql, options: options));
                Assert.That(error.ErrorCode, Is.EqualTo(164));
            }
        }
        finally
        {
            await client.ExecuteNonQueryAsync($"DROP USER IF EXISTS {roUser}, {roCacheUser}");
        }
    }

    private static ClickHouseClient CreateReadOnlyClient(string username, string password)
    {
        var builder = TestUtilities.GetConnectionStringBuilder();
        builder.Username = username;
        builder.Password = password;
        builder.Compression = true;
        builder.JsonReadMode = JsonReadMode.None;
        builder.JsonWriteMode = JsonWriteMode.None;
        return new ClickHouseClient(new ClickHouseClientSettings(builder)
        {
            CustomHeaders = TestUtilities.GetTestCustomHeaders(),
        });
    }

    private sealed class LabelRow
    {
        [ClickHouseColumn(Name = "number")]
        public ulong Number { get; set; }

        [ClickHouseColumn(Name = "label")]
        public string Label { get; set; }
    }

    private static ClickHouseExternalTable Ids(string name, params ulong[] ids) =>
        new(name, [ClickHouseExternalColumn.Create("id", "UInt64", ids)]);

    private sealed class CaptureHandler() : DelegatingHandler(new HttpClientHandler()), IParameterTypeResolver, IParameterFormatter
    {
        public int Requests { get; private set; }
        public int Resolutions { get; private set; }
        public int Formats { get; private set; }
        public Uri Uri { get; private set; }
        public string Encoding { get; private set; }
        public List<string> Files { get; } = new();
        public List<string> Fields { get; } = new();

        public string ResolveType(Type clrType, object value, string parameterName)
        {
            Resolutions++;
            return "UInt64";
        }

        public string Format(object value, string typeName, string parameterName)
        {
            Formats++;
            return null;
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Requests++;
            Uri = request.RequestUri;
            Encoding = request.Headers.AcceptEncoding.ToString();
            Assert.That(request.Method, Is.EqualTo(HttpMethod.Post));
            Assert.That(request.Content.Headers.ContentEncoding, Is.Empty);
            foreach (var part in (MultipartFormDataContent)request.Content)
            {
                var disposition = part.Headers.ContentDisposition;
                var field = disposition.Name.Trim('"');
                if (disposition.FileName == null)
                {
                    Fields.Add(field);
                    continue;
                }

                Assert.That(disposition.FileName.Trim('"'), Is.EqualTo(field));
                Assert.That(part.Headers.ContentType.MediaType, Is.EqualTo("application/octet-stream"));
                Files.Add(field);
            }

            return base.SendAsync(request, cancellationToken);
        }
    }
}
