using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Tcp.Protocol;

namespace ClickHouse.Driver.Tcp.Tests.Integration;

[TestFixture]
[Category("Integration")]
public class ExternalTableIntegrationTests
{
    private static readonly CancellationToken None = CancellationToken.None;

    private static string UniqueTableName() => $"tcp_external_test_{Guid.NewGuid():N}";

    [Test]
    public async Task QueryAsync_TwoExternalTablesAndAParameter_JoinsAndFiltersTheRows()
    {
        await using var client = TcpServerFixture.CreateClient();
        string scores = UniqueTableName();
        string names = UniqueTableName();
        var options = new ClickHouseTcpQueryOptions
        {
            ExternalTables =
            [
                new(scores,
                [
                    ClickHouseTcpColumn.Create("id", "UInt64", new ulong[] { 1, 2, 3, 4 }),
                    ClickHouseTcpColumn.Create("score", "Int32", new[] { 5, 10, 15, 20 }),
                ]),
                new(names,
                [
                    ClickHouseTcpColumn.Create("id", "UInt64", new ulong[] { 3, 1, 2 }),
                    ClickHouseTcpColumn.Create("label", "Nullable(String)", new[] { null, "Ada", "Grace" }),
                ]),
            ],
            Parameters = new ClickHouseTcpParameterCollection { { "min_score", 10 } },
        };

        var results = new List<string>();
        string sql = $"SELECT ifNull(label, 'unknown') FROM {scores} INNER JOIN {names} USING (id) " +
            "WHERE score >= {min_score:Int32} ORDER BY id";
        await foreach (object[] row in client.QueryAsync(sql, options, None))
        {
            results.Add((string)row[0]);
        }

        Assert.That(results, Is.EqualTo(new[] { "Grace", "unknown" }));
    }

    private static IEnumerable<TestCaseData> VariantValues()
    {
        yield return new TestCaseData("Variant(UInt64, String)", new object[] { 42UL, "Ada", null });
        yield return new TestCaseData("Variant(Array(UInt32), Array(int))", new object[] { new uint[] { 5 }, new[] { -1 }, null });
        yield return new TestCaseData("Variant(SimpleAggregateFunction(max, UInt32), String)", new object[] { 5U, "Ada", null });
        yield return new TestCaseData("Variant(Tuple(x UInt32), Tuple(x int))", new object[] { ValueTuple.Create(5U), ValueTuple.Create(-1), null });
        yield return new TestCaseData("Variant(Tuple(`A x` Int32), Tuple(B UInt32))", new object[] { ValueTuple.Create(5U), ValueTuple.Create(-1), null });
        yield return new TestCaseData("Variant(Tuple(`A` Int32), Tuple(B UInt32))", new object[] { ValueTuple.Create(5U), ValueTuple.Create(-1), null });
        yield return new TestCaseData("Variant(Tuple(`All` Int32), Tuple(B UInt32))", new object[] { ValueTuple.Create(5U), ValueTuple.Create(-1), null });
        yield return new TestCaseData("Variant(Tuple(`A``x` Int32), Tuple(`A]` UInt32))", new object[] { ValueTuple.Create(5U), ValueTuple.Create(-1), null });
        yield return new TestCaseData("Variant(Tuple(\"A, x\" Int32), Tuple(B UInt32))", new object[] { ValueTuple.Create(5U), ValueTuple.Create(-1), null });
        yield return new TestCaseData("Variant(Tuple(`\U00010000` Int32), Tuple(`\uFF10` UInt32))", new object[] { ValueTuple.Create(5U), ValueTuple.Create(-1), null });
        yield return new TestCaseData("Variant(Array(Variant(UInt64, String)), UInt32)", new object[] { new object[] { 42UL, "Ada" }, 5U, null });
        yield return new TestCaseData("Variant(Array(Decimal(9, 2)), Array(Decimal128(2)))", new object[] { new[] { 1.23m }, new[] { ClickHouseTcpDecimal.FromDecimal(4.56m) }, null });
        yield return new TestCaseData("Variant(Array(Enum('a' = 1)), Array(Enum16('b' = 300)))", new object[] { new sbyte[] { 1 }, new short[] { 300 }, null });
        yield return new TestCaseData("Variant(Tuple(Enum8('a'=1), Int32), Tuple(Enum8('a' = 1), UInt32))", new object[] { ((sbyte)1, 5U), ((sbyte)1, -1), null });
        yield return new TestCaseData("Variant(Tuple(Enum8('a' = 2, 'z' = 1), Int32), Tuple(Enum8('m' = 1, 'n' = 2), UInt32))", new object[] { ((sbyte)1, 5U), ((sbyte)2, -1), null });
        yield return new TestCaseData("Variant(Tuple(Decimal(9,02), UInt32), Tuple(Decimal(9,2), Int32))", new object[] { (1.23m, 5U), (4.56m, -1), null });
        yield return new TestCaseData("Variant(Tuple(Int32(5), UInt32), Tuple(Int32, Int32))", new object[] { (1, 5U), (2, -1), null });
        yield return new TestCaseData("Variant(Tuple(DateTime(), UInt32), Tuple(DateTime, Int32))", new object[] { (1U, 5U), (2U, -1), null });
        yield return new TestCaseData("Variant(Tuple(DateTime64(3, ''), Int32), Tuple(DateTime64(3), UInt32))", new object[] { (1L, 5U), (2L, -1), null });
    }

    [TestCaseSource(nameof(VariantValues))]
    public async Task QueryAsync_ExternalVariantInCallerOrder_UsesServerDiscriminators(string typeName, object[] values)
    {
        await using var client = TcpServerFixture.CreateClient();
        string table = UniqueTableName();
        var options = new ClickHouseTcpQueryOptions
        {
            ExternalTables =
            [
                new(table,
                [
                    ClickHouseTcpColumn.Create("id", "Int32", new[] { 1, 2, 3 }),
                    ClickHouseTcpColumn.Create("value", typeName, values),
                ]),
            ],
        };

        var received = new List<object>();
        await foreach (object[] row in client.QueryAsync($"SELECT value FROM {table} ORDER BY id", options, None))
        {
            received.Add(row[0]);
        }

        Assert.That(received, Is.EqualTo(values));
    }

    [Test]
    public async Task ExecuteScalarAsync_EmptyExternalTable_KeepsTheSchemaAndAcceptsAnotherTable()
    {
        await using var client = TcpServerFixture.CreateClient();
        string empty = UniqueTableName();
        string populated = UniqueTableName();
        var options = new ClickHouseTcpQueryOptions
        {
            ExternalTables =
            [
                new(empty, [ClickHouseTcpColumn.Create("id", "Int32", Array.Empty<int>())]),
                new(populated, [ClickHouseTcpColumn.Create("id", "Int32", new[] { 7, 11 })]),
            ],
        };

        object result = await client.ExecuteScalarAsync(
            $"SELECT sum(id) FROM {populated} WHERE id NOT IN (SELECT id FROM {empty})", options, None);

        Assert.That(result, Is.EqualTo(18L));
    }

    [TestCase("DateTime", "2024-01-15 05:00:00")]
    [TestCase("DateTime('UTC')", "2024-01-15 10:30:00")]
    public async Task ExecuteScalarAsync_ExternalWallClock_UsesSessionTimezoneUnlessTheColumnSpecifiesOne(
        string typeName,
        string expectedUtc)
    {
        await using var client = TcpServerFixture.CreateClient();
        string table = UniqueTableName();
        var clock = new DateTime(2024, 1, 15, 10, 30, 0, DateTimeKind.Unspecified);
        var options = new ClickHouseTcpQueryOptions
        {
            Settings = new Dictionary<string, string> { ["session_timezone"] = "Asia/Kolkata" },
            ExternalTables = [new(table, [ClickHouseTcpColumn.Create("ts", typeName, new[] { clock })])],
        };
        TcpServerFixture.SkipIfCloudLocksASetting(options.Settings);

        object utc = await client.ExecuteScalarAsync($"SELECT toString(ts, 'UTC') FROM {table}", options, None);

        Assert.That(utc, Is.EqualTo(expectedUtc));
    }

    [TestCase("none")]
    [TestCase("lz4")]
    [TestCase("zstd")]
    public async Task StreamAsync_ExternalTableLargerThanOneBlock_ReturnsEveryValue(string compression)
    {
        await using var client = new ClickHouseTcpClient(TcpServerFixture.Options() with
        {
            Compressor = ClickHouseTcpClientOptions.ResolveCompressor(compression),
        });
        string table = UniqueTableName();
        int[] ids = Enumerable.Range(1, ClickHouseTcpConnection.DefaultMaxRowsPerBlock + 3).ToArray();
        var options = new ClickHouseTcpQueryOptions
        {
            ExternalTables = [new(table, [ClickHouseTcpColumn.Create("id", "Int32", ids)])],
        };

        var received = new List<int>(ids.Length);
        await foreach (Block block in client.StreamAsync($"SELECT id FROM {table} ORDER BY id", options, None))
        {
            received.AddRange(block.Column<int>("id").Values);
        }

        Assert.That(received, Is.EqualTo(ids));
    }

    [Test]
    public async Task ExecuteAsync_InsertSelectFromExternalTable_OnlyTheTargetRemainsInTheSession()
    {
        await using var client = TcpServerFixture.CreateClient();
        await using IClickHouseTcpSession session = await client.OpenSessionAsync(None);
        string source = UniqueTableName();
        string target = UniqueTableName();
        var options = new ClickHouseTcpQueryOptions
        {
            ExternalTables = [new(source, [ClickHouseTcpColumn.Create("id", "UInt64", new ulong[] { 2, 7 })])],
        };

        await session.ExecuteAsync($"CREATE TEMPORARY TABLE {target} (id UInt64)", cancellationToken: None);
        try
        {
            await session.ExecuteAsync($"INSERT INTO {target} SELECT id FROM {source}", options, None);
            Assert.That(await session.ExecuteScalarAsync($"SELECT sum(id) FROM {target}", cancellationToken: None), Is.EqualTo(9UL));
            Assert.That(await session.ExecuteScalarAsync($"EXISTS TABLE {source}", cancellationToken: None), Is.Zero);
        }
        finally
        {
            if (session.IsOpen)
            {
                await session.ExecuteAsync($"DROP TEMPORARY TABLE IF EXISTS {target}", cancellationToken: None);
            }
        }
    }

    private static IEnumerable<TestCaseData> InvalidTables()
    {
        static ClickHouseTcpExternalTable ValidTable()
            => new(UniqueTableName(), [ClickHouseTcpColumn.Create("id", "Int32", new[] { 7 })]);

        yield return new TestCaseData(ValidTable(), null).SetName("{m}(null table)");
        var first = ValidTable();
        var duplicate = new ClickHouseTcpExternalTable(first.Name, [ClickHouseTcpColumn.Create("other", "Int32", new[] { 9 })]);
        yield return new TestCaseData(first, duplicate).SetName("{m}(duplicate table name)");
        foreach (string type in new[] { "UnknownType", "FixedString(0)", "UInt64" })
        {
            var second = new ClickHouseTcpExternalTable(UniqueTableName(), [ClickHouseTcpColumn.Create("id", type, new[] { "text" })]);
            yield return new TestCaseData(ValidTable(), second).SetName($"{{m}}(string values as {type})");
        }
    }

    [TestCase("DateTime(3)", "DateTime64(scale)")]
    [TestCase("DateTime(3, 'UTC')", "DateTime64(scale)")]
    [TestCase("DateTime(UTC)", "DateTime64(scale)")]
    [TestCase("Array(TIMESTAMP(3))", "DateTime64(scale)")]
    [TestCase("Time(3)", "Time64(scale)")]
    public async Task ExecuteAsync_InvalidExternalTimeArguments_RejectsBeforeUploadAndKeepsTheSessionUsable(
        string typeName,
        string replacement)
    {
        await using var client = TcpServerFixture.CreateClient();
        await using IClickHouseTcpSession session = await client.OpenSessionAsync(None);
        string table = UniqueTableName();
        using IColumn column = typeName switch
        {
            "Time(3)" => ClickHouseTcpColumn.Create("value", typeName, new[] { 1 }),
            "Array(TIMESTAMP(3))" => ClickHouseTcpColumn.Create("value", typeName, new[] { new uint[] { 1 } }),
            _ => ClickHouseTcpColumn.Create("value", typeName, new uint[] { 1 }),
        };
        var options = new ClickHouseTcpQueryOptions { ExternalTables = [new(table, [column])] };

        Assert.That(
            async () => await session.ExecuteAsync($"SELECT value FROM {table}", options, None),
            Throws.TypeOf<ArgumentException>().With.Message.Contains($"Use {replacement}"));
        Assert.That(await session.ExecuteScalarAsync("SELECT 1", cancellationToken: None), Is.EqualTo(1));
    }

    [TestCaseSource(nameof(InvalidTables))]
    public async Task ExecuteAsync_InvalidSecondExternalTable_RejectsBothBeforeSendingAndKeepsTheSessionUsable(
        ClickHouseTcpExternalTable first,
        ClickHouseTcpExternalTable second)
    {
        await using var client = TcpServerFixture.CreateClient();
        await using IClickHouseTcpSession session = await client.OpenSessionAsync(None);
        var options = new ClickHouseTcpQueryOptions { ExternalTables = [first, second] };
        string sql = $"SELECT id FROM {first.Name}";

        Assert.That(async () => await session.ExecuteAsync(sql, options, None), Throws.InstanceOf<ArgumentException>());
        object value = await session.ExecuteScalarAsync(sql, options with { ExternalTables = [first] }, None);
        Assert.That(value, Is.EqualTo(7));
    }

    [TestCase("Variant(int, Int32)", "duplicate alternative 'Int32'")]
    [TestCase("Variant(Tuple(`\\xC3\\xA9` Int32), Tuple(`Å` UInt32))", "literal Unicode")]
    [TestCase("Variant(SimpleAggregateFunction(max, UInt32), SimpleAggregateFunction(min, Int32))", "ambiguous alternative order")]
    [TestCase("Variant(Tuple(DateTime('UTC'), Int32), Tuple(DateTime('Europe/Paris'), UInt32))", "ambiguous alternative order")]
    [TestCase("Variant(Tuple(DateTime64(3, 'UTC'), Int32), Tuple(DateTime64(3, 'Europe/Paris'), UInt32))", "ambiguous alternative order")]
    [TestCase("Variant(Tuple(`True` Int32), Tuple(Z UInt32))", "quote field 'True' differently")]
    public async Task ExecuteAsync_AmbiguousExternalVariantAlternatives_ReportsTheCause(string typeName, string cause)
    {
        await using var client = TcpServerFixture.CreateClient();
        string table = UniqueTableName();
        var options = new ClickHouseTcpQueryOptions
        {
            ExternalTables = [new(table, [ClickHouseTcpColumn.Create("value", typeName, new object[] { 1 })])],
        };

        Assert.That(
            async () => await client.ExecuteAsync($"SELECT value FROM {table}", options, None),
            Throws.TypeOf<ArgumentException>().With.Message.Contains(cause));
    }

    [Test]
    public async Task ExecuteAsync_InvalidValueInSecondExternalBlock_ClosesTheSession()
    {
        await using var client = TcpServerFixture.CreateClient();
        await using IClickHouseTcpSession session = await client.OpenSessionAsync(None);
        string table = UniqueTableName();
        byte[][] values = Enumerable.Repeat(new byte[] { 1 }, ClickHouseTcpConnection.DefaultMaxRowsPerBlock + 1).ToArray();
        values[^1] = [1, 2];
        var options = new ClickHouseTcpQueryOptions
        {
            ExternalTables = [new(table, [ClickHouseTcpColumn.Create("value", "FixedString(1)", values)])],
        };

        Assert.That(
            async () => await session.ExecuteAsync($"SELECT count() FROM {table}", options, None),
            Throws.InstanceOf<ArgumentException>().With.Message.Contains("FixedString(1)"));
        Assert.That(session.IsOpen, Is.False);
    }
}
