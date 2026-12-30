using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace ClickHouse.Driver.Tcp.Tests.Integration;

[TestFixture]
[Category("Integration")]
public class ExternalTableSessionTests
{
    private static readonly CancellationToken None = CancellationToken.None;

    private static string UniqueTableName() => $"tcp_external_session_{Guid.NewGuid():N}";

    [Test]
    public async Task ExecuteScalarAsync_TemporaryTableConflictsWithSecondExternalTable_PreservesItsRowsAndSession()
    {
        await using var client = TcpServerFixture.CreateClient();
        await using IClickHouseTcpSession session = await client.OpenSessionAsync(None);
        string temporary = UniqueTableName();
        string other = UniqueTableName();
        var options = new ClickHouseTcpQueryOptions
        {
            ExternalTables =
            [
                new(other, [ClickHouseTcpColumn.Create("id", "Int32", new[] { 10 })]),
                new(temporary, [ClickHouseTcpColumn.Create("id", "Int32", new[] { 2 })]),
            ],
        };
        string sql = $"SELECT sum(id) FROM {temporary}";
        await session.ExecuteAsync($"CREATE TEMPORARY TABLE {temporary} (id Int32)", cancellationToken: None);
        try
        {
            await session.ExecuteAsync($"INSERT INTO {temporary} SELECT toInt32(1)", cancellationToken: None);
            Assert.That(
                async () => await session.ExecuteScalarAsync(sql, options, None),
                Throws.TypeOf<ArgumentException>().With.Message.Contains(temporary));
            Assert.That(await session.ExecuteScalarAsync(sql, cancellationToken: None), Is.EqualTo(1L));
        }
        finally
        {
            if (session.IsOpen)
            {
                await session.ExecuteAsync($"DROP TEMPORARY TABLE IF EXISTS {temporary}", cancellationToken: None);
            }
        }

        Assert.That(await session.ExecuteScalarAsync(sql, options, None), Is.EqualTo(2L));
    }

    [TestCase("DateTime", null, "2024-01-15 05:00:00")]
    [TestCase("DateTime64(3)", null, "2024-01-15 05:00:00.123")]
    [TestCase("DateTime64(3)", "", null)]
    [TestCase("DateTime64(3)", "Europe/Amsterdam", "2024-01-15 09:30:00.123")]
    [TestCase("DateTime64(3, 'UTC')", "Europe/Amsterdam", "2024-01-15 10:30:00.123")]
    public async Task ExecuteScalarAsync_ExternalWallClockAfterSet_PrefersColumnThenSettingsThenSession(
        string typeName,
        string overrideZone,
        string expectedUtc)
    {
        await using var client = TcpServerFixture.CreateClient();
        await using IClickHouseTcpSession session = await client.OpenSessionAsync(None);
        string name = UniqueTableName();
        var clock = new DateTime(2024, 1, 15, 10, 30, 0, 123, DateTimeKind.Unspecified);
        var options = new ClickHouseTcpQueryOptions
        {
            ExternalTables = [new(name, [ClickHouseTcpColumn.Create("ts", typeName, new[] { clock })])],
            Settings = overrideZone is null ? null : new Dictionary<string, string> { ["session_timezone"] = overrideZone },
        };

        expectedUtc ??= (string)await session.ExecuteScalarAsync(
            "SELECT toString(toDateTime64('2024-01-15 10:30:00.123', 3, serverTimeZone()), 'UTC')", cancellationToken: None);
        await session.ExecuteAsync("SET session_timezone = 'Asia/Kolkata'", cancellationToken: None);
        object result = await session.ExecuteScalarAsync($"SELECT toString(ts, 'UTC') FROM {name}", options, None);

        Assert.That(result, Is.EqualTo(expectedUtc));
    }

    [TestCase("client")]
    [TestCase("query")]
    [TestCase("session")]
    [TestCase("sql")]
    public async Task ExecuteScalarAsync_QueryCacheEnabled_UsesCurrentExternalRows(string scope)
    {
        var cache = new Dictionary<string, string> { ["use_query_cache"] = "1" };
        await using var client = new ClickHouseTcpClient(TcpServerFixture.Options() with
        {
            CustomSettings = scope == "client" ? cache : null,
        });
        await using var session = scope == "session" ? await client.OpenSessionAsync(None) : null;
        if (session is not null)
        {
            await session.ExecuteAsync("SET use_query_cache = 1", cancellationToken: None);
        }

        IClickHouseTcpOperations operations = session is null ? client : session;
        string name = UniqueTableName();
        string sql = $"SELECT sum(id) FROM {name}";
        if (scope == "sql")
        {
            sql += " settings use_query_cache = 1";
        }

        foreach (int id in new[] { 1, 2 })
        {
            var options = new ClickHouseTcpQueryOptions
            {
                Settings = scope == "query" ? cache : null,
                ExternalTables = [new(name, [ClickHouseTcpColumn.Create("id", "Int32", new[] { id })])],
            };
            Assert.That(await operations.ExecuteScalarAsync(sql, options, None), Is.EqualTo(id));
            Assert.That(await operations.ExecuteScalarAsync("SELECT toUInt8(getSetting('use_query_cache'))", options, None), Is.Zero);
        }

        Assert.That(cache["use_query_cache"], Is.EqualTo("1"));
    }

    [Test]
    public async Task ExecuteScalarAsync_SessionSuppressesEmptyAggregates_ChecksNamesEvenWithoutTemporaryTables()
    {
        await using var client = TcpServerFixture.CreateClient();
        await using IClickHouseTcpSession session = await client.OpenSessionAsync(None);
        string name = UniqueTableName();
        var options = new ClickHouseTcpQueryOptions
        {
            ExternalTables = [new(name, [ClickHouseTcpColumn.Create("id", "Int32", new[] { 1 })])],
        };
        await session.ExecuteAsync("SET empty_result_for_aggregation_by_empty_set = 1", cancellationToken: None);

        Assert.That(await session.ExecuteScalarAsync($"SELECT id FROM {name}", options, None), Is.EqualTo(1));
        Assert.That(await session.ExecuteScalarAsync("SELECT count() WHERE 0", cancellationToken: None), Is.Null);
    }

    [Test]
    public async Task ExecuteAsync_UnknownEnumLabelInLaterExternalBlock_ReportsLabelAndClosesSession()
    {
        await using var client = TcpServerFixture.CreateClient();
        await using IClickHouseTcpSession session = await client.OpenSessionAsync(None);
        string name = UniqueTableName();
        var options = new ClickHouseTcpQueryOptions
        {
            ExternalTableMaxRowsPerBlock = 1,
            ExternalTables = [new(name, [ClickHouseTcpColumn.Create("v", "Enum8('ok' = 1)", new[] { "ok", "missing" })])],
        };

        Assert.That(
            async () => await session.ExecuteAsync($"SELECT count() FROM {name}", options, None),
            Throws.InstanceOf<ArgumentException>().With.Message.Contains("missing"));
        Assert.That(session.IsOpen, Is.False);
    }
}
