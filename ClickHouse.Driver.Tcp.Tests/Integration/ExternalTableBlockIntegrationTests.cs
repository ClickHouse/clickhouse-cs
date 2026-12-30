using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace ClickHouse.Driver.Tcp.Tests.Integration;

[TestFixture]
[Category("Integration")]
public class ExternalTableBlockIntegrationTests
{
    private static readonly CancellationToken None = CancellationToken.None;

    private static string UniqueTableName() => $"tcp_external_blocks_{Guid.NewGuid():N}";

    [Test]
    public async Task QueryAsync_ExternalTableWithTwoRowsPerBlock_PreservesArrayOffsetsAndTheLastRow()
    {
        await using var client = TcpServerFixture.CreateClient();
        string name = UniqueTableName();
        string[][] labels = [["a", "b"], [], ["c"], ["d", "e", "f"], ["g", "h"]];
        var options = new ClickHouseTcpQueryOptions
        {
            ExternalTableMaxRowsPerBlock = 2,
            ExternalTables =
            [
                new(name,
                [
                    ClickHouseTcpColumn.Create("id", "Int32", new[] { 1, 2, 3, 4, 5 }),
                    ClickHouseTcpColumn.Create("labels", "Array(String)", labels),
                ]),
            ],
        };

        var received = new List<string[]>();
        await foreach (object[] row in client.QueryAsync($"SELECT labels FROM {name} ORDER BY id", options, None))
        {
            received.Add((string[])row[0]);
        }

        Assert.That(received, Is.EqualTo(labels));
    }

    [TestCase(0)]
    [TestCase(-1)]
    public async Task ExecuteScalarAsync_NonPositiveExternalTableBlockSize_RejectsItAndKeepsTheSessionUsable(int maxRows)
    {
        await using var client = TcpServerFixture.CreateClient();
        await using IClickHouseTcpSession session = await client.OpenSessionAsync(None);
        string name = UniqueTableName();
        var options = new ClickHouseTcpQueryOptions
        {
            ExternalTableMaxRowsPerBlock = maxRows,
            ExternalTables = [new(name, [ClickHouseTcpColumn.Create("id", "Int32", new[] { 42 })])],
        };
        string sql = $"SELECT id FROM {name}";

        var exception = Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            async () => await session.ExecuteScalarAsync(sql, options, None));
        Assert.That(exception.ActualValue, Is.EqualTo(maxRows));

        object result = await session.ExecuteScalarAsync(sql, options with { ExternalTableMaxRowsPerBlock = 1 }, None);
        Assert.That(result, Is.EqualTo(42));
    }
}
