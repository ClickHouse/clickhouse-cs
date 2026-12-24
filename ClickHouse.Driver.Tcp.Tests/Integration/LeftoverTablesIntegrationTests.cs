using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace ClickHouse.Driver.Tcp.Tests.Integration;

[TestFixture]
[Category("Integration")]
public class LeftoverTablesIntegrationTests
{
    private static readonly CancellationToken None = CancellationToken.None;

    [Test]
    public async Task DropLeftoverTablesAsync_TablesOfTheSuiteNameAndOtherNames_DropsOnlyTheSuiteName()
    {
        // A prefix of this test only, so that the call cannot drop the tables of other tests.
        string prefix = $"tcp_leftover_test_{Guid.NewGuid():N}_";
        string guid = Guid.NewGuid().ToString("N");
        string leftover = $"{prefix}{guid}";
        string[] kept =
        [
            $"{prefix}no_guid",
            $"{prefix}{guid[1..]}",
            $"{prefix}{guid}0",
        ];

        await using var client = TcpServerFixture.CreateClient();
        try
        {
            foreach (string table in kept.Append(leftover))
            {
                await client.ExecuteAsync($"CREATE TABLE {table} (value UInt8) ENGINE = Memory", cancellationToken: None);
            }

            IReadOnlyList<string> dropped = await TcpServerFixture.DropLeftoverTablesAsync(prefix, None);

            var remaining = new List<string>();
            await foreach (object[] row in client.QueryAsync(
                $"SELECT name FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '{prefix}')",
                cancellationToken: None))
            {
                remaining.Add((string)row[0]);
            }

            Assert.Multiple(() =>
            {
                Assert.That(dropped, Is.EqualTo(new[] { leftover }));
                Assert.That(remaining, Is.EquivalentTo(kept));
            });
        }
        finally
        {
            foreach (string table in kept.Append(leftover))
            {
                await client.ExecuteAsync($"DROP TABLE IF EXISTS {table}", cancellationToken: None);
            }
        }
    }
}
