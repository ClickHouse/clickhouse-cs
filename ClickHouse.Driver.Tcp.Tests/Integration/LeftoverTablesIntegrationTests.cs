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
    public async Task DropLeftoverTablesAsync_MixedTables_DropsOnlyTheSuiteNameWithThePrefixInTheCurrentDatabase()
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

            // The suite name of another area, as a table of a running test has it.
            $"tcp_leftover_other_{Guid.NewGuid():N}",
        ];
        string[] all = [.. kept, leftover];

        // The right name and prefix, in another database.
        string otherDatabase = $"tcp_leftover_db_{Guid.NewGuid():N}";
        string inOtherDatabase = $"{otherDatabase}.{prefix}{Guid.NewGuid():N}";

        await using var client = TcpServerFixture.CreateClient();
        try
        {
            foreach (string table in all)
            {
                await client.ExecuteAsync($"CREATE TABLE {table} (value UInt8) ENGINE = Memory", cancellationToken: None);
            }

            await client.ExecuteAsync($"CREATE DATABASE {otherDatabase}", cancellationToken: None);
            await client.ExecuteAsync($"CREATE TABLE {inOtherDatabase} (value UInt8) ENGINE = Memory", cancellationToken: None);

            IReadOnlyList<string> dropped = await TcpServerFixture.DropLeftoverTablesAsync(prefix, None);

            var remaining = new List<string>();
            await foreach (object[] row in client.QueryAsync(
                $"SELECT name FROM system.tables WHERE database = currentDatabase() AND name IN ({string.Join(", ", all.Select(table => $"'{table}'"))})",
                cancellationToken: None))
            {
                remaining.Add((string)row[0]);
            }

            object remainingInOtherDatabase = await client.ExecuteScalarAsync(
                $"SELECT count() FROM system.tables WHERE database = '{otherDatabase}'",
                cancellationToken: None);

            Assert.Multiple(() =>
            {
                Assert.That(dropped, Is.EqualTo(new[] { leftover }));
                Assert.That(remaining, Is.EquivalentTo(kept));
                Assert.That(remainingInOtherDatabase, Is.EqualTo(1UL));
            });
        }
        finally
        {
            try
            {
                await client.ExecuteAsync($"DROP DATABASE IF EXISTS {otherDatabase}", cancellationToken: None);
            }
            finally
            {
                await client.ExecuteAsync($"DROP TABLE IF EXISTS {string.Join(", ", all)}", cancellationToken: None);
            }
        }
    }
}
