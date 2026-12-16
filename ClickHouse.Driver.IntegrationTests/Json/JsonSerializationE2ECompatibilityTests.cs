using System.Text.Json.Nodes;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.IntegrationTests.Json.Models;
using ClickHouse.Driver.Tests;
using ClickHouse.Driver.Tests.Attributes;
using ClickHouse.Driver.Utility;

namespace ClickHouse.Driver.IntegrationTests.Json;

/// <summary>
/// End-to-end golden compatibility test: the driver's JSON write/read path must preserve the same
/// payload when stored in and read back from a real ClickHouse server after the System.Text.Json update.
/// </summary>
[TestFixture]
public class JsonSerializationE2ECompatibilityTests
{
    [Test]
    [RequiredFeature(Feature.Json)]
    public async Task JsonColumnRoundtrip_RichPoco_PreservesUnchangedValues()
    {
        using var connection = TestUtilities.GetTestClickHouseConnection();
        var table = TestUtilities.CreateTableName("e2e_stj_golden");

        try
        {
            await connection.ExecuteStatementAsync($"CREATE TABLE {table} (id UInt32, data JSON) ENGINE = Memory");

            using var client = TestUtilities.GetTestClickHouseClient();
            await client.InsertBinaryAsync(table, ["id", "data"], [new object[] { 1u, new E2EJsonPayload() }]);

            using var reader = await client.ExecuteReaderAsync($"SELECT data FROM {table} LIMIT 1");
            Assert.That(reader.Read(), Is.True);

            var result = (JsonObject)reader.GetValue(0);
            Assert.That(result.Count, Is.EqualTo(3));
            using (Assert.EnterMultipleScope())
            {
                Assert.That(result["id"]!.GetValue<long>(), Is.EqualTo(42));
                Assert.That(result["name"]!.GetValue<string>(), Is.EqualTo("Alice"));
            }
            var tags = (JsonArray)result["tags"]!;
            Assert.That(tags.Count, Is.EqualTo(2));
            using (Assert.EnterMultipleScope())
            {
                Assert.That(tags[0]!.GetValue<string>(), Is.EqualTo("a"));
                Assert.That(tags[1]!.GetValue<string>(), Is.EqualTo("b"));
            }
        }
        finally
        {
            using var cleanup = TestUtilities.GetTestClickHouseClient();
            await cleanup.ExecuteNonQueryAsync($"DROP TABLE IF EXISTS {table}");
        }
    }
}
