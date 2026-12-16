using System.Diagnostics;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using ClickHouse.Driver.IntegrationTests.Json.Models;
using ClickHouse.Driver.Tests;
using ClickHouse.Driver.Utility;

namespace ClickHouse.Driver.IntegrationTests.Json;

/// <summary>
/// End-to-end regression guards for the System.Text.Json security fixes released in 10.0.16:
/// the JSON payload is stored in and read back from a real ClickHouse server before being handed to
/// System.Text.Json, so the test covers the actual driver/server round-trip, not only the serializer.
/// Advisories: GHSA-mr7c-36pq-2g89 (https://github.com/advisories/GHSA-mr7c-36pq-2g89) and
/// GHSA-jhxf-6qff-p2jg (https://github.com/advisories/GHSA-jhxf-6qff-p2jg).
/// </summary>
[TestFixture]
public class SystemTextJsonE2ESecurityTests
{
    [Test]
    public async Task JsonRoundtrip_LongUnknownPropertyName_IsNotCachedInTypeMetadata()
    {
        using var connection = TestUtilities.GetTestClickHouseConnection();
        var table = TestUtilities.CreateTableName("e2e_stj_cache");
        var longName = new string('x', 1000);
        var payload = "{\"" + longName + "\":1,\"Value\":42}";

        try
        {
            await connection.ExecuteStatementAsync($"CREATE TABLE {table} (id UInt32, data String) ENGINE = Memory");

            using var client = TestUtilities.GetTestClickHouseClient();
            await client.InsertBinaryAsync(table, ["id", "data"], [new object[] { 1u, payload }]);
            var storedJson = (string)await client.ExecuteScalarAsync($"SELECT data FROM {table} LIMIT 1");

            // Warm up the type metadata cache with a declared property.
            _ = JsonSerializer.Deserialize<E2EPropertyCacheProbe>("{\"Value\":1}");
            var typeInfo = JsonSerializerOptions.Default.GetTypeInfo(typeof(E2EPropertyCacheProbe));
            var initialCacheSize = GetPropertyCacheSize(typeInfo);

            var result = JsonSerializer.Deserialize<E2EPropertyCacheProbe>(storedJson);

            Assert.That(result, Is.Not.Null);
            using (Assert.EnterMultipleScope())
            {
                Assert.That(result!.Value, Is.EqualTo(42));
                Assert.That(GetPropertyCacheSize(typeInfo), Is.EqualTo(initialCacheSize),
                    "Long unmatched property names read back from ClickHouse must not be cached by System.Text.Json (GHSA-mr7c-36pq-2g89)");
            }
        }
        finally
        {
            using var cleanup = TestUtilities.GetTestClickHouseClient();
            await cleanup.ExecuteNonQueryAsync($"DROP TABLE IF EXISTS {table}");
        }
    }

    [Test]
    public async Task JsonPayload_RoundtrippedThroughClickHouse_OverDeepNesting_IsRejectedQuickly()
    {
        const int maxDepth = 64;
        var allowed = new string('[', maxDepth) + new string(']', maxDepth);
        var tooDeep = new string('[', maxDepth + 1) + new string(']', maxDepth + 1);

        using var connection = TestUtilities.GetTestClickHouseConnection();
        var table = TestUtilities.CreateTableName("e2e_stj_depth");

        try
        {
            await connection.ExecuteStatementAsync($"CREATE TABLE {table} (id UInt32, data String) ENGINE = Memory");

            using var client = TestUtilities.GetTestClickHouseClient();
            await client.InsertBinaryAsync(table, ["id", "data"],
            [
                new object[] { 1u, allowed },
                [2u, tooDeep],
            ]);
            using var reader = await client.ExecuteReaderAsync($"SELECT id, data FROM {table} ORDER BY id");

            Assert.That(reader.Read(), Is.True);
            using var allowedDocument = JsonDocument.Parse(reader.GetString(1));

            Assert.That(reader.Read(), Is.True);
            var storedTooDeep = reader.GetString(1);

            var stopwatch = Stopwatch.StartNew();
            Assert.Catch<JsonException>(() => JsonDocument.Parse(storedTooDeep).Dispose());
            stopwatch.Stop();

            Assert.That(stopwatch.Elapsed, Is.LessThan(TimeSpan.FromSeconds(5)),
                "Over-deep JSON read back from ClickHouse must be rejected without excessive CPU work (GHSA-jhxf-6qff-p2jg)");
        }
        finally
        {
            using var cleanup = TestUtilities.GetTestClickHouseClient();
            await cleanup.ExecuteNonQueryAsync($"DROP TABLE IF EXISTS {table}");
        }
    }

    private static int GetPropertyCacheSize(JsonTypeInfo typeInfo)
    {
        // System.Text.Json does not expose the unmatched-property-name cache publicly; the private
        // _utf8PropertyCache array on JsonTypeInfo grows by one entry per cached unknown name.
        var field = typeof(JsonTypeInfo).GetField("_utf8PropertyCache", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("System.Text.Json internals changed: JsonTypeInfo._utf8PropertyCache was not found.");
        return ((Array)field.GetValue(typeInfo)!).Length;
    }
}
