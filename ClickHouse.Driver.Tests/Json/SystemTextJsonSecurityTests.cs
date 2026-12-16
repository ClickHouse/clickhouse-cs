using System;
using System.Diagnostics;
using System.IO;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Tests.Json.Models;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Json;

/// <summary>
/// Regression guards for the System.Text.Json security fixes released in 10.0.16.
/// <para>
/// GHSA-mr7c-36pq-2g89 (CVE-2026-136570, https://github.com/advisories/GHSA-mr7c-36pq-2g89): System.Text.Json 10.0.0-10.0.15 cached unmatched JSON property
/// names in the per-type metadata cache without a length limit, so deserializing untrusted JSON with
/// very long unknown property names could exhaust memory. 10.0.16 stops caching names longer than 256
/// characters. The cache test fails against 10.0.15 and passes with 10.0.16.
/// </para>
/// <para>
/// GHSA-jhxf-6qff-p2jg (CVE-2026-128145, https://github.com/advisories/GHSA-jhxf-6qff-p2jg): crafted deeply nested JSON/CBOR could consume excessive CPU
/// during validation. The default MaxDepth (64) guard must reject over-deep input quickly.
/// </para>
/// </summary>
[TestFixture]
public class SystemTextJsonSecurityTests
{
    [Test]
    public void Deserialize_LongUnknownPropertyName_IsNotCachedInTypeMetadata()
    {
        // Warm up the type metadata cache with a known declared property.
        _ = JsonSerializer.Deserialize<PropertyCacheProbe>("{\"Value\":1}");
        var typeInfo = JsonSerializerOptions.Default.GetTypeInfo(typeof(PropertyCacheProbe));
        var initialCacheSize = GetPropertyCacheSize(typeInfo);

        // Unknown property names up to 256 chars are still cached (existing behavior must keep working).
        _ = JsonSerializer.Deserialize<PropertyCacheProbe>("{\"UnknownProperty\":1,\"Value\":42}");

        var afterShortName = GetPropertyCacheSize(typeInfo);
        Assert.That(afterShortName, Is.EqualTo(initialCacheSize + 1),
            "Short unmatched property names should still be cached");

        // Names longer than 256 chars must not be cached (GHSA-mr7c-36pq-2g89 / CVE-2026-136570 — https://github.com/advisories/GHSA-mr7c-36pq-2g89).
        var longName = new string('x', 1000);
        var payload = "{\"" + longName + "\":1,\"Value\":42}";
        _ = JsonSerializer.Deserialize<PropertyCacheProbe>(payload);

        Assert.That(GetPropertyCacheSize(typeInfo), Is.EqualTo(afterShortName),
            "Long unmatched property names must not be cached by System.Text.Json (GHSA-mr7c-36pq-2g89)");
    }

    [Test]
    public void Deserialize_UnknownPropertyNameAtCacheBoundary_FollowsFixedBehavior()
    {
        // Warm up the type metadata cache with a known declared property.
        _ = JsonSerializer.Deserialize<PropertyCacheProbe>("{\"Value\":1}");
        var typeInfo = JsonSerializerOptions.Default.GetTypeInfo(typeof(PropertyCacheProbe));

        // A 256-character unknown property name is still cached.
        var boundaryName = new string('a', 256);
        var beforeBoundary = GetPropertyCacheSize(typeInfo);
        _ = JsonSerializer.Deserialize<PropertyCacheProbe>("{\"" + boundaryName + "\":1,\"Value\":42}");
        var afterBoundary = GetPropertyCacheSize(typeInfo);
        Assert.That(afterBoundary, Is.EqualTo(beforeBoundary + 1),
            "Unknown property names up to 256 characters should still be cached");

        // A 257-character unknown property name must not be cached (GHSA-mr7c-36pq-2g89 / CVE-2026-136570 — https://github.com/advisories/GHSA-mr7c-36pq-2g89).
        var overBoundaryName = new string('b', 257);
        _ = JsonSerializer.Deserialize<PropertyCacheProbe>("{\"" + overBoundaryName + "\":1,\"Value\":42}");
        Assert.That(GetPropertyCacheSize(typeInfo), Is.EqualTo(afterBoundary),
            "Unknown property names longer than 256 characters must not be cached by System.Text.Json (GHSA-mr7c-36pq-2g89)");
    }

    [Test]
    public void Parse_JsonNestedBeyondDefaultMaxDepth_IsRejectedQuickly()
    {
        const int maxDepth = 64;
        var allowed = new string('[', maxDepth) + new string(']', maxDepth);
        var tooDeep = new string('[', maxDepth + 1) + new string(']', maxDepth + 1);

        Assert.DoesNotThrow(() => JsonDocument.Parse(allowed).Dispose());

        var stopwatch = Stopwatch.StartNew();
        Assert.Catch<JsonException>(() => JsonDocument.Parse(tooDeep).Dispose());
        stopwatch.Stop();

        Assert.That(stopwatch.Elapsed, Is.LessThan(TimeSpan.FromSeconds(5)),
            "Over-deep JSON must be rejected without excessive CPU work (GHSA-jhxf-6qff-p2jg)");
    }

    [Test]
    public void JsonType_StringWriteMode_SerializesPocoToUnchangedJson()
    {
        var jsonType = TypeConverter.ParseClickHouseType("Json", TypeSettings.Default);

        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream, leaveOpen: true);
        jsonType.Write(writer, new GoldenJsonPoco());

        stream.Position = 0;
        using var reader = new BinaryReader(stream, Encoding.UTF8);
        var json = reader.ReadString();

        Assert.That(json, Is.EqualTo("{\"id\":42,\"name\":\"Alice\",\"tags\":[\"a\",\"b\"]}"));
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
