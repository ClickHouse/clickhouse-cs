using System;
using System.Collections;
using System.Collections.Generic;
using System.IO;
using System.Runtime.Serialization;
using System.Text.Json.Nodes;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

/// <summary>
/// Pins the rule for a JSON typed path of a map type whose row repeats a key. A ClickHouse map
/// may hold the same key twice and the server sends both pairs, but a map path reads into a
/// <see cref="JsonObject"/>, which cannot hold two values for one key. The pair cannot be kept,
/// whatever <c>MapReadMode</c> is, so the read throws unless <c>AllowDuplicateJsonKeys</c> lets it
/// keep the last value — the same rule the reader applies to an overlapping JSON path.
/// </summary>
/// <remarks>
/// The row is decoded from bytes rather than read back from a server because a map path is typed
/// by the column and the repeated pair has to reach the reader exactly as the server would send
/// it; <c>JsonReadMode.String</c> and a top-level map column are covered for contrast.
/// </remarks>
[TestFixture]
public class JsonRepeatedMapKeyReadTests
{
    public enum MapShape
    {
        MapPath,
        NestedPathMap,
        MapValueMap,
        ArrayOfMaps,
    }

    public static IEnumerable<TestCaseData> Cases()
    {
        // The default read of a map path loses the first pair without a word today.
        yield return Case("MapPath_ShouldThrow", MapShape.MapPath, "JSON(v Map(String, UInt8))", "v", "k");

        // The map read mode picks the representation of a Map column, but a map path always reads
        // as a JsonObject, so the pair still cannot be kept.
        yield return Case("MapPathWithKeyValuePairs_ShouldThrow", MapShape.MapPath, "JSON(v Map(String, UInt8))", "v", "k",
            mapReadMode: MapReadMode.KeyValuePairs);

        // A nested path names the map it has to report, not the first key under it.
        yield return Case("NestedPathMap_ShouldThrow", MapShape.NestedPathMap, "JSON(`a.v` Map(String, UInt8))", "a.v", "k");

        // A map holding a map: the repeated key is one level down, in the inner map.
        yield return Case("MapValueMap_ShouldThrow", MapShape.MapValueMap, "JSON(v Map(String, Map(String, UInt8)))", "v.inner", "k");

        // A map in an array: the path names the element which holds it.
        yield return Case("ArrayOfMaps_ShouldThrow", MapShape.ArrayOfMaps, "JSON(arr Array(Map(String, UInt8)))", "arr[0]", "k");

        // AllowDuplicateJsonKeys keeps the read working, lossily: the last pair wins.
        yield return Case("MapPathWithDuplicateKeysAllowed", MapShape.MapPath, "JSON(v Map(String, UInt8))", "v", "k",
            expectedJson: "{\"v\":{\"k\":22}}", allowDuplicateJsonKeys: true);

        yield return Case("NestedPathMapWithDuplicateKeysAllowed", MapShape.NestedPathMap, "JSON(`a.v` Map(String, UInt8))", "a.v", "k",
            expectedJson: "{\"a\":{\"v\":{\"k\":22}}}", allowDuplicateJsonKeys: true);

        yield return Case("MapValueMapWithDuplicateKeysAllowed", MapShape.MapValueMap, "JSON(v Map(String, Map(String, UInt8)))", "v.inner", "k",
            expectedJson: "{\"v\":{\"inner\":{\"k\":22}}}", allowDuplicateJsonKeys: true);

        yield return Case("ArrayOfMapsWithDuplicateKeysAllowed", MapShape.ArrayOfMaps, "JSON(arr Array(Map(String, UInt8)))", "arr[0]", "k",
            expectedJson: "{\"arr\":[{\"k\":22}]}", allowDuplicateJsonKeys: true);
    }

    private static TestCaseData Case(
        string name,
        MapShape shape,
        string columnType,
        string expectedPath,
        string expectedKey,
        string expectedJson = null,
        bool allowDuplicateJsonKeys = false,
        MapReadMode mapReadMode = MapReadMode.Dictionary)
        => new TestCaseData(shape, columnType, expectedPath, expectedKey, expectedJson, allowDuplicateJsonKeys, mapReadMode)
        { TestName = name };

    [Test]
    [TestCaseSource(nameof(Cases))]
    public void Read_WithRepeatedMapKey_ShouldThrowOrKeepTheLastPairWhenAllowed(
        MapShape shape, string columnType, string expectedPath, string expectedKey, string expectedJson,
        bool allowDuplicateJsonKeys, MapReadMode mapReadMode)
    {
        if (expectedJson is not null)
        {
            Assert.That(
                ReadJsonRow(columnType, shape, allowDuplicateJsonKeys, mapReadMode).ToJsonString(),
                Is.EqualTo(expectedJson));
            return;
        }

        var exception = Assert.Throws<SerializationException>(
            () => ReadJsonRow(columnType, shape, allowDuplicateJsonKeys, mapReadMode));

        Assert.That(exception.Message, Does.Contain($"'{expectedPath}'"), exception.Message);
        Assert.That(exception.Message, Does.Contain($"'{expectedKey}'"), exception.Message);
    }

    /// <summary>
    /// JsonReadMode.String returns the server's text untouched, so a repeated map key survives.
    /// </summary>
    [Test]
    public void Read_WithJsonReadModeString_ShouldKeepTheServerText()
    {
        const string text = "{\"v\":{\"k\":11,\"k\":22}}";
        var settings = TypeSettings.Default with { jsonReadMode = JsonReadMode.String };
        var type = (JsonType)TypeConverter.ParseClickHouseType("JSON(v Map(String, UInt8))", settings);

        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream);
        writer.Write(text);
        stream.Seek(0, SeekOrigin.Begin);

        using var reader = new ExtendedBinaryReader(stream);
        Assert.That(type.Read(reader), Is.EqualTo(text));
    }

    /// <summary>
    /// A top-level Map column keeps its documented behavior: the default mode keeps the last value
    /// of a repeated key, and <see cref="MapReadMode.KeyValuePairs"/> keeps every pair.
    /// </summary>
    [Test]
    public void Read_TopLevelMapColumn_ShouldKeepTheDocumentedRepresentations()
    {
        var dictionary = (IDictionary)ReadMapColumn(MapReadMode.Dictionary);
        Assert.That(dictionary.Count, Is.EqualTo(1));
        Assert.That(dictionary["k"], Is.EqualTo((byte)22));

        var pairs = (IEnumerable)ReadMapColumn(MapReadMode.KeyValuePairs);
        var values = new List<byte>();
        foreach (KeyValuePair<string, byte> pair in pairs)
            values.Add(pair.Value);

        Assert.That(values, Is.EqualTo(new byte[] { 11, 22 }));
    }

    private static object ReadMapColumn(MapReadMode mapReadMode)
    {
        var settings = TypeSettings.Default with { mapReadMode = mapReadMode };
        var type = TypeConverter.ParseClickHouseType("Map(String, UInt8)", settings);

        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream);
        WriteRepeatedKeyMap(writer, type);

        stream.Seek(0, SeekOrigin.Begin);
        using var reader = new ExtendedBinaryReader(stream);
        return type.Read(reader);
    }

    /// <summary>
    /// Decodes one JSON column value which has a single field holding a map with the key "k"
    /// repeated.
    /// </summary>
    private static JsonObject ReadJsonRow(
        string columnType, MapShape shape, bool allowDuplicateJsonKeys, MapReadMode mapReadMode)
    {
        var settings = TypeSettings.Default with
        {
            allowDuplicateJsonKeys = allowDuplicateJsonKeys,
            mapReadMode = mapReadMode,
        };
        var type = (JsonType)TypeConverter.ParseClickHouseType(columnType, settings);

        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream);
        writer.Write7BitEncodedInt(1);

        switch (shape)
        {
            case MapShape.MapPath:
                writer.Write("v");
                WriteRepeatedKeyMap(writer, type.HintedTypes["v"]);
                break;

            case MapShape.NestedPathMap:
                writer.Write("a.v");
                WriteRepeatedKeyMap(writer, type.HintedTypes["a.v"]);
                break;

            case MapShape.MapValueMap:
                writer.Write("v");
                var outerMap = (MapType)type.HintedTypes["v"];
                writer.Write7BitEncodedInt(1);
                outerMap.KeyType.Write(writer, "inner");
                WriteRepeatedKeyMap(writer, outerMap.ValueType);
                break;

            case MapShape.ArrayOfMaps:
                writer.Write("arr");
                var arrayType = (ArrayType)type.HintedTypes["arr"];
                writer.Write7BitEncodedInt(1);
                WriteRepeatedKeyMap(writer, arrayType.UnderlyingType);
                break;

            default:
                throw new ArgumentOutOfRangeException(nameof(shape), shape, null);
        }

        stream.Seek(0, SeekOrigin.Begin);
        using var reader = new ExtendedBinaryReader(stream);
        return (JsonObject)type.Read(reader);
    }

    /// <summary>
    /// Writes a Map(String, UInt8) holding the pairs ("k", 11) and ("k", 22), in that order. The
    /// pairs are written one at a time because a dictionary cannot hold the repeated key.
    /// </summary>
    private static void WriteRepeatedKeyMap(ExtendedBinaryWriter writer, ClickHouseType mapType)
    {
        var map = (MapType)mapType;
        writer.Write7BitEncodedInt(2);
        map.KeyType.Write(writer, "k");
        map.ValueType.Write(writer, (byte)11);
        map.KeyType.Write(writer, "k");
        map.ValueType.Write(writer, (byte)22);
    }
}
