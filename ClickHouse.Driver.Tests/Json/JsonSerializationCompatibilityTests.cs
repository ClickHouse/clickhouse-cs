using System.IO;
using System.Text;
using System.Text.Json.Nodes;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Tests.Json.Models;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Json;

/// <summary>
/// Golden compatibility tests for the driver's JSON write path: upgrading System.Text.Json to 10.0.16
/// must not change the JSON produced for existing POCO, string and JsonNode inputs.
/// </summary>
[TestFixture]
public class JsonSerializationCompatibilityTests
{
    [Test]
    public void StringWriteMode_SerializesRichPocoToUnchangedJson()
    {
        var json = SerializeWithJsonType(new JsonCompatibilityPoco());

        Assert.That(json, Is.EqualTo(
            "{\"id\":42,\"name\":\"Alice\",\"active\":true,\"balance\":123.45,\"tags\":[\"a\",\"b\"],\"metadata\":{\"x\":1,\"y\":2},\"nickname\":null}"));
    }

    [Test]
    public void StringWriteMode_EscapesSpecialCharactersLikeBefore()
    {
        var json = SerializeWithJsonType(new GoldenJsonPoco { Name = "line\n\"quoted\"\\città" });

        Assert.That(json, Is.EqualTo(
            "{\"id\":42,\"name\":\"line\\n\\u0022quoted\\u0022\\\\citt\\u00E0\",\"tags\":[\"a\",\"b\"]}"));
    }

    [Test]
    public void StringWriteMode_PassesThroughRawStringsAndJsonNodesUnchanged()
    {
        Assert.That(SerializeWithJsonType("{\"raw\":true}"), Is.EqualTo("{\"raw\":true}"));
        Assert.That(SerializeWithJsonType(JsonNode.Parse("{\"b\":2,\"a\":1}")!), Is.EqualTo("{\"b\":2,\"a\":1}"));
    }

    private static string SerializeWithJsonType(object value)
    {
        var jsonType = TypeConverter.ParseClickHouseType("Json", TypeSettings.Default);

        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream, leaveOpen: true);
        jsonType.Write(writer, value);

        stream.Position = 0;
        using var reader = new BinaryReader(stream, Encoding.UTF8);
        return reader.ReadString();
    }
}
