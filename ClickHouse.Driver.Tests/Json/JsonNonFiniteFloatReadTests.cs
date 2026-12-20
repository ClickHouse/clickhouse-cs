using System;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Json;

/// <summary>
/// Binary JSON reads of a non-finite float/double must produce a <see cref="JsonNode"/> that
/// serializes, so a read <see cref="JsonObject"/> can be written back. System.Text.Json cannot
/// write NaN/Inf as a JSON number, so these are stored as the same named literals that
/// <see cref="System.Text.Json.Serialization.JsonNumberHandling.AllowNamedFloatingPointLiterals"/>
/// emits, which the server reads back into Float64.
/// No server is needed: the leaf values are decoded straight from wire bytes.
/// </summary>
[TestFixture]
public class JsonNonFiniteFloatReadTests
{
    private static readonly JsonType Json = new();

    private static JsonNode ReadLeaf(ClickHouseType type, params byte[] payload)
    {
        using var stream = new MemoryStream(payload);
        using var reader = new ExtendedBinaryReader(stream);
        return Json.ReadJsonNode(reader, type);
    }

    private static byte[] DoubleBytes(double value)
    {
        using var ms = new MemoryStream();
        using var writer = new BinaryWriter(ms, Encoding.UTF8, leaveOpen: true);
        writer.Write(value);
        return ms.ToArray();
    }

    private static byte[] FloatBytes(float value)
    {
        using var ms = new MemoryStream();
        using var writer = new BinaryWriter(ms, Encoding.UTF8, leaveOpen: true);
        writer.Write(value);
        return ms.ToArray();
    }

    private static void AssertSerializableLiteral(JsonNode node, string expected)
    {
        Assert.That(node, Is.InstanceOf<JsonValue>());
        Assert.That(node!.GetValueKind(), Is.EqualTo(JsonValueKind.String));
        Assert.That(node.GetValue<string>(), Is.EqualTo(expected));

        var obj = new JsonObject { ["x"] = node };
        Assert.DoesNotThrow(() => _ = obj.ToJsonString());
        Assert.DoesNotThrow(() => _ = JsonSerializer.Serialize(obj));
        Assert.That(obj.ToJsonString(), Does.Contain("\"" + expected + "\""));
    }

    [TestCase(double.NaN, "NaN")]
    [TestCase(double.PositiveInfinity, "Infinity")]
    [TestCase(double.NegativeInfinity, "-Infinity")]
    public void ReadJsonNode_Float64NonFinite_IsSerializableString(double value, string expected)
    {
        AssertSerializableLiteral(ReadLeaf(new Float64Type(), DoubleBytes(value)), expected);
    }

    [TestCase(float.NaN, "NaN")]
    [TestCase(float.PositiveInfinity, "Infinity")]
    [TestCase(float.NegativeInfinity, "-Infinity")]
    public void ReadJsonNode_Float32NonFinite_IsSerializableString(float value, string expected)
    {
        AssertSerializableLiteral(ReadLeaf(new Float32Type(), FloatBytes(value)), expected);
    }

    [Test]
    public void ReadJsonNode_NullableFloat64NaN_IsSerializableString()
    {
        var type = new NullableType { UnderlyingType = new Float64Type() };
        var payload = new byte[1 + 8];
        Array.Copy(DoubleBytes(double.NaN), 0, payload, 1, 8);
        AssertSerializableLiteral(ReadLeaf(type, payload), "NaN");
    }

    [Test]
    public void ReadJsonNode_VariantFloat64NaN_IsSerializableString()
    {
        var type = new VariantType { UnderlyingTypes = new ClickHouseType[] { new Float64Type(), new StringType() } };
        var payload = new byte[1 + 8];
        payload[0] = 0x00;
        Array.Copy(DoubleBytes(double.NaN), 0, payload, 1, 8);
        AssertSerializableLiteral(ReadLeaf(type, payload), "NaN");
    }

    [Test]
    public void ReadJsonNode_ArrayOfFloat64WithNonFinite_IsSerializable()
    {
        var type = new ArrayType { UnderlyingType = new Float64Type() };
        using var ms = new MemoryStream();
        using var writer = new BinaryWriter(ms, Encoding.UTF8, leaveOpen: true);
        writer.Write7BitEncodedInt(2);
        writer.Write(double.NaN);
        writer.Write(1.5);

        var array = ReadLeaf(type, ms.ToArray());
        Assert.That(array, Is.InstanceOf<JsonArray>());
        var obj = new JsonObject { ["x"] = array };
        Assert.DoesNotThrow(() => _ = obj.ToJsonString());
        Assert.DoesNotThrow(() => _ = JsonSerializer.Serialize(obj));
        Assert.That(array![0]!.GetValue<string>(), Is.EqualTo("NaN"));
        Assert.That(array[1]!.GetValueKind(), Is.EqualTo(JsonValueKind.Number));
    }

    [Test]
    public void ReadJsonNode_MapStringToFloat64WithNonFinite_IsSerializable()
    {
        var type = new MapType
        {
            UnderlyingTypes = Tuple.Create<ClickHouseType, ClickHouseType>(new StringType(), new Float64Type()),
        };
        using var ms = new MemoryStream();
        using var writer = new BinaryWriter(ms, Encoding.UTF8, leaveOpen: true);
        writer.Write7BitEncodedInt(1);
        writer.Write("k");
        writer.Write(double.PositiveInfinity);

        var map = ReadLeaf(type, ms.ToArray());
        Assert.That(map, Is.InstanceOf<JsonObject>());
        var obj = new JsonObject { ["x"] = map };
        Assert.DoesNotThrow(() => _ = obj.ToJsonString());
        Assert.DoesNotThrow(() => _ = JsonSerializer.Serialize(obj));
        Assert.That(((JsonObject)map!)["k"]!.GetValue<string>(), Is.EqualTo("Infinity"));
    }

    [Test]
    public void ReadJsonNode_FiniteFloat64_StaysNumber()
    {
        var node = ReadLeaf(new Float64Type(), DoubleBytes(1.5));
        Assert.That(node!.GetValueKind(), Is.EqualTo(JsonValueKind.Number));
        Assert.That(node.ToJsonString(), Is.EqualTo("1.5"));
    }
}
