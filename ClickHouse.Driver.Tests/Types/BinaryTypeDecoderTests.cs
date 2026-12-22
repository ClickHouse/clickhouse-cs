using System;
using System.IO;
using ClickHouse.Driver;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

[TestFixture]
public class BinaryTypeDecoderTests
{
    private static ClickHouseType Decode(byte[] byteCode, TypeSettings settings)
    {
        using var stream = new MemoryStream(byteCode);
        using var reader = new ExtendedBinaryReader(stream);
        return BinaryTypeDecoder.FromByteCode(reader, settings);
    }

    // Every stateless, parameterless type code should decode to the exact same shared instance
    // on repeated calls (the allocation optimisation), and to the expected runtime type.
    private static readonly (byte ByteCode, System.Type Expected)[] StatelessTypeCases =
    [
        (BinaryTypeIndex.Nothing, typeof(NothingType)),
        (BinaryTypeIndex.UInt8, typeof(UInt8Type)),
        (BinaryTypeIndex.UInt16, typeof(UInt16Type)),
        (BinaryTypeIndex.UInt32, typeof(UInt32Type)),
        (BinaryTypeIndex.UInt64, typeof(UInt64Type)),
        (BinaryTypeIndex.UInt128, typeof(UInt128Type)),
        (BinaryTypeIndex.UInt256, typeof(UInt256Type)),
        (BinaryTypeIndex.Int8, typeof(Int8Type)),
        (BinaryTypeIndex.Int16, typeof(Int16Type)),
        (BinaryTypeIndex.Int32, typeof(Int32Type)),
        (BinaryTypeIndex.Int64, typeof(Int64Type)),
        (BinaryTypeIndex.Int128, typeof(Int128Type)),
        (BinaryTypeIndex.Int256, typeof(Int256Type)),
        (BinaryTypeIndex.Float32, typeof(Float32Type)),
        (BinaryTypeIndex.Float64, typeof(Float64Type)),
        (BinaryTypeIndex.BFloat16, typeof(BFloat16Type)),
        (BinaryTypeIndex.Date, typeof(DateType)),
        (BinaryTypeIndex.Date32, typeof(Date32Type)),
        (BinaryTypeIndex.UUID, typeof(UuidType)),
        (BinaryTypeIndex.IPv4, typeof(IPv4Type)),
        (BinaryTypeIndex.IPv6, typeof(IPv6Type)),
        (BinaryTypeIndex.Bool, typeof(BooleanType)),
        (BinaryTypeIndex.Time, typeof(TimeType)),
    ];

    [TestCaseSource(nameof(StatelessTypeCases))]
    public void FromByteCode_StatelessType_ReturnsCachedSingletonInstance((byte ByteCode, System.Type Expected) testCase)
    {
        var first = Decode([testCase.ByteCode], TypeSettings.Default);
        var second = Decode([testCase.ByteCode], TypeSettings.Default);

        Assert.That(first, Is.TypeOf(testCase.Expected));
        Assert.That(second, Is.SameAs(first), "Stateless type should decode to a shared singleton instance");
    }

    [Test]
    public void FromByteCode_String_ReturnsSharedInstancePerReadAsByteArrayVariant()
    {
        var stringSettings = TypeSettings.Default with { readStringsAsByteArrays = false };
        var byteArraySettings = TypeSettings.Default with { readStringsAsByteArrays = true };

        var stringA = (StringType)Decode([BinaryTypeIndex.String], stringSettings);
        var stringB = (StringType)Decode([BinaryTypeIndex.String], stringSettings);
        var bytesA = (StringType)Decode([BinaryTypeIndex.String], byteArraySettings);
        var bytesB = (StringType)Decode([BinaryTypeIndex.String], byteArraySettings);

        // Same variant -> shared instance
        Assert.That(stringB, Is.SameAs(stringA));
        Assert.That(bytesB, Is.SameAs(bytesA));

        // Different variant -> distinct instance with the correct flag
        Assert.That(bytesA, Is.Not.SameAs(stringA));
        Assert.That(stringA.ReadAsByteArray, Is.False);
        Assert.That(bytesA.ReadAsByteArray, Is.True);
    }

    [Test]
    public void FromByteCode_DateTimeUtc_ReturnsFreshInstance()
    {
        // DateTimeType carries a mutable TimeZone, so it must NOT be shared.
        var first = Decode([BinaryTypeIndex.DateTimeUTC], TypeSettings.Default);
        var second = Decode([BinaryTypeIndex.DateTimeUTC], TypeSettings.Default);

        Assert.That(first, Is.TypeOf<DateTimeType>());
        Assert.That(second, Is.Not.SameAs(first));
    }

    [Test]
    public void FromByteCode_QBitStrided_ReturnsQBitType()
    {
        // 0x37 = QBit(T, N, stride). After the tag: element_type (Float32=0x0d), dimension var_uint (16=0x10), stride var_uint (8=0x08)
        var bytes = new byte[] { 0x37, 0x0d, 0x10, 0x08 };
        using var stream = new MemoryStream(bytes);
        using var reader = new ExtendedBinaryReader(stream);
        var type = BinaryTypeDecoder.FromByteCode(reader, TypeSettings.Default);

        Assert.That(type, Is.TypeOf<QBitType>());
        var qbit = (QBitType)type;
        Assert.That(qbit.ElementType, Is.TypeOf<Float32Type>());
        Assert.That(qbit.Dimension, Is.EqualTo(16));
        // The stride byte (8) must be consumed so the stream stays aligned.
        Assert.That(stream.Position, Is.EqualTo(4));
    }

    [Test]
    public void FromByteCode_QBitStrided_ReadsFollowingValueBytes()
    {
        // 0x37 header (Float32, 16, stride 8) followed by the QBit value bytes:
        // length prefix 0x10 (16) plus 16 Float32 values 1..16.
        var header = new byte[] { 0x37, 0x0d, 0x10, 0x08 };
        var values = new byte[16 * 4];
        for (var i = 0; i < 16; i++)
        {
            var bits = BitConverter.GetBytes((float)(i + 1));
            Buffer.BlockCopy(bits, 0, values, i * 4, 4);
        }
        var bytes = new byte[header.Length + 1 + values.Length];
        Buffer.BlockCopy(header, 0, bytes, 0, header.Length);
        bytes[header.Length] = 0x10;
        Buffer.BlockCopy(values, 0, bytes, header.Length + 1, values.Length);

        using var stream = new MemoryStream(bytes);
        using var reader = new ExtendedBinaryReader(stream);
        var type = BinaryTypeDecoder.FromByteCode(reader, TypeSettings.Default);

        Assert.That(type, Is.TypeOf<QBitType>());
        var qbit = (QBitType)type;
        var result = (float[])qbit.Read(reader);

        Assert.That(result.Length, Is.EqualTo(16));
        for (var i = 0; i < 16; i++)
        {
            Assert.That(result[i], Is.EqualTo((float)(i + 1)));
        }
    }

    [Test]
    public void FromByteCode_QBit_Unstrided_ReturnsQBitType()
    {
        // 0x36 = QBit(T, N). After the tag: element_type (Float32=0x0d), dimension var_uint (16=0x10)
        var bytes = new byte[] { 0x36, 0x0d, 0x10 };
        using var stream = new MemoryStream(bytes);
        using var reader = new ExtendedBinaryReader(stream);
        var type = BinaryTypeDecoder.FromByteCode(reader, TypeSettings.Default);

        Assert.That(type, Is.TypeOf<QBitType>());
        var qbit = (QBitType)type;
        Assert.That(qbit.ElementType, Is.TypeOf<Float32Type>());
        Assert.That(qbit.Dimension, Is.EqualTo(16));
        // Stride should be 0 for unstrided QBit; stream position should be at end.
        Assert.That(stream.Position, Is.EqualTo(3));
    }
}
