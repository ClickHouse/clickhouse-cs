using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

[TestFixture]
public class QBitTypeTests
{
    private static ClickHouseType Parse(string typeName) =>
        TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default);

    [Test]
    public void Parse_TwoArgumentQBit_HasNoStride()
    {
        var type = Parse("QBit(Float32, 16)");

        Assert.That(type, Is.InstanceOf<QBitType>());
        var qbit = (QBitType)type;
        Assert.Multiple(() =>
        {
            Assert.That(qbit.Dimension, Is.EqualTo(16));
            Assert.That(qbit.Stride, Is.Null);
            Assert.That(qbit.ToString(), Is.EqualTo("QBit(Float32, 16)"));
        });
    }

    [Test]
    public void Parse_ThreeArgumentQBitWithStrideLessThanDimension_KeepsStride()
    {
        var type = Parse("QBit(Float32, 16, 8)");

        Assert.That(type, Is.InstanceOf<QBitType>());
        var qbit = (QBitType)type;
        Assert.Multiple(() =>
        {
            Assert.That(qbit.Dimension, Is.EqualTo(16));
            Assert.That(qbit.Stride, Is.EqualTo(8));
            Assert.That(qbit.ToString(), Is.EqualTo("QBit(Float32, 16, 8)"));
        });
    }

    [Test]
    public void Parse_ThreeArgumentQBitWithStrideEqualToDimension_UsesCanonicalTwoArgumentForm()
    {
        var type = Parse("QBit(Float32, 16, 16)");

        Assert.That(type, Is.InstanceOf<QBitType>());
        var qbit = (QBitType)type;
        Assert.Multiple(() =>
        {
            Assert.That(qbit.Stride, Is.Null);
            Assert.That(qbit.ToString(), Is.EqualTo("QBit(Float32, 16)"));
        });
    }

    [TestCase("Array(QBit(Float32, 16, 8))")]
    [TestCase("Tuple(QBit(Float32, 16, 8), QBit(Float64, 16))")]
    [TestCase("Map(String, QBit(Float32, 16, 8))")]
    [TestCase("Array(Tuple(QBit(Float32, 16, 8)))")]
    public void Parse_NestedStridedQBit_KeepsStrideInToString(string typeName)
    {
        Assert.That(Parse(typeName).ToString(), Is.EqualTo(typeName));
    }

    [Test]
    public void CacheSignature_StridedAndUnstridedQBit_AreDifferent()
    {
        var unstrided = Parse("QBit(Float32, 16)");
        var strided = Parse("QBit(Float32, 16, 8)");

        Assert.That(strided.CacheSignature, Is.Not.EqualTo(unstrided.CacheSignature));
    }

    [Test]
    public void CacheSignature_StrideEqualToDimension_MatchesTwoArgumentForm()
    {
        var twoArgument = Parse("QBit(Float32, 16)");
        var canonical = Parse("QBit(Float32, 16, 16)");

        Assert.That(canonical.CacheSignature, Is.EqualTo(twoArgument.CacheSignature));
    }
}
