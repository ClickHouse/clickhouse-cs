using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

public class VariantMatchingTypeTests
{
    // String also accepts byte[], but Array(UInt8) is the member of that runtime type, whatever the
    // number of members.
    [Test]
    [TestCase("Variant(String, Array(UInt8))")]
    [TestCase("Variant(String, Array(UInt8), Int64)")]
    [TestCase("Variant(Array(UInt8), String)")]
    [TestCase("Variant(Array(UInt8), Int64, String)")]
    public void GetMatchingType_ByteArray_PicksArrayOfUInt8(string typeName)
    {
        var type = (VariantType)TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default);
        var (_, member) = type.GetMatchingType(new byte[] { 1, 2 });
        Assert.That(member, Is.InstanceOf<ArrayType>());
    }

    [Test]
    [TestCase("Variant(String, Int64)")]
    [TestCase("Variant(Int64, String, UUID)")]
    public void GetMatchingType_ByteArrayWithoutArrayMember_PicksString(string typeName)
    {
        var type = (VariantType)TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default);
        var (_, member) = type.GetMatchingType(new byte[] { 1, 2 });
        Assert.That(member, Is.InstanceOf<StringType>());
    }
}
