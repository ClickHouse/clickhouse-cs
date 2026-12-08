using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

public class VariantMemberOrderTests
{
    // The server orders the members by the names it gives their types, so aliases and short forms inside
    // the members sort as the types they stand for.
    [Test]
    [TestCase("Variant(Array(BIGINT), Array(Float64))", "Variant(Array(Float64),Array(Int64))")]
    [TestCase("Variant(Decimal64(2), Decimal(9, 1))", "Variant(Decimal64(2),Decimal32(1))")]
    [TestCase("Variant(Tuple(x BIGINT), Tuple(x Float64))", "Variant(Tuple(Float64),Tuple(Int64))")]
    [TestCase("Variant(Map(String, BIGINT), Map(String, Float64))", "Variant(Map(String, Float64),Map(String, Int64))")]
    [TestCase("Variant(Array(Float64), Array(Int64))", "Variant(Array(Float64),Array(Int64))")]
    public void Parse_NestedAliases_SortsMembersByServerTypeName(string typeName, string expected)
    {
        var type = TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default);
        Assert.That(type.ToString(), Is.EqualTo(expected));
    }
}
