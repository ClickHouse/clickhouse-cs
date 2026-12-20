using System;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

public class TypeNameTrailingWhitespaceTests
{
    // The server reads a type name with whitespace between a closing ")" and the next ",",
    // ")" or the end of the name as the same type without that whitespace.
    [Test]
    [TestCase("Nullable(Int8) ", "Nullable(Int8)")]
    [TestCase("Tuple(Nullable(Int8) , String)", "Tuple(Nullable(Int8), String)")]
    [TestCase("Map(String, Array(Int8) )", "Map(String, Array(Int8))")]
    [TestCase("Array(Enum8('a' = 1, 'b' = 2) )", "Array(Enum8('a' = 1, 'b' = 2))")]
    [TestCase("LowCardinality(Nullable(String) )", "LowCardinality(Nullable(String))")]
    [TestCase("Tuple(Decimal(9, 2) , Int8)", "Tuple(Decimal(9, 2), Int8)")]
    [TestCase("Tuple(\n  Int8,\n  Nullable(String)\n) \n", "Tuple(\n  Int8,\n  Nullable(String)\n)")]
    public void ShouldParse_WhenWhitespaceFollowsClosingParenthesis(string typeName, string withoutWhitespace)
    {
        var type = TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default);
        var expected = TypeConverter.ParseClickHouseType(withoutWhitespace, TypeSettings.Default);

        Assert.That(type, Is.Not.Null);
        Assert.That(type.ToString(), Is.EqualTo(expected.ToString()));
    }

    [Test]
    [TestCase(" ")]
    [TestCase("\t")]
    [TestCase("\n")]
    [TestCase("\r")]
    [TestCase("\r\n")]
    [TestCase("\f")]
    [TestCase("\v")]
    public void ShouldParse_WhenClosingParenthesisIsFollowedByAnyWhitespace(string whitespace)
    {
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType($"Nullable(Int8){whitespace}", TypeSettings.Default));
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType($"Map(String, Array(Int8){whitespace})", TypeSettings.Default));
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType($"Tuple(Nullable(Int8){whitespace}, Int8)", TypeSettings.Default));
    }

    [Test]
    public void ShouldParseNormalNamesAsBefore()
    {
        Assert.That(TypeConverter.ParseClickHouseType("Nullable(Int8)", TypeSettings.Default).ToString(), Is.EqualTo("Nullable(Int8)"));
        Assert.That(TypeConverter.ParseClickHouseType("Tuple(Int8, String)", TypeSettings.Default).ToString(), Is.EqualTo("Tuple(Int8,String)"));
        Assert.That(TypeConverter.ParseClickHouseType("Map(String, Array(Int8))", TypeSettings.Default).ToString(), Is.EqualTo("Map(String, Array(Int8))"));
    }

    [Test]
    public void ShouldNotChangeWhitespaceSupportAtOtherPositions()
    {
        // Whitespace around inner content and before a comma already worked and stays valid.
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType("Nullable( Int8 )", TypeSettings.Default));
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType("Tuple(Int8 , String)", TypeSettings.Default));

        // A trailing comma followed by whitespace before ")" is accepted, as the server does.
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType("Array(Int8, )", TypeSettings.Default));
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType("Enum8('a' = 1, )", TypeSettings.Default));
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType("Tuple(Int8, )", TypeSettings.Default));
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType("Map(String, )", TypeSettings.Default));
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType("Nullable(Int8,)", TypeSettings.Default));

        // A missing element around a comma still throws.
        Assert.That(
            () => TypeConverter.ParseClickHouseType("Array(,Int8)", TypeSettings.Default),
            Throws.TypeOf<ArgumentException>());
        Assert.That(
            () => TypeConverter.ParseClickHouseType("Array(Int8,,)", TypeSettings.Default),
            Throws.TypeOf<ArgumentException>());
        Assert.That(
            () => TypeConverter.ParseClickHouseType("Tuple(Int8,, String)", TypeSettings.Default),
            Throws.TypeOf<ArgumentException>());
    }
}
