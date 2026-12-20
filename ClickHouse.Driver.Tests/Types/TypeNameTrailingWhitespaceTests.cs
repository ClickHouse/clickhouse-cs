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

        // The server accepts a trailing comma before ")" for these types, and reads the
        // result as the same type without the comma. Tuple() is also a valid server type.
        Assert.That(
            TypeConverter.ParseClickHouseType("Array(Int8, )", TypeSettings.Default).ToString(),
            Is.EqualTo("Array(Int8)"));
        Assert.That(
            TypeConverter.ParseClickHouseType("Enum8('a' = 1, )", TypeSettings.Default).ToString(),
            Is.EqualTo("Enum8('a' = 1)"));
        Assert.That(
            TypeConverter.ParseClickHouseType("Tuple(Int8, )", TypeSettings.Default).ToString(),
            Is.EqualTo("Tuple(Int8)"));
        Assert.That(
            TypeConverter.ParseClickHouseType("Nullable(Int8,)", TypeSettings.Default).ToString(),
            Is.EqualTo("Nullable(Int8)"));
        Assert.That(
            TypeConverter.ParseClickHouseType("LowCardinality(String, )", TypeSettings.Default).ToString(),
            Is.EqualTo("LowCardinality(String)"));
        Assert.That(
            TypeConverter.ParseClickHouseType("Tuple()", TypeSettings.Default).ToString(),
            Is.EqualTo("Tuple()"));
        Assert.That(
            TypeConverter.ParseClickHouseType("Tuple( )", TypeSettings.Default).ToString(),
            Is.EqualTo("Tuple()"));

        // A trailing comma does not supply a missing required argument.
        Assert.That(
            () => TypeConverter.ParseClickHouseType("Map(String, )", TypeSettings.Default),
            Throws.TypeOf<ArgumentException>());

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
        Assert.That(
            () => TypeConverter.ParseClickHouseType("Tuple(Int8, ,)", TypeSettings.Default),
            Throws.TypeOf<ArgumentException>());
        Assert.That(
            () => TypeConverter.ParseClickHouseType("Array(, )", TypeSettings.Default),
            Throws.TypeOf<ArgumentException>());
    }

    [Test]
    [TestCase("Array()")]
    [TestCase("Enum8()")]
    [TestCase("Enum16()")]
    [TestCase("Nullable()")]
    [TestCase("Map()")]
    [TestCase("LowCardinality()")]
    [TestCase("FixedString()")]
    public void ShouldRejectEmptyRequiredArgumentList(string typeName)
    {
        Assert.That(
            () => TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default),
            Throws.TypeOf<ArgumentException>());
    }

    [TestCase("Tuple()")]
    [TestCase("Tuple( )")]
    [TestCase("DateTime()")]
    [TestCase("DateTime( )")]
    [TestCase("JSON()")]
    [TestCase("JSON( )")]
    public void ShouldParseEmptyOptionalArgumentList(string typeName)
    {
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default));
    }

    [TestCase("Tuple(t Tuple())")]
    [TestCase("Tuple(t Tuple( ))")]
    [TestCase("Tuple(`a b` Tuple( ))")]
    public void ShouldParseNamedElementWithEmptyOptionalArgumentList(string typeName)
    {
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default));
    }

    [TestCase("Tuple(m Map(String, ))")]
    [TestCase("Tuple(m Map(String, UInt8, UInt16, ))")]
    public void ShouldRejectNamedElementWithWrongArgumentCount(string typeName)
    {
        Assert.That(
            () => TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default),
            Throws.TypeOf<ArgumentException>());
    }

    [TestCase("Array((Int32))")]
    public void ShouldRejectExtraParenthesesAroundType(string typeName)
    {
        Assert.Throws<FormatException>(() => TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default));
    }

    [TestCase("")]
    [TestCase("   ")]
    public void ShouldRejectEmptyTypeName(string typeName)
    {
        Assert.Throws<FormatException>(() => TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default));
    }
}
