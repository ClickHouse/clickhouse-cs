using System;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

public class EnumTypeTests
{
    [Test]
    [TestCase("Enum8('Active' = 0, 'Inactive' = 1)")]
    [TestCase("Enum16('Low' = -32768, 'High' = 32767)")]
    [TestCase("Enum('A' = 1, 'B' = 2)")]
    public void ShouldParseEnumType(string typeString)
    {
        var type = TypeConverter.ParseClickHouseType(typeString, TypeSettings.Default);
        ClassicAssert.IsInstanceOf<EnumType>(type);
    }

    [Test]
    [TestCase("status Enum8('Active' = 0, 'Inactive' = 1)")]
    [TestCase("priority Enum16('Low' = 0, 'Medium' = 1, 'High' = 2)")]
    [TestCase("type Enum('A' = 1, 'B' = 2, 'C' = 3)")]
    public void ShouldParseNamedEnumField(string typeString)
    {
        // Named enum fields (as they appear in tuples) should parse correctly
        Assert.DoesNotThrow(() =>
        {
            var type = TypeConverter.ParseClickHouseType(typeString, TypeSettings.Default);
            ClassicAssert.IsInstanceOf<EnumType>(type);
        });
    }

    [Test]
    public void ShouldDistinguishEnumVariants()
    {
        var enum8 = TypeConverter.ParseClickHouseType("Enum8('A' = 0)", TypeSettings.Default);
        var enum16 = TypeConverter.ParseClickHouseType("Enum16('A' = 0)", TypeSettings.Default);
        
        ClassicAssert.IsInstanceOf<Enum8Type>(enum8);
        ClassicAssert.IsInstanceOf<Enum16Type>(enum16);
    }

    [Test]
    public void ShouldParseEnumWithMultipleValues()
    {
        var typeString = "Enum8('Active' = 0, 'Inactive' = 1, 'Pending' = 2, 'Deleted' = 3)";
        var type = TypeConverter.ParseClickHouseType(typeString, TypeSettings.Default);
        
        ClassicAssert.IsInstanceOf<Enum8Type>(type);
        var enumType = (EnumType)type;
        
        Assert.Multiple(() =>
        {
            Assert.That(enumType.Lookup("Active"), Is.EqualTo(0));
            Assert.That(enumType.Lookup("Inactive"), Is.EqualTo(1));
            Assert.That(enumType.Lookup("Pending"), Is.EqualTo(2));
            Assert.That(enumType.Lookup("Deleted"), Is.EqualTo(3));
        });
    }

    [Test]
    public void ShouldReverseLookupEnumValue()
    {
        var typeString = "Enum8('Active' = 0, 'Inactive' = 1)";
        var type = TypeConverter.ParseClickHouseType(typeString, TypeSettings.Default);
        var enumType = (EnumType)type;

        Assert.Multiple(() =>
        {
            Assert.That(enumType.Lookup(0), Is.EqualTo("Active"));
            Assert.That(enumType.Lookup(1), Is.EqualTo("Inactive"));
        });
    }

    [Test]
    public void TryLookupShouldReturnTrueForKnownLabelAndFalseForUnknown()
    {
        var typeString = "Enum8('Active' = 1, 'Inactive' = 2)";
        var enumType = (EnumType)TypeConverter.ParseClickHouseType(typeString, TypeSettings.Default);

        Assert.Multiple(() =>
        {
            Assert.That(enumType.TryLookup("Active", out var active), Is.True);
            Assert.That(active, Is.EqualTo(1));
            Assert.That(enumType.TryLookup("Missing", out var missing), Is.False);
            Assert.That(missing, Is.EqualTo(0));
        });
    }

    [Test]
    public void ShouldParseEnumLabelWithEscapedQuotesAndParentheses()
    {
        var typeString = "Enum8('None' = -1, 'DateTime(\\'UTC\\')' = 0, 'String' = 1)";
        var type = (EnumType)TypeConverter.ParseClickHouseType(typeString, TypeSettings.Default);

        Assert.That(type.Lookup("DateTime('UTC')"), Is.EqualTo(0));
        Assert.That(type.Lookup(0), Is.EqualTo("DateTime('UTC')"));
    }

    [Test]
    public void ShouldParseEnumLabelWithEqualsSign()
    {
        var typeString = "Enum8('a=b' = 1, 'plain' = 2)";
        var type = (EnumType)TypeConverter.ParseClickHouseType(typeString, TypeSettings.Default);

        Assert.That(type.Lookup("a=b"), Is.EqualTo(1));
        Assert.That(type.Lookup(1), Is.EqualTo("a=b"));
    }

    [Test]
    public void ToString_WithEscapedEnumLabels_ReturnsParseableTypeDeclaration()
    {
        var type = (EnumType)TypeConverter.ParseClickHouseType(
            "Enum8('DateTime(\\'UTC\\')' = -1, 'a=b' = 1)",
            TypeSettings.Default);

        var rendered = type.ToString();
        var reparsed = (EnumType)TypeConverter.ParseClickHouseType(rendered, TypeSettings.Default);

        Assert.Multiple(() =>
        {
            Assert.That(rendered, Is.EqualTo("Enum8('DateTime(\\'UTC\\')' = -1, 'a=b' = 1)"));
            Assert.That(reparsed.Lookup("DateTime('UTC')"), Is.EqualTo(-1));
            Assert.That(reparsed.Lookup("a=b"), Is.EqualTo(1));
        });
    }

    [Test]
    public void ToString_WithEnum16Type_ReturnsCompleteTypeDeclaration()
    {
        var type = (EnumType)TypeConverter.ParseClickHouseType(
            "Enum16('Low' = -32768, 'High' = 32767)",
            TypeSettings.Default);

        Assert.That(type.ToString(), Is.EqualTo("Enum16('Low' = -32768, 'High' = 32767)"));
    }

    // SchemaDescriber writes ToString() back into GetSchemaTable()'s ProviderType and re-parses it, and
    // PocoTypeRegistry keys its row-reader cache on it, so the rendering has to survive a round trip. An
    // unquoted or unescaped label containing a comma or a quote would re-parse as the wrong members.
    [TestCase("Enum8('Active' = 0, 'Inactive' = 1)")]
    [TestCase("Enum16('Low' = -32768, 'High' = 32767)")]
    [TestCase("Enum8('a,b' = 1, 'c' = 2)")]
    [TestCase("Enum8('a=b' = 1, 'plain' = 2)")]
    [TestCase("Enum8('None' = -1, 'DateTime(\\'UTC\\')' = 0, 'String' = 1)")]
    [TestCase("Enum8('back\\\\slash' = 1)")]
    public void ToString_WithQuotableEnumLabels_RoundTripsThroughParse(string typeString)
    {
        var original = (EnumType)TypeConverter.ParseClickHouseType(typeString, TypeSettings.Default);

        var reparsed = (EnumType)TypeConverter.ParseClickHouseType(original.ToString(), TypeSettings.Default);

        Assert.That(reparsed.Values, Is.EqualTo(original.Values));
        Assert.That(reparsed.ToString(), Is.EqualTo(original.ToString()));
    }

    // The server reads any string literal as an Enum label: a hexadecimal or binary string literal decodes to
    // the label bytes, so x'61' and b'01100001' both declare the label 'a'.
    [TestCase("x'61'")]
    [TestCase("X'61'")]
    [TestCase("b'01100001'")]
    [TestCase("B'01100001'")]
    public void ShouldDecodeHexAndBinaryStringLiteralLabels(string literal)
    {
        var type = (EnumType)TypeConverter.ParseClickHouseType($"Enum8({literal} = 5, 'b' = 6)", TypeSettings.Default);

        Assert.Multiple(() =>
        {
            Assert.That(type.Lookup("a"), Is.EqualTo(5));
            Assert.That(type.Lookup(5), Is.EqualTo("a"));
            Assert.That(type.TryLookup(literal, out _), Is.False, "the literal text is not a label");
        });
    }

    [TestCase("x'C3A9'", "é")]
    [TestCase("x'612062'", "a b")]
    [TestCase("x'a'", "\n")]
    [TestCase("x'6'", "\u0006")]
    public void ShouldDecodeMultiByteHexLabelAsUtf8(string literal, string expected)
    {
        var type = (EnumType)TypeConverter.ParseClickHouseType($"Enum8({literal} = 1)", TypeSettings.Default);

        Assert.That(type.Lookup(expected), Is.EqualTo(1));
    }

    [TestCase("0x5", 5)]
    [TestCase("0X5", 5)]
    [TestCase("-0x5", -5)]
    [TestCase("0b101", 5)]
    [TestCase("0B101", 5)]
    [TestCase("-0b101", -5)]
    [TestCase("+5", 5)]
    [TestCase("010", 10)]
    [TestCase("1_0", 10)]
    [TestCase("0x1_0", 16)]
    [TestCase("0b1_0", 2)]
    [TestCase("-1_0", -10)]
    public void ShouldParseIntegerLiteralOrdinals(string literal, int expected)
    {
        var type = (EnumType)TypeConverter.ParseClickHouseType($"Enum8('a' = {literal})", TypeSettings.Default);

        Assert.Multiple(() =>
        {
            Assert.That(type.Lookup("a"), Is.EqualTo(expected));
            Assert.That(type.Lookup(expected), Is.EqualTo("a"));
        });
    }

    [Test]
    public void ShouldParseHexLabelAndLiteralOrdinalInsideEnum16AndNullable()
    {
        var enum16 = (Enum16Type)TypeConverter.ParseClickHouseType("Enum16(x'61' = 0x100, 'b' = 0x1_01)", TypeSettings.Default);
        var nullable = (NullableType)TypeConverter.ParseClickHouseType("Nullable(Enum8(x'61' = 0b101, 'b' = 0b110))", TypeSettings.Default);
        var inner = (Enum8Type)nullable.UnderlyingType;

        Assert.Multiple(() =>
        {
            Assert.That(enum16.Lookup("a"), Is.EqualTo(256));
            Assert.That(enum16.Lookup("b"), Is.EqualTo(257));
            Assert.That(inner.Lookup("a"), Is.EqualTo(5));
            Assert.That(inner.Lookup("b"), Is.EqualTo(6));
        });
    }

    [TestCase("x'GG' = 1", TestName = "NotHexDigits")]
    [TestCase("b'011' = 1", TestName = "NotWholeBytes")]
    [TestCase("b'01200000' = 1", TestName = "NotBinaryDigits")]
    [TestCase("x'61' extra = 1", TestName = "TextAfterLabel")]
    [TestCase("garbage'x' = 1", TestName = "TextBeforeLabel")]
    [TestCase("'a' = 0x", TestName = "EmptyHexOrdinal")]
    [TestCase("'a' = 0xG", TestName = "InvalidHexOrdinal")]
    [TestCase("'a' = 0b102", TestName = "InvalidBinaryOrdinal")]
    [TestCase("'a' = 1_", TestName = "TrailingUnderscore")]
    [TestCase("'a' = _1", TestName = "LeadingUnderscore")]
    [TestCase("'a' = 1__0", TestName = "DoubleUnderscore")]
    [TestCase("'a' = 0x_5", TestName = "UnderscoreAfterPrefix")]
    public void ShouldRejectInvalidStringLiteralsAndOrdinals(string member)
    {
        Assert.Throws<FormatException>(() =>
            TypeConverter.ParseClickHouseType($"Enum8({member})", TypeSettings.Default));
    }

    [Test]
    public void ToString_WithHexLiteralLabel_RendersPlainQuotedLabel()
    {
        var type = (EnumType)TypeConverter.ParseClickHouseType("Enum8(x'61' = 0x5, b'01100010' = 0b110)", TypeSettings.Default);

        Assert.That(type.ToString(), Is.EqualTo("Enum8('a' = 5, 'b' = 6)"));
    }
}
