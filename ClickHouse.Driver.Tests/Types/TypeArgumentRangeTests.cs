using System;
using ClickHouse.Driver.ADO.Parameters;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

/// <summary>
/// Issue #817: the HTTP type-name parser must reject numeric type arguments the ClickHouse server rejects,
/// with the same FormatException messages as the TCP codecs. These type names also reach the parser through
/// InsertOptions.ColumnTypes and [ClickHouseColumn(Type = ...)].
/// </summary>
[TestFixture]
public class TypeArgumentRangeTests
{
    [TestCase("DateTime64(10)", "DateTime64 scale 10 is out of the supported range 0..9.")]
    [TestCase("DateTime64(-1)", "DateTime64 scale -1 is out of the supported range 0..9.")]
    [TestCase("DateTime64(10, 'UTC')", "DateTime64 scale 10 is out of the supported range 0..9.")]
    [TestCase("Decimal(9, 10)", "Decimal type 'Decimal(9, 10)' has scale 10 outside the supported range 0..9.")]
    [TestCase("Decimal(9, -1)", "Decimal type 'Decimal(9, -1)' has scale -1 outside the supported range 0..9.")]
    [TestCase("Decimal32(10)", "Decimal type 'Decimal32(10)' has scale 10 outside the supported range 0..9.")]
    [TestCase("Decimal32(-1)", "Decimal type 'Decimal32(-1)' has scale -1 outside the supported range 0..9.")]
    [TestCase("Decimal64(19)", "Decimal type 'Decimal64(19)' has scale 19 outside the supported range 0..18.")]
    [TestCase("Decimal64(-1)", "Decimal type 'Decimal64(-1)' has scale -1 outside the supported range 0..18.")]
    [TestCase("Decimal128(39)", "Decimal type 'Decimal128(39)' has scale 39 outside the supported range 0..38.")]
    [TestCase("Decimal256(77)", "Decimal type 'Decimal256(77)' has scale 77 outside the supported range 0..76.")]
    [TestCase("FixedString(0)", "FixedString type 'FixedString(0)' has an invalid length '0'; expected a positive integer.")]
    [TestCase("FixedString(-1)", "FixedString type 'FixedString(-1)' has an invalid length '-1'; expected a positive integer.")]
    public void Parse_OutOfRangeTypeArgument_ThrowsFormatException(string typeName, string expectedMessage)
    {
        var ex = Assert.Throws<FormatException>(() => TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default));
        Assert.That(ex.Message, Is.EqualTo(expectedMessage));
    }

    [TestCase("DateTime64(10)")]
    [TestCase("DateTime64(-1)")]
    [TestCase("Decimal(9, 10)")]
    [TestCase("Decimal32(10)")]
    [TestCase("Decimal64(19)")]
    [TestCase("Decimal128(39)")]
    [TestCase("Decimal256(77)")]
    [TestCase("FixedString(0)")]
    [TestCase("FixedString(-1)")]
    public void Parse_NestedOutOfRangeTypeArgument_ThrowsFormatException(string innerType)
    {
        Assert.Throws<FormatException>(() => TypeConverter.ParseClickHouseType($"Array({innerType})", TypeSettings.Default));
        Assert.Throws<FormatException>(() => TypeConverter.ParseClickHouseType($"Nullable({innerType})", TypeSettings.Default));
    }

    [TestCase("DateTime64(0)")]
    [TestCase("DateTime64(9)")]
    [TestCase("DateTime64(9, 'UTC')")]
    [TestCase("Decimal(1, 0)")]
    [TestCase("Decimal(9, 9)")]
    [TestCase("Decimal(18, 18)")]
    [TestCase("Decimal(76, 76)")]
    [TestCase("Decimal32(0)")]
    [TestCase("Decimal32(9)")]
    [TestCase("Decimal64(0)")]
    [TestCase("Decimal64(18)")]
    [TestCase("Decimal128(0)")]
    [TestCase("Decimal128(38)")]
    [TestCase("Decimal256(0)")]
    [TestCase("Decimal256(76)")]
    [TestCase("FixedString(1)")]
    public void Parse_BoundaryTypeArgument_Succeeds(string typeName)
    {
        var type = TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default);
        Assert.That(type, Is.Not.Null);
    }

    [Test]
    public void Format_ValidQueryParameters_AreUnaffected()
    {
        Assert.DoesNotThrow(() => HttpParameterFormatter.Format(
            new ClickHouseDbParameter { ParameterName = "dt", Value = new DateTime(2024, 1, 2, 3, 4, 5, DateTimeKind.Utc) },
            "DateTime64(9)", TypeSettings.Default));
        Assert.DoesNotThrow(() => HttpParameterFormatter.Format(
            new ClickHouseDbParameter { ParameterName = "d", Value = 0.1m },
            "Decimal(9, 9)", TypeSettings.Default));
        Assert.DoesNotThrow(() => HttpParameterFormatter.Format(
            new ClickHouseDbParameter { ParameterName = "s", Value = "a" },
            "FixedString(1)", TypeSettings.Default));
    }

    [TestCase("DateTime64(10)")]
    [TestCase("Decimal(9, 10)")]
    [TestCase("FixedString(0)")]
    public void Format_OutOfRangeQueryParameterType_ThrowsFormatException(string typeName)
    {
        Assert.Throws<FormatException>(() => HttpParameterFormatter.Format(
            new ClickHouseDbParameter { ParameterName = "p", Value = 1m },
            typeName, TypeSettings.Default));
    }
}
