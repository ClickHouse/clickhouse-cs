using System;
using System.IO;
using System.Numerics;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Numerics;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

/// <summary>
/// Regression tests for issue #811: the binary write path used to check only the storage width, so a
/// value with more than the declared precision but still fitting the 4/8/16/32 bytes was stored
/// silently. The scaled mantissa must stay within the precision range; the server and the TCP client
/// reject such values with OverflowException.
/// </summary>
[TestFixture]
public class DecimalWriteRangeTests
{
    private static ClickHouseType Parse(string typeName) =>
        TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default);

    private static void Write(ClickHouseType type, object value)
    {
        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream);
        type.Write(writer, value);
    }

    [Test]
    public void Write_Decimal9_0_AtPrecisionLimit_Throws()
    {
        var type = Parse("Decimal(9, 0)");

        Assert.Throws<OverflowException>(() => Write(type, 1000000000m));
    }

    [Test]
    public void Write_Decimal9_0_BelowPrecisionLimit_Passes()
    {
        var type = Parse("Decimal(9, 0)");

        Assert.DoesNotThrow(() => Write(type, 999999999m));
    }

    [Test]
    public void Write_Decimal5_2_AtPrecisionLimit_Throws()
    {
        var type = Parse("Decimal(5, 2)");

        Assert.Throws<OverflowException>(() => Write(type, 1000.00m));
    }

    [Test]
    public void Write_Decimal5_2_BelowPrecisionLimit_Passes()
    {
        var type = Parse("Decimal(5, 2)");

        Assert.DoesNotThrow(() => Write(type, 999.99m));
    }

    [Test]
    public void Write_NegativeValueAtPrecisionLimit_Throws()
    {
        var type = Parse("Decimal(9, 0)");

        Assert.Throws<OverflowException>(() => Write(type, -1000000000m));
    }

    [Test]
    public void Write_NegativeValueBelowPrecisionLimit_Passes()
    {
        var type = Parse("Decimal(9, 0)");

        Assert.DoesNotThrow(() => Write(type, -999999999m));
    }

    [TestCase("Decimal(38, 0)", 38)]
    [TestCase("Decimal(76, 0)", 76)]
    public void Write_AtPrecisionLimit_Throws(string typeName, int precision)
    {
        var type = Parse(typeName);
        var atLimit = new ClickHouseDecimal(BigInteger.Pow(10, precision), 0);
        var belowLimit = new ClickHouseDecimal(BigInteger.Pow(10, precision) - BigInteger.One, 0);

        Assert.Multiple(() =>
        {
            Assert.Throws<OverflowException>(() => Write(type, atLimit));
            Assert.Throws<OverflowException>(() => Write(type, new ClickHouseDecimal(-BigInteger.Pow(10, precision), 0)));
            Assert.DoesNotThrow(() => Write(type, belowLimit));
            Assert.DoesNotThrow(() => Write(type, new ClickHouseDecimal(-(BigInteger.Pow(10, precision) - BigInteger.One), 0)));
        });
    }

    [Test]
    public void Write_NullableDecimal_OutOfRange_Throws_AndNullPasses()
    {
        var type = Parse("Nullable(Decimal(9, 0))");

        Assert.Multiple(() =>
        {
            Assert.Throws<OverflowException>(() => Write(type, 1000000000m));
            Assert.DoesNotThrow(() => Write(type, 999999999m));
            Assert.DoesNotThrow(() => Write(type, null));
        });
    }

    [Test]
    public void Write_RepeatedValues_UsesTheSamePrecisionBounds()
    {
        var type = Parse("Decimal(9, 0)");

        Assert.Multiple(() =>
        {
            Assert.DoesNotThrow(() => Write(type, 999999999m));
            Assert.DoesNotThrow(() => Write(type, -999999999m));
            Assert.Throws<OverflowException>(() => Write(type, 1000000000m));
            Assert.Throws<OverflowException>(() => Write(type, -1000000000m));
        });
    }
}
