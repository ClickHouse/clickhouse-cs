using System;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

// The server reads DateTime(P[, tz]) as DateTime64(P[, tz]) and Time(P) as Time64(P) for P > 0; for P = 0 it
// reads them as the whole-second DateTime/Time. These assertions run against the parser only, so they need no
// server (asserting against a live server is the integration suite's job).
[TestFixture]
public class DateTimePrecisionAliasTests
{
    private static ClickHouseType Parse(string typeName) => TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default);

    [Test]
    public void ParseClickHouseType_DateTimeWithPrecision_ResolvesToDateTime64()
    {
        var type = Parse("DateTime(3)");

        Assert.That(type, Is.TypeOf<DateTime64Type>());
        Assert.That(((DateTime64Type)type).Scale, Is.EqualTo(3));
        Assert.That(type.ToString(), Is.EqualTo("DateTime64(3)"));
    }

    [Test]
    public void ParseClickHouseType_DateTimeWithPrecisionAndTimezone_ResolvesToDateTime64WithTimezone()
    {
        var type = Parse("DateTime(3, 'Asia/Tokyo')");

        Assert.That(type, Is.TypeOf<DateTime64Type>());
        var dateTime64 = (DateTime64Type)type;
        Assert.That(dateTime64.Scale, Is.EqualTo(3));
        Assert.That(dateTime64.TimeZone, Is.Not.Null);
        Assert.That(dateTime64.ToString(), Is.EqualTo("DateTime64(3, 'Asia/Tokyo')"));
    }

    [Test]
    public void ParseClickHouseType_TimeWithPrecision_ResolvesToTime64()
    {
        var type = Parse("Time(1)");

        Assert.That(type, Is.TypeOf<Time64Type>());
        Assert.That(((Time64Type)type).Scale, Is.EqualTo(1));
        Assert.That(type.ToString(), Is.EqualTo("Time64(1)"));
    }

    [Test]
    [TestCase("Time(3)", 3)]
    [TestCase("Time(9)", 9)]
    public void ParseClickHouseType_TimeWithPositivePrecision_ResolvesToTime64(string typeName, int scale)
    {
        var type = Parse(typeName);

        Assert.That(type, Is.TypeOf<Time64Type>());
        Assert.That(((Time64Type)type).Scale, Is.EqualTo(scale));
    }

    [Test]
    public void ParseClickHouseType_NestedTimeWithPrecision_ResolvesInsideTheComposite()
    {
        var type = Parse("Array(Time(6))");

        Assert.That(type.ToString(), Is.EqualTo("Array(Time64(6))"));
    }

    [Test]
    [TestCase("DateTime")]
    [TestCase("DateTime('UTC')")]
    [TestCase("DateTime(0)")]
    public void ParseClickHouseType_DateTimeWithoutPrecision_StaysDateTime(string typeName)
    {
        Assert.That(Parse(typeName), Is.Not.InstanceOf<DateTime64Type>());
        Assert.That(Parse(typeName), Is.TypeOf<DateTimeType>());
    }

    [Test]
    [TestCase("Time")]
    [TestCase("Time(0)")]
    public void ParseClickHouseType_TimeWithoutPrecision_StaysTime(string typeName)
    {
        var type = Parse(typeName);

        Assert.That(type, Is.Not.InstanceOf<Time64Type>());
        Assert.That(type, Is.TypeOf<TimeType>());
        Assert.That(type.FrameworkType, Is.EqualTo(typeof(TimeSpan)));
    }

    [Test]
    [TestCase("DateTime(10)")]
    [TestCase("DateTime(-1)")]
    [TestCase("Time(10)")]
    [TestCase("Time(-1)")]
    public void ParseClickHouseType_PrecisionOutOfRange_ThrowsInsteadOfReadingItAsATimezone(string typeName)
    {
        Assert.Throws<FormatException>(() => Parse(typeName));
    }
}
