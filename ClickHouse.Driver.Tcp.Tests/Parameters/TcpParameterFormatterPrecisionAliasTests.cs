using System;
using System.Collections.Generic;
using ClickHouse.Driver.Tcp.Parameters;

namespace ClickHouse.Driver.Tcp.Tests.Parameters;

// The native formatter must read DateTime(P[, tz]) as DateTime64(P[, tz]) and Time(P) as Time64(P) for P > 0,
// keeping the fractional seconds; P = 0 stays the whole-second DateTime/Time. No server is needed.
[TestFixture]
public class TcpParameterFormatterPrecisionAliasTests
{
    private static readonly DateTime WallClockWithFraction = new(2024, 1, 2, 3, 4, 5, 678, DateTimeKind.Unspecified);

    private static IEnumerable<TestCaseData> AliasCases()
    {
        yield return new TestCaseData(WallClockWithFraction, "DateTime(3)")
            .Returns("2024-01-02 03:04:05.678").SetName("DateTime(3) keeps the fraction");

        yield return new TestCaseData(new DateTimeOffset(2024, 1, 2, 3, 4, 5, 678, TimeSpan.Zero), "DateTime(3, 'Asia/Tokyo')")
            .Returns("2024-01-02 12:04:05.678").SetName("DateTime(3, tz) keeps the fraction in the type timezone");

        yield return new TestCaseData(TimeSpan.FromSeconds(1.5), "Time(1)")
            .Returns("0:00:01.5").SetName("Time(1) keeps the fraction");

        yield return new TestCaseData(TimeSpan.FromSeconds(1.5), "Time(0)")
            .Returns("0:00:02").SetName("Time(0) stays the whole-second type");

        yield return new TestCaseData(WallClockWithFraction, "DateTime(0)")
            .Returns("2024-01-02T03:04:05").SetName("DateTime(0) stays the whole-second type");

        yield return new TestCaseData(new TimeSpan(0, 0, 0, 1, 123, 456), "Time(+6)")
            .Returns("0:00:01.123456").SetName("Time(+6) keeps six fractional digits");

        yield return new TestCaseData(WallClockWithFraction, "DateTime64(+3)")
            .Returns("2024-01-02 03:04:05.678").SetName("DateTime64(+3) keeps the fraction");

        yield return new TestCaseData(WallClockWithFraction, "DateTime64(0)")
            .Returns("2024-01-02 03:04:05").SetName("DateTime64(0) has no fractional part");

        yield return new TestCaseData(WallClockWithFraction, "DateTime64(6)")
            .Returns("2024-01-02 03:04:05.678000").SetName("DateTime64(6) keeps six fractional digits");

        yield return new TestCaseData(WallClockWithFraction, "DateTime64(+6)")
            .Returns("2024-01-02 03:04:05.678000").SetName("DateTime64(+6) keeps six fractional digits");

        yield return new TestCaseData(WallClockWithFraction, "DateTime64(7)")
            .Returns("2024-01-02 03:04:05.6780000").SetName("DateTime64(7) keeps seven fractional digits");

        yield return new TestCaseData(WallClockWithFraction, "DateTime64(8)")
            .Returns("2024-01-02 03:04:05.67800000").SetName("DateTime64(8) pads to eight fractional digits");

        yield return new TestCaseData(WallClockWithFraction, "DateTime64(9)")
            .Returns("2024-01-02 03:04:05.678000000").SetName("DateTime64(9) pads to nine fractional digits");
    }

    [TestCaseSource(nameof(AliasCases))]
    public string FormatSqlText_DateTimeOrTimeWithPrecision_FormatsAsTheSixtyFourBitType(object value, string typeName)
        => TcpParameterFormatter.FormatSqlText(value, typeName, "p");

    [Test]
    [TestCase("DateTime(10)")]
    [TestCase("Time(10)")]
    public void FormatSqlText_PrecisionOutOfRange_Throws(string typeName)
    {
        Assert.Throws<FormatException>(() => TcpParameterFormatter.FormatSqlText(WallClockWithFraction, typeName, "p"));
    }
}
