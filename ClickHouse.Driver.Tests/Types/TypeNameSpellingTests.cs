using System;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

// The server resolves some type names without regard to letter case, accepts aliases with arguments and
// accepts SIGNED and UNSIGNED. The parser must resolve the same names (#822).
public class TypeNameSpellingTests
{
    [Test]
    [TestCase("DATETIME", "DateTime")]
    [TestCase("datetime", "DateTime")]
    [TestCase("DATETIME('UTC')", "DateTime('UTC')")]
    [TestCase("datetime32", "DateTime32")]
    [TestCase("DateTime32('UTC')", "DateTime32('UTC')")]
    [TestCase("datetime64(3)", "DateTime64(3)")]
    [TestCase("DATETIME64(3, 'UTC')", "DateTime64(3, 'UTC')")]
    [TestCase("date", "Date")]
    [TestCase("DATE32", "Date32")]
    [TestCase("time", "Time")]
    [TestCase("TIME64(3)", "Time64(3)")]
    [TestCase("decimal(9, 2)", "Decimal(9, 2)")]
    [TestCase("DECIMAL(40, 5)", "Decimal(40, 5)")]
    [TestCase("DECIMAL32(2)", "Decimal32(2)")]
    [TestCase("DECIMAL64(2)", "Decimal64(2)")]
    [TestCase("decimal128(2)", "Decimal128(2)")]
    [TestCase("Decimal256(2)", "Decimal256(2)")]
    [TestCase("Nullable(DATETIME)", "Nullable(DateTime)")]
    [TestCase("Array(decimal(9, 2))", "Array(Decimal(9, 2))")]
    [TestCase("Tuple(a DATETIME, b decimal(9, 2))", "Tuple(a DateTime, b Decimal(9, 2))")]
    [TestCase("Map(String, datetime64(3))", "Map(String, DateTime64(3))")]
    [TestCase("SIGNED", "Int64")]
    [TestCase("signed", "Int64")]
    [TestCase("UNSIGNED", "UInt64")]
    [TestCase("Nullable(unsigned)", "Nullable(UInt64)")]
    [TestCase("VARCHAR(255)", "String")]
    [TestCase("varchar(255)", "String")]
    [TestCase("CHAR(10)", "String")]
    [TestCase("Nullable(VARCHAR(255))", "Nullable(String)")]
    [TestCase("Array(TEXT)", "Array(String)")]
    [TestCase("INT(11)", "Int32")]
    [TestCase("BIGINT(20)", "Int64")]
    [TestCase("TINYINT(1)", "Int8")]
    [TestCase("INT UNSIGNED(10)", "UInt32")]
    public void ParseClickHouseType_ResolvesTheSpellingTheServerAccepts(string spelling, string canonical)
    {
        var parsed = TypeConverter.ParseClickHouseType(spelling, TypeSettings.Default);
        var expected = TypeConverter.ParseClickHouseType(canonical, TypeSettings.Default);

        Assert.That(parsed.GetType(), Is.EqualTo(expected.GetType()));
        Assert.That(parsed.ToString(), Is.EqualTo(expected.ToString()));
    }

    [Test]
    [TestCase("string")]
    [TestCase("int32")]
    [TestCase("uint64")]
    [TestCase("nullable(Int32)")]
    [TestCase("VARCHAR(abc)")]
    [TestCase("VARCHAR(1, 2)")]
    [TestCase("VARCHAR(-1)")]
    [TestCase("Float64(5)")]
    public void ParseClickHouseType_StillRejectsNamesTheServerRejects(string spelling)
    {
        Assert.That(
            () => TypeConverter.ParseClickHouseType(spelling, TypeSettings.Default),
            Throws.InstanceOf<Exception>());
    }
}
