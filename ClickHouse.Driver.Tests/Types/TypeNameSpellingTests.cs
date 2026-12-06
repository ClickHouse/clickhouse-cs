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
    [TestCase("INT(11) UNSIGNED", "UInt32")]
    [TestCase("int(11) unsigned", "UInt32")]
    [TestCase("INT(11) SIGNED", "Int32")]
    [TestCase("BIGINT(20) UNSIGNED", "UInt64")]
    [TestCase("BIGINT UNSIGNED", "UInt64")]
    [TestCase("BIGINT SIGNED", "Int64")]
    [TestCase("TINYINT UNSIGNED", "UInt8")]
    [TestCase("TINYINT(1) UNSIGNED", "UInt8")]
    [TestCase("SMALLINT(5) SIGNED", "Int16")]
    [TestCase("Nullable(INT(11) UNSIGNED)", "Nullable(UInt32)")]
    [TestCase("Array(TINYINT(3) UNSIGNED)", "Array(UInt8)")]
    [TestCase("Tuple(a INT(11) UNSIGNED, b BIGINT SIGNED)", "Tuple(a UInt32, b Int64)")]
    [TestCase("Tuple(a SIGNED(10))", "Tuple(a Int64)")]
    [TestCase("Tuple(a UNSIGNED(20), b Int32)", "Tuple(a UInt64, b Int32)")]
    [TestCase("Nested(id UNSIGNED(20))", "Nested(id UInt64)")]
    [TestCase("Array(Tuple(a signed(10)))", "Array(Tuple(a Int64))")]
    [TestCase("JSON(a SIGNED(10))", "JSON(a Int64)")]
    [TestCase("JSON(a INT(11) UNSIGNED)", "JSON(a UInt32)")]
    [TestCase("Nested(id INT UNSIGNED)", "Nested(id UInt32)")]
    [TestCase("Nested(id TINYINT SIGNED)", "Nested(id Int8)")]
    [TestCase("Nested(id INT(11) UNSIGNED)", "Nested(id UInt32)")]
    [TestCase("Tuple(a UNSIGNED)", "Tuple(a UInt64)")]
    [TestCase("Nested(id SIGNED)", "Nested(id Int64)")]
    [TestCase("Tuple(`a b` UNSIGNED)", "Tuple(`a b` UInt64)")]
    [TestCase("JSON(a UNSIGNED)", "JSON(a UInt64)")]
    [TestCase("JSON(a Tuple(x UNSIGNED))", "JSON(a Tuple(x UInt64))")]
    [TestCase("Tuple(a Nullable(UNSIGNED))", "Tuple(a Nullable(UInt64))")]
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
    [TestCase("VARCHAR(255) UNSIGNED")]
    [TestCase("Float64(5) UNSIGNED")]
    [TestCase("Decimal(9, 2) SIGNED")]
    [TestCase("INT(11) UNSIGNED(3)")]
    [TestCase("VARCHAR() UNSIGNED")]
    [TestCase("Tuple(a VARCHAR(255) UNSIGNED)")]
    [TestCase("Nested(a VARCHAR(255) UNSIGNED)")]
    [TestCase("JSON(a VARCHAR(255) UNSIGNED)")]
    [TestCase("Float64 UNSIGNED")]
    [TestCase("VARCHAR UNSIGNED")]
    [TestCase("String signed")]
    [TestCase("VARCHAR UNSIGNED(3)")]
    [TestCase("Array(Float64 UNSIGNED)")]
    [TestCase("Nullable(VARCHAR UNSIGNED)")]
    [TestCase("JSON(a VARCHAR UNSIGNED)")]
    [TestCase("Tuple(a Array(Float64 UNSIGNED))")]
    [TestCase("Tuple(a VARCHAR UNSIGNED)")]
    public void ParseClickHouseType_StillRejectsNamesTheServerRejects(string spelling)
    {
        Assert.That(
            () => TypeConverter.ParseClickHouseType(spelling, TypeSettings.Default),
            Throws.InstanceOf<Exception>());
    }
}
