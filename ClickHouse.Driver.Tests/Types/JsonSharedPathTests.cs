using System;
using System.Collections.Generic;
using System.Text.Json.Nodes;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

[TestFixture]
public class JsonSharedPathTests
{
    [Test]
    [TestCase("JSON(SHARED a UInt64)", "a", "UInt64")]
    [TestCase("JSON(SHARED a UInt64)", "a", "UInt64")]
    public void ParseSingleSharedPathShouldUseRealPathName(string typeName, string expectedPath, string expectedType)
    {
        var type = (JsonType)TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default);

        Assert.That(type.HintedTypes.Keys, Is.EquivalentTo(new[] { expectedPath }));
        Assert.That(type.HintedTypes[expectedPath].ToString(), Is.EqualTo(expectedType));
    }

    [Test]
    public void ParseSingleSharedPathShouldNotUseSharedAsPathName()
    {
        var type = (JsonType)TypeConverter.ParseClickHouseType("JSON(SHARED a UInt64)", TypeSettings.Default);

        Assert.That(type.HintedTypes.ContainsKey("SHARED"), Is.False);
        Assert.That(type.HintedTypes.ContainsKey("a"), Is.True);
    }

    [Test]
    public void ParseTwoSharedPathsShouldHaveDistinctKeys()
    {
        var type = (JsonType)TypeConverter.ParseClickHouseType("JSON(SHARED a UInt64, SHARED b UInt64)", TypeSettings.Default);

        Assert.That(type.HintedTypes.Keys, Is.EquivalentTo(new[] { "a", "b" }));
        Assert.That(type.HintedTypes["a"].ToString(), Is.EqualTo("UInt64"));
        Assert.That(type.HintedTypes["b"].ToString(), Is.EqualTo("UInt64"));
    }

    [Test]
    public void ParseNestedSharedPathShouldUseNestedPathName()
    {
        var type = (JsonType)TypeConverter.ParseClickHouseType("JSON(SHARED a.b UInt64)", TypeSettings.Default);

        Assert.That(type.HintedTypes.Keys, Is.EquivalentTo(new[] { "a.b" }));
        Assert.That(type.HintedTypes["a.b"].ToString(), Is.EqualTo("UInt64"));
    }

    [Test]
    public void ParseOrdinaryTypedPathShouldBeUnchanged()
    {
        var type = (JsonType)TypeConverter.ParseClickHouseType("JSON(a Int64)", TypeSettings.Default);

        Assert.That(type.HintedTypes.Keys, Is.EquivalentTo(new[] { "a" }));
        Assert.That(type.HintedTypes["a"].ToString(), Is.EqualTo("Int64"));
    }

    [Test]
    public void ParseSharedAndOrdinaryPathsTogether()
    {
        var type = (JsonType)TypeConverter.ParseClickHouseType("JSON(SHARED a UInt64, b String)", TypeSettings.Default);

        Assert.That(type.HintedTypes.Keys, Is.EquivalentTo(new[] { "a", "b" }));
        Assert.That(type.HintedTypes["a"].ToString(), Is.EqualTo("UInt64"));
        Assert.That(type.HintedTypes["b"].ToString(), Is.EqualTo("String"));
    }

    [Test]
    public void ParseSharedPathWithQuotedName()
    {
        var type = (JsonType)TypeConverter.ParseClickHouseType("JSON(SHARED `a b` Int64)", TypeSettings.Default);

        Assert.That(type.HintedTypes.Keys, Is.EquivalentTo(new[] { "a b" }));
        Assert.That(type.HintedTypes["a b"].ToString(), Is.EqualTo("Int64"));
    }
}
