using System.Linq;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

/// <summary>
/// The typed path of a JSON column is written by the application in the column type name, so its
/// quoted identifiers follow SQL rules: a doubled backtick stands for one backtick. The server
/// reports the same name with a \` escape instead. Both must decode to the same hinted path, or a
/// JsonWriteMode.Binary POCO insert misses the hint and writes the wrong value.
/// </summary>
public class JsonTypedPathQuotingTests
{
    private static JsonType ParseJson(string typeName) =>
        (JsonType)TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default);

    [Test]
    public void Parse_QuotedPathWithDoubledBacktick_DecodesToOneBacktick()
    {
        var json = ParseJson("JSON(`a``b` Int64)");
        Assert.That(json.HintedTypes.Keys, Is.EqualTo(new[] { "a`b" }));
        Assert.That(json.HintedTypes["a`b"], Is.InstanceOf<Int64Type>());
    }

    [Test]
    public void Parse_QuotedPathWithBackslashEscape_DecodesToOneBacktick()
    {
        var json = ParseJson(@"JSON(`a\`b` Int64)");
        Assert.That(json.HintedTypes.Keys, Is.EqualTo(new[] { "a`b" }));
    }

    [Test]
    public void Parse_PlainAndQuotedPaths_KeepTheirNames()
    {
        var json = ParseJson("JSON(a Int64, `b c` String, `d``e` Decimal(10, 2))");
        Assert.That(json.HintedTypes.Keys, Is.EqualTo(new[] { "a", "b c", "d`e" }));
    }

    [Test]
    public void Parse_TupleElementWithDoubledBacktick_KeepsElementType()
    {
        var tuple = (TupleType)TypeConverter.ParseClickHouseType(@"Tuple(`a``b` Int64, `c\`d` String)", TypeSettings.Default);
        Assert.That(tuple.UnderlyingTypes.Select(type => type.ToString()), Is.EqualTo(new[] { "Int64", "String" }));
    }

    [Test]
    public void Parse_NestedElementWithDoubledBacktick_KeepsElementType()
    {
        var nested = (NestedType)TypeConverter.ParseClickHouseType("Nested(`a``b` Int64)", TypeSettings.Default);
        Assert.That(nested.UnderlyingTypes.Select(type => type.ToString()), Is.EqualTo(new[] { "Int64" }));
    }
}
