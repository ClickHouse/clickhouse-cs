using System.Linq;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

/// <summary>
/// Pins how the escapes of a backtick-quoted JSON typed path are decoded: the server's string
/// literal rules apply, so an unknown escape keeps its backslash, <c>\e</c> is ESC, and <c>\N</c>
/// adds nothing.
/// </summary>
[TestFixture]
public class JsonTypedPathEscapeTests
{
    [TestCase(@"JSON(`a\zb` Int8)", @"a\zb")]
    [TestCase(@"JSON(`x\ey` Int8)", "x\u001By")]
    [TestCase(@"JSON(`a\Nb` Int8)", "ab")]
    [TestCase(@"JSON(`a\/b` Int8)", "a/b")]
    [TestCase(@"JSON(`a\`b` Int8)", "a`b")]
    [TestCase(@"JSON(`a\'b` Int8)", "a'b")]
    [TestCase(@"JSON(`a\nb` Int8)", "a\nb")]
    [TestCase(@"JSON(`a\\b` Int8)", @"a\b")]
    public void Parse_BacktickQuotedPath_DecodesEscapesLikeTheServer(string typeName, string expectedPath)
    {
        var type = (JsonType)TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default);

        Assert.That(type.HintedTypes.Keys, Is.EquivalentTo(new[] { expectedPath }));
    }
}
