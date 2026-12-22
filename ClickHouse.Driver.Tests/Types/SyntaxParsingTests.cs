using System.Collections.Generic;
using System.Linq;
using ClickHouse.Driver.Types;
using ClickHouse.Driver.Types.Grammar;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

public class TypeGrammarParsingTests
{
    [Test]
    [TestCaseSource(typeof(TypeGrammarParsingTests), nameof(Types))]
    public static void ShouldRoundTripParsedType(string input)
    {
        var output = Parser.Parse(input);
        Assert.That(output.ToString(), Is.EqualTo(input));
    }

    [Test]
    [TestCase("Enum8('a b' = 1, 'c d' = 2)")]
    [TestCase("Enum8('a,b' = 1, 'c(d)' = 2)")]
    [TestCase(@"Enum8('a\'b' = 1, 'c\`d' = 2)")]
    [TestCase("DateTime64(3, 'Europe/Amsterdam')")]
    [TestCase("Map(String, Array(Nullable(Int32)))")]
    public static void ShouldRoundTripParsedTypeWhenArgumentsAreSingleQuoted(string input)
    {
        var output = Parser.Parse(input);
        Assert.That(output.ToString(), Is.EqualTo(input));
    }

    [Test]
    [TestCase("JSON(`a b` Int64)")]
    [TestCase("JSON(`a,b` Int64)")]
    [TestCase("JSON(`a b` Decimal(10, 2))")]
    [TestCase(@"JSON(`a\`b` Int64)")]
    [TestCase("JSON(max_dynamic_paths=8, `a b` Int64, SKIP `x,y`)")]
    public static void ShouldRoundTripParsedTypeWhenIdentifiersAreBacktickQuoted(string input)
    {
        var output = Parser.Parse(input);
        Assert.That(output.ToString(), Is.EqualTo(input));
    }

    [Test]
    public static void ParseShouldReturnNodeWithoutChildrenWhenParameterListIsEmpty()
    {
        var output = Parser.Parse("Tuple()");
        Assert.Multiple(() =>
        {
            Assert.That(output.Value, Is.EqualTo("Tuple"));
            Assert.That(output.ChildNodes, Is.Empty);
        });
    }

    [Test]
    [TestCase("Tuple()")]
    [TestCase("Array(Tuple())")]
    [TestCase("Map(String, Tuple())")]
    [TestCase("Tuple(Tuple(), Int32)")]
    [TestCase("Tuple(Int32, Tuple())")]
    [TestCase("Array(Array(Tuple()))")]
    public static void ParseShouldNotProduceCyclicTreeWhenParameterListIsEmpty(string input)
    {
        AssertAcyclic(Parser.Parse(input), []);
    }

    [Test]
    public static void ParseShouldKeepSiblingsWhenOneParameterListIsEmpty()
    {
        var output = Parser.Parse("Tuple(Tuple(), Int32)");
        Assert.That(output.ChildNodes, Has.Count.EqualTo(2));
        Assert.Multiple(() =>
        {
            Assert.That(output.ChildNodes[0].Value, Is.EqualTo("Tuple"));
            Assert.That(output.ChildNodes[0].ChildNodes, Is.Empty);
            Assert.That(output.ChildNodes[1].Value, Is.EqualTo("Int32"));
        });
    }

    [Test]
    [TestCase("Tuple(Int32)", 1)]
    [TestCase("Tuple(Int32, String)", 2)]
    [TestCase("DateTime64(3, 'UTC')", 2)]
    public static void ParseShouldKeepEveryChildWhenParameterListIsNotEmpty(string input, int expectedChildCount)
    {
        Assert.That(Parser.Parse(input).ChildNodes, Has.Count.EqualTo(expectedChildCount));
    }

    // Issue #887: a comment in a type is whitespace to the server, and a heredoc is one string literal,
    // so neither is type structure.
    [Test]
    [TestCase("Tuple(a String, /* , */ b String)", 2)]
    [TestCase("Array(String /* ) */)", 1)]
    [TestCase("String /* } */", 0)]
    [TestCase("Enum8($$a)$$ = 1)", 1)]
    [TestCase("Array(String -- )\n)", 1)]
    [TestCase("String # }\n", 0)]
    public static void ParseShouldIgnoreCommentOrHeredocInsideAType(string input, int expectedChildCount)
    {
        Assert.That(Parser.Parse(input).ChildNodes, Has.Count.EqualTo(expectedChildCount));
    }

    // Issue #887: removing a comment between two adjacent characters leaves a single space there.
    // That space is not an argument, so it must not become an empty token (and an empty child node
    // would make the server reject the type).
    [Test]
    [TestCase("Tuple(/* c */)", 0)]
    [TestCase("Tuple(Array(String)/* c */)", 1)]
    [TestCase("Array(String) /* c */", 1)]
    [TestCase("Array( /* c */ String)", 1)]
    [TestCase("Tuple(Array(String)/* c */, UInt8)", 2)]
    public static void ParseShouldSkipEmptyTokenLeftByComment(string input, int expectedChildCount)
    {
        Assert.That(Tokenizer.GetTokens(input), Has.None.EqualTo(string.Empty));
        Assert.That(Parser.Parse(input).ChildNodes, Has.Count.EqualTo(expectedChildCount));
    }

    // Issue #887: a tuple element name may be double quoted, and a '--' inside it is part of the
    // name, not a line comment.
    [Test]
    [TestCase("Tuple(\"a--b\" String)")]
    [TestCase("Tuple(\"a--b\" String, \"c//d\" UInt8)")]
    [TestCase("Tuple(\"a/*b*/c\" String)")]
    public static void ParseShouldKeepCommentSequenceInsideDoubleQuotedName(string input)
    {
        Assert.That(Parser.Parse(input).ToString(), Is.EqualTo(input));
    }

    [Test]
    public static void ParseClickHouseTypeShouldAcceptDoubleQuotedElementNameWithCommentSequence()
    {
        var type = TypeConverter.ParseClickHouseType("Tuple(\"a--b\" String)", TypeSettings.Default);

        Assert.That(type.ToString(), Is.EqualTo("Tuple(String)"));
    }

    private static void AssertAcyclic(SyntaxTreeNode node, HashSet<SyntaxTreeNode> ancestors)
    {
        Assert.That(ancestors, Does.Not.Contain(node), $"Node '{node.Value}' is its own ancestor");
        ancestors.Add(node);
        foreach (var child in node.ChildNodes)
        {
            AssertAcyclic(child, ancestors);
        }
        ancestors.Remove(node);
    }

    public static IList<string> Types => TestCases.GetDataTypeSamples().Select(s => s.ClickHouseType).Distinct().OrderBy(t => t).ToList();
}

