using System;
using System.Collections.Generic;
using ClickHouse.Driver.ADO.Parameters;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.ADO;

public class SqlParameterTypeExtractorTests
{
    [Test]
    public void ExtractTypeHints_SimpleType_ReturnsType()
    {
        var expectedType = "UInt64";
        var sql = $"SELECT {{id:{expectedType}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["id"], Is.EqualTo(expectedType));
    }

    [Test]
    public void ExtractTypeHints_DateTimeWithTimezone_ReturnsFullType()
    {
        var expectedType = "DateTime('Europe/Amsterdam')";
        var sql = $"SELECT {{dt:{expectedType}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["dt"], Is.EqualTo(expectedType));
    }

    [Test]
    public void ExtractTypeHints_DateTime64WithScaleAndTimezone_ReturnsFullType()
    {
        var expectedType = "DateTime64(3, 'UTC')";
        var sql = $"SELECT {{dt:{expectedType}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["dt"], Is.EqualTo(expectedType));
    }

    [Test]
    public void ExtractTypeHints_NestedType_ReturnsFullType()
    {
        var expectedType = "Array(Nullable(String))";
        var sql = $"SELECT {{arr:{expectedType}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["arr"], Is.EqualTo(expectedType));
    }

    [Test]
    public void ExtractTypeHints_EnumWithMultipleValues_ReturnsFullType()
    {
        var expectedType = "Enum8('a' = 1, 'b' = 2)";
        var sql = $"SELECT {{e:{expectedType}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["e"], Is.EqualTo(expectedType));
    }

    [Test]
    public void ExtractTypeHints_MultipleParameters_ReturnsAllTypes()
    {
        var expectedIdType = "UInt64";
        var expectedNameType = "String";
        var expectedDtType = "DateTime('UTC')";
        var sql = $"SELECT {{id:{expectedIdType}}}, {{name:{expectedNameType}}}, {{dt:{expectedDtType}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(3));
        Assert.That(hints["id"], Is.EqualTo(expectedIdType));
        Assert.That(hints["name"], Is.EqualTo(expectedNameType));
        Assert.That(hints["dt"], Is.EqualTo(expectedDtType));
    }

    [Test]
    public void ExtractTypeHints_EscapedQuotesInEnum_ReturnsFullType()
    {
        var expectedType = "Enum8('it''s' = 1, 'hello' = 2)";
        var sql = $"SELECT {{e:{expectedType}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["e"], Is.EqualTo(expectedType));
    }

    [Test]
    public void ExtractTypeHints_NullString_ReturnsEmptyDictionary()
    {
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(null);

        Assert.That(hints, Is.Empty);
    }

    [Test]
    public void ExtractTypeHints_EmptyString_ReturnsEmptyDictionary()
    {
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(string.Empty);

        Assert.That(hints, Is.Empty);
    }

    [Test]
    public void ExtractTypeHints_NoParameters_ReturnsEmptyDictionary()
    {
        var sql = "SELECT 1";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Is.Empty);
    }

    [Test]
    public void ExtractTypeHints_ComplexInsertQuery_ReturnsAllTypes()
    {
        var expectedIdType = "UInt64";
        var expectedNameType = "String";
        var expectedCreatedAtType = "DateTime('Europe/London')";
        var expectedTagsType = "Array(String)";
        var sql = $@"INSERT INTO test_table (id, name, created_at, tags)
                    VALUES ({{id:{expectedIdType}}}, {{name:{expectedNameType}}}, {{created_at:{expectedCreatedAtType}}}, {{tags:{expectedTagsType}}})";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(4));
        Assert.That(hints["id"], Is.EqualTo(expectedIdType));
        Assert.That(hints["name"], Is.EqualTo(expectedNameType));
        Assert.That(hints["created_at"], Is.EqualTo(expectedCreatedAtType));
        Assert.That(hints["tags"], Is.EqualTo(expectedTagsType));
    }

    [Test]
    public void ExtractTypeHints_DeeplyNestedType_ReturnsFullType()
    {
        var expectedType = "Array(Tuple(String, Array(Nullable(Int32))))";
        var sql = $"SELECT {{data:{expectedType}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["data"], Is.EqualTo(expectedType));
    }

    [Test]
    public void ExtractTypeHints_MapType_ReturnsFullType()
    {
        var expectedType = "Map(String, Int32)";
        var sql = $"SELECT {{m:{expectedType}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["m"], Is.EqualTo(expectedType));
    }

    [Test]
    public void ExtractTypeHints_BraceInsideQuotedString_ReturnsFullType()
    {
        var expectedType = "Enum8('}' = 1, '{' = 2)";
        var sql = $"SELECT {{e:{expectedType}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["e"], Is.EqualTo(expectedType));
    }

    [Test]
    public void ExtractTypeHints_FullTypeDefinitionInsideQuotedString_IgnoresQuotedString()
    {
        var expectedType = "Enum8('{type:value}' = 1, '{' = 2)";
        var sql = $"SELECT {{e:{expectedType}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["e"], Is.EqualTo(expectedType));
    }

    [Test]
    public void ExtractTypeHints_TrailingSpaceInType_Trimmed()
    {
        var expectedType = "Int32";
        var sql = $"SELECT {{a:{expectedType} }}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["a"], Is.EqualTo(expectedType));
    }

    [Test]
    public void ExtractTypeHints_SpacesAroundColon_Trimmed()
    {
        var expectedType = "Int32";
        var sql = $"SELECT {{a : {expectedType}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["a"], Is.EqualTo(expectedType));
    }

    [Test]
    public void ExtractTypeHints_LeadingSpaceInName_Trimmed()
    {
        var expectedType = "Int32";
        var sql = $"SELECT {{ a:{expectedType}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["a"], Is.EqualTo(expectedType));
    }

    [Test]
    public void ExtractTypeHints_UnterminatedParameter_ReturnsEmptyDictionary()
    {
        var sql = "SELECT {id:Int32";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Is.Empty);
    }

    [Test]
    public void ExtractTypeHints_SameParameterWithDifferentTypes_ThrowsArgumentException()
    {
        var sql = "SELECT {val:Int32}, {val:String}";

        var ex = Assert.Throws<ArgumentException>(() => SqlParameterTypeExtractor.ExtractTypeHints(sql));
        Assert.That(ex.Message, Does.Contain("Parameter 'val' has conflicting type hints"));
        Assert.That(ex.Message, Does.Contain("Int32"));
        Assert.That(ex.Message, Does.Contain("String"));
    }

    [TestCase("Decimal(9, 2)", "Decimal(9,2)")]
    [TestCase("Map(String, UInt64)", "Map(String,UInt64)")]
    [TestCase("Nullable(String)", "Nullable( String )")]
    [TestCase("DateTime", "datetime")]
    [TestCase("Bool", "Boolean")]
    [TestCase("Int64", "BIGINT")]
    [TestCase("Array(Nullable(Int64))", "array(nullable(bigint))")]
    [TestCase("Enum8('a' = 1)", "Enum8('a'=1)")]
    [TestCase("Enum8('a'=1, 'b'=2)", "Enum8( 'a' = 1 , 'b' = 2 )")]
    [TestCase("Tuple(x Int64)", "Tuple(x BIGINT)")]
    [TestCase("Tuple(x Int64, y Array(Int32))", "tuple(x bigint, y array(int))")]
    [TestCase("Tuple(`a b` Int64)", "Tuple(`a b` BIGINT)")]
    [TestCase("Tuple(`x` Int64)", "Tuple(`x` BIGINT)")]
    [TestCase("JSON(SKIP a.b)", "JSON(skip a.b)")]
    [TestCase("JSON(SKIP REGEXP '^a')", "json(Skip regexp '^a')")]
    [TestCase("JSON(max_dynamic_paths = 8)", "JSON(max_dynamic_paths=8)")]
    [TestCase("JSON(max_dynamic_types=3)", "JSON(MAX_DYNAMIC_TYPES = 3)")]
    [TestCase("JSON(a.b Int64, SKIP `x y`)", "JSON(a.b BIGINT, skip `x y`)")]
    [TestCase("Array(JSON(a JSON(SKIP b)))", "array(json(a json(skip b)))")]
    [TestCase("Tuple(x JSON(SKIP a))", "Tuple(x json(skip a))")]
    public void ExtractTypeHints_SameParameterWithDifferentSpellingOfSameType_DoesNotThrow(string first, string second)
    {
        var sql = $"SELECT {{val:{first}}}, {{val:{second}}}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints, Contains.Key("val"));
    }

    [TestCase("Decimal(9, 2)", "Decimal(9, 3)")]
    [TestCase("Int32", "UInt32")]
    [TestCase("Enum8('a' = 1)", "Enum8('A' = 1)")]
    [TestCase("Array(Int32)", "Array(String)")]
    [TestCase("Tuple(x Int64)", "Tuple(X Int64)")]
    [TestCase("Tuple(`a` Int64)", "Tuple(`A` Int64)")]
    [TestCase("Tuple(x Int64)", "Tuple(x String)")]
    [TestCase("Enum8('a' = 1)", "Enum8('a' = 2)")]
    [TestCase("JSON(SKIP a.b)", "JSON(SKIP A.B)")]
    [TestCase("JSON(SKIP REGEXP '^a')", "JSON(SKIP REGEXP '^A')")]
    [TestCase("JSON(SKIP REGEXP '^a b')", "JSON(SKIP REGEXP '^a B')")]
    [TestCase("JSON(SKIP `a b`)", "JSON(SKIP `a B`)")]
    [TestCase("JSON(SKIP regexp)", "JSON(SKIP REGEXP)")]
    [TestCase("JSON(a.b Int64)", "JSON(A.B Int64)")]
    [TestCase("JSON(`a b` Int64)", "JSON(`a B` Int64)")]
    [TestCase("JSON(max_dynamic_paths=8)", "JSON(max_dynamic_paths=9)")]
    [TestCase("JSON(max_dynamic_paths=8)", "JSON(max_dynamic_types=8)")]
    [TestCase("Tuple(x\nInt64)", "Tuple(X\nInt64)")]
    [TestCase("Tuple(SKIP Int64)", "Tuple(skip Int64)")]
    [TestCase("INT(11) UNSIGNED", "BIGINT(20) UNSIGNED")]
    [TestCase("Array(Array(Int32) )", "Array(Array(String) )")]
    public void ExtractTypeHints_SameParameterWithDifferentTypesOfSimilarSpelling_ThrowsArgumentException(string first, string second)
    {
        var sql = $"SELECT {{val:{first}}}, {{val:{second}}}";

        var ex = Assert.Throws<ArgumentException>(() => SqlParameterTypeExtractor.ExtractTypeHints(sql));
        Assert.That(ex.Message, Does.Contain("Parameter 'val' has conflicting type hints"));
    }

    // The kept hint formats the value, so it must be a spelling the type resolution accepts.
    [TestCase("DateTime", "datetime")]
    [TestCase("datetime", "DateTime")]
    [TestCase("Array(Nullable(Int64))", "array(nullable(bigint))")]
    [TestCase("array(nullable(bigint))", "Array(Nullable(Int64))")]
    public void ExtractTypeHints_SameParameterWithDifferentSpellingOfSameType_KeepsResolvableHint(string first, string second)
    {
        var hints = SqlParameterTypeExtractor.ExtractTypeHints($"SELECT {{val:{first}}}, {{val:{second}}}");

        Assert.That(() => TypeConverter.ParseClickHouseType(hints["val"], TypeSettings.Default), Throws.Nothing);
    }

    [Test]
    public void ExtractTypeHints_SameParameterWithSameType_ReturnsType()
    {
        var sql = "SELECT {val:Int32}, {val:Int32}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_ParameterInDoubleDashComment_IgnoresComment()
    {
        var sql = "SELECT {val:Int32} -- {val:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_ParameterInDoubleDashCommentNoSpace_IgnoresComment()
    {
        var sql = "SELECT {val:Int32} --{val:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_ParameterInHashBangComment_IgnoresComment()
    {
        var sql = "SELECT {val:Int32} #! {val:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_ParameterInHashBangCommentNoSpace_IgnoresComment()
    {
        var sql = "SELECT {val:Int32} #!{val:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_ParameterInHashComment_IgnoresComment()
    {
        var sql = "SELECT {val:Int32} # {val:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_BareHash_NotTreatedAsComment()
    {
        // Only "# " and "#!" start a comment; a bare "#" is not a comment marker for the server either
        var sql = "SELECT {val:Int32} #{other:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(2));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
        Assert.That(hints["other"], Is.EqualTo("String"));
    }

    [Test]
    public void ExtractTypeHints_ParameterInCStyleComment_IgnoresComment()
    {
        var sql = "SELECT {val:Int32} /* {val:String} */";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_ParameterInCStyleCommentNoSpaces_IgnoresComment()
    {
        var sql = "SELECT {val:Int32} /*{val:String}*/";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_ParameterInMultilineCStyleComment_IgnoresComment()
    {
        var sql = @"SELECT {val:Int32}
/*
{val:String}
*/";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_ParameterAfterLineComment_ParsesCorrectly()
    {
        var sql = @"SELECT {val:Int32} -- comment
, {other:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(2));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
        Assert.That(hints["other"], Is.EqualTo("String"));
    }

    [Test]
    public void ExtractTypeHints_ParameterAfterCStyleComment_ParsesCorrectly()
    {
        var sql = "SELECT {val:Int32} /* comment */ , {other:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(2));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
        Assert.That(hints["other"], Is.EqualTo("String"));
    }

    [Test]
    public void ExtractTypeHints_DoubleDashInsideString_NotTreatedAsComment()
    {
        var sql = "SELECT {val:String} WHERE name = '--not a comment' AND {val:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("String"));
    }

    [Test]
    public void ExtractTypeHints_HashInsideString_NotTreatedAsComment()
    {
        var sql = "SELECT {val:String} WHERE name = '#not a comment' AND {val:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("String"));
    }

    [Test]
    public void ExtractTypeHints_CStyleCommentInsideString_NotTreatedAsComment()
    {
        var sql = "SELECT {val:String} WHERE name = '/* not a comment */' AND {val:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("String"));
    }

    [Test]
    public void ExtractTypeHints_UnclosedBlockComment_TreatsRestAsComment()
    {
        var sql = "SELECT {val:Int32} /* {val:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_CommentAtStart_IgnoresComment()
    {
        var sql = "-- comment\nSELECT {val:Int32}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_EmptyBlockComment_IgnoresComment()
    {
        var sql = "SELECT /**/{val:Int32}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_BlockCommentMarkersInsideLineComment_IgnoresAll()
    {
        var sql = "SELECT {val:Int32} -- /* {val:String} */";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_CommentAtEndNoNewline_IgnoresComment()
    {
        var sql = "SELECT {val:Int32} -- {val:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_EscapedQuotesWithCommentMarkers_NotTreatedAsComment()
    {
        var sql = "SELECT 1 WHERE name = 'it''s -- not a comment' AND {val:String}";
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("String"));
    }

    private static IEnumerable<string> HintInsideCommentOrQuotedToken()
    {
        yield return "SELECT {val:Int32} // {val:String}";
        yield return "SELECT {val:Int32} /* a /* b */ {val:String} */";
        yield return "SELECT {val:Int32} AS `x {val:String}`";
        yield return "SELECT {val:Int32} AS \"x {val:String}\"";
        yield return "SELECT {val:Int32}, $$ {val:String} $$";
        yield return "SELECT {val:Int32}, $tag$ {val:String} $tag$";
        // A heredoc still opens where a token starts, including at the very beginning of the query
        // and directly after a quoted token
        yield return "$$ {val:String} $$, {val:Int32}";
        yield return "SELECT 1 AS `x`$t$ {val:String} $t$, {val:Int32}";
        yield return "SELECT {val:Int32},$t$ {val:String} $t$";
        yield return "SELECT {val:Int32},\n$t$ {val:String} $t$";
        yield return "SELECT {val:Int32}, 'a\\' {val:String} b'";
    }

    [TestCaseSource(nameof(HintInsideCommentOrQuotedToken))]
    public void ExtractTypeHints_HintInsideCommentOrQuotedToken_HintIgnored(string sql)
    {
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    private static IEnumerable<string> CommentOrQuotedTokenPrecedingHint()
    {
        yield return "SELECT 1 // comment\n, {val:Int32}";
        yield return "SELECT 1 AS `a--b`, {val:Int32}";
        yield return "SELECT 1 AS `a\\`--b`, {val:Int32}";
        yield return "SELECT 1 AS `a`` --b`, {val:Int32}";
        yield return "SELECT 1 AS \"a'b\", {val:Int32}";
        yield return "SELECT 1 AS \"a\"\" --b\", {val:Int32}";
        yield return "SELECT $$--$$, {val:Int32}";
        yield return "SELECT $tag$ # $tag$, {val:Int32}";
        yield return "SELECT 'a\\'b', {val:Int32}";
        yield return "SELECT 'a\\\\', {val:Int32}";
    }

    private static IEnumerable<string> DollarSignThatDoesNotOpenAHeredoc()
    {
        // No closing tag
        yield return "SELECT $tag$, {val:Int32}";
        // Tags are empty or ASCII word characters only
        yield return "SELECT $a-b$, {val:Int32}, $a-b$";
        yield return "SELECT $a b$, {val:Int32}, $a b$";
        // A $ that continues a token belongs to it and cannot open a heredoc: the server lexes
        // b$c$ as a single identifier, so WITH 1 AS b$c$ SELECT {val:Int32}, b$c$ substitutes
        yield return "SELECT b$c$, {val:Int32}, b$c$";
        yield return "SELECT a1$c$, {val:Int32}, a1$c$";
        yield return "SELECT a_$c$, {val:Int32}, a_$c$";
        yield return "SELECT a$$c$ , {val:Int32} , $c$";
        // The same query may also contain a real heredoc, whose own hint stays ignored
        yield return "WITH 1 AS b$c$ SELECT b$c$, {val:Int32}, $t$ {val:String} $t$";
    }

    [TestCaseSource(nameof(DollarSignThatDoesNotOpenAHeredoc))]
    public void ExtractTypeHints_DollarSignNotOpeningHeredoc_HintStillExtracted(string sql)
    {
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [TestCaseSource(nameof(CommentOrQuotedTokenPrecedingHint))]
    public void ExtractTypeHints_CommentOrQuotedTokenPrecedingHint_HintStillExtracted(string sql)
    {
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    private static IEnumerable<TestCaseData> QuotedTokenInsideTypeHint()
    {
        yield return new TestCaseData(@"SELECT {p:Enum8('a\'b' = 1)}", @"Enum8('a\'b' = 1)");
        yield return new TestCaseData("SELECT tupleElement({p:Tuple(`a}b` UInt8)}, 'a}b')", "Tuple(`a}b` UInt8)");
        yield return new TestCaseData("SELECT {p:Tuple(\"a}b\" UInt8)}", "Tuple(\"a}b\" UInt8)");
        yield return new TestCaseData(
            "SELECT tupleElement({p:Tuple(`a``}b` UInt8)}, 'a`}b')",
            "Tuple(`a``}b` UInt8)");
    }

    [TestCaseSource(nameof(QuotedTokenInsideTypeHint))]
    public void ExtractTypeHints_QuotedTokenInsideTypeHint_ReturnsFullType(string sql, string expectedType)
    {
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["p"], Is.EqualTo(expectedType));
    }

    private static IEnumerable<string> UnterminatedQuotedToken()
    {
        // Unterminated quoted identifier before the hint
        yield return "SELECT 1 AS \"a, {val:Int32}";
        // Unterminated quoted identifier inside the type of the hint
        yield return "SELECT {val:Tuple(`a UInt8)}";
    }

    [TestCaseSource(nameof(UnterminatedQuotedToken))]
    public void ExtractTypeHints_UnterminatedQuotedToken_ReturnsEmptyDictionary(string sql)
    {
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Is.Empty);
    }
    [Test]
    [TestCase("SELECT 1 AS `x{y`, {val:Int32}")]
    [TestCase("SELECT 1 AS \"x{y\", {val:Int32}")]
    [TestCase("SELECT $$x{y$$, {val:Int32}")]
    [TestCase("SELECT 1 // x{y\n, {val:Int32}")]
    [TestCase("SELECT 1 AS `x{a:b{c`, {val:Int32}")]
    [TestCase("SELECT {val:Int32}, 1 AS `y{a b:Int32}`")]
    [TestCase("SELECT {val:Int32} SETTINGS additional_table_filters = {'t': 'a > 0'}")]
    public void ExtractTypeHints_BraceThatIsNotATypeHint_HintStillExtracted(string sql)
    {
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    [TestCase("SELECT {a}, {val:Int32}")]
    [TestCase("SELECT {a:Int32, {val:Int32}")]
    public void ExtractTypeHints_MalformedBracePrecedingHint_HintStillExtracted(string sql)
    {
        // The server rejects both of these queries; the cases pin that a malformed brace cannot
        // corrupt hint extraction for the rest of the query.
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints["val"], Is.EqualTo("Int32"));
    }

    [Test]
    [TestCase("SELECT {a}")]
    [TestCase("SELECT {a}, {b}")]
    public void ExtractTypeHints_ParameterWithoutType_NotIncluded(string sql)
    {
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Is.Empty);
    }

    [Test]
    [TestCase("SELECT {`a`:Int32}")]
    [TestCase("SELECT {\"a\":Int32}")]
    [TestCase("SELECT {a.b:Int32}")]
    public void ExtractTypeHints_NameThatIsNotABareWord_NotIncluded(string sql)
    {
        // A parameter name is a bare word, so a quoted identifier is not a valid name: the server
        // rejects all three of these queries.
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Is.Empty);
    }

    [Test]
    [TestCase("SELECT {$p_1:Int32}", "$p_1")]
    [TestCase("SELECT {1a:Int32}", "1a")]
    [TestCase("SELECT {a\n:Int32}", "a")]
    public void ExtractTypeHints_UnusualButValidParameterName_ReturnsType(string sql, string expectedName)
    {
        var hints = SqlParameterTypeExtractor.ExtractTypeHints(sql);

        Assert.That(hints, Has.Count.EqualTo(1));
        Assert.That(hints[expectedName], Is.EqualTo("Int32"));
    }

    [Test]
    public void ExtractTypeHints_SameTypeWithTextAfterTheArgumentList_IsTreatedAsConflicting()
    {
        // A hint with text after a closing parenthesis, such as the MySQL style INT(11) UNSIGNED, is only
        // equal to an identical hint. Telling its spellings apart is not supported, so the check stays strict.
        var ex = Assert.Throws<ArgumentException>(
            () => SqlParameterTypeExtractor.ExtractTypeHints("SELECT {val:INT(11) UNSIGNED}, {val:int(11) unsigned}"));
        Assert.That(ex.Message, Does.Contain("Parameter 'val' has conflicting type hints"));

        var hints = SqlParameterTypeExtractor.ExtractTypeHints("SELECT {val:INT(11) UNSIGNED}, {val:INT(11) UNSIGNED}");
        Assert.That(hints["val"], Is.EqualTo("INT(11) UNSIGNED"));
    }
}
