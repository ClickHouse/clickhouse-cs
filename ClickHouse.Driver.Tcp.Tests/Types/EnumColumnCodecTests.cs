using System;
using System.Collections.Generic;
using System.Linq;
using ClickHouse.Driver.Tcp.Tests.Utilities;
using ClickHouse.Driver.Tcp.Types;
using ClickHouse.Driver.Tcp.Types.Codecs;

namespace ClickHouse.Driver.Tcp.Tests.Types;

[TestFixture]
public class EnumColumnCodecTests
{
    [Test]
    public void Create_Enum8_ParsesLabelMap()
    {
        var codec = (EnumColumnCodec<sbyte>)Enum8ColumnCodec.Create(TypeParser.Parse("Enum8('a' = -1, 'b' = 0, 'c' = 127)"));

        Assert.Multiple(() =>
        {
            Assert.That(codec.LabelToOrdinal["a"], Is.EqualTo((sbyte)-1));
            Assert.That(codec.LabelToOrdinal["c"], Is.EqualTo((sbyte)127));
            Assert.That(codec.OrdinalToLabel[(sbyte)0], Is.EqualTo("b"));
        });
    }

    [Test]
    public void Create_Enum8_OrdinalOutOfRange_Throws()
        => Assert.Throws<FormatException>(() => Enum8ColumnCodec.Create(TypeParser.Parse("Enum8('a' = 128)")));

    [Test]
    public void Create_Enum8_NoMembers_Throws()
        => Assert.Throws<FormatException>(() => Enum8ColumnCodec.Create(TypeParser.Parse("Enum8()")));

    [TestCase("Enum8('a' 1)")]
    [TestCase("Enum8(z'a')")]
    public void Create_MalformedMember_Throws(string type)
        => Assert.Throws<FormatException>(() => Enum8ColumnCodec.Create(TypeParser.Parse(type)));

    // The server rejects these with SYNTAX_ERROR: a member is a quoted label and an optional ordinal.
    [TestCase("Enum8('a'(), 'b')")]
    [TestCase("Enum8('a', 'b'(1))")]
    [TestCase("Enum8('a' = 1(), 'b' = 2)")]
    public void Create_MemberWithArgumentList_Throws(string type)
        => Assert.That(
            () => Enum8ColumnCodec.Create(TypeParser.Parse(type)),
            Throws.TypeOf<FormatException>().With.Message.EndsWith("expected a quoted label, not an argument list."));

    // The server numbers a member declared without an ordinal: the first member's ordinal (1 when the first
    // member has none) plus the member's position, counted from 0. Each case has the members that the server's
    // toTypeName() shows for the type (checked against 26.3 and 26.10).
    private static IEnumerable<TestCaseData> MembersWithoutOrdinalsCases()
    {
        yield return new TestCaseData("Enum8('a', 'b')", new[] { "a", "b" }, new long[] { 1, 2 });
        yield return new TestCaseData("Enum16('a', 'b')", new[] { "a", "b" }, new long[] { 1, 2 });
        yield return new TestCaseData("Enum16('a' = -5, 'b', 'c')", new[] { "a", "b", "c" }, new long[] { -5, -4, -3 });
        yield return new TestCaseData("Enum8('a', 'b' = 3)", new[] { "a", "b" }, new long[] { 1, 3 });
        yield return new TestCaseData("Enum8('x=y', 'it''s')", new[] { "x=y", "it's" }, new long[] { 1, 2 });
        yield return new TestCaseData("Enum('a', 'b')", new[] { "a", "b" }, new long[] { 1, 2 });
        yield return new TestCaseData("Enum('a' = 127, 'b')", new[] { "a", "b" }, new long[] { 127, 128 });
    }

    [TestCaseSource(nameof(MembersWithoutOrdinalsCases))]
    public void Resolve_EnumMembersWithoutOrdinals_NumbersThemLikeTheServer(string type, string[] labels, long[] ordinals)
    {
        IColumnCodec codec = ColumnCodecRegistry.Default.Resolve(type, ResolveContext.ForWrite);

        IReadOnlyDictionary<string, long> members = codec switch
        {
            EnumColumnCodec<sbyte> enum8 => enum8.LabelToOrdinal.ToDictionary(m => m.Key, m => (long)m.Value),
            EnumColumnCodec<short> enum16 => enum16.LabelToOrdinal.ToDictionary(m => m.Key, m => (long)m.Value),
            _ => throw new AssertionException($"'{type}' resolved to {codec.GetType()}, not an enum codec."),
        };

        Assert.That(members, Is.EquivalentTo(labels.Zip(ordinals, (label, ordinal) => new KeyValuePair<string, long>(label, ordinal))));
    }

    // The server rejects the first three with UNEXPECTED_AST_STRUCTURE (after the first member, either every
    // member declares an ordinal or none does) and the last with ARGUMENT_OUT_OF_BOUND ('b' is numbered 128).
    private const string MixedFormsMessage = "after the first member, either every member declares an ordinal or none does.";

    [TestCase("Enum8('a', 'b' = 3, 'c')", MixedFormsMessage)]
    [TestCase("Enum('a' = 5, 'b' = 7, 'c')", MixedFormsMessage)]
    [TestCase("Enum8('a' = 5, 'b', 'c' = 10, 'd')", MixedFormsMessage)]
    [TestCase("Enum8('a' = 127, 'b')", "Enum8 ordinal 128 is out of the Int8 range [-128, 127].")]
    public void Resolve_EnumMembersMixingBothFormsOrNumberedOutOfRange_Throws(string type, string expectedMessageEnd)
        => Assert.That(
            () => ColumnCodecRegistry.Default.Resolve(type, ResolveContext.ForWrite),
            Throws.TypeOf<FormatException>().With.Message.EndsWith(expectedMessageEnd));

    [Test]
    public void Create_DuplicateLabel_Throws()
        => Assert.Throws<FormatException>(() => Enum8ColumnCodec.Create(TypeParser.Parse("Enum8('a' = 1, 'a' = 2)")));

    [Test]
    public void Create_DuplicateOrdinal_Throws()
        => Assert.Throws<FormatException>(() => Enum8ColumnCodec.Create(TypeParser.Parse("Enum8('a' = 1, 'b' = 1)")));

    [TestCase(@"'a\'b' = 1", "a'b")]
    [TestCase(@"'a\\b' = 1", @"a\b")]
    [TestCase(@"'a\nb' = 1", "a\nb")]
    [TestCase(@"'a\tb' = 1", "a\tb")]
    [TestCase(@"'a\0b' = 1", "a\0b")]
    [TestCase(@"'a\x41b' = 1", "aAb")]
    [TestCase(@"'a\zb' = 1", @"a\zb")]
    [TestCase("'a''b' = 1", "a'b")]
    [TestCase("'' = 1", "")]
    public void Create_LabelWithAnEscape_DecodesItLikeTheServer(string member, string expected)
    {
        // The label in a header carries the server's escaping, and the label a caller reads or writes is the
        // decoded one. Checked against 26.6: hex('\a') is 07 … hex('\x41') is 41, an escape the server does not
        // define keeps both characters (hex('\z') is 5C7A), and a doubled quote is one quote.
        var codec = (EnumColumnCodec<sbyte>)Enum8ColumnCodec.Create(TypeParser.Parse($"Enum8({member})"));
        Assert.That(codec.OrdinalToLabel[(sbyte)1], Is.EqualTo(expected));
    }

    [Test]
    public void CanWrite_LabelOrOrdinalColumn_AcceptsBothAndRejectsOthers()
    {
        IColumnCodec codec = Enum8ColumnCodec.Create(TypeParser.Parse("Enum8('a' = -1, 'b' = 127)"));

        Assert.Multiple(() =>
        {
            Assert.That(codec.CanWrite(new ArrayColumn<sbyte>("v", null, new sbyte[] { -1 })), Is.True);
            Assert.That(codec.CanWrite(new ArrayColumn<string>("v", null, new[] { "a" })), Is.True);
            Assert.That(codec.CanWrite(new ArrayColumn<int>("v", null, new[] { 1 })), Is.False, "the ordinal has to be the declared width");
            Assert.That(codec.CanWriteElementType(typeof(string)), Is.True);
        });
    }

    /// <summary>
    /// Verifies that nullable enum placeholders use a declared member.
    /// </summary>
    [Test]
    public void NullPlaceholderAs_String_IsADeclaredLabel()
    {
        IColumnCodec codec = Enum8ColumnCodec.Create(TypeParser.Parse("Enum8('a' = -1, 'b' = 127)"));

        Assert.Multiple(() =>
        {
            Assert.That(codec.NullPlaceholderAs(typeof(string)), Is.EqualTo("a"));
            Assert.That(codec.NullPlaceholderAs(typeof(sbyte)), Is.EqualTo((sbyte)-1));
            Assert.Throws<NotSupportedException>(() => codec.NullPlaceholderAs(typeof(int)));
        });
    }

    [Test]
    public void WriteColumn_LabelTheTypeDoesNotDeclare_ThrowsNamingTheLabelAndTheLabelsItHas()
    {
        IColumnCodec codec = Enum8ColumnCodec.Create(TypeParser.Parse("Enum8('a' = -1, 'b' = 127)"));
        var labels = new ArrayColumn<string>("v", null, new[] { "a", "c" });

        ArgumentException thrown = Assert.ThrowsAsync<ArgumentException>(() => CodecTestHarness.WriteSliceAsync(codec, labels, 0, 2));
        Assert.That(thrown.Message, Does.Contain("'c' is not a label of 'Enum8('a' = -1, 'b' = 127)'").And.Contain("'a', 'b'"));
    }

    /// <summary>
    /// Enum16 stores its ordinals two bytes wide, and the view widens them to long for the label lookup. A
    /// negative ordinal is the case that separates a sign extension from a reinterpretation.
    /// </summary>
    [Test]
    public void GetLabel_Enum16_WidensTheTwoByteOrdinalIncludingNegativeOnes()
    {
        var members = new EnumMemberTable(
            "Enum16('low' = -32768, 'high' = 32767)",
            new[] { new KeyValuePair<string, long>("low", -32768), new KeyValuePair<string, long>("high", 32767) });
        using var column = new EnumColumn<short>(
            PrimitiveColumn<short>.FromValues("v", "Enum16('low' = -32768, 'high' = 32767)", new short[] { -32768, 32767 }),
            members);

        Assert.Multiple(() =>
        {
            Assert.That(column.GetLabel(0), Is.EqualTo("low"));
            Assert.That(column.GetLabel(1), Is.EqualTo("high"));
            Assert.That(column.TryGetOrdinal("low", out long ordinal), Is.True);
            Assert.That(ordinal, Is.EqualTo(-32768));
        });
    }

    [Test]
    public void GetLabel_OrdinalWithNoDeclaredMember_ThrowsWhileTheDeclaredOnesResolve()
    {
        var members = new EnumMemberTable("Enum8('a' = 1)", new[] { new KeyValuePair<string, long>("a", 1) });
        using var column = new EnumColumn<sbyte>(PrimitiveColumn<sbyte>.FromValues("v", "Enum8('a' = 1)", new sbyte[] { 1, 0 }), members);

        Assert.Multiple(() =>
        {
            Assert.That(column.Members, Is.EqualTo(new[] { new KeyValuePair<string, long>("a", 1) }));
            Assert.That(column.GetLabel(0), Is.EqualTo("a"));
            Assert.Throws<KeyNotFoundException>(() => column.GetLabel(1), "row 1 holds the undeclared ordinal 0");
            Assert.That(column.TryGetLabel(0, out string absent), Is.False);
            Assert.That(absent, Is.Null);
            Assert.That(column.TryGetOrdinal("a", out long ordinal), Is.True);
            Assert.That(ordinal, Is.EqualTo(1));
            Assert.That(column.TryGetOrdinal("zz", out _), Is.False);
            Assert.Throws<ArgumentNullException>(() => column.TryGetOrdinal(null, out _));
        });
    }

    /// <summary>
    /// Verifies that the public member list cannot mutate the lookup tables.
    /// </summary>
    [Test]
    public void Members_IsNotWritableThroughACastBackToItsBackingCollection()
    {
        var declared = new List<KeyValuePair<string, long>> { new("a", 1) };
        var members = new EnumMemberTable("Enum8('a' = 1)", declared);

        declared.Add(new KeyValuePair<string, long>("b", 2));

        Assert.Multiple(() =>
        {
            Assert.That(members.Members, Has.Count.EqualTo(1), "the table copied what it was given");
            Assert.Throws<NotSupportedException>(() => ((IList<KeyValuePair<string, long>>)members.Members)[0] = new("z", 9));
            Assert.That(members.Members[0].Key, Is.EqualTo("a"));
        });
    }

    /// <summary>
    /// Verifies that errors truncate large member lists and report the omitted count.
    /// </summary>
    [Test]
    public void NoSuchLabel_TypeWithManyMembers_ListsTenAndCountsTheRest()
    {
        var members = new EnumMemberTable(
            "Enum16(...)",
            Enumerable.Range(0, 12).Select(i => new KeyValuePair<string, long>($"m{i}", i)).ToArray());

        ArgumentException thrown = members.NoSuchLabel("nope", "label");

        Assert.Multiple(() =>
        {
            Assert.That(thrown.Message, Does.Contain("'m0', 'm1', 'm2', 'm3', 'm4', 'm5', 'm6', 'm7', 'm8', 'm9' and 2 more"));
            Assert.That(thrown.Message, Does.Not.Contain("'m10'"));
            Assert.That(thrown.ParamName, Is.EqualTo("label"));
        });
    }
}
