using ClickHouse.Driver.Tcp.Tests.Utilities;
using ClickHouse.Driver.Tcp.Types;
using ClickHouse.Driver.Tcp.Types.Codecs;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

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

    [Test]
    public void Create_MalformedMember_Throws()
        => Assert.Throws<FormatException>(() => Enum8ColumnCodec.Create(TypeParser.Parse("Enum8('a')")));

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

    [Test]
    public void NoSuchOrdinal_TypeWithManyMembers_ListsTenAndCountsTheRest()
    {
        var members = new EnumMemberTable(
            "Enum16(...)",
            Enumerable.Range(0, 12)
                .Select(i => new KeyValuePair<string, long>($"m{i}", i))
                .ToArray());

        ArgumentException thrown = members.NoSuchOrdinal(99, "ordinal");

        Assert.Multiple(() =>
        {
            Assert.That(
                thrown.Message,
                Does.Contain("Its ordinals are: 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 and 2 more"));

            Assert.That(thrown.Message, Does.Not.Contain("10, 11"));

            Assert.That(thrown.ParamName, Is.EqualTo("ordinal"));
        });
    }


    [TestCase((sbyte)0)]
    [TestCase((sbyte)5)]
    public void WriteColumn_OrdinalNotDeclared_Throws(sbyte ordinal)
    {
        const string type = "Enum8('a' = 1)";

        IColumnCodec codec = Enum8ColumnCodec.Create(TypeParser.Parse(type));
        var column = new ArrayColumn<sbyte>("v", type, new[] { ordinal });

        ArgumentException thrown = Assert.ThrowsAsync<ArgumentException>(
            () => CodecTestHarness.WriteSliceAsync(codec, column, 0, 1));

        Assert.Multiple(() =>
        {
            Assert.That(
                thrown.Message,
                Does.Contain($"'{ordinal}' is not an ordinal of '{type}'").And.Contain("Its ordinals are: 1"));
            Assert.That(thrown.ParamName, Is.EqualTo("ordinal"));
        });
    }

    [Test]
    public void WriteColumn_Enum16OrdinalNotDeclared_Throws()
    {
        const string type = "Enum16('a' = 1000)";

        IColumnCodec codec = Enum16ColumnCodec.Create(TypeParser.Parse(type));
        var column = new ArrayColumn<short>("v", type, new short[] { 300 });

        ArgumentException thrown = Assert.ThrowsAsync<ArgumentException>(
            () => CodecTestHarness.WriteSliceAsync(codec, column, 0, 1));

        Assert.Multiple(() =>
        {
            Assert.That(
                thrown.Message,
                Does.Contain("'300' is not an ordinal of 'Enum16('a' = 1000)'").And.Contain("Its ordinals are: 1000"));
            Assert.That(thrown.ParamName, Is.EqualTo("ordinal"));
        });
    }

    [Test]
    public async Task WriteColumn_Enum8DeclaredNegativeOrdinals_RoundTrips()
    {
        const string type = "Enum8('low' = -1, 'high' = 127)";

        IColumnCodec codec = Enum8ColumnCodec.Create(TypeParser.Parse(type));
        var column = new ArrayColumn<sbyte>("v", type, new sbyte[] { -1, 127 });

        using IColumn result = await CodecTestHarness.RoundTripAsync(codec, column, type, column.RowCount);

        Assert.That(((IColumn<sbyte>)result).Values.ToArray(), Is.EqualTo(new sbyte[] { -1, 127 }));
    }

    [Test]
    public async Task WriteColumn_Enum16DeclaredNegativeOrdinal_RoundTrips()
    {
        const string type = "Enum16('low' = -1000, 'high' = 1000)";

        IColumnCodec codec = Enum16ColumnCodec.Create(TypeParser.Parse(type));
        var column = new ArrayColumn<short>("v", type, new short[] { -1000, 1000 });

        using IColumn result = await CodecTestHarness.RoundTripAsync(codec, column, type, column.RowCount);

        Assert.That(((IColumn<short>)result).Values.ToArray(), Is.EqualTo(new short[] { -1000, 1000 }));
    }

    [Test]
    public async Task WriteColumn_DeclaredZeroOrdinal_RoundTrips()
    {
        const string type = "Enum8('zero' = 0, 'one' = 1)";

        IColumnCodec codec = Enum8ColumnCodec.Create(TypeParser.Parse(type));
        var column = new ArrayColumn<sbyte>("v", type, new sbyte[] { 0, 1 });

        using IColumn result = await CodecTestHarness.RoundTripAsync(codec, column, type, column.RowCount);

        Assert.That(((IColumn<sbyte>)result).Values.ToArray(), Is.EqualTo(new sbyte[] { 0, 1 }));
    }

    [Test]
    public void WriteColumn_DenseNullableEnumWithUndeclaredOrdinal_Throws()
    {
        const string type = "Nullable(Enum8('a' = 1))";

        IColumnCodec codec = ColumnCodecRegistry.Default.Resolve(type, ResolveContext.ForWrite);
        var inner = PrimitiveColumn<sbyte>.FromValues("v", "Enum8('a' = 1)", new sbyte[] { 1, 0 });
        var column = new NullableValueColumn<sbyte>("v", type, inner, new byte[] { 0, 0 }, pooledMap: false);

        ArgumentException thrown = Assert.ThrowsAsync<ArgumentException>(
            () => CodecTestHarness.WriteSliceAsync(codec, column, 0, 2));

        Assert.Multiple(() =>
        {
            Assert.That(
                thrown.Message,
                Does.Contain("'0' is not an ordinal of 'Enum8('a' = 1)'").And.Contain("Its ordinals are: 1"));
            Assert.That(thrown.ParamName, Is.EqualTo("ordinal"));
        });
    }

    [Test]
    public void WriteColumn_DenseNullableEnumNullRowWithUndeclaredPlaceholder_Throws()
    {
        const string type = "Nullable(Enum8('a' = 1))";

        IColumnCodec codec = ColumnCodecRegistry.Default.Resolve(type, ResolveContext.ForWrite);
        var inner = PrimitiveColumn<sbyte>.FromValues("v", "Enum8('a' = 1)", new sbyte[] { 0 });
        var column = new NullableValueColumn<sbyte>("v", type, inner, new byte[] { 1 }, pooledMap: false);

        ArgumentException thrown = Assert.ThrowsAsync<ArgumentException>(
            () => CodecTestHarness.WriteSliceAsync(codec, column, 0, 1));

        Assert.Multiple(() =>
        {
            Assert.That(
                thrown.Message,
                Does.Contain("'0' is not an ordinal of 'Enum8('a' = 1)'").And.Contain("Its ordinals are: 1"));
            Assert.That(thrown.ParamName, Is.EqualTo("ordinal"));
        });
    }

    [Test]
    public async Task WriteColumn_DenseNullableEnumWithNull_RoundTrips()
    {
        const string type = "Nullable(Enum8('a' = 1))";

        IColumnCodec codec = ColumnCodecRegistry.Default.Resolve(type, ResolveContext.ForWrite);
        var inner = PrimitiveColumn<sbyte>.FromValues("v", "Enum8('a' = 1)", new sbyte[] { 1, 1 });
        var column = new NullableValueColumn<sbyte>("v", type, inner, new byte[] { 0, 1 }, pooledMap: false);

        using IColumn result = await CodecTestHarness.RoundTripAsync(codec, column, type, column.RowCount);
        var values = (IColumn<sbyte?>)result;

        Assert.Multiple(() =>
        {
            Assert.That(values[0], Is.EqualTo((sbyte)1));
            Assert.That(values[1], Is.Null);
        });
    }

    [Test]
    public void WriteColumn_ArrayWithUndeclaredOrdinal_Throws()
    {
        const string type = "Array(Enum8('a' = 1))";

        IColumnCodec codec = ColumnCodecRegistry.Default.Resolve(type, ResolveContext.ForWrite);
        var column = new ArrayColumn<sbyte[]>("v", type, new[] { new sbyte[] { 1, 0 } });

        ArgumentException thrown = Assert.ThrowsAsync<ArgumentException>(
            () => CodecTestHarness.WriteSliceAsync(codec, column, 0, 1));

        Assert.Multiple(() =>
        {
            Assert.That(
                thrown.Message,
                Does.Contain("'0' is not an ordinal of 'Enum8('a' = 1)'").And.Contain("Its ordinals are: 1"));
            Assert.That(thrown.ParamName, Is.EqualTo("ordinal"));
        });
    }

    [Test]
    public async Task WriteColumn_SpanSliceAfterUndeclaredOrdinal_WritesOnlyTheRequestedRow()
    {
        const string type = "Enum8('a' = 1)";

        IColumnCodec codec = Enum8ColumnCodec.Create(TypeParser.Parse(type));
        var column = new ArrayColumn<sbyte>("v", type, new sbyte[] { 0, 1, 0 });

        byte[] bytes = await CodecTestHarness.WriteSliceAsync(codec, column, 1, 1);

        Assert.That(bytes, Is.EqualTo(new byte[] { 1 }));
    }

    [Test]
    public void WriteColumn_SpanSliceAtUndeclaredOrdinal_Throws()
    {
        const string type = "Enum8('a' = 1)";

        IColumnCodec codec = Enum8ColumnCodec.Create(TypeParser.Parse(type));
        var column = new ArrayColumn<sbyte>("v", type, new sbyte[] { 0, 1, 0 });

        ArgumentException thrown = Assert.ThrowsAsync<ArgumentException>(
            () => CodecTestHarness.WriteSliceAsync(codec, column, 1, 2));

        Assert.Multiple(() =>
        {
            Assert.That(
                thrown.Message,
                Does.Contain("'0' is not an ordinal of 'Enum8('a' = 1)'").And.Contain("Its ordinals are: 1"));
            Assert.That(thrown.ParamName, Is.EqualTo("ordinal"));
        });
    }

    [Test]
    public async Task WriteColumn_ScatteredSliceAfterUndeclaredOrdinal_WritesOnlyTheRequestedRow()
    {
        const string type = "Enum8('a' = 1)";

        IColumnCodec codec = Enum8ColumnCodec.Create(TypeParser.Parse(type));
        var source = new ArrayColumn<sbyte[]>(
            "v",
            type,
            new[] { new sbyte[] { 0 }, new sbyte[] { 1 }, new sbyte[] { 0 } });
        var column = new ConcatColumn<sbyte>(type, source, sliceStart: 0, new[] { 0, 1, 2, 3 }, total: 3);

        byte[] bytes = await CodecTestHarness.WriteSliceAsync(codec, column, 1, 1);

        Assert.That(bytes, Is.EqualTo(new byte[] { 1 }));
    }

    [Test]
    public void WriteColumn_ScatteredSliceAtUndeclaredOrdinal_Throws()
    {
        const string type = "Enum8('a' = 1)";

        IColumnCodec codec = Enum8ColumnCodec.Create(TypeParser.Parse(type));
        var source = new ArrayColumn<sbyte[]>(
            "v",
            type,
            new[] { new sbyte[] { 0 }, new sbyte[] { 1 }, new sbyte[] { 0 } });
        var column = new ConcatColumn<sbyte>(type, source, sliceStart: 0, new[] { 0, 1, 2, 3 }, total: 3);

        ArgumentException thrown = Assert.ThrowsAsync<ArgumentException>(
            () => CodecTestHarness.WriteSliceAsync(codec, column, 1, 2));

        Assert.That(thrown.ParamName, Is.EqualTo("ordinal"));
    }
}
