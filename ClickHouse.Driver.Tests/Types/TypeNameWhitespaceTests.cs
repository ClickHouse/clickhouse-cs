using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

public class TypeNameWhitespaceTests
{
    // The server reads a space, a tab, a line feed, a CR, a form feed and a vertical tab as a
    // space. A name that separates an element name from its type with one of them must parse the
    // same as one that uses a space.
    [Test]
    [TestCase(" ")]
    [TestCase("\t")]
    [TestCase("\n")]
    [TestCase("\r")]
    [TestCase("\r\n")]
    [TestCase("\f")]
    [TestCase("\v")]
    public void ShouldParseTupleElement_WhenSeparatorIsAnyWhitespace(string separator)
    {
        var type = TypeConverter.ParseClickHouseType(
            $"Tuple(a{separator}Int8, b{separator}String)", TypeSettings.Default);

        Assert.That(type, Is.InstanceOf<TupleType>());
        var elementTypes = ((TupleType)type).UnderlyingTypes;
        Assert.Multiple(() =>
        {
            Assert.That(elementTypes, Has.Length.EqualTo(2));
            Assert.That(elementTypes[0].ToString(), Is.EqualTo("Int8"));
            Assert.That(elementTypes[1].ToString(), Is.EqualTo("String"));
        });
    }

    [Test]
    [TestCase(" ")]
    [TestCase("\t")]
    [TestCase("\n")]
    [TestCase("\r")]
    [TestCase("\r\n")]
    [TestCase("\f")]
    [TestCase("\v")]
    public void ShouldParseNestedElement_WhenSeparatorIsAnyWhitespace(string separator)
    {
        var type = TypeConverter.ParseClickHouseType(
            $"Nested(a{separator}Int8)", TypeSettings.Default);

        Assert.That(type, Is.InstanceOf<NestedType>());
        Assert.Multiple(() =>
        {
            Assert.That(((NestedType)type).UnderlyingTypes, Has.Length.EqualTo(1));
            Assert.That(((NestedType)type).UnderlyingTypes[0].ToString(), Is.EqualTo("Int8"));
        });
    }

    [Test]
    [TestCase(" ")]
    [TestCase("\t")]
    [TestCase("\n")]
    [TestCase("\r")]
    [TestCase("\r\n")]
    [TestCase("\f")]
    [TestCase("\v")]
    public void ShouldParseJsonTypedPath_WhenSeparatorIsAnyWhitespace(string separator)
    {
        var type = TypeConverter.ParseClickHouseType(
            $"JSON(a{separator}Int64)", TypeSettings.Default);

        Assert.That(type, Is.InstanceOf<JsonType>());
        var hintedTypes = ((JsonType)type).HintedTypes;
        Assert.Multiple(() =>
        {
            Assert.That(hintedTypes, Does.ContainKey("a"));
            Assert.That(hintedTypes["a"].ToString(), Is.EqualTo("Int64"));
        });
    }

    [Test]
    [TestCase("Tuple(a Int8, b String)")]
    [TestCase("Tuple(a\tInt8, b String)")]
    [TestCase("Nested(a Int8)")]
    [TestCase("Nested(a\tInt8)")]
    [TestCase("JSON(a Int64)")]
    [TestCase("JSON(a\tInt64)")]
    public void ShouldParseType_WhenItUsesTheSpaceSpelling(string typeName)
    {
        // Control: the space spelling of every type in this file keeps parsing.
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default));
    }

    [Test]
    public void ShouldNotChangeWhitespaceSupport_AtPositionsOtherThanTheNameTypeSeparator()
    {
        // The same bytes at the start of a name, after "(", before ")", after "," and around the
        // "=" of an Enum8 member already worked; this file must not change that.
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType("Tuple(\ta\rInt8,\nb\tString\n)", TypeSettings.Default));
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType("Array(\fInt32\v)", TypeSettings.Default));
        Assert.DoesNotThrow(() => TypeConverter.ParseClickHouseType("Map(\tString,\rInt32)", TypeSettings.Default));

        var enum8 = TypeConverter.ParseClickHouseType("Enum8('a'\t=\t1, 'b'\r=\f2)", TypeSettings.Default);
        Assert.That(enum8, Is.InstanceOf<Enum8Type>());
    }

    [Test]
    [TestCase("\t")]
    [TestCase("\n")]
    [TestCase("\r")]
    [TestCase("\f")]
    [TestCase("\v")]
    public void ShouldTreatSkipDirective_AsSetting_WhenFollowedByAnySupportedWhitespace(string separator)
    {
        var type = (JsonType)TypeConverter.ParseClickHouseType(
            $"JSON(max_dynamic_paths=8, SKIP{separator}Int64)", TypeSettings.Default);

        Assert.That(type.HintedTypes, Is.Empty);
    }

    [Test]
    public void ShouldTreatSkipDirectiveWithASpace_AsSetting()
    {
        var type = (JsonType)TypeConverter.ParseClickHouseType(
            "JSON(SKIP Int64)", TypeSettings.Default);

        Assert.That(type.HintedTypes, Is.Empty);
    }

    [Test]
    public void ShouldNotSplitAName_AtNonAsciiWhitespace()
    {
        // NBSP and the full-width space are not separators the server accepts.
        Assert.That(
            () => TypeConverter.ParseClickHouseType("Tuple(a\u00A0Int8)", TypeSettings.Default),
            Throws.InstanceOf<System.ArgumentException>());
        Assert.That(
            () => TypeConverter.ParseClickHouseType("Tuple(a\u3000Int8)", TypeSettings.Default),
            Throws.InstanceOf<System.ArgumentException>());
    }
}
