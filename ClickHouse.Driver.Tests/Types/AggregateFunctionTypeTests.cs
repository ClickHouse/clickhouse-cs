using System;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

// Metadata for an AggregateFunction column must be describable without reading a value: the type name,
// the CLR placeholder type, and the type name of a Tuple that contains such a column. Reading the value
// itself still throws. See issue #805.
public class AggregateFunctionTypeTests
{
    private static AggregateFunctionType Parse(string typeName) =>
        (AggregateFunctionType)TypeConverter.ParseClickHouseType(typeName, TypeSettings.Default);

    [TestCase("AggregateFunction(uniq, UInt64)")]
    [TestCase("AggregateFunction(quantiles(0.5, 0.9), Float64)")]
    [TestCase("AggregateFunction(argMax, UInt64, String)")]
    [TestCase("AggregateFunction(uniq, Tuple())")]
    // Server 26.10+ spells a non-zero state version as the first argument.
    [TestCase("AggregateFunction(1, uniq, UInt64)")]
    public void Parse_ToString_RoundTripsTheServerTypeName(string typeName)
    {
        Assert.That(Parse(typeName).ToString(), Is.EqualTo(typeName));
    }

    [Test]
    public void ToString_KeepsStateVersionForVersionedFunction()
    {
        var type = Parse("AggregateFunction(1, uniq, UInt64)");

        Assert.Multiple(() =>
        {
            Assert.That(type.StateVersion, Is.EqualTo(1));
            Assert.That(type.Function, Is.EqualTo("uniq"));
            Assert.That(type.ToString(), Does.StartWith("AggregateFunction(1, uniq"));
        });
    }

    [Test]
    public void ToString_KeepsFunctionParameters()
    {
        var type = Parse("AggregateFunction(quantiles(0.5, 0.9), Float64)");

        Assert.Multiple(() =>
        {
            Assert.That(type.Function, Is.EqualTo("quantiles"));
            Assert.That(type.FunctionParameters, Is.EqualTo(new[] { "0.5", "0.9" }));
            Assert.That(type.ToString(), Does.Contain("quantiles(0.5, 0.9)"));
        });
    }

    [Test]
    public void ToString_KeepsEmptyTupleArgument()
    {
        var type = Parse("AggregateFunction(uniq, Tuple())");

        Assert.Multiple(() =>
        {
            Assert.That(type.ArgumentTypes, Is.EqualTo(new[] { "Tuple()" }));
            Assert.That(type.ToString(), Is.EqualTo("AggregateFunction(uniq, Tuple())"));
        });
    }

    [Test]
    public void FrameworkType_IsObjectPlaceholderWithoutThrowing()
    {
        Assert.That(Parse("AggregateFunction(uniq, UInt64)").FrameworkType, Is.EqualTo(typeof(object)));
    }

    [Test]
    public void NullableFrameworkType_IsObjectPlaceholder()
    {
        var type = TypeConverter.ParseClickHouseType("Nullable(AggregateFunction(1, uniq, UInt64))", TypeSettings.Default);

        Assert.That(type.FrameworkType, Is.EqualTo(typeof(object)));
    }

    [Test]
    public void TupleWithAggregateFunctionElement_DescribesWithoutThrowing()
    {
        var type = TypeConverter.ParseClickHouseType(
            "Tuple(AggregateFunction(1, uniq, UInt64), Int32)", TypeSettings.Default);

        Assert.Multiple(() =>
        {
            // The element has no CLR type, so the tuple advertises object for it; the point is that
            // building the framework type must not throw the way a value read does.
            Assert.That(type.FrameworkType, Is.EqualTo(typeof(Tuple<object, int>)));
            Assert.That(type.ToString(), Does.Contain("AggregateFunction(1, uniq, UInt64)"));
        });
    }

    [Test]
    public void Read_StillThrowsWithAWorkingMergeQuery()
    {
        var type = Parse("AggregateFunction(1, uniq, UInt64)");

        var ex = Assert.Throws<AggregateFunctionType.AggregateFunctionException>(
            () => type.Read(reader: null));
        Assert.That(ex.Message, Does.Contain("uniqMerge(state)"));
    }

    [Test]
    public void Read_KeepsParameterizedFunctionInTheMessage()
    {
        var type = Parse("AggregateFunction(quantiles(0.5, 0.9), Float64)");

        var ex = Assert.Throws<AggregateFunctionType.AggregateFunctionException>(
            () => type.Read(reader: null));
        Assert.That(ex.Message, Does.Contain("quantilesMerge(0.5, 0.9)(state)"));
    }
}
