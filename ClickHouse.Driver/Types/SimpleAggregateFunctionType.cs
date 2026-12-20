using System;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types.Grammar;

namespace ClickHouse.Driver.Types;

internal class SimpleAggregateFunctionType : ParameterizedType
{
    public ClickHouseType UnderlyingType { get; set; }

    public string AggregateFunction { get; set; }

    // The function with its parameters as the server writes it, e.g. groupUniqArrayArray(10).
    public string AggregateFunctionWithParameters { get; set; }

    public override Type FrameworkType => UnderlyingType.FrameworkType;

    public override string Name => "SimpleAggregateFunction";

    public override ParameterizedType Parse(SyntaxTreeNode node, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        return new SimpleAggregateFunctionType
        {
            AggregateFunction = node.ChildNodes[0].Value,
            AggregateFunctionWithParameters = node.ChildNodes[0].ToString(),
            UnderlyingType = parseClickHouseTypeFunc(node.ChildNodes[1]),
        };
    }

    public override object Read(ExtendedBinaryReader reader) => UnderlyingType.Read(reader);

    public override string ToString() => $"{Name}({AggregateFunctionWithParameters ?? AggregateFunction}, {UnderlyingType})";

    internal override string CacheSignature =>
        ComposeCacheSignature(children => $"{Name}({AggregateFunctionWithParameters ?? AggregateFunction}, {children[0]})", UnderlyingType);

    public override void Write(ExtendedBinaryWriter writer, object value) => UnderlyingType.Write(writer, value);
}
