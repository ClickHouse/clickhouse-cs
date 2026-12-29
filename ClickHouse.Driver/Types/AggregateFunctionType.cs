using System;
using System.Linq;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types.Grammar;

namespace ClickHouse.Driver.Types;

internal class AggregateFunctionType : ParameterizedType
{
    public string Function { get; internal set; }

    // Set when the type comes from the binary type header of a Dynamic value. -Merge rejects a
    // Dynamic argument, so the error points at finalizeAggregation(), which accepts it.
    internal bool IsDynamicValue { get; init; }

    public override string Name => "AggregateFunction";

    public override Type FrameworkType => throw CreateException();

    public override ParameterizedType Parse(SyntaxTreeNode typeName, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        return new AggregateFunctionType { Function = typeName.ChildNodes.First().Value };
    }

    public override object Read(ExtendedBinaryReader reader) => throw CreateException();

    public override string ToString() => throw CreateException();

    public override void Write(ExtendedBinaryWriter writer, object value) => throw CreateException();

    private AggregateFunctionException CreateException() => new(Function, IsDynamicValue);

    [Serializable]
    public class AggregateFunctionException : Exception
    {
        public AggregateFunctionException(string function)
            : this(function, dynamicValue: false)
        {
        }

        internal AggregateFunctionException(string function, bool dynamicValue)
            : base(dynamicValue
                ? $"Unable to directly query a state of type AggregateFunction({function}) held in a Dynamic value. Use finalizeAggregation() function on the state to query its value"
                : $"Unable to directly query column with type AggregateFunction({function}). Use {function}Merge() function to query this value")
        {
        }
    }
}
