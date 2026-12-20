using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types.Grammar;

namespace ClickHouse.Driver.Types;

internal class AggregateFunctionType : ParameterizedType
{
    /// <summary>
    /// The aggregate function name, without the leading state version or its parameters.
    /// </summary>
    public string Function { get; internal set; }

    /// <summary>
    /// The parameters of the aggregate function, e.g. <c>["0.5", "0.9"]</c> for
    /// <c>AggregateFunction(quantiles(0.5, 0.9), Float64)</c>. Empty when the function has none.
    /// </summary>
    public IReadOnlyList<string> FunctionParameters { get; internal set; } = Array.Empty<string>();

    /// <summary>
    /// The state version the server spells as the first argument of the type name, e.g.
    /// <c>AggregateFunction(1, uniq, UInt64)</c>. Zero when the server omits it.
    /// </summary>
    public int StateVersion { get; internal set; }

    /// <summary>
    /// The argument data types, kept as their server spelling (e.g. <c>UInt64</c>). They are not parsed into
    /// <see cref="ClickHouseType"/> because a state cannot be read, and the metadata only needs the names.
    /// </summary>
    public IReadOnlyList<string> ArgumentTypes { get; internal set; } = Array.Empty<string>();

    public override string Name => "AggregateFunction";

    // An aggregate state has no CLR representation: the value cannot be read (Read still throws). Metadata
    // callers (GetFieldType, GetSchemaTable, and a Tuple that contains such a column while it builds its
    // framework type) must still be able to describe the column, so advertise object as a placeholder, the
    // same way the polymorphic Variant/Dynamic/JSON/Object columns do.
    public override Type FrameworkType => typeof(object);

    public override ParameterizedType Parse(SyntaxTreeNode typeName, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        var children = typeName.ChildNodes;
        var index = 0;

        // From server 26.10, a non-zero state version is spelled as the first argument, e.g.
        // AggregateFunction(1, uniq, UInt64). It is a bare integer node, so it is distinguishable from the
        // function node (which is either a bare identifier or, when parameterized, carries parameters).
        var stateVersion = 0;
        if (children.Count > 1 &&
            children[0].ChildNodes.Count == 0 &&
            int.TryParse(children[0].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var parsedVersion))
        {
            stateVersion = parsedVersion;
            index = 1;
        }

        // The function node holds the function name and, when present, its parameters: quantiles(0.5, 0.9).
        var functionNode = children[index];
        index++;

        return new AggregateFunctionType
        {
            StateVersion = stateVersion,
            Function = functionNode.Value,
            FunctionParameters = functionNode.ChildNodes.Select(parameter => parameter.ToString()).ToArray(),
            ArgumentTypes = children.Skip(index).Select(child => child.ToString()).ToArray(),
        };
    }

    // Metadata only: spell the type back with the state version, the function parameters and the argument
    // types, e.g. AggregateFunction(1, uniq, UInt64) or AggregateFunction(quantiles(0.5, 0.9), Float64).
    public override string ToString()
    {
        var function = FunctionParameters.Count > 0
            ? $"{Function}({string.Join(", ", FunctionParameters)})"
            : Function;
        var arguments = ArgumentTypes.Count > 0 ? ", " + string.Join(", ", ArgumentTypes) : string.Empty;
        var version = StateVersion > 0 ? StateVersion.ToString(CultureInfo.InvariantCulture) + ", " : string.Empty;
        return $"{Name}({version}{function}{arguments})";
    }

    // A value of an aggregate state cannot be read or written directly; only its metadata is available.
    public override object Read(ExtendedBinaryReader reader) => throw new AggregateFunctionException(this);

    public override void Write(ExtendedBinaryWriter writer, object value) => throw new AggregateFunctionException(this);

    [Serializable]
    public class AggregateFunctionException : Exception
    {
        public AggregateFunctionException(string function)
            : this(new AggregateFunctionType { Function = function })
        {
        }

        public AggregateFunctionException(AggregateFunctionType type)
            : base($"Unable to directly query column with type {type}. Use {type.MergeFunctionCall()} function to query this value")
        {
        }
    }

    // The merge form the server accepts: uniqMerge(state), or quantilesMerge(0.5, 0.9)(state) for a
    // parameterized function. The state column is the argument the server requires.
    private string MergeFunctionCall() => FunctionParameters.Count > 0
        ? $"{Function}Merge({string.Join(", ", FunctionParameters)})(state)"
        : $"{Function}Merge(state)";
}
