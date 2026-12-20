using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types.Grammar;
using ClickHouse.Driver.Utility;

namespace ClickHouse.Driver.Types;

internal class EnumType : ParameterizedType
{
    internal readonly Dictionary<string, int> Values;
    private readonly Dictionary<int, string> reverseValues;

    public EnumType()
    {
        Values = new();
        reverseValues = new();
    }

    protected EnumType(Dictionary<string, int> values)
    {
        this.Values = values;
        reverseValues = new Dictionary<int, string>(values.Count);
        foreach (var kvp in values)
        {
            reverseValues[kvp.Value] = kvp.Key;
        }
    }

    public override string Name => "Enum";

    public override Type FrameworkType => typeof(string);

    public override ParameterizedType Parse(SyntaxTreeNode node, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        var parameters = node.ChildNodes
            .Select(cn => cn.Value)
            .Select(ParseEnumMember)
            .ToDictionary(kvp => kvp.Key, kvp => kvp.Value);

        string typeName = TypeConverter.ExtractTypeName(node);

        switch (typeName)
        {
            case "Enum":
                if (FitsRange(parameters, sbyte.MinValue, sbyte.MaxValue))
                {
                    return new Enum8Type(parameters);
                }

                ValidateOrdinals(parameters, typeName, short.MinValue, short.MaxValue, "Int16");
                return new Enum16Type(parameters);
            case "Enum8":
                ValidateOrdinals(parameters, typeName, sbyte.MinValue, sbyte.MaxValue, "Int8");
                return new Enum8Type(parameters);
            case "Enum16":
                ValidateOrdinals(parameters, typeName, short.MinValue, short.MaxValue, "Int16");
                return new Enum16Type(parameters);
            default: throw new ArgumentOutOfRangeException($"Unsupported Enum type: {node.Value}");
        }
    }

    private static bool FitsRange(Dictionary<string, int> parameters, int min, int max)
    {
        foreach (var kvp in parameters)
        {
            if (kvp.Value < min || kvp.Value > max)
            {
                return false;
            }
        }

        return true;
    }

    // Match the server and the TCP client: each ordinal must fit the enum's underlying integer type. A wider
    // ordinal would otherwise be truncated on binary insert (for example 200 to -56 in an Enum8).
    private static void ValidateOrdinals(Dictionary<string, int> parameters, string typeName, int min, int max, string rangeTypeName)
    {
        foreach (var kvp in parameters)
        {
            if (kvp.Value < min || kvp.Value > max)
            {
                throw new FormatException(
                    $"{typeName} ordinal {kvp.Value.ToString(CultureInfo.InvariantCulture)} is out of the {rangeTypeName} range " +
                    $"[{min.ToString(CultureInfo.InvariantCulture)}, {max.ToString(CultureInfo.InvariantCulture)}].");
            }
        }
    }

    public int Lookup(string key) => Values[key];

    public bool TryLookup(string key, out int value) => Values.TryGetValue(key, out value);

    public string Lookup(int value) => reverseValues.TryGetValue(value, out var key) ? key : throw new KeyNotFoundException($"Enum value {value} not found");

    // A write must reject a value that is not a member: RowBinary carries only the ordinal, and the server stores
    // it without checking it against the members, so text reads of the row then fail with UNKNOWN_ELEMENT_OF_ENUM.
    // Convert maps null to the ordinal 0, which the type need not declare.
    protected object RequireNotNull(object value) => value is null || value is DBNull
        ? throw new ArgumentException($"A null is not a label of '{this}'. Declare the target Nullable to carry nulls.")
        : value;

    // A type parsed without its members (a bare Enum8 in InsertOptions.ColumnTypes) has nothing to check against.
    protected int RequireDeclared(int ordinal) => reverseValues.Count == 0 || reverseValues.ContainsKey(ordinal)
        ? ordinal
        : throw new ArgumentException($"The type '{this}' declares no member with the ordinal {ordinal.ToString(CultureInfo.InvariantCulture)}.");

    // Renders the ClickHouse declaration form, e.g. Enum8('a' = 1, 'b' = 2), so the result round-trips
    // through TypeConverter.ParseClickHouseType — SchemaDescriber writes this into GetSchemaTable()'s
    // ProviderType, and PocoTypeRegistry keys its row-reader cache on it. Labels are quoted and escaped
    // because an unquoted label containing a comma or a quote would otherwise re-parse as the wrong members.
    public override string ToString() =>
        $"{Name}({string.Join(", ", Values.Select(kvp => $"{kvp.Key.Escape().QuoteSingle()} = {kvp.Value.ToString(CultureInfo.InvariantCulture)}"))})";

    public override object Read(ExtendedBinaryReader reader) => throw new NotImplementedException();

    public override void Write(ExtendedBinaryWriter writer, object value) => throw new NotImplementedException();

    private static KeyValuePair<string, int> ParseEnumMember(string value)
    {
        var separatorIndex = value.LastIndexOf('=');
        if (separatorIndex < 0)
            throw new FormatException($"Invalid enum member definition: {value}");

        var rawLabel = value[..separatorIndex].Trim();
        var rawValue = value[(separatorIndex + 1)..].Trim();

        if (rawLabel.Length >= 2 && rawLabel[0] == '\'' && rawLabel[^1] == '\'')
        {
            rawLabel = rawLabel[1..^1];
        }

        return new KeyValuePair<string, int>(
            Regex.Unescape(rawLabel),
            Convert.ToInt32(rawValue, CultureInfo.InvariantCulture));
    }
}
