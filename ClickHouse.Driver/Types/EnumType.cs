using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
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
            .Select(value => ParseEnumMember(value, node.ToString()))
            .ToDictionary(kvp => kvp.Key, kvp => kvp.Value);

        string typeName = TypeConverter.ExtractTypeName(node);

        switch (typeName)
        {
            case "Enum":
            case "Enum8":
                return new Enum8Type(parameters);
            case "Enum16":
                return new Enum16Type(parameters);
            default: throw new ArgumentOutOfRangeException($"Unsupported Enum type: {node.Value}");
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

    // A member must be one quoted label followed by '=' and a decimal integer. The server rejects anything else
    // (Code 62 SYNTAX_ERROR), so a label with text before or after the closing quote, or a backticked identifier,
    // is not a member.
    private static KeyValuePair<string, int> ParseEnumMember(string value, string declaration)
    {
        var member = value.Trim();
        if (member.Length == 0 || member[0] != '\'')
        {
            throw new FormatException($"Invalid enum member definition in {declaration}: {value}");
        }

        var label = new StringBuilder();
        var i = 1;
        while (true)
        {
            if (i >= member.Length)
            {
                throw new FormatException($"Invalid enum member definition in {declaration}: {value}");
            }

            var c = member[i];
            if (c == '\\' && i + 1 < member.Length)
            {
                // Keep the escape sequence for Regex.Unescape below.
                label.Append(c).Append(member[i + 1]);
                i += 2;
                continue;
            }

            if (c == '\'')
            {
                if (i + 1 < member.Length && member[i + 1] == '\'')
                {
                    // A doubled quote is one quote, as on the server.
                    label.Append('\'');
                    i += 2;
                    continue;
                }

                i++;
                break;
            }

            label.Append(c);
            i++;
        }

        while (i < member.Length && char.IsWhiteSpace(member[i]))
        {
            i++;
        }

        if (i >= member.Length || member[i] != '=')
        {
            throw new FormatException($"Invalid enum member definition in {declaration}: {value}");
        }

        var rawValue = member[(i + 1)..].Trim();
        if (rawValue.Length == 0
            || !int.TryParse(rawValue, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var ordinal))
        {
            throw new FormatException($"Invalid enum member definition in {declaration}: {value}");
        }

        return new KeyValuePair<string, int>(Regex.Unescape(label.ToString()), ordinal);
    }
}
