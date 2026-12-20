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
            .Select(ParseEnumMember)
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
            UnescapeEnumLabel(rawLabel),
            Convert.ToInt32(rawValue, CultureInfo.InvariantCulture));
    }

    // The server reads each \xHH escape as one byte of the label and the label bytes as UTF-8, so the escapes
    // are collected as bytes and decoded together with the text around them.
    private static string UnescapeEnumLabel(string rawLabel)
    {
        var bytes = new List<byte>(rawLabel.Length);
        var segmentStart = 0;
        for (int i = 0; i < rawLabel.Length; i++)
        {
            if (rawLabel[i] != '\\' || i + 1 >= rawLabel.Length)
                continue;

            if (rawLabel[i + 1] == 'x'
                && i + 3 < rawLabel.Length
                && TryHexDigit(rawLabel[i + 2], out int high)
                && TryHexDigit(rawLabel[i + 3], out int low))
            {
                if (i > segmentStart)
                    bytes.AddRange(Encoding.UTF8.GetBytes(Regex.Unescape(rawLabel[segmentStart..i])));

                bytes.Add((byte)((high << 4) | low));
                i += 3;
                segmentStart = i + 1;
                continue;
            }

            // Any other escape: skip its escaped character so that a "\\x" does not start a hex escape.
            i++;
        }

        if (segmentStart < rawLabel.Length)
            bytes.AddRange(Encoding.UTF8.GetBytes(Regex.Unescape(rawLabel[segmentStart..])));

        return DecodeUtf8PreservingInvalidBytes(bytes);
    }

    // Invalid UTF-8 bytes must not collapse to the replacement character: \x80 and \x81 are distinct
    // labels to the server, so ordinal-only operations and duplicate checks need to tell them apart.
    internal static string DecodeUtf8PreservingInvalidBytes(List<byte> bytes)
    {
        var builder = new StringBuilder(bytes.Count);
        var index = 0;
        while (index < bytes.Count)
        {
            if (TryDecodeRune(bytes, index, out string rune, out int consumed))
            {
                builder.Append(rune);
                index += consumed;
                continue;
            }

            builder.Append((char)(0xE000 + bytes[index]));
            index++;
        }

        return builder.ToString();
    }

    private static bool TryDecodeRune(List<byte> bytes, int index, out string rune, out int consumed)
    {
        byte first = bytes[index];
        if (first < 0x80)
        {
            rune = ((char)first).ToString();
            consumed = 1;
            return true;
        }

        int length;
        int codePoint;
        if (first is >= 0xC2 and <= 0xDF)
        {
            length = 2;
            codePoint = first & 0x1F;
        }
        else if (first is >= 0xE0 and <= 0xEF)
        {
            length = 3;
            codePoint = first & 0x0F;
        }
        else if (first is >= 0xF0 and <= 0xF4)
        {
            length = 4;
            codePoint = first & 0x07;
        }
        else
        {
            rune = null;
            consumed = 0;
            return false;
        }

        if (index + length > bytes.Count)
        {
            rune = null;
            consumed = 0;
            return false;
        }

        for (int offset = 1; offset < length; offset++)
        {
            byte next = bytes[index + offset];
            if ((next & 0xC0) != 0x80)
            {
                rune = null;
                consumed = 0;
                return false;
            }

            codePoint = (codePoint << 6) | (next & 0x3F);
        }

        // Reject overlong forms, surrogates, and code points above U+10FFFF.
        if ((length == 2 && codePoint < 0x80)
            || (length == 3 && codePoint < 0x800)
            || (length == 4 && codePoint < 0x10000)
            || codePoint > 0x10FFFF
            || (codePoint >= 0xD800 && codePoint <= 0xDFFF))
        {
            rune = null;
            consumed = 0;
            return false;
        }

        rune = char.ConvertFromUtf32(codePoint);
        consumed = length;
        return true;
    }

    private static bool TryHexDigit(char c, out int value)
    {
        value = c switch
        {
            >= '0' and <= '9' => c - '0',
            >= 'a' and <= 'f' => c - 'a' + 10,
            >= 'A' and <= 'F' => c - 'A' + 10,
            _ => -1,
        };

        return value >= 0;
    }
}
