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
        string member = value.Trim();
        if (!TryReadLabel(member, out string label, out int afterLabel))
            throw new FormatException($"Invalid enum member definition: {value}");

        string rest = member[afterLabel..].Trim();
        if (rest.Length == 0 || rest[0] != '=')
            throw new FormatException($"Invalid enum member definition: {value}");

        string rawValue = rest[1..].Trim();
        if (!TryParseIntegerLiteral(rawValue, out long ordinal) || ordinal is < int.MinValue or > int.MaxValue)
            throw new FormatException($"Invalid enum member definition: {value}");

        return new KeyValuePair<string, int>(label, (int)ordinal);
    }

    // Reads the label at the start of a member: a single-quoted string literal, or a hexadecimal/binary string
    // literal (x'61', b'01100001') whose bytes the server decodes to the label. Anything else is malformed.
    private static bool TryReadLabel(string member, out string label, out int end)
    {
        label = null;
        end = 0;
        if (member.Length == 0)
            return false;

        if (member[0] == '\'')
        {
            if (!TryScanQuoted(member, 0, out int close))
                return false;

            label = DecodeQuoted(member[1..close]);
            end = close + 1;
            return true;
        }

        if (member.Length >= 2 && member[0] is 'x' or 'X' or 'b' or 'B' && member[1] == '\'')
        {
            int close = member.IndexOf('\'', 2);
            if (close < 0 || !TryDecodeByteLiteral(member[0], member[2..close], out byte[] bytes))
                return false;

            label = Encoding.UTF8.GetString(bytes);
            end = close + 1;
            return true;
        }

        return false;
    }

    // Finds the closing quote of a single-quoted literal, honoring backslash escapes and doubled quotes.
    private static bool TryScanQuoted(string text, int open, out int close)
    {
        for (int i = open + 1; i < text.Length; i++)
        {
            if (text[i] == '\\')
            {
                i++;
                continue;
            }

            if (text[i] == '\'')
            {
                if (i + 1 < text.Length && text[i + 1] == '\'')
                {
                    i++;
                    continue;
                }

                close = i;
                return true;
            }
        }

        close = -1;
        return false;
    }

    // Decodes the body of a single-quoted literal. Doubled quotes become one quote; the remaining backslash
    // escapes keep the existing Regex.Unescape behavior.
    private static string DecodeQuoted(string raw)
    {
        if (!raw.Contains("''"))
            return Regex.Unescape(raw);

        var builder = new StringBuilder(raw.Length);
        for (int i = 0; i < raw.Length; i++)
        {
            if (raw[i] == '\\' && i + 1 < raw.Length)
            {
                builder.Append(raw[i]).Append(raw[i + 1]);
                i++;
            }
            else if (raw[i] == '\'' && i + 1 < raw.Length && raw[i + 1] == '\'')
            {
                builder.Append("\'");
                i++;
            }
            else
            {
                builder.Append(raw[i]);
            }
        }

        return Regex.Unescape(builder.ToString());
    }

    // Decodes the body of a hexadecimal (x'..') or binary (b'..') string literal to its bytes.
    private static bool TryDecodeByteLiteral(char prefix, string digits, out byte[] bytes)
    {
        bytes = null;
        bool hex = prefix is 'x' or 'X';
        if (hex)
        {
            // The server pads an odd number of hex digits with a leading zero, so x'a' is 0x0A.
            var padded = digits.Length % 2 == 0 ? digits : "0" + digits;

            bytes = new byte[padded.Length / 2];
            for (int i = 0; i < bytes.Length; i++)
            {
                int high = HexValue(padded[2 * i]);
                int low = HexValue(padded[(2 * i) + 1]);
                if (high < 0 || low < 0)
                    return false;

                bytes[i] = (byte)((high << 4) | low);
            }

            return true;
        }

        if (digits.Length % 8 != 0)
            return false;

        bytes = new byte[digits.Length / 8];
        for (int i = 0; i < bytes.Length; i++)
        {
            int value = 0;
            for (int b = 0; b < 8; b++)
            {
                char c = digits[(8 * i) + b];
                if (c is not ('0' or '1'))
                    return false;

                value = (value << 1) | (c - '0');
            }

            bytes[i] = (byte)value;
        }

        return true;
    }

    private static int HexValue(char c) => c switch
    {
        >= '0' and <= '9' => c - '0',
        >= 'a' and <= 'f' => c - 'a' + 10,
        >= 'A' and <= 'F' => c - 'A' + 10,
        _ => -1,
    };

    // Parses an integer literal as the server does: decimal, 0x/0X hexadecimal, or 0b/0B binary, with an
    // optional sign and single underscores between digits (1_0). Returns false for any other form.
    private static bool TryParseIntegerLiteral(string text, out long value)
    {
        value = 0;
        if (string.IsNullOrEmpty(text))
            return false;

        int i = 0;
        bool negative = false;
        if (text[i] == '+' || text[i] == '-')
        {
            negative = text[i] == '-';
            i++;
        }

        if (i >= text.Length)
            return false;

        int radix = 10;
        if (text[i] == '0' && i + 1 < text.Length && text[i + 1] is 'x' or 'X')
        {
            radix = 16;
            i += 2;
        }
        else if (text[i] == '0' && i + 1 < text.Length && text[i + 1] is 'b' or 'B')
        {
            radix = 2;
            i += 2;
        }

        ulong magnitude = 0;
        bool anyDigit = false;
        bool afterUnderscore = false;
        for (; i < text.Length; i++)
        {
            char c = text[i];
            if (c == '_')
            {
                if (!anyDigit || afterUnderscore)
                    return false;

                afterUnderscore = true;
                continue;
            }

            int digit = HexValue(c);
            if (digit < 0 || digit >= radix)
                return false;

            if (magnitude > (ulong.MaxValue - (ulong)digit) / (ulong)radix)
                return false;

            magnitude = (magnitude * (ulong)radix) + (ulong)digit;
            anyDigit = true;
            afterUnderscore = false;
        }

        if (!anyDigit || afterUnderscore)
            return false;

        if (negative)
        {
            if (magnitude > 9223372036854775808UL)
                return false;

            value = magnitude == 9223372036854775808UL ? long.MinValue : -(long)magnitude;
        }
        else
        {
            if (magnitude > long.MaxValue)
                return false;

            value = (long)magnitude;
        }

        return true;
    }
}
