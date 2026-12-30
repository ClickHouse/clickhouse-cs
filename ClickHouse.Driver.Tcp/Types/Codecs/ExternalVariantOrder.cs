using System;
using System.Buffers;
using System.Collections.Generic;
using System.Globalization;
using System.Text;

namespace ClickHouse.Driver.Tcp.Types.Codecs;

/// <summary>
/// Orders caller-supplied Variant alternatives as ClickHouse does when it assigns discriminators.
/// Only external tables need this step. For ordinary inserts the server supplies the schema.
/// </summary>
internal static class ExternalVariantOrder
{
    private static readonly SearchValues<char> IdentifierChars =
        SearchValues.Create("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789");

    // ClickHouse compares UTF-8 bytes. UTF-16 order can differ for supplementary characters.
    private static readonly IComparer<string> TypeOrder = Comparer<string>.Create(static (left, right) =>
    {
        if (Ascii.IsValid(left) || Ascii.IsValid(right))
        {
            return string.CompareOrdinal(left, right);
        }

        return Encoding.UTF8.GetBytes(left).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(right));
    });

    /// <summary>Sorts the resolved codecs by the full names of their declared alternatives.</summary>
    public static void Sort(TypeNode node, IColumnCodec[] childCodecs, ColumnCodecRegistry registry)
    {
        // ClickHouse assigns discriminators by full type name. A codec's name can omit a wrapper
        // (SimpleAggregateFunction) or retain a nested alias (Array(int) sorts as Array(Int32)).
        var names = new string[childCodecs.Length];
        for (int i = 0; i < names.Length; i++)
        {
            names[i] = TypeName(node.Arguments[i], registry);
        }

        Array.Sort(names, childCodecs, TypeOrder);
        for (int i = 1; i < names.Length; i++)
        {
            // A zero marks the end of a known prefix. It sorts before every possible suffix,
            // so the next key is enough to detect an order that depends on the unknown part.
            int end = names[i - 1].IndexOf('\0');
            if (end >= 0 && names[i].AsSpan().StartsWith(names[i - 1].AsSpan(0, end), StringComparison.Ordinal))
            {
                throw new FormatException($"Variant '{node}' has an ambiguous alternative order after '{names[i - 1][..end]}'.");
            }

            if (names[i - 1] == names[i])
            {
                throw new FormatException($"Variant '{node}' has duplicate alternative '{names[i]}'.");
            }
        }
    }

    private static string TypeName(TypeNode node, ColumnCodecRegistry registry)
    {
        string name = registry.TryCanonicalName(node.Name, out string canonical) ? canonical : node.Name;
        // The server formats aggregate functions and JSON settings. Their type family alone
        // is sufficient unless another alternative shares the same prefix.
        if (name is "SimpleAggregateFunction" or "JSON" or "Dynamic")
        {
            return name + '\0';
        }

        if (!node.HasArgumentList || (name == "DateTime" && node.Arguments.Count == 0))
        {
            if (int.TryParse(name, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int number))
            {
                return number.ToString(CultureInfo.InvariantCulture);
            }

            return name;
        }

        if (name is "Enum" or "Enum8" or "Enum16")
        {
            return EnumName(name, node);
        }

        if (name is "Decimal32" or "Decimal64" or "Decimal128" or "Decimal256")
        {
            string precision = name switch
            {
                "Decimal32" => "9",
                "Decimal64" => "18",
                "Decimal128" => "38",
                _ => "76",
            };
            return $"Decimal({precision}, {TypeName(node.Arguments[0], registry)})";
        }

        if (name is "Tuple" or "Nested")
        {
            var elements = NamedElementParser.Split(node);
            string[] fields = Array.ConvertAll(elements, element =>
                (element.Name is null ? string.Empty : FieldName(element.Name) + " ") + TypeName(element.Type, registry));
            return $"{name}({string.Join(", ", fields)})";
        }

        // Explicit zones can be normalized by the server. An empty zone is omitted.
        if (name is "DateTime" or "DateTime64" or "Time64")
        {
            if (name == "DateTime")
            {
                return "DateTime(\0";
            }

            string scale = TypeName(node.Arguments[0], registry);
            return node.Arguments.Count == 1 || node.Arguments[1].Name == "''"
                ? $"{name}({scale})"
                : $"{name}({scale}, \0";
        }

        if (name is not ("Array" or "Map" or "LowCardinality" or "Nullable" or "Variant" or "FixedString"
            or "Decimal" or "QBit"))
        {
            // Display widths on scalar types such as Int32(5) are absent from the server's name.
            return name;
        }

        var arguments = new string[node.Arguments.Count];
        for (int i = 0; i < arguments.Length; i++)
        {
            arguments[i] = TypeName(node.Arguments[i], registry);
        }

        if (name == "Variant")
        {
            Array.Sort(arguments, TypeOrder);
        }

        return $"{name}({string.Join(", ", arguments)})";
    }

    private static string EnumName(string name, TypeNode node)
    {
        var members = new (string Label, long Ordinal)[node.Arguments.Count];
        for (int i = 0; i < members.Length; i++)
        {
            members[i] = EnumColumnCodec.ParseMember(node.Arguments[i].Name, node);
        }

        Array.Sort(members, static (left, right) => left.Ordinal.CompareTo(right.Ordinal));
        if (name == "Enum")
        {
            name = members[0].Ordinal >= sbyte.MinValue && members[^1].Ordinal <= sbyte.MaxValue ? "Enum8" : "Enum16";
        }

        string[] labels = Array.ConvertAll(members, static member =>
            FormattableString.Invariant($"{Quote(member.Label, "'")} = {member.Ordinal}"));
        return $"{name}({string.Join(", ", labels)})";
    }

    // ClickHouse compares the formatted field names, including required backticks. A quoted "A x"
    // sorts after B, but a quoted "A" loses the backticks and sorts before B.
    private static string FieldName(string name)
    {
        string keyword = name.ToUpperInvariant();
        if (keyword is "INF" or "INFINITY" or "NAN" or "TRUE" or "FALSE" or "SOME" or "CUBE" or "ROLLUP"
            or "RECURSIVE" or "FROM" or "TOP" or "VALUES" or "NOT" or "AS" or "INTERVAL" or "STRICT")
        {
            throw new FormatException(
                $"ClickHouse versions quote field '{name}' differently. Rename the field in the external Variant to avoid an ambiguous type order.");
        }

        if (name.Length > 0 && !char.IsAsciiDigit(name[0])
            && !name.AsSpan().ContainsAnyExcept(IdentifierChars)
            && keyword is not ("NULL" or "DISTINCT" or "ALL" or "TABLE" or "SELECT"))
        {
            return name;
        }

        return Quote(name, "`");
    }

    private static string Quote(string text, string delimiter)
    {
        string escaped = text.Replace("\\", "\\\\").Replace(delimiter, "\\" + delimiter).Replace("\b", "\\b").Replace("\f", "\\f")
            .Replace("\n", "\\n").Replace("\r", "\\r").Replace("\t", "\\t").Replace("\0", "\\0");
        return delimiter + escaped + delimiter;
    }
}
