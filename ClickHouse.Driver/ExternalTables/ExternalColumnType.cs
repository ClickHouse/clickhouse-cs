using System;
using System.Globalization;
using System.Linq;
using System.Runtime.Serialization;
using System.Text;
using ClickHouse.Driver.Types;
using ClickHouse.Driver.Types.Grammar;

namespace ClickHouse.Driver.ExternalTables;

internal static class ExternalColumnType
{
    private const int MaxTypeNestingDepth = 128;
    private const int MaxTemporalScale = 9;
    private const int MaxDecimalPrecision = 76;

    internal static ClickHouseType Parse(ClickHouseExternalColumn column, TypeSettings settings)
    {
        var declaration = column.TypeName.Trim();
        try
        {
            var node = Parser.Parse(ValidateAndNormalizeSyntax(declaration));
            var type = ParseNode(node, named: false);
            if (TransparentWrapper.Unwrap(type) is NothingType && column.RowCount > 0)
                throw new NotSupportedException("Nothing cannot represent a row. Use Nullable(Nothing) for nulls.");

            return type;
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or OverflowException or IndexOutOfRangeException or InvalidOperationException or SerializationException)
        {
            throw new ArgumentException($"Invalid ClickHouse type '{declaration}' for external column '{column.Name}'. {ex.Message}", nameof(column), ex);
        }

        // Apply the same checks to nested types, including tuples in arrays and map values.
        ClickHouseType ParseNode(SyntaxTreeNode node, bool named)
        {
            if (node.Value.Length == 0 || node.Value[0] == '\'' ||
                (!named && node.Value.Contains(' ') && !TypeConverter.IsAlias(node.Value)))
                throw new FormatException("Expected a single type name.");

            var name = TypeConverter.ExtractTypeName(node);
            if (name is "Identifier" or "AggregateFunction" or "Variant")
                throw new NotSupportedException($"External tables do not support {name}.");

            // DecimalType.Scale computes BigInteger.Pow(10, scale), so reject huge scales before parsing.
            if (name is "Decimal" or "Decimal32" or "Decimal64" or "Decimal128" or "Decimal256")
            {
                var scaleIndex = name == "Decimal" ? 1 : 0;
                if (node.ChildNodes.Count > scaleIndex &&
                    (!uint.TryParse(node.ChildNodes[scaleIndex].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var scale) || scale > MaxDecimalPrecision))
                    throw new FormatException($"Invalid decimal scale for {name}.");
            }

            var allowNamedChildren = name is "Tuple" or "Nested";
            var type = TypeConverter.ParseClickHouseType(node, settings, child =>
                name == "Object" && node.ChildNodes.Count == 1 && child.ChildNodes.Count == 0 &&
                string.Equals(child.Value, "'json'", StringComparison.OrdinalIgnoreCase)
                    ? TypeConverter.ParseClickHouseType(child, settings)
                    : ParseNode(child, allowNamedChildren));

            return ValidateParsedType(node, name, type);
        }
    }

    private static ClickHouseType ValidateParsedType(SyntaxTreeNode node, string name, ClickHouseType type)
    {
        var args = node.ChildNodes;
        switch (type)
        {
            case DecimalType number:
                var expectedArgs = name == "Decimal" ? 2 : 1;
                if (args.Count != expectedArgs || args.Any(a => a.ChildNodes.Count > 0) || number.Scale > number.Precision)
                    throw new FormatException($"Invalid decimal arguments for {number.Name}.");
                return number;
            case FixedStringType fixedString:
                if (fixedString.Length <= 0 || args[0].ChildNodes.Count > 0)
                    throw new FormatException("Invalid FixedString length.");
                return fixedString;
            case DateTime64Type dt64:
                if (args.Count is < 1 or > 2 || args.Any(a => a.ChildNodes.Count > 0) ||
                    dt64.Scale is < 0 or > MaxTemporalScale ||
                    (args.Count == 2 && (dt64.TimeZone is null || !IsQuotedLiteral(args[1].Value))))
                    throw new FormatException("Invalid precision or time zone for DateTime64.");
                return dt64;
            case DateTimeType dt:
                if (args.Count > 1 ||
                    (args.Count == 1 && (args[0].ChildNodes.Count > 0 || dt.TimeZone is null || !IsQuotedLiteral(args[0].Value))))
                    throw new FormatException($"Invalid time zone for {dt.Name}.");
                return dt;
            case Time64Type:
                if (args.Count != 1 || args[0].ChildNodes.Count > 0)
                    throw new FormatException("Invalid precision for Time64.");
                return type;
            case EnumType enumeration:
                if (args.Any(a => a.ChildNodes.Count > 0))
                    throw new FormatException($"Invalid enum member for {enumeration.Name}.");
                return ValidateAndNormalizeEnum(name, enumeration);
            case MapType:
                if (args.Count != 2)
                    throw new FormatException("Map requires two arguments.");
                return type;
            case SimpleAggregateFunctionType:
                // ObjectType.Parse also returns SimpleAggregateFunctionType, so distinguish by node name.
                if (name == "Object")
                {
                    if (args.Count != 1)
                        throw new FormatException("Object requires a single argument.");
                }
                else if (args.Count != 2 || args[0].ChildNodes.Count > 0)
                {
                    throw new FormatException("SimpleAggregateFunction requires a function name and a type.");
                }
                return type;
            case QBitType:
                if (args.Count != 2 || args[1].ChildNodes.Count > 0)
                    throw new FormatException("QBit requires an element type and a dimension.");
                return type;
            case JsonType:
                if (args.Any(a => a.ChildNodes.Count > 0 && JsonType.IsJsonSetting(a.Value)))
                    throw new FormatException("Invalid JSON type setting.");
                return type;
            case TupleType tuple when tuple.UnderlyingTypes.Length == 0 || tuple.UnderlyingTypes.Any(t => TransparentWrapper.Unwrap(t) is NothingType):
                throw new NotSupportedException("External tuples require fields with a RowBinary representation. Use Nullable(Nothing) for nulls.");
            default:
                return type;
        }
    }

    private static bool IsQuotedLiteral(string value) =>
        value.Length >= 3 && value[0] == '\'' && value[^1] == '\'';

    private static ClickHouseType ValidateAndNormalizeEnum(string name, EnumType enumeration)
    {
        var ordinals = enumeration.Values.Values;
        if (ordinals.Count == 0 || ordinals.Any(i => i is < short.MinValue or > short.MaxValue))
            throw new FormatException("Specify enum members with signed 16-bit values.");

        // ClickHouse infers Enum16 when any member of an unqualified Enum needs two bytes.
        if (enumeration is Enum8Type && ordinals.Any(i => i is < sbyte.MinValue or > sbyte.MaxValue))
        {
            if (name != "Enum")
                throw new FormatException("Use Enum16 for members outside the signed 8-bit range.");

            return new Enum16Type(enumeration.Values);
        }

        return enumeration;
    }

    // Parser also accepts fragments of server schemas. A caller must supply exactly one complete type.
    private static string ValidateAndNormalizeSyntax(string text)
    {
        StringBuilder normalized = null;
        var start = 0;
        var depth = 0;
        var quote = '\0';
        var previous = '\0';
        for (var i = 0; i < text.Length; i++)
        {
            var c = text[i];
            if (quote != '\0')
            {
                if (c == '\\')
                    i++;
                else if (c == quote)
                    quote = '\0';
                continue;
            }

            if (char.IsWhiteSpace(c))
            {
                // Tokenizer treats whitespace between ')' and the next delimiter as an empty node.
                if (previous == ')')
                {
                    normalized ??= new StringBuilder(text.Length);
                    normalized.Append(text, start, i - start);
                    while (i + 1 < text.Length && char.IsWhiteSpace(text[i + 1]))
                        i++;
                    start = i + 1;
                }
                continue;
            }

            if (previous == ')' && c is not (',' or ')'))
                throw new FormatException("Unexpected text after a type argument list.");

            switch (c)
            {
                case '\'':
                case '`':
                    quote = c;
                    break;
                case '(':
                    if (previous is '\0' or '(' or ',')
                        throw new FormatException("Invalid type nesting.");
                    if (++depth > MaxTypeNestingDepth)
                        throw new FormatException("Type nesting exceeds the maximum depth.");
                    break;
                case ',':
                case ')':
                    if (depth == 0 || previous is ',' or '(')
                        throw new FormatException("Unexpected delimiter or missing argument.");
                    if (c == ')')
                        depth--;
                    break;
                case '-' when i + 1 < text.Length && text[i + 1] == '-':
                case '/':
                case '#':
                case ';':
                    throw new FormatException("Comments and statement delimiters are not allowed.");
            }

            previous = c;
        }

        if (depth != 0 || quote != '\0')
            throw new FormatException("Unclosed parentheses or quotes.");

        return normalized == null ? text : normalized.Append(text, start, text.Length - start).ToString();
    }
}
