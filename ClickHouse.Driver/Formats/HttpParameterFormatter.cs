using System;
using System.Collections;
using System.Globalization;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using ClickHouse.Driver.ADO.Parameters;
using ClickHouse.Driver.Numerics;
using ClickHouse.Driver.Types;
using ClickHouse.Driver.Utility;

namespace ClickHouse.Driver.Formats;

internal static class HttpParameterFormatter
{
    private const string NullValueString = "\\N";

    /// <summary>
    /// Formats a parameter value for HTTP transport
    /// </summary>
    /// <param name="parameter">The parameter to format.</param>
    /// <param name="typeName">The ClickHouse type name (e.g., "DateTime64(3)") for this parameter.</param>
    /// <param name="settings">Type settings for parsing.</param>
    /// <param name="customFormatter">Optional custom formatter consulted before the default switch; return null from it to fall through.</param>
    /// <returns>The formatted parameter value string.</returns>
    public static string Format(ClickHouseDbParameter parameter, string typeName, TypeSettings settings, IParameterFormatter customFormatter = null)
    {
        if (parameter.Value is null or DBNull)
        {
            return NullValueString;
        }

        var parsedType = TypeConverter.ParseClickHouseType(typeName, settings);
        try
        {
            return Format(parsedType, parameter.Value, false, customFormatter, parameter.ParameterName);
        }
        catch (ArgumentException ex) when (ex.GetType() == typeof(ArgumentException))
        {
            // Inner formatters describe only the leaf type/value they were dispatched with;
            // this is the single place that owns parameter-name + outer-type context. Filter
            // to the exact base type so subclasses (e.g. ArgumentNullException) propagate
            // untouched rather than being downgraded to plain ArgumentException. Forward
            // ex.ParamName so a custom IParameterFormatter that set it isn't silently dropped.
            throw new ArgumentException(
                parameter.ParameterName is null
                    ? $"Cannot format parameter as {parsedType}: {ex.Message}"
                    : $"Parameter '{parameter.ParameterName}' (type {parsedType}): {ex.Message}",
                ex.ParamName,
                ex);
        }
    }

    internal static string Format(ClickHouseType type, object value, bool quote, IParameterFormatter customFormatter = null, string parameterName = null)
    {
        // Transparent wrappers (Nullable/LowCardinality/Variant) unwrap to a concrete type
        // before consultation so the formatter sees the inner type name exactly once.
        if (customFormatter != null && value is not null and not DBNull && !IsTransparentWrapper(type))
        {
            var custom = customFormatter.Format(value, type.ToString(), parameterName);
            if (custom != null)
                return QuoteIfNeeded(custom, quote && TypeRequiresQuoting(type));
        }

        switch (type)
        {
            case NothingType nt:
                return NullValueString;
            case BooleanType bt:
                return (bool)value ? "true" : "false";
            case IntegerType it:
            case FloatType ft:
                return Convert.ToString(value, CultureInfo.InvariantCulture);
            case DecimalType dt when value is ClickHouseDecimal chd:
                return chd.ToString(CultureInfo.InvariantCulture);
            case DecimalType dt when value is string s:
                return ClickHouseDecimal.Parse(s, CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture);
            case DecimalType dt:
                return Convert.ToDecimal(value, CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture);

            case DateType dt when value is DateTimeOffset @dto:
                return QuoteIfNeeded(@dto.Date.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), quote);
            case DateType dt when value is DateOnly @do:
                return QuoteIfNeeded(@do.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), quote);
            case DateType dt:
                return QuoteIfNeeded(
                    Convert.ToDateTime(value, CultureInfo.InvariantCulture).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
                    quote);

            // Byte payloads are escaped byte-for-byte (see EscapeBytes), mirroring the binary write
            // path (Types/StringType.cs) which writes them verbatim; UTF-8 decoding here would mangle
            // data that is not valid UTF-8. Without these arms a byte[] fell through to the
            // value.ToString() arm below and was sent as the text "System.Byte[]".
            case StringType or FixedStringType when value is byte[] bytes:
                return QuoteIfNeeded(EscapeBytes(bytes), quote);

            case StringType or FixedStringType when value is ReadOnlyMemory<byte> bytesMemory:
                return QuoteIfNeeded(EscapeBytes(bytesMemory.Span), quote);

            case StringType st:
            case FixedStringType tt:
                if (!HasTextForm(value))
                {
                    throw NotATextValue(value);
                }

                return quote ? value.ToString().Escape().QuoteSingle() : value.ToString().Escape();

            case Enum8Type e8t:
            case Enum16Type e16t:
            case IPv4Type ip4:
            case IPv6Type ip6:
            case UuidType uuidType:
                return quote ? value.ToString().Escape().QuoteSingle() : value.ToString().Escape();

            case IdentifierType:
                // Server-side {name:Identifier} parameter: the value is sent verbatim as param_<name>
                // and the server substitutes it as a bare SQL identifier, applying its own backtick
                // quoting/escaping. The client must NOT quote or escape it — escaping here (Escape()/
                // QuoteSingle()) would corrupt identifiers containing single quotes, backslashes or
                // backticks, and is unnecessary for safety because the server never parses the value
                // as SQL. Verified against ClickHouse server (e.g. a column named with an embedded
                // backtick round-trips only when the raw value is sent).
                return value.ToString();

            case LowCardinalityType lt:
                return Format(lt.UnderlyingType, value, quote, customFormatter, parameterName);

            case DateTimeType dtt when value is DateTime dt:
                // ClickHouse HTTP parameters expect DateTime as ISO-formatted strings.
                // Unspecified: send as-is so ClickHouse interprets in parameter timezone
                // UTC/Local: convert to parameter timezone (or UTC if not specified) to preserve instant
                if (dt.Kind == DateTimeKind.Unspecified)
                    return QuoteIfNeeded(dt.ToString("s", CultureInfo.InvariantCulture), quote);
                return QuoteIfNeeded(FormatDateTimeInTargetTimezone(new DateTimeOffset(dt), dtt.TimeZoneOrUtc), quote);

            case DateTimeType dtt when value is DateTimeOffset dto:
                // DateTimeOffset: convert to parameter timezone (or UTC if not specified) to preserve instant
                return QuoteIfNeeded(FormatDateTimeInTargetTimezone(dto, dtt.TimeZoneOrUtc), quote);

            case DateTime64Type d64t when value is DateTime dtv:
                // ClickHouse HTTP parameters expect DateTime64 as ISO-formatted strings.
                // Unspecified: send as-is so ClickHouse interprets in parameter timezone
                // UTC/Local: convert to parameter timezone (or UTC if not specified) to preserve instant
                if (dtv.Kind == DateTimeKind.Unspecified)
                    return QuoteIfNeeded(dtv.ToString("yyyy-MM-dd HH:mm:ss.fffffff", CultureInfo.InvariantCulture), quote);
                return QuoteIfNeeded(FormatDateTime64InTargetTimezone(new DateTimeOffset(dtv), d64t.TimeZoneOrUtc), quote);

            case DateTime64Type d64t when value is DateTimeOffset dto:
                // DateTimeOffset: convert to parameter timezone (or UTC if not specified) to preserve instant
                return QuoteIfNeeded(FormatDateTime64InTargetTimezone(dto, d64t.TimeZoneOrUtc), quote);

            case TimeType tt when value is TimeSpan ts:
                return TimeType.FormatTimeString(ts);
            case TimeType tt when value is TimeOnly timeOnly:
                return TimeType.FormatTimeString(timeOnly.ToTimeSpan());
            case TimeType tt:
                return TimeType.FormatTimeString(Convert.ToInt32(value, CultureInfo.InvariantCulture));

            case Time64Type t64 when value is TimeSpan ts:
                return t64.FormatTime64String(ts);
            case Time64Type t64 when value is TimeOnly timeOnly:
                return t64.FormatTime64String(timeOnly.ToTimeSpan());

            case NullableType nt:
                return value is null || value is DBNull ? quote ? "null" : NullValueString : Format(nt.UnderlyingType, value, quote, customFormatter, parameterName);

            // DO NOT REORDER: this arm must precede the `IEnumerable` arm below.
            // A rank>1 CLR Array implements IEnumerable/IList by iterating flattened
            // (e.g. byte[,] yields scalars, not rows), so the IEnumerable arm would
            // serialise [[1,2],[3,4]] as [1,2,3,4]. Rank-1 arrays (including jagged
            // T[][]) keep falling through to the IEnumerable arm because their outer
            // rank is 1 even though they're semantically depth>1.
            case ArrayType arrayType when value is Array multidim && multidim.Rank > 1:
                {
                    var leaf = MultiDimArrayHelper.ResolveLeafType(arrayType, multidim.Rank);
                    var sb = new StringBuilder();
                    MultiDimArrayHelper.AppendMultidimensional(sb, multidim, leaf, customFormatter, parameterName);
                    return sb.ToString();
                }

            case ArrayType arrayType when value is IEnumerable enumerable:
                return $"[{string.Join(",", enumerable.Cast<object>().Select(obj => Format(arrayType.UnderlyingType, obj, true, customFormatter, parameterName)))}]";

            case QBitType qbitType when value is IEnumerable enumerable:
                return $"[{string.Join(",", enumerable.Cast<object>().Select(obj => Format(qbitType.ElementType, obj, true, customFormatter, parameterName)))}]";

            case NestedType nestedType when value is IEnumerable enumerable:
                var values = enumerable.Cast<object>().Select(x => Format(nestedType, x, false, customFormatter, parameterName));
                return $"[{string.Join(",", values)}]";

            case TupleType tupleType when value is ITuple tuple:
                return $"({string.Join(",", tupleType.UnderlyingTypes.Select((x, i) => Format(x, tuple[i], true, customFormatter, parameterName)))})";

            case TupleType tupleType when value is IList list:
                return $"({string.Join(",", tupleType.UnderlyingTypes.Select((x, i) => Format(x, list[i], true, customFormatter, parameterName)))})";

            case MapType mapType when MapType.IsMapValue(value):
                var strings = string.Join(",", MapType.EnumerateEntries(value).Select(entry => $"{Format(mapType.KeyType, entry.Key, true, customFormatter, parameterName)} : {Format(mapType.ValueType, entry.Value, true, customFormatter, parameterName)}"));
                return $"{{{strings}}}";

            case VariantType variantType:
                if (value is null or DBNull)
                    return quote ? "null" : NullValueString;
                var (_, chType) = variantType.GetMatchingType(value);
                return Format(chType, value, quote, customFormatter, parameterName);

            case JsonType jsonType:
                if (value is string jsonString)
                    return jsonString;
                else
                    return JsonSerializer.Serialize(value);

            default:
                var valueTypeName = value?.GetType().FullName ?? "null";
                throw new ArgumentException(
                    $"Cannot convert value of type '{valueTypeName}' ({value}) to ClickHouse type {type}");
        }
    }

    // Issue #860: a non-text value bound to a String-like type used to fall through to
    // value.ToString(), which stored the CLR type name ("System.Int32[]") or a culture-dependent
    // rendering as data with no error. byte[] and ReadOnlyMemory<byte> are handled by their own
    // arms above, so they never reach this check. Only string and char have a text form; every
    // other type (object, Guid, numbers, dates, arrays, Stream, Memory<byte>) must be converted
    // explicitly first.
    private static bool HasTextForm(object value) => value is string or char;

    private static ArgumentException NotATextValue(object value)
        => new(
            $"String requires string, char, byte[], or ReadOnlyMemory<byte>, got {value.GetType().Name}. " +
            "Values of other types have no text form; convert the value to a string explicitly first.");

    private static bool TypeRequiresQuoting(ClickHouseType type) => type switch
    {
        StringType or FixedStringType or Enum8Type or Enum16Type
            or IPv4Type or IPv6Type or UuidType
            or DateType or DateTimeType or DateTime64Type => true,
        LowCardinalityType lct => TypeRequiresQuoting(lct.UnderlyingType),
        NullableType nt => TypeRequiresQuoting(nt.UnderlyingType),
        _ => false,
    };

    private static string QuoteIfNeeded(string value, bool quote)
        => quote ? value.QuoteSingle() : value;

    private static readonly char[] HexDigits = "0123456789ABCDEF".ToCharArray();

    /// <summary>
    /// Escapes a raw byte payload into ClickHouse escaped-string text, so that any byte sequence
    /// (including data that is not valid UTF-8) round-trips through the text-based HTTP parameter
    /// channel. Printable ASCII is emitted as-is, <c>\</c> and <c>'</c> are backslash-escaped, and
    /// every other byte becomes a <c>\xHH</c> escape which the server decodes back to that byte.
    /// </summary>
    private static string EscapeBytes(ReadOnlySpan<byte> bytes)
    {
        var sb = new StringBuilder(bytes.Length);
        foreach (var b in bytes)
        {
            switch (b)
            {
                case (byte)'\\':
                    sb.Append(@"\\");
                    break;
                case (byte)'\'':
                    sb.Append(@"\'");
                    break;
                default:
                    if (b >= 0x20 && b <= 0x7E)
                        sb.Append((char)b);
                    else
                        sb.Append('\\').Append('x').Append(HexDigits[b >> 4]).Append(HexDigits[b & 0xF]);
                    break;
            }
        }

        return sb.ToString();
    }

    private static bool IsTransparentWrapper(ClickHouseType type)
        => type is NullableType or LowCardinalityType or VariantType;

    /// <summary>
    /// Formats a DateTimeOffset as an ISO string in the target timezone.
    /// This preserves the instant while formatting in the timezone ClickHouse will interpret the string as.
    /// </summary>
    private static string FormatDateTimeInTargetTimezone(DateTimeOffset dto, NodaTime.DateTimeZone targetTimezone)
    {
        var instant = NodaTime.Instant.FromDateTimeOffset(dto);
        var zonedDateTime = instant.InZone(targetTimezone);
        return zonedDateTime.ToDateTimeUnspecified().ToString("s", CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Formats a DateTimeOffset as an ISO string with sub-second precision in the target timezone.
    /// </summary>
    private static string FormatDateTime64InTargetTimezone(DateTimeOffset dto, NodaTime.DateTimeZone targetTimezone)
    {
        var instant = NodaTime.Instant.FromDateTimeOffset(dto);
        var zonedDateTime = instant.InZone(targetTimezone);
        return zonedDateTime
            .ToDateTimeUnspecified()
            .ToString("yyyy-MM-dd HH:mm:ss.fffffff", CultureInfo.InvariantCulture);
    }
}
