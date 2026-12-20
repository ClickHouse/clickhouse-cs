using System;
using System.Diagnostics.CodeAnalysis;
using System.Collections.Generic;
using System.Text;

namespace ClickHouse.Driver.Utility;

internal static class StringExtensions
{
    public static string Escape(this string str) => str.Replace("\\", "\\\\").Replace("\'", "\\\'").Replace("\n", "\\n").Replace("\t", "\\t");

    [SuppressMessage("Performance", "CA1865:Use char overload", Justification = "Not available in net462")]
    public static string QuoteSingle(this string str) => str.StartsWith("'", StringComparison.InvariantCulture) && str.EndsWith("'", StringComparison.InvariantCulture) ? str : $"'{str}'";

    [SuppressMessage("Performance", "CA1865:Use char overload", Justification = "Not available in net462")]
    public static string QuoteDouble(this string str) => str.StartsWith("\"", StringComparison.InvariantCulture) && str.EndsWith("\"", StringComparison.InvariantCulture) ? str : $"\"{str}\"";

    /// <summary>
    /// Appends a value prefixed with its length, so that a concatenation of appended values maps back to
    /// exactly one sequence — whatever characters the values themselves hold.
    /// </summary>
    /// <param name="builder">Builder to append to</param>
    /// <param name="value">Value to append</param>
    /// <returns>The same builder, for chaining</returns>
    public static StringBuilder AppendLengthPrefixed(this StringBuilder builder, string value) =>
        builder.Append(value.Length).Append(':').Append(value);

    /// <summary>
    /// Encloses column name in backticks (`). Escapes ` symbol if met inside name
    /// Does nothing if column is already enclosed
    /// </summary>
    /// <param name="str">Column name</param>
    /// <returns>Backticked column name</returns>
    public static string EncloseColumnName(this string str)
    {
        if (string.IsNullOrEmpty(str))
            return str;
        if (str[0] == '`' && str[str.Length - 1] == '`')
            return str; // Early return if already enclosed

        var builder = new StringBuilder();
        builder.Append('`');
        builder.Append(str.Replace("`", "\\`"));
        builder.Append('`');
        return builder.ToString();
    }

    /// <summary>
    /// Removes the enclosing quotes from an identifier or a dotted path and unescapes the escape
    /// sequences ClickHouse uses inside a quoted identifier. ClickHouse reads a name in double quotes
    /// the same way as a name in backticks, and each part of a dotted path may be quoted on its own.
    /// Does nothing to an unquoted name.
    /// </summary>
    /// <param name="str">Possibly quoted identifier or dotted path</param>
    /// <returns>Bare identifier or path</returns>
    public static string DiscloseColumnName(this string str)
    {
        if (str == null || str.Length < 2)
            return str;

        var builder = new StringBuilder(str.Length);
        var bytes = new List<byte>();
        for (var i = 0; i < str.Length;)
        {
            var quote = str[i];
            if ((i == 0 || str[i - 1] == '.') && (quote == '`' || quote == '"'))
            {
                for (i++; i < str.Length;)
                {
                    var c = str[i++];
                    if (c == quote)
                    {
                        // The server escapes a quote inside a quoted identifier as \` or \" ;
                        // a hand-written name may double it instead, the way SQL does.
                        if (i < str.Length && str[i] == quote)
                        {
                            builder.Append(quote);
                            i++;
                            continue;
                        }

                        break;
                    }

                    if (c != '\\' || i == str.Length)
                    {
                        FlushPendingBytes(builder, bytes);
                        builder.Append(c);
                        continue;
                    }

                    c = str[i++];
                    if (c == 'x' && i + 1 < str.Length
                        && TryHexDigit(str[i], out int high)
                        && TryHexDigit(str[i + 1], out int low))
                    {
                        // Consecutive \xHH escapes are bytes of one UTF-8 string.
                        bytes.Add((byte)((high << 4) | low));
                        i += 2;
                        continue;
                    }

                    FlushPendingBytes(builder, bytes);
                    switch (c)
                    {
                        case 'n': builder.Append('\n'); break;
                        case 't': builder.Append('\t'); break;
                        case 'r': builder.Append('\r'); break;
                        case '0': builder.Append('\0'); break;
                        case 'a': builder.Append('\a'); break;
                        case 'b': builder.Append('\b'); break;
                        case 'e': builder.Append('\u001B'); break;
                        case 'f': builder.Append('\f'); break;
                        case 'v': builder.Append('\v'); break;
                        case '\\':
                        case '`':
                        case '"':
                        case '\'':
                        case '/':
                        case '=':
                            builder.Append(c);
                            break;
                        default:
                            if (c <= '\u001F')
                                builder.Append(c);
                            else
                                builder.Append('\\').Append(c);
                            break;
                    }
                }

                FlushPendingBytes(builder, bytes);
                continue;
            }

            builder.Append(str[i++]);
        }

        return builder.ToString();
    }

    private static void FlushPendingBytes(StringBuilder builder, List<byte> bytes)
    {
        if (bytes.Count == 0)
            return;

        builder.Append(Encoding.UTF8.GetString(bytes.ToArray()));
        bytes.Clear();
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

    /// <summary>
    /// Finds the space separating a leading identifier from the type which follows it, as used by
    /// named type elements (for example <c>`a b` Int64</c> or <c>"a b" Int64</c> in a named tuple,
    /// a Nested element or a JSON typed path). An identifier which needs quoting is enclosed in
    /// backticks or double quotes and may itself contain spaces, so quoted spans are skipped before
    /// looking for the separator.
    /// </summary>
    /// <param name="str">Element declaration, optionally prefixed with an identifier</param>
    /// <returns>Index of the separator, or -1 if there is none (including an unterminated identifier).</returns>
    public static int IndexOfNameTypeSeparator(this string str)
    {
        if (string.IsNullOrEmpty(str))
            return -1;

        for (var i = 0; i < str.Length; i++)
        {
            var c = str[i];
            if (c == ' ')
                return i;

            if (c != '`' && c != '"')
                continue;

            for (i++; i < str.Length; i++)
            {
                // The server escapes a quote inside a quoted identifier with a backslash;
                // a hand-written type name may double it instead, the way SQL does.
                if (str[i] == '\\' && i + 1 < str.Length)
                {
                    i++;
                }
                else if (str[i] == c)
                {
                    if (i + 1 < str.Length && str[i + 1] == c)
                    {
                        i++;
                    }
                    else
                    {
                        break;
                    }
                }
            }

            if (i >= str.Length)
                return -1; // unterminated identifier
        }

        return -1;
    }

    public static string ToSnakeCase(this string str)
    {
        var result = new StringBuilder();
        for (int i = 0; i < str.Length; i++)
        {
            if (char.IsUpper(str[i]) && i > 0)
            {
                result.Append('_');
            }
            result.Append(char.ToLower(str[i], System.Globalization.CultureInfo.InvariantCulture));
        }

        return result.ToString();
    }
}
