using System;
using System.Diagnostics.CodeAnalysis;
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
    /// Removes the enclosing backticks (`) from an identifier and unescapes the escape sequences
    /// ClickHouse uses inside a quoted identifier. Does nothing if the identifier is not enclosed.
    /// </summary>
    /// <param name="str">Possibly backtick-enclosed identifier</param>
    /// <returns>Bare identifier</returns>
    public static string DiscloseColumnName(this string str)
    {
        if (str == null || str.Length < 2 || str[0] != '`' || str[str.Length - 1] != '`')
            return str;

        return str.Substring(1, str.Length - 2).UnescapeQuoted();
    }

    /// <summary>
    /// Removes the enclosing single quotes from a ClickHouse string literal and decodes its
    /// escapes. An unquoted value is returned with its escapes decoded.
    /// </summary>
    /// <param name="str">Possibly single-quoted literal</param>
    /// <returns>Decoded value</returns>
    public static string UnquoteStringLiteral(this string str)
    {
        if (str == null)
            return null;

        var value = str.Trim();
        if (value.Length >= 2 && value[0] == '\'' && value[value.Length - 1] == '\'')
            value = value.Substring(1, value.Length - 2);

        return value.UnescapeQuoted();
    }

    /// <summary>
    /// Decodes the escape sequences in the body of a ClickHouse quoted string literal or quoted
    /// identifier, using the server's rules: standard escapes decode, <c>\N</c> adds nothing,
    /// <c>\=</c> and a backslash before a control character decode to that character, and any
    /// other escape the server does not define keeps its backslash.
    /// </summary>
    /// <param name="str">Quoted text without its enclosing quotes</param>
    /// <returns>Decoded text</returns>
    public static string UnescapeQuoted(this string str)
    {
        if (string.IsNullOrEmpty(str) || str.IndexOf('\\') < 0)
            return str;

        var builder = new StringBuilder(str.Length);
        var bytes = new System.Collections.Generic.List<byte>();
        for (var i = 0; i < str.Length; i++)
        {
            var c = str[i];
            if (c != '\\' || i == str.Length - 1)
            {
                AppendPendingBytes(builder, bytes);
                builder.Append(c);
                continue;
            }

            c = str[++i];
            if (c == 'x' && i + 2 < str.Length && TryHexDigit(str[i + 1], out int high) && TryHexDigit(str[i + 2], out int low))
            {
                // The server reads consecutive \xHH escapes as a byte string. Collect the
                // bytes and decode them as UTF-8 once the run ends, so \xC3\xA9 becomes é
                // instead of two Latin-1 characters.
                bytes.Add((byte)((high << 4) | low));
                i += 2;
                continue;
            }

            AppendPendingBytes(builder, bytes);

            switch (c)
            {
                case 'a': builder.Append('\a'); break;
                case 'b': builder.Append('\b'); break;
                case 'e': builder.Append('\u001B'); break;
                case 'f': builder.Append('\f'); break;
                case 'n': builder.Append('\n'); break;
                case 'r': builder.Append('\r'); break;
                case 't': builder.Append('\t'); break;
                case 'v': builder.Append('\v'); break;
                case '0': builder.Append('\0'); break;
                case 'N': break; // The server reads \N as nothing.
                case '\\':
                case '\'':
                case '"':
                case '`':
                case '/':
                case '=':
                    builder.Append(c);
                    break;
                default:
                    // The server keeps the backslash only for an escape it does not define;
                    // \= and a backslash before an ASCII C0 control character decode to that character.
                    if (c <= '\u001F')
                        builder.Append(c);
                    else
                        builder.Append('\\').Append(c);
                    break;
            }
        }

        AppendPendingBytes(builder, bytes);
        return builder.ToString();
    }

    private static void AppendPendingBytes(StringBuilder builder, System.Collections.Generic.List<byte> bytes)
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
    /// named type elements (for example <c>`a b` Int64</c> in a named tuple, a Nested element or a
    /// JSON typed path). An identifier which needs quoting is enclosed in backticks by the server
    /// and may itself contain spaces, so the enclosed identifier is skipped before looking for the
    /// separator.
    /// </summary>
    /// <param name="str">Element declaration, optionally prefixed with an identifier</param>
    /// <returns>Index of the separator, or -1 if there is none (including an unterminated identifier).</returns>
    public static int IndexOfNameTypeSeparator(this string str)
    {
        if (string.IsNullOrEmpty(str))
            return -1;

        var i = 0;

        if (str[0] == '`')
        {
            for (i++; i < str.Length; i++)
            {
                // The server escapes a backtick inside a quoted identifier as \` ; a hand-written
                // type name may double it instead, the way SQL does.
                if (str[i] == '\\' || (str[i] == '`' && i + 1 < str.Length && str[i + 1] == '`'))
                {
                    i++;
                }
                else if (str[i] == '`')
                {
                    i++;
                    break;
                }
            }

            if (i >= str.Length)
                return -1; // unterminated identifier
        }

        return str.IndexOf(' ', i);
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
