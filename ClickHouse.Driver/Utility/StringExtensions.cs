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

        var builder = new StringBuilder(str.Length - 2);
        for (var i = 1; i < str.Length - 1; i++)
        {
            var c = str[i];
            if (c != '\\' || i == str.Length - 2)
            {
                builder.Append(c);
                continue;
            }

            c = str[++i];
            builder.Append(c switch
            {
                'n' => '\n',
                't' => '\t',
                'r' => '\r',
                '0' => '\0',
                'a' => '\a',
                'b' => '\b',
                'f' => '\f',
                'v' => '\v',
                _ => c, // \\, \`, \' and anything else stand for the character itself
            });
        }

        return builder.ToString();
    }

    /// <summary>
    /// Decodes a JSON typed path, for example <c>`a`.`b`</c> in <c>JSON(`a`.`b` Int64)</c>.
    /// The server joins the parts of a path with a dot and quotes each part only where it needs
    /// quoting, so the text is split at the dots outside a quoted part and each part is unquoted
    /// on its own. Text with no quoted part is returned unchanged.
    /// </summary>
    /// <param name="str">Path text, which may quote any of its parts</param>
    /// <returns>Bare path, with the parts joined by dots</returns>
    public static string DiscloseJsonPath(this string str)
    {
        if (string.IsNullOrEmpty(str))
            return str;

        var builder = new StringBuilder(str.Length);
        var start = 0;
        var i = 0;

        while (i < str.Length)
        {
            if (str[i] == '`')
            {
                i = SkipQuotedIdentifier(str, i);
                if (i < 0)
                    return str.DiscloseColumnName(); // unterminated quote: read it as one identifier
                continue;
            }

            if (str[i] == '.')
            {
                builder.Append(str.Substring(start, i - start).DiscloseColumnName()).Append('.');
                start = i + 1;
            }

            i++;
        }

        return builder.Append(str.Substring(start).DiscloseColumnName()).ToString();
    }

    /// <summary>
    /// Finds the space separating the identifier (or dot-separated path of identifiers) from the
    /// type which follows it, as used by named type elements (for example <c>`a b` Int64</c> in a
    /// named tuple, a Nested element or a JSON typed path). An identifier which needs quoting is
    /// enclosed in backticks by the server and may itself contain spaces, so quoted identifiers are
    /// skipped wherever they appear before looking for the separator.
    /// </summary>
    /// <param name="str">Element declaration, optionally prefixed with an identifier</param>
    /// <returns>Index of the separator, or -1 if there is none (including an unterminated identifier).</returns>
    public static int IndexOfNameTypeSeparator(this string str)
    {
        if (string.IsNullOrEmpty(str))
            return -1;

        for (var i = 0; i < str.Length;)
        {
            if (str[i] == '`')
            {
                i = SkipQuotedIdentifier(str, i);
                if (i < 0)
                    return -1; // unterminated identifier
                continue;
            }

            if (str[i] == ' ')
                return i;

            i++;
        }

        return -1;
    }

    /// <summary>
    /// Skips a backtick-quoted identifier.
    /// </summary>
    /// <param name="str">Text holding the identifier</param>
    /// <param name="start">Index of the opening backtick</param>
    /// <returns>Index just past the closing backtick, or -1 if the identifier is unterminated.</returns>
    private static int SkipQuotedIdentifier(string str, int start)
    {
        for (var i = start + 1; i < str.Length; i++)
        {
            // The server escapes a backtick inside a quoted identifier as \` ; a hand-written
            // type name may double it instead, the way SQL does.
            if (str[i] == '\\' || (str[i] == '`' && i + 1 < str.Length && str[i + 1] == '`'))
            {
                i++;
            }
            else if (str[i] == '`')
            {
                return i + 1;
            }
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
