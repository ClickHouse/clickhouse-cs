using System;
using System.Collections.Generic;
using System.Linq;
using ClickHouse.Driver.Tcp.Types;

namespace ClickHouse.Driver.Tcp.Parameters;

/// <summary>
/// Extracts ClickHouse-native <c>{name:Type}</c> hints while ignoring SQL strings, quoted identifiers,
/// heredocs and comments.
/// </summary>
/// <remarks>
/// Ported from the HTTP scanner because the TCP assembly cannot reference it. Keep the two aligned.
/// </remarks>
internal static class SqlParameterTypeExtractor
{
    /// <summary>Extracts parameter names and types from a SQL query.</summary>
    /// <param name="sql">The SQL query containing parameter placeholders.</param>
    /// <returns>
    /// Parameter names mapped to their types; placeholders without types are omitted.
    /// </returns>
    /// <exception cref="ArgumentException">The same parameter name has two different type hints.</exception>
    public static Dictionary<string, string> ExtractTypeHints(string sql)
    {
        var result = new Dictionary<string, string>();

        if (string.IsNullOrEmpty(sql))
        {
            return result;
        }

        int i = 0;

        while (i < sql.Length)
        {
            char c = sql[i];

            if (c is '\'' or '`' or '"')
            {
                // String literal or quoted identifier.
                i = SkipQuotedToken(sql, i);
            }
            else if (c == '$' && TrySkipHeredoc(sql, i, out int afterHeredoc))
            {
                // Heredoc: $tag$ ... $tag$.
                i = afterHeredoc;
            }
            else if (c == '-' && i + 1 < sql.Length && sql[i + 1] == '-')
            {
                // SQL-style line comment: -- (skip to end of line).
                i = SkipToEndOfLine(sql, i + 2);
            }
            else if (c == '/' && i + 1 < sql.Length && sql[i + 1] == '/')
            {
                // C++-style line comment: // (skip to end of line).
                i = SkipToEndOfLine(sql, i + 2);
            }
            else if (c == '#' && i + 1 < sql.Length && (sql[i + 1] == ' ' || sql[i + 1] == '!'))
            {
                // MySQL-style line comment: only "# " and "#!" start one, a bare "#x" does not.
                i = SkipToEndOfLine(sql, i + 2);
            }
            else if (c == '/' && i + 1 < sql.Length && sql[i + 1] == '*')
            {
                // C-style block comment: /* ... */, nestable (skip to the matching */).
                i = SkipBlockComment(sql, i + 2);
            }
            else if (c == '{')
            {
                (string paramName, string paramType, int endIndex) = TryExtractParameter(sql, i);
                if (paramName != null && paramType != null)
                {
                    if (result.TryGetValue(paramName, out string existingType) && !IsSameType(existingType, paramType))
                    {
                        throw new ArgumentException(
                            $"Parameter '{paramName}' has conflicting type hints: '{existingType}' and '{paramType}'");
                    }

                    result[paramName] = paramType;
                    i = endIndex;
                }
                else
                {
                    i++;
                }
            }
            else
            {
                i++;
            }
        }

        return result;
    }

    /// <summary>
    /// Reports whether two type hints name the same type. Spelling does not matter: spaces inside the
    /// parentheses, the case of the type name and aliases (<c>Bool</c> and <c>Boolean</c>, <c>Int64</c>
    /// and <c>BIGINT</c>) give the same type. Quoted labels, such as Enum values, keep their exact text.
    /// A hint that cannot be parsed is only the same as an identical one.
    /// </summary>
    /// <param name="first">The first type hint.</param>
    /// <param name="second">The second type hint.</param>
    /// <returns>True when both hints name the same type.</returns>
    private static bool IsSameType(string first, string second)
    {
        if (string.Equals(first, second, StringComparison.Ordinal))
        {
            return true;
        }

        try
        {
            return string.Equals(
                Canonicalize(TypeParser.Parse(first), isJsonArgument: false),
                Canonicalize(TypeParser.Parse(second), isJsonArgument: false),
                StringComparison.Ordinal);
        }
        catch (FormatException)
        {
            return false;
        }
    }

    /// <summary>
    /// Canonicalizes one node of a type: a type name, an Enum entry, a named element such as
    /// <c>x Int64</c> in a Tuple, Nested or JSON type, or a setting or SKIP clause of a JSON type.
    /// Only type names and keywords are folded; element names, JSON paths and quoted text are
    /// case-sensitive and keep their exact text.
    /// </summary>
    /// <param name="token">The raw node name.</param>
    /// <param name="isJsonArgument">Whether the node is an argument of a JSON type.</param>
    /// <returns>The canonical text of the node.</returns>
    private static string CanonicalizeToken(string token, bool isJsonArgument)
    {
        token = token.Trim();

        if (token.StartsWith('\''))
        {
            return CanonicalizeEnumEntry(token);
        }

        if (isJsonArgument && TryCanonicalizeJsonClause(token, out string clause))
        {
            return clause;
        }

        if (TypeAliases.TryCanonical(token, out string alias))
        {
            return alias.ToUpperInvariant();
        }

        // Named element or JSON typed path: keep the name as written, fold the type after it.
        int separator = IndexOfNameTypeSeparator(token);
        if (separator > 0)
        {
            return token.Substring(0, separator) + " " + CanonicalizeTypeName(token.Substring(separator + 1).Trim());
        }

        // A JSON argument of no known form is left alone, because it may be a path.
        return isJsonArgument ? token : CanonicalizeTypeName(token);
    }

    /// <summary>Folds the case and alias of a type name; anything quoted is left alone.</summary>
    /// <param name="typeName">The type name.</param>
    /// <returns>The canonical text.</returns>
    private static string CanonicalizeTypeName(string typeName)
        => typeName.Contains('\'') || typeName.Contains('`')
            ? typeName
            : TypeAliases.Canonical(typeName).ToUpperInvariant();

    /// <summary>
    /// Canonicalizes the JSON type arguments which are not typed paths: <c>max_dynamic_paths = N</c>,
    /// <c>max_dynamic_types = N</c>, <c>SKIP path</c> and <c>SKIP REGEXP 'pattern'</c>. The case of the
    /// keywords and the spaces around them do not matter; the path and the pattern keep their exact text.
    /// </summary>
    /// <param name="argument">The JSON type argument.</param>
    /// <param name="canonical">The canonical text, or null when the argument is not such a clause.</param>
    /// <returns>True when the argument is a setting or a SKIP clause.</returns>
    private static bool TryCanonicalizeJsonClause(string argument, out string canonical)
    {
        int equals = argument.IndexOf('=');
        if (equals > 0)
        {
            string setting = argument.Substring(0, equals).Trim().ToLowerInvariant();
            if (setting is "max_dynamic_paths" or "max_dynamic_types")
            {
                canonical = setting + "=" + argument.Substring(equals + 1).Trim();
                return true;
            }
        }

        if (TryReadKeyword(argument, "SKIP", out string path))
        {
            canonical = TryReadKeyword(path, "REGEXP", out string pattern) && pattern.StartsWith('\'')
                ? "SKIP REGEXP " + pattern
                : "SKIP " + path;
            return true;
        }

        canonical = null;
        return false;
    }

    /// <summary>Reads a leading keyword, in any case, that more text follows.</summary>
    /// <param name="text">The text to read.</param>
    /// <param name="keyword">The keyword.</param>
    /// <param name="rest">The text after the keyword, or null when the keyword is not there.</param>
    /// <returns>True when the text starts with the keyword.</returns>
    private static bool TryReadKeyword(string text, string keyword, out string rest)
    {
        rest = null;
        if (!text.StartsWith(keyword, StringComparison.OrdinalIgnoreCase) || text.Length == keyword.Length)
        {
            return false;
        }

        char next = text[keyword.Length];
        if (!char.IsWhiteSpace(next) && next != '\'')
        {
            return false;
        }

        rest = text.Substring(keyword.Length).TrimStart();
        return true;
    }

    /// <summary>Finds the whitespace between a leading element name and its type, skipping a backtick-quoted name.</summary>
    /// <param name="token">The element declaration.</param>
    /// <returns>The index of the separator, or -1 when there is none.</returns>
    private static int IndexOfNameTypeSeparator(string token)
    {
        int start = 0;
        if (token.StartsWith('`'))
        {
            int close = QuotedText.EndOfSpan(token, 0);
            if (close < 0)
            {
                return -1;
            }

            start = close + 1;
        }

        for (int i = start; i < token.Length; i++)
        {
            if (char.IsWhiteSpace(token[i]))
            {
                return i;
            }
        }

        return -1;
    }

    /// <summary>
    /// Canonicalizes an Enum entry such as <c>'a' = 1</c>: spaces around the = do not matter, the
    /// quoted label keeps its exact text.
    /// </summary>
    /// <param name="entry">The entry as written.</param>
    /// <returns>The entry with the spaces around = removed.</returns>
    private static string CanonicalizeEnumEntry(string entry)
    {
        int close = QuotedText.EndOfSpan(entry, 0);
        if (close < 0)
        {
            return entry;
        }

        string rest = entry.Substring(close + 1).Trim();
        return rest.StartsWith('=')
            ? entry.Substring(0, close + 1) + "=" + rest.Substring(1).Trim()
            : entry;
    }

    /// <summary>Canonicalizes a parsed type and its arguments.</summary>
    /// <param name="node">The parsed node.</param>
    /// <param name="isJsonArgument">Whether the node is an argument of a JSON type.</param>
    /// <returns>The canonical text of the type.</returns>
    private static string Canonicalize(TypeNode node, bool isJsonArgument)
    {
        string name = CanonicalizeToken(node.Name, isJsonArgument);

        if (!node.HasArgumentList)
        {
            return name;
        }

        bool isJson = name == "JSON" || name.EndsWith(" JSON", StringComparison.Ordinal);
        return name + "(" + string.Join(",", node.Arguments.Select(argument => Canonicalize(argument, isJson))) + ")";
    }

    /// <summary>Extracts a parameter at the given position, or returns null values when it is invalid.</summary>
    /// <param name="sql">The SQL query.</param>
    /// <param name="startIndex">The index of the opening brace.</param>
    /// <returns>The parameter name, its type, and the index after the closing brace.</returns>
    private static (string Name, string Type, int EndIndex) TryExtractParameter(string sql, int startIndex)
    {
        if (sql[startIndex] != '{')
        {
            return (null, null, 0);
        }

        // Find the colon that separates name from type, searching only within this parameter's own
        // name: it must be a single run of parameter name characters, optionally surrounded by
        // whitespace. Otherwise a brace that is not a type hint, such as one inside a backtick-quoted
        // alias, would consume the colon of a later parameter and silently drop its hint.
        int colonIndex = -1;
        int nameLength = 0;
        bool afterName = false;

        for (int j = startIndex + 1; j < sql.Length; j++)
        {
            char nameChar = sql[j];
            if (nameChar == ':')
            {
                colonIndex = j;
                break;
            }

            if (char.IsWhiteSpace(nameChar))
            {
                afterName = nameLength > 0;
                continue;
            }

            if (afterName || !IsParameterNameChar(nameChar))
            {
                return (null, null, 0);
            }

            nameLength++;
        }

        if (colonIndex < 0)
        {
            return (null, null, 0);
        }

        string paramName = sql[(startIndex + 1)..colonIndex].Trim();
        if (string.IsNullOrEmpty(paramName))
        {
            return (null, null, 0);
        }

        int i = colonIndex + 1;
        int typeStart = i;

        while (i < sql.Length)
        {
            char c = sql[i];

            if (c is '\'' or '`' or '"')
            {
                // Quoted token within the type, e.g. an Enum value or a named tuple element.
                i = SkipQuotedToken(sql, i);
            }
            else if (c == '{')
            {
                // A type definition never contains an opening brace, so this parameter is
                // unterminated and the brace starts a new one.
                return (null, null, 0);
            }
            else if (c == '}')
            {
                string paramType = sql[typeStart..i].Trim();
                if (!string.IsNullOrEmpty(paramType))
                {
                    return (paramName, paramType, i + 1);
                }

                return (null, null, 0);
            }
            else
            {
                i++;
            }
        }

        // Unterminated parameter.
        return (null, null, 0);
    }

    /// <summary>
    /// Reports whether the character can appear in a ClickHouse query parameter name. The server parses
    /// the name as a bare word, which is narrower than an identifier: a quoted identifier such as
    /// <c>{`a`:Int32}</c> or <c>{"a":Int32}</c> is rejected as a syntax error. Only ASCII word characters and $.
    /// </summary>
    /// <param name="c">The character.</param>
    /// <returns>True when the character can appear in a parameter name.</returns>
    private static bool IsParameterNameChar(char c) =>
        (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '$';

    /// <summary>Returns the index after the next newline, or the end of the SQL.</summary>
    /// <param name="sql">The SQL query.</param>
    /// <param name="startIndex">The index to scan from.</param>
    /// <returns>The index after the newline.</returns>
    private static int SkipToEndOfLine(string sql, int startIndex)
    {
        int newlineIndex = sql.IndexOf('\n', startIndex);
        return newlineIndex < 0 ? sql.Length : newlineIndex + 1;
    }

    /// <summary>Skips a nestable C-style block comment, starting after the opening marker.</summary>
    /// <param name="sql">The SQL query.</param>
    /// <param name="startIndex">The index to scan from.</param>
    /// <returns>The index after the matching closing marker, or the end of the SQL.</returns>
    private static int SkipBlockComment(string sql, int startIndex)
    {
        int depth = 1;
        int i = startIndex;

        while (i + 1 < sql.Length)
        {
            if (sql[i] == '/' && sql[i + 1] == '*')
            {
                depth++;
                i += 2;
            }
            else if (sql[i] == '*' && sql[i + 1] == '/')
            {
                i += 2;
                if (--depth == 0)
                {
                    return i;
                }
            }
            else
            {
                i++;
            }
        }

        return sql.Length;
    }

    /// <summary>
    /// Skips a single-quoted string literal or a backtick/double-quote quoted identifier, starting at the
    /// opening quote. Both doubling (<c>''</c>) and backslash (<c>\'</c>) escapes are honored.
    /// </summary>
    /// <param name="sql">The SQL query.</param>
    /// <param name="startIndex">The index of the opening quote.</param>
    /// <returns>The index after the closing quote, or the end of the SQL when unterminated.</returns>
    private static int SkipQuotedToken(string sql, int startIndex)
    {
        char quote = sql[startIndex];
        int i = startIndex + 1;

        while (i < sql.Length)
        {
            char c = sql[i];

            if (c == '\\')
            {
                i += 2;
            }
            else if (c == quote)
            {
                if (i + 1 < sql.Length && sql[i + 1] == quote)
                {
                    i += 2;
                    continue;
                }

                return i + 1;
            }
            else
            {
                i++;
            }
        }

        return sql.Length;
    }

    /// <summary>
    /// Tries to skip a heredoc starting at a <c>$</c>: <c>$tag$ ... $tag$</c>, where the tag is empty or
    /// ASCII word characters. Returns false when this <c>$</c> does not open a terminated heredoc, in which
    /// case it is an ordinary character. A heredoc can only begin at a token boundary, see <see cref="IsTokenChar"/>.
    /// </summary>
    /// <param name="sql">The SQL query.</param>
    /// <param name="startIndex">The index of the dollar sign.</param>
    /// <param name="endIndex">The index after the closing tag.</param>
    /// <returns>True when a terminated heredoc starts here.</returns>
    private static bool TrySkipHeredoc(string sql, int startIndex, out int endIndex)
    {
        endIndex = 0;

        // A $ that continues a token cannot open a heredoc: the server lexes b$c$ as one identifier.
        if (startIndex > 0 && IsTokenChar(sql[startIndex - 1]))
        {
            return false;
        }

        int i = startIndex + 1;
        while (i < sql.Length && IsHeredocTagChar(sql[i]))
        {
            i++;
        }

        if (i >= sql.Length || sql[i] != '$')
        {
            return false;
        }

        string tag = sql[startIndex..(i + 1)];
        int closeIndex = sql.IndexOf(tag, i + 1, StringComparison.Ordinal);
        if (closeIndex < 0)
        {
            return false;
        }

        endIndex = closeIndex + tag.Length;
        return true;
    }

    /// <summary>Reports whether the character can appear in a heredoc tag.</summary>
    /// <param name="c">The character.</param>
    /// <returns>True when the character can appear in a heredoc tag.</returns>
    private static bool IsHeredocTagChar(char c) =>
        (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';

    /// <summary>
    /// Reports whether the character can continue an ordinary token, so that a <c>$</c> following it is part
    /// of that token rather than the start of a heredoc. The server lexes a word token as a run of ASCII word
    /// characters and dollar signs, so <c>b$c$</c> is one identifier and not a heredoc opener. Looking only at
    /// the preceding character misses the case where it ends a literal instead of a word, as in
    /// <c>1$tag$...$tag$</c>, where the server does open a heredoc. That shape places two literals next to each
    /// other, which the server rejects as a syntax error, so no query it accepts is affected.
    /// </summary>
    /// <param name="c">The character.</param>
    /// <returns>True when a dollar sign after this character continues a token.</returns>
    private static bool IsTokenChar(char c) => IsHeredocTagChar(c) || c == '$';
}
