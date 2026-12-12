using System;
using System.Collections.Generic;

namespace ClickHouse.Driver.Tcp.Parameters;

/// <summary>
/// Extracts ClickHouse-native <c>{name:Type}</c> hints while ignoring SQL strings, quoted identifiers,
/// heredocs, comments and the inline data of <c>INSERT ... FORMAT</c>.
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

        // The server does not substitute parameters in the inline data of INSERT ... FORMAT.
        int end = FindInsertFormatDataStart(sql);

        while (i < end)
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
                    if (result.TryGetValue(paramName, out string existingType) && existingType != paramType)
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
    /// Finds where the inline data of an <c>INSERT ... FORMAT &lt;name&gt;</c> statement starts. The server reads
    /// everything after the format name as data and does not substitute parameters there.
    /// </summary>
    /// <param name="sql">The SQL query.</param>
    /// <returns>
    /// The index where the data starts, or the SQL length when the statement has no such data: it is not an
    /// INSERT, it is an INSERT ... VALUES or INSERT ... SELECT, or its format is Values (whose rows are parsed
    /// as SQL expressions, like those of VALUES).
    /// </returns>
    private static int FindInsertFormatDataStart(string sql)
    {
        int i = SkipWhitespaceAndComments(sql, 0);
        int wordEnd = ReadWord(sql, i);
        if (!IsKeyword(sql, i, wordEnd, "INSERT"))
        {
            return sql.Length;
        }

        // The token before the current one decides whether a FORMAT word is the keyword or a name:
        // in INSERT INTO format, INSERT INTO TABLE format and INSERT INTO db.format it is the table name.
        bool previousCanPrecedeTableName = true;
        int depth = 0;
        i = wordEnd;

        while (i < sql.Length)
        {
            char c = sql[i];

            if (char.IsWhiteSpace(c) || StartsComment(sql, i))
            {
                i = SkipWhitespaceAndComments(sql, i);
                continue;
            }

            if (c is '\'' or '"' or '`')
            {
                i = SkipQuotedToken(sql, i);
                previousCanPrecedeTableName = false;
            }
            else if (c == '$')
            {
                i = TrySkipHeredoc(sql, i, out int afterHeredoc) ? afterHeredoc : i + 1;
                previousCanPrecedeTableName = false;
            }
            else if (c == '{')
            {
                // A {name:Type} parameter is one token: a keyword such as {from:Identifier} inside it is a name.
                i = SkipParameter(sql, i);
                previousCanPrecedeTableName = false;
            }
            else if (c == '@')
            {
                // Skipped as one token so that HTTP and TCP find the same data start: as in the HTTP copy,
                // @format in INSERT INTO @format FORMAT Values is not the FORMAT keyword.
                i = ReadWord(sql, i + 1);
                previousCanPrecedeTableName = false;
            }
            else if (c is '(' or ')')
            {
                depth += c == '(' ? 1 : -1;
                i++;
                previousCanPrecedeTableName = false;
            }
            else if (IsWordStart(c))
            {
                wordEnd = ReadWord(sql, i);
                if (depth == 0)
                {
                    // After these keywords the data is SQL expressions (VALUES) in which parameters are valid,
                    // or the statement has no data after a FORMAT clause (except a SELECT that reads input(),
                    // which is not handled).
                    if (IsKeyword(sql, i, wordEnd, "VALUES") || IsKeyword(sql, i, wordEnd, "SELECT") || IsKeyword(sql, i, wordEnd, "WITH"))
                    {
                        return sql.Length;
                    }

                    if (IsKeyword(sql, i, wordEnd, "FROM"))
                    {
                        // INSERT INTO t FROM INFILE has no inline data; INSERT INTO t FROM s starts a SELECT.
                        int next = SkipWhitespaceAndComments(sql, wordEnd);
                        if (!IsKeyword(sql, next, ReadWord(sql, next), "INFILE"))
                        {
                            return sql.Length;
                        }
                    }

                    if (!previousCanPrecedeTableName && IsKeyword(sql, i, wordEnd, "FORMAT"))
                    {
                        int dataStart = TryGetDataStartAfterFormat(sql, wordEnd);
                        if (dataStart >= 0)
                        {
                            return dataStart;
                        }
                    }
                }

                previousCanPrecedeTableName = IsKeyword(sql, i, wordEnd, "INTO")
                    || IsKeyword(sql, i, wordEnd, "TABLE")
                    || IsKeyword(sql, i, wordEnd, "FUNCTION");
                i = wordEnd;
            }
            else
            {
                previousCanPrecedeTableName = c == '.';
                i++;
            }
        }

        return sql.Length;
    }

    /// <summary>
    /// Reads the format name after a FORMAT keyword. Like the server, it skips the spaces, tabs and form feeds
    /// after the name and then one line break.
    /// </summary>
    /// <param name="sql">The SQL query.</param>
    /// <param name="startIndex">The index after the FORMAT keyword.</param>
    /// <returns>
    /// The index where the data starts, the SQL length for the Values format, or -1 when no format name follows
    /// (the word is then not the FORMAT clause, as in PARTITION BY format SELECT ...).
    /// </returns>
    private static int TryGetDataStartAfterFormat(string sql, int startIndex)
    {
        int nameStart = SkipWhitespaceAndComments(sql, startIndex);
        if (nameStart >= sql.Length)
        {
            return -1;
        }

        int nameEnd;
        if (sql[nameStart] is '`' or '"')
        {
            nameEnd = SkipQuotedToken(sql, nameStart);
            if (nameEnd - nameStart == 8 && IsKeyword(sql, nameStart + 1, nameEnd - 1, "Values"))
            {
                return sql.Length;
            }
        }
        else if (IsWordStart(sql[nameStart]))
        {
            nameEnd = ReadWord(sql, nameStart);
            if (IsKeyword(sql, nameStart, nameEnd, "Values"))
            {
                return sql.Length;
            }

            if (IsKeyword(sql, nameStart, nameEnd, "SELECT") || IsKeyword(sql, nameStart, nameEnd, "WITH") || IsKeyword(sql, nameStart, nameEnd, "FROM"))
            {
                return -1;
            }
        }
        else
        {
            return -1;
        }

        int i = nameEnd;
        while (i < sql.Length && sql[i] is ' ' or '\t' or '\f')
        {
            i++;
        }

        if (i < sql.Length && sql[i] == '\r')
        {
            i++;
        }

        if (i < sql.Length && sql[i] == '\n')
        {
            i++;
        }

        return i;
    }

    /// <summary>
    /// Skips a <c>{name:Type}</c> parameter starting at the opening brace. Quoted text in the type, such as an Enum
    /// label, can hold a closing brace.
    /// </summary>
    /// <param name="sql">The SQL query.</param>
    /// <param name="startIndex">The index of the opening brace.</param>
    /// <returns>The index after the closing brace, or the end of the SQL.</returns>
    private static int SkipParameter(string sql, int startIndex)
    {
        int i = startIndex + 1;
        while (i < sql.Length && sql[i] != '}')
        {
            i = sql[i] is '\'' or '"' or '`' ? SkipQuotedToken(sql, i) : i + 1;
        }

        return i < sql.Length ? i + 1 : sql.Length;
    }

    /// <summary>Returns the index of the first character that is not whitespace or part of a comment.</summary>
    /// <param name="sql">The SQL query.</param>
    /// <param name="startIndex">The index to scan from.</param>
    /// <returns>The index of the next token, or the end of the SQL.</returns>
    private static int SkipWhitespaceAndComments(string sql, int startIndex)
    {
        int i = startIndex;
        while (i < sql.Length)
        {
            if (char.IsWhiteSpace(sql[i]))
            {
                i++;
            }
            else if (sql[i] == '/' && i + 1 < sql.Length && sql[i + 1] == '*')
            {
                i = SkipBlockComment(sql, i + 2);
            }
            else if (StartsComment(sql, i))
            {
                i = SkipToEndOfLine(sql, i + 2);
            }
            else
            {
                break;
            }
        }

        return i;
    }

    /// <summary>Reports whether a comment starts at the index: --, //, "# ", "#!" or /*.</summary>
    /// <param name="sql">The SQL query.</param>
    /// <param name="i">The index.</param>
    /// <returns>True when a comment starts at the index.</returns>
    private static bool StartsComment(string sql, int i)
    {
        if (i + 1 >= sql.Length)
        {
            return false;
        }

        char c = sql[i];
        char next = sql[i + 1];
        return (c == '-' && next == '-')
            || (c == '/' && next is '/' or '*')
            || (c == '#' && next is ' ' or '!');
    }

    private static bool IsWordStart(char c) => c is (>= 'a' and <= 'z') or (>= 'A' and <= 'Z') or '_';

    private static int ReadWord(string sql, int startIndex)
    {
        int i = startIndex;
        while (i < sql.Length && IsTokenChar(sql[i]))
        {
            i++;
        }

        return i;
    }

    private static bool IsKeyword(string sql, int start, int end, string keyword) =>
        end - start == keyword.Length && string.Compare(sql, start, keyword, 0, keyword.Length, StringComparison.OrdinalIgnoreCase) == 0;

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
