using System;

namespace ClickHouse.Driver.ADO.Parameters;

/// <summary>
/// Low-level helpers for walking SQL text and skipping over regions where parameter placeholders
/// must not be interpreted: quoted strings and identifiers, heredocs and comments.
/// </summary>
internal static class SqlTextScanner
{
    /// <summary>
    /// Skips a quoted region starting at <paramref name="startIndex"/>, which must hold the opening
    /// delimiter (<c>'</c>, <c>"</c> or <c>`</c>). Both backslash escapes and a doubled delimiter
    /// are treated as escapes.
    /// Returns the index of the first character after the closing delimiter,
    /// or sql.Length if the region is unterminated.
    /// </summary>
    public static int SkipQuoted(string sql, int startIndex)
    {
        var delimiter = sql[startIndex];
        var i = startIndex + 1;

        while (i < sql.Length)
        {
            var c = sql[i];

            if (c == '\\')
            {
                i += 2;
                continue;
            }

            if (c == delimiter)
            {
                if (i + 1 < sql.Length && sql[i + 1] == delimiter)
                {
                    i += 2;
                    continue;
                }

                return i + 1;
            }

            i++;
        }

        return sql.Length;
    }

    /// <summary>
    /// Skips a heredoc (<c>$$...$$</c> or <c>$tag$...$tag$</c>) starting at
    /// <paramref name="startIndex"/>, which must hold the leading <c>$</c>.
    /// Returns the index of the first character after the closing tag, or -1 if there is no heredoc
    /// at this position.
    /// An opening tag that is never closed does not start a heredoc: the server falls back to lexing
    /// the whole run of word characters and dollar signs as one ordinary token and keeps parsing the
    /// rest of the query, so the returned index is the one just past that token. Skipping only the
    /// opening tag instead would let its trailing $ be mistaken for the start of a later heredoc.
    /// A heredoc can only begin at a token boundary, see <see cref="IsTokenChar"/>.
    /// </summary>
    public static int TrySkipHeredoc(string sql, int startIndex)
    {
        // A $ that continues a token cannot open a heredoc: the server lexes b$c$ as one identifier
        if (startIndex > 0 && IsTokenChar(sql[startIndex - 1]))
            return -1;

        var i = startIndex + 1;
        while (i < sql.Length && IsTagChar(sql[i]))
            i++;

        if (i >= sql.Length || sql[i] != '$')
            return -1;

        var tag = sql.Substring(startIndex, i - startIndex + 1);
        var endIndex = sql.IndexOf(tag, i + 1, StringComparison.Ordinal);
        if (endIndex >= 0)
            return endIndex + tag.Length;

        // Unterminated: skip the ordinary token the server lexes instead
        i++;
        while (i < sql.Length && (IsTagChar(sql[i]) || sql[i] == '$'))
            i++;

        return i;
    }

    /// <summary>
    /// Skips to the end of a line
    /// Returns the index of the first character after the newline, or sql.Length if no newline found.
    /// </summary>
    public static int SkipToEndOfLine(string sql, int startIndex)
    {
        var newlineIndex = sql.IndexOf('\n', startIndex);
        return newlineIndex < 0 ? sql.Length : newlineIndex + 1;
    }

    /// <summary>
    /// Skips a nestable C-style block comment (after the opening /*), matching the server lexer:
    /// an inner /* opens a new level, so the comment ends only at the */ that closes the outermost one.
    /// Returns the index of the first character after the matching */, or sql.Length if not found.
    /// </summary>
    public static int SkipBlockComment(string sql, int startIndex)
    {
        var depth = 1;
        var i = startIndex;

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
                    return i;
            }
            else
            {
                i++;
            }
        }

        return sql.Length;
    }

    /// <summary>
    /// Finds where the inline data of an <c>INSERT ... FORMAT &lt;name&gt;</c> statement starts. The server
    /// reads everything after the format name as data and does not substitute parameters there, so the
    /// placeholder scanners must stop at this index.
    /// Returns sql.Length when the statement has no such data: it is not an INSERT, it is an
    /// INSERT ... VALUES or INSERT ... SELECT, or its format is Values (whose rows are parsed as SQL
    /// expressions, like those of VALUES).
    /// </summary>
    public static int FindInsertFormatDataStart(string sql)
    {
        if (string.IsNullOrEmpty(sql))
            return 0;

        var i = SkipWhitespaceAndComments(sql, 0);
        var wordEnd = ReadWord(sql, i);
        if (!IsKeyword(sql, i, wordEnd, "INSERT"))
            return sql.Length;

        // The token before the current one decides whether a FORMAT word is the keyword or a name:
        // in INSERT INTO format, INSERT INTO TABLE format and INSERT INTO db.format it is the table name
        var previousCanPrecedeTableName = true;
        var depth = 0;
        i = wordEnd;

        while (i < sql.Length)
        {
            var c = sql[i];

            if (char.IsWhiteSpace(c) || StartsComment(sql, i))
            {
                i = SkipWhitespaceAndComments(sql, i);
                continue;
            }

            if (c == '\'' || c == '"' || c == '`')
            {
                i = SkipQuoted(sql, i);
                previousCanPrecedeTableName = false;
            }
            else if (c == '$')
            {
                var afterHeredoc = TrySkipHeredoc(sql, i);
                i = afterHeredoc < 0 ? i + 1 : afterHeredoc;
                previousCanPrecedeTableName = false;
            }
            else if (c == '{')
            {
                // A {name:Type} parameter is one token: a keyword such as {from:Identifier} inside it is a name
                i = SkipParameter(sql, i);
                previousCanPrecedeTableName = false;
            }
            else if (c == '@')
            {
                // An @name placeholder is one token too, as in INSERT INTO @format FORMAT Values (@id)
                i = ReadWord(sql, i + 1);
                previousCanPrecedeTableName = false;
            }
            else if (c == '(')
            {
                depth++;
                i++;
                previousCanPrecedeTableName = false;
            }
            else if (c == ')')
            {
                depth--;
                i++;
                previousCanPrecedeTableName = false;
            }
            else if (IsWordStart(c))
            {
                wordEnd = ReadWord(sql, i);
                if (depth == 0)
                {
                    // After these keywords the data is SQL expressions (VALUES) in which parameters are
                    // valid, or the statement has no data after a FORMAT clause (except a SELECT that
                    // reads input(), which is not handled)
                    if (IsKeyword(sql, i, wordEnd, "VALUES") || IsKeyword(sql, i, wordEnd, "SELECT") || IsKeyword(sql, i, wordEnd, "WITH"))
                        return sql.Length;

                    if (IsKeyword(sql, i, wordEnd, "FROM"))
                    {
                        // INSERT INTO t FROM INFILE has no inline data; INSERT INTO t FROM s starts a SELECT
                        var next = SkipWhitespaceAndComments(sql, wordEnd);
                        if (!IsKeyword(sql, next, ReadWord(sql, next), "INFILE"))
                            return sql.Length;
                    }

                    if (!previousCanPrecedeTableName && IsKeyword(sql, i, wordEnd, "FORMAT"))
                    {
                        var dataStart = TryGetDataStartAfterFormat(sql, wordEnd);
                        if (dataStart >= 0)
                            return dataStart;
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
    /// Reads the format name after a FORMAT keyword that ends at <paramref name="startIndex"/>.
    /// Returns the index where the data starts, sql.Length for the Values format, or -1 when no format
    /// name follows (the word is then not the FORMAT clause, as in PARTITION BY format SELECT ...).
    /// Like the server, it skips the spaces, tabs and form feeds after the name and then one line break.
    /// </summary>
    private static int TryGetDataStartAfterFormat(string sql, int startIndex)
    {
        var nameStart = SkipWhitespaceAndComments(sql, startIndex);
        if (nameStart >= sql.Length)
            return -1;

        int nameEnd;
        if (sql[nameStart] == '`' || sql[nameStart] == '"')
        {
            nameEnd = SkipQuoted(sql, nameStart);
            if (nameEnd - nameStart == 8 && IsKeyword(sql, nameStart + 1, nameEnd - 1, "Values"))
                return sql.Length;
        }
        else if (IsWordStart(sql[nameStart]))
        {
            nameEnd = ReadWord(sql, nameStart);
            if (IsKeyword(sql, nameStart, nameEnd, "Values"))
                return sql.Length;
            if (IsKeyword(sql, nameStart, nameEnd, "SELECT") || IsKeyword(sql, nameStart, nameEnd, "WITH") || IsKeyword(sql, nameStart, nameEnd, "FROM"))
                return -1;
        }
        else
        {
            return -1;
        }

        var i = nameEnd;
        while (i < sql.Length && (sql[i] == ' ' || sql[i] == '\t' || sql[i] == '\f'))
            i++;
        if (i < sql.Length && sql[i] == '\r')
            i++;
        if (i < sql.Length && sql[i] == '\n')
            i++;
        return i;
    }

    /// <summary>
    /// Skips a {name:Type} parameter starting at the opening brace. Quoted text in the type, such as an
    /// Enum label, can hold a closing brace. Returns the index after the closing brace, or sql.Length.
    /// </summary>
    private static int SkipParameter(string sql, int startIndex)
    {
        var i = startIndex + 1;
        while (i < sql.Length && sql[i] != '}')
            i = sql[i] == '\'' || sql[i] == '"' || sql[i] == '`' ? SkipQuoted(sql, i) : i + 1;
        return i < sql.Length ? i + 1 : sql.Length;
    }

    private static int SkipWhitespaceAndComments(string sql, int startIndex)
    {
        var i = startIndex;
        while (i < sql.Length)
        {
            if (char.IsWhiteSpace(sql[i]))
                i++;
            else if (sql[i] == '/' && i + 1 < sql.Length && sql[i + 1] == '*')
                i = SkipBlockComment(sql, i + 2);
            else if (StartsComment(sql, i))
                i = SkipToEndOfLine(sql, i + 2);
            else
                break;
        }

        return i;
    }

    /// <summary>Determines whether a comment starts at the index: --, //, "# ", "#!" or /*.</summary>
    private static bool StartsComment(string sql, int i)
    {
        if (i + 1 >= sql.Length)
            return false;

        var c = sql[i];
        var next = sql[i + 1];
        return (c == '-' && next == '-')
            || (c == '/' && (next == '/' || next == '*'))
            || (c == '#' && (next == ' ' || next == '!'));
    }

    private static bool IsWordStart(char c) => c is (>= 'a' and <= 'z') or (>= 'A' and <= 'Z') or '_';

    private static int ReadWord(string sql, int startIndex)
    {
        var i = startIndex;
        while (i < sql.Length && IsTokenChar(sql[i]))
            i++;
        return i;
    }

    private static bool IsKeyword(string sql, int start, int end, string keyword) =>
        end - start == keyword.Length && string.Compare(sql, start, keyword, 0, keyword.Length, StringComparison.OrdinalIgnoreCase) == 0;

    private static bool IsTagChar(char c) => c is (>= 'a' and <= 'z') or (>= 'A' and <= 'Z') or (>= '0' and <= '9') or '_';

    /// <summary>
    /// Determines whether the character can continue an ordinary token, so that a $ following it is
    /// part of that token rather than the start of a heredoc. The server lexes a word token as a run
    /// of ASCII word characters and dollar signs, so b$c$ is one identifier and not a heredoc opener.
    /// Looking only at the preceding character misses the case where it ends a literal instead of a
    /// word, as in 1$tag$...$tag$ or $$a$$$tag$...$tag$, where the server does open a heredoc. Both
    /// shapes place two literals next to each other, which the server rejects as a syntax error, so
    /// no query it accepts is affected.
    /// </summary>
    private static bool IsTokenChar(char c) => IsTagChar(c) || c == '$';
}
