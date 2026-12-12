using System.Collections.Generic;
using System.Text;

namespace ClickHouse.Driver.ADO.Parameters;

/// <summary>
/// Rewrites ADO.NET-style <c>@name</c> placeholders into ClickHouse-native <c>{name:Type}</c> syntax.
/// Only occurrences in code positions are rewritten: quoted strings and identifiers, heredocs,
/// comments and the inline data of INSERT ... FORMAT are left untouched, since the server does not
/// substitute parameters there either.
/// </summary>
internal static class SqlPlaceholderRewriter
{
    /// <summary>
    /// Replaces every <c>@name</c> placeholder found in a code position with its replacement.
    /// </summary>
    /// <param name="sql">The SQL query with @-style placeholders.</param>
    /// <param name="replacements">Replacement text keyed by placeholder, including the leading <c>@</c>.
    /// A placeholder's name is the whole run of word characters after the <c>@</c>, see <see cref="IsWordChar"/>.</param>
    public static string ReplacePlaceholders(string sql, Dictionary<string, string> replacements)
    {
        if (string.IsNullOrEmpty(sql) || replacements == null || replacements.Count == 0)
            return sql;

        StringBuilder builder = null;
        var copiedUpTo = 0;
        var i = 0;
        var end = SqlTextScanner.FindInsertFormatDataStart(sql);

        while (i < end)
        {
            var c = sql[i];

            if (c == '\'' || c == '"' || c == '`')
            {
                i = SqlTextScanner.SkipQuoted(sql, i);
            }
            else if (c == '-' && i + 1 < sql.Length && sql[i + 1] == '-')
            {
                // SQL-style line comment: -- (skip to end of line)
                i = SqlTextScanner.SkipToEndOfLine(sql, i + 2);
            }
            else if (c == '/' && i + 1 < sql.Length && sql[i + 1] == '/')
            {
                // C++-style line comment: // (skip to end of line)
                i = SqlTextScanner.SkipToEndOfLine(sql, i + 2);
            }
            else if (c == '#' && i + 1 < sql.Length && (sql[i + 1] == ' ' || sql[i + 1] == '!'))
            {
                // MySQL-style line comment: only "# " and "#!" start one, a bare "#x" does not
                i = SqlTextScanner.SkipToEndOfLine(sql, i + 2);
            }
            else if (c == '/' && i + 1 < sql.Length && sql[i + 1] == '*')
            {
                // C-style block comment: /* ... */ (skip to closing */)
                i = SqlTextScanner.SkipBlockComment(sql, i + 2);
            }
            else if (c == '$')
            {
                // Heredoc: $$ ... $$ or $tag$ ... $tag$ (-1 when this $ does not open one). A tag that
                // is never closed is not a heredoc either: the server lexes it as an ordinary token,
                // so only that token is skipped and the text after it stays code
                var afterHeredoc = SqlTextScanner.TrySkipHeredoc(sql, i);
                i = afterHeredoc < 0 ? i + 1 : afterHeredoc;
            }
            else if (c == '@' && TryMatchPlaceholder(sql, i, replacements, out var replacement, out var placeholderEnd))
            {
                builder ??= new StringBuilder(sql.Length);
                builder.Append(sql, copiedUpTo, i - copiedUpTo);
                builder.Append(replacement);
                i = placeholderEnd;
                copiedUpTo = i;
            }
            else
            {
                i++;
            }
        }

        if (builder == null)
            return sql;

        builder.Append(sql, copiedUpTo, sql.Length - copiedUpTo);
        return builder.ToString();
    }

    /// <summary>
    /// Looks up the placeholder that starts with the @ at <paramref name="startIndex"/>. Its name is the
    /// whole run of word characters after the @, so @id never matches inside @id_2 or @identifier.
    /// On a miss the caller skips only the @, so a $ right after it can still open a heredoc.
    /// </summary>
    private static bool TryMatchPlaceholder(string sql, int startIndex, Dictionary<string, string> replacements, out string replacement, out int endIndex)
    {
        endIndex = startIndex + 1;
        while (endIndex < sql.Length && IsWordChar(sql[endIndex]))
            endIndex++;

        return replacements.TryGetValue(sql.Substring(startIndex, endIndex - startIndex), out replacement);
    }

    /// <summary>
    /// Determines whether the character is part of a placeholder name. The name is the whole run of
    /// these characters, so a placeholder is not recognized inside a longer name. A $ is part of the name: the server lexes a word as a run of
    /// word characters and dollar signs and accepts $ in a query parameter name, so @id$x names the
    /// single parameter id$x rather than @id followed by $x.
    /// Non-ASCII letters and digits stay part of the name even though the server's lexer is
    /// ASCII-only: such a name cannot be sent as param_&lt;name&gt; at all, so leaving the placeholder
    /// untouched lets the server reject the query instead of silently rewriting it into another one.
    /// </summary>
    private static bool IsWordChar(char c) => char.IsLetterOrDigit(c) || c == '_' || c == '$';
}
