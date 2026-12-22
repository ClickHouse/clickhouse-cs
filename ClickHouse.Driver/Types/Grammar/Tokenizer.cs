using System;
using System.Collections.Generic;
using System.Text;

namespace ClickHouse.Driver.Types.Grammar;

public static class Tokenizer
{
    private static readonly char[] Breaks = [',', '(', ')'];

    /// <summary>
    /// Quote characters ClickHouse uses when formatting a type name: single quotes for string
    /// literals (enum values, timezones), double quotes for an identifier such as a tuple element
    /// name, and backticks for identifiers which need quoting (such as a JSON typed path
    /// containing a space or a comma).
    /// </summary>
    private static readonly char[] Quotes = ['\'', '"', '`'];

    public static IEnumerable<string> GetTokens(string input)
    {
        // The server reads a comment in a type as whitespace, so it is removed before the type is
        // split: structural characters in it must not break a token, and its text is not a type name.
        var text = StripComments(input);

        var start = 0;

        for (var i = 0; i < text.Length; i++)
        {
            var c = text[i];
            if (System.Array.IndexOf(Quotes, c) >= 0)
            {
                i = Math.Min(SkipQuoted(text, i), text.Length) - 1;
                continue;
            }

            // A heredoc is one string literal, e.g. an Enum label written as $$a)$$, so the
            // characters in it are not type syntax
            if (c == '$' && TrySkipHeredoc(text, i, out var afterHeredoc))
            {
                i = afterHeredoc - 1;
                continue;
            }

            if (System.Array.IndexOf(Breaks, c) >= 0)
            {
                if (i > start)
                {
                    // A comment removed between two adjacent characters leaves only a space here.
                    // That is not an argument, so it must not become a token (Tuple(/* c */) has to
                    // stay an empty argument list, and Array(String) /* c */ must not gain a child).
                    var token = text.Substring(start, i - start).Trim();
                    if (token.Length > 0)
                    {
                        yield return token;
                    }
                }

                yield return text.Substring(i, 1);
                start = i + 1;
            }
        }

        if (start < text.Length)
        {
            var tail = text.Substring(start).Trim();
            if (tail.Length > 0)
            {
                yield return tail;
            }
        }
    }

    /// <summary>
    /// Removes comments from a type string, leaving one space in place of a comment that sits
    /// between two non-whitespace characters. Quoted spans and heredocs are copied unchanged.
    /// </summary>
    private static string StripComments(string input)
    {
        StringBuilder builder = null;
        var segmentStart = 0;
        var i = 0;

        while (i < input.Length)
        {
            var c = input[i];

            if (System.Array.IndexOf(Quotes, c) >= 0)
            {
                i = Math.Min(SkipQuoted(input, i), input.Length);
            }
            else if (c == '$' && TrySkipHeredoc(input, i, out var afterHeredoc))
            {
                i = afterHeredoc;
            }
            else if (TrySkipComment(input, i, out var afterComment))
            {
                builder ??= new StringBuilder(input.Length);
                builder.Append(input, segmentStart, i - segmentStart);
                if (i > 0 && !char.IsWhiteSpace(input[i - 1])
                    && afterComment < input.Length && !char.IsWhiteSpace(input[afterComment]))
                {
                    builder.Append(' ');
                }

                i = afterComment;
                segmentStart = i;
            }
            else
            {
                i++;
            }
        }

        if (builder == null)
            return input;

        builder.Append(input, segmentStart, input.Length - segmentStart);
        return builder.ToString();
    }

    /// <summary>
    /// Skips a quoted span starting at its opening quote, honoring both backslash and doubled-quote
    /// escapes. Returns the index after the closing quote, or the input length when unterminated.
    /// </summary>
    private static int SkipQuoted(string input, int startIndex)
    {
        var end = FindQuotedEnd(input, startIndex);
        return end < 0 ? input.Length : end;
    }

    /// <summary>
    /// Finds the index just past a quoted span's closing quote, or -1 when the span is never closed.
    /// </summary>
    internal static int FindQuotedEnd(string input, int startIndex)
    {
        var quote = input[startIndex];
        var i = startIndex + 1;

        while (i < input.Length)
        {
            var c = input[i];

            if (c == '\\')
            {
                i += 2;
            }
            else if (c == quote)
            {
                if (i + 1 < input.Length && input[i + 1] == quote)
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

        return -1;
    }

    /// <summary>
    /// Tries to skip a comment starting at the given position: a nestable C-style block comment, or a
    /// line comment introduced by <c>--</c>, <c>//</c>, <c># </c> or <c>#!</c>. Returns false when no
    /// comment starts here.
    /// </summary>
    private static bool TrySkipComment(string input, int startIndex, out int endIndex)
    {
        endIndex = 0;

        if (startIndex + 1 >= input.Length)
            return false;

        var c = input[startIndex];
        var next = input[startIndex + 1];

        if (c == '/' && next == '*')
        {
            endIndex = SkipBlockComment(input, startIndex + 2);
            return true;
        }

        if ((c == '-' && next == '-') || (c == '/' && next == '/'))
        {
            var newline = input.IndexOf('\n', startIndex + 2);
            endIndex = newline < 0 ? input.Length : newline + 1;
            return true;
        }

        if (c == '#' && (next == ' ' || next == '!'))
        {
            var newline = input.IndexOf('\n', startIndex + 2);
            endIndex = newline < 0 ? input.Length : newline + 1;
            return true;
        }

        return false;
    }

    /// <summary>
    /// Skips a nestable C-style block comment after its opening marker.
    /// Returns the index after the matching closing marker, or the input length when unterminated.
    /// </summary>
    private static int SkipBlockComment(string input, int startIndex)
    {
        var depth = 1;
        var i = startIndex;

        while (i + 1 < input.Length)
        {
            if (input[i] == '/' && input[i + 1] == '*')
            {
                depth++;
                i += 2;
            }
            else if (input[i] == '*' && input[i + 1] == '/')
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

        return input.Length;
    }

    /// <summary>
    /// Tries to skip a heredoc starting at a <c>$</c>: <c>$tag$ ... $tag$</c>, where the tag is empty
    /// or ASCII word characters. Returns false when this <c>$</c> does not open a terminated heredoc,
    /// in which case it is an ordinary character. A heredoc can only begin at a token boundary.
    /// </summary>
    private static bool TrySkipHeredoc(string input, int startIndex, out int endIndex)
        => TryReadHeredoc(input, startIndex, out _, out endIndex);

    /// <summary>
    /// Reads a heredoc starting at a <c>$</c> together with its literal body: the text between the
    /// opening and closing tags. Returns false when this <c>$</c> does not open a terminated heredoc.
    /// </summary>
    internal static bool TryReadHeredoc(string input, int startIndex, out string content, out int endIndex)
    {
        content = null;
        endIndex = 0;

        if (startIndex > 0 && IsTokenChar(input[startIndex - 1]))
            return false;

        var i = startIndex + 1;
        while (i < input.Length && IsTagChar(input[i]))
            i++;

        if (i >= input.Length || input[i] != '$')
            return false;

        var tag = input.Substring(startIndex, i - startIndex + 1);
        var closeIndex = input.IndexOf(tag, i + 1, StringComparison.Ordinal);
        if (closeIndex < 0)
            return false;

        content = input.Substring(i + 1, closeIndex - i - 1);
        endIndex = closeIndex + tag.Length;
        return true;
    }

    private static bool IsTagChar(char c) =>
        (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';

    private static bool IsTokenChar(char c) => IsTagChar(c) || c == '$';
}
