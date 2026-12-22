using System;
using System.Collections.Generic;
using System.Text;

namespace ClickHouse.Driver.Tcp.Types;

/// <summary>
/// Splits a ClickHouse type string into tokens for <see cref="TypeParser"/>: the structural characters
/// <c>(</c>, <c>)</c>, <c>,</c> each as their own token, and the (trimmed) runs between them as identifier
/// tokens. Quoted spans are opaque, and whitespace-only runs produce no token.
/// </summary>
internal static class TypeTokenizer
{
    private static readonly char[] Breaks = [',', '(', ')'];

    /// <summary>Tokenizes a type string.</summary>
    /// <param name="input">The type string.</param>
    /// <returns>The token sequence, in source order.</returns>
    /// <exception cref="FormatException">A quoted span is never closed.</exception>
    public static IEnumerable<string> Tokenize(string input)
    {
        // The server reads a comment in a type as whitespace, so it is removed before the type is
        // split: structural characters in it must not break a token, and its text is not a type name.
        string text = StripComments(input);
        int start = 0;

        for (int i = 0; i < text.Length; i++)
        {
            char c = text[i];
            if (IsQuote(c))
            {
                int close = QuotedText.EndOfSpan(text, i);
                if (close < 0)
                {
                    throw new FormatException(
                        $"Malformed type string '{input}': unterminated quoted span (a {c} was never closed).");
                }

                i = close;
                continue;
            }

            // A heredoc is one string literal, e.g. an Enum label written as $$a)$$, so the
            // characters in it are not type syntax.
            if (c == '$' && TrySkipHeredoc(text, i, out int afterHeredoc))
            {
                i = afterHeredoc - 1;
                continue;
            }

            if (Array.IndexOf(Breaks, c) >= 0)
            {
                string token = text.Substring(start, i - start).Trim();
                if (token.Length > 0)
                {
                    yield return token;
                }

                yield return text.Substring(i, 1);
                start = i + 1;
            }
        }

        if (start < text.Length)
        {
            string tail = text.Substring(start).Trim();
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
    /// <param name="input">The type string.</param>
    /// <returns>The type string without comments.</returns>
    private static string StripComments(string input)
    {
        StringBuilder builder = null;
        int segmentStart = 0;
        int i = 0;

        while (i < input.Length)
        {
            char c = input[i];

            if (IsQuote(c))
            {
                int close = QuotedText.EndOfSpan(input, i);
                i = close < 0 ? input.Length : close + 1;
            }
            else if (c == '$' && TrySkipHeredoc(input, i, out int afterHeredoc))
            {
                i = afterHeredoc;
            }
            else if (TrySkipComment(input, i, out int afterComment))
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
        {
            return input;
        }

        builder.Append(input, segmentStart, input.Length - segmentStart);
        return builder.ToString();
    }

    /// <summary>Skips a comment at the given position, of the forms the server accepts.</summary>
    /// <param name="input">The type string.</param>
    /// <param name="startIndex">The index to scan from.</param>
    /// <param name="endIndex">The index after the comment.</param>
    /// <returns>True when a comment starts here.</returns>
    private static bool TrySkipComment(string input, int startIndex, out int endIndex)
    {
        endIndex = 0;

        if (startIndex + 1 >= input.Length)
        {
            return false;
        }

        char c = input[startIndex];
        char next = input[startIndex + 1];

        if (c == '/' && next == '*')
        {
            endIndex = SkipBlockComment(input, startIndex + 2);
            return true;
        }

        if ((c == '-' && next == '-') || (c == '/' && next == '/'))
        {
            int newline = input.IndexOf('\n', startIndex + 2);
            endIndex = newline < 0 ? input.Length : newline + 1;
            return true;
        }

        // MySQL-style line comment: only "# " and "#!" start one, a bare "#x" does not.
        if (c == '#' && (next == ' ' || next == '!'))
        {
            int newline = input.IndexOf('\n', startIndex + 2);
            endIndex = newline < 0 ? input.Length : newline + 1;
            return true;
        }

        return false;
    }

    /// <summary>Skips a nestable C-style block comment after its opening marker.</summary>
    /// <param name="input">The type string.</param>
    /// <param name="startIndex">The index after the opening marker.</param>
    /// <returns>The index after the matching closing marker, or the end of the string.</returns>
    private static int SkipBlockComment(string input, int startIndex)
    {
        int depth = 1;
        int i = startIndex;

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
                {
                    return i;
                }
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
    /// <param name="input">The type string.</param>
    /// <param name="startIndex">The index of the dollar sign.</param>
    /// <param name="endIndex">The index after the closing tag.</param>
    /// <returns>True when a terminated heredoc starts here.</returns>
    private static bool TrySkipHeredoc(string input, int startIndex, out int endIndex)
        => TryReadHeredoc(input, startIndex, out _, out endIndex);

    /// <summary>
    /// Reads a heredoc starting at a <c>$</c> together with its literal body: the text between the
    /// opening and closing tags. Returns false when this <c>$</c> does not open a terminated heredoc.
    /// </summary>
    /// <param name="input">The type string.</param>
    /// <param name="startIndex">The index of the dollar sign.</param>
    /// <param name="content">The literal body, without its tags; null when this is not a heredoc.</param>
    /// <param name="endIndex">The index after the closing tag.</param>
    /// <returns>True when a terminated heredoc starts here.</returns>
    internal static bool TryReadHeredoc(string input, int startIndex, out string content, out int endIndex)
    {
        content = null;
        endIndex = 0;

        if (startIndex > 0 && IsTokenChar(input[startIndex - 1]))
        {
            return false;
        }

        int i = startIndex + 1;
        while (i < input.Length && IsTagChar(input[i]))
        {
            i++;
        }

        if (i >= input.Length || input[i] != '$')
        {
            return false;
        }

        string tag = input[startIndex..(i + 1)];
        int closeIndex = input.IndexOf(tag, i + 1, StringComparison.Ordinal);
        if (closeIndex < 0)
        {
            return false;
        }

        content = input[(i + 1)..closeIndex];
        endIndex = closeIndex + tag.Length;
        return true;
    }

    /// <summary>
    /// Whether a character opens a quoted span the server treats as opaque: a string literal or an
    /// identifier in single, double, or backtick quotes.
    /// </summary>
    private static bool IsQuote(char c) => c is '\'' or '"' or '`';

    private static bool IsTagChar(char c) =>
        (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';

    private static bool IsTokenChar(char c) => IsTagChar(c) || c == '$';
}
