using System;
using System.Collections.Generic;
using System.Text;

namespace ClickHouse.Driver.Tcp.Types;

/// <summary>
/// Scans and decodes quoted identifiers and enum labels in ClickHouse type strings.
/// Supports ClickHouse character, hexadecimal, backslash, and doubled-quote escapes.
/// </summary>
internal static class QuotedText
{
    /// <summary>Finds the closing quote without decoding the span.</summary>
    /// <param name="input">The text to scan.</param>
    /// <param name="openIndex">The opening quote index.</param>
    /// <returns>The index of the closing quote, or -1 when the span is never closed.</returns>
    public static int EndOfSpan(string input, int openIndex) => Scan(input, openIndex, decoded: null);

    /// <summary>Reads a quoted span and decodes its escapes.</summary>
    /// <param name="input">The text to scan.</param>
    /// <param name="openIndex">The opening quote index.</param>
    /// <param name="text">The decoded text without its quotes, or null when the span is never closed.</param>
    /// <param name="end">The index just past the closing quote, or the input length when the span is never closed.</param>
    /// <returns>True when the span is closed.</returns>
    public static bool TryRead(string input, int openIndex, out string text, out int end)
    {
        var decoded = new List<byte>();
        int close = Scan(input, openIndex, decoded);
        if (close < 0)
        {
            text = null;
            end = input.Length;
            return false;
        }

        text = DecodeUtf8PreservingInvalidBytes(decoded);
        end = close + 1;
        return true;
    }

    // Invalid UTF-8 bytes must not collapse to the replacement character: \x80 and \x81 are distinct
    // labels to the server, so ordinal-only operations and duplicate checks need to tell them apart.
    internal static string DecodeUtf8PreservingInvalidBytes(List<byte> bytes)
    {
        var builder = new StringBuilder(bytes.Count);
        var index = 0;
        while (index < bytes.Count)
        {
            if (TryDecodeRune(bytes, index, out string rune, out int consumed))
            {
                builder.Append(rune);
                index += consumed;
                continue;
            }

            builder.Append((char)(0xE000 + bytes[index]));
            index++;
        }

        return builder.ToString();
    }

    private static bool TryDecodeRune(List<byte> bytes, int index, out string rune, out int consumed)
    {
        byte first = bytes[index];
        if (first < 0x80)
        {
            rune = ((char)first).ToString();
            consumed = 1;
            return true;
        }

        int length;
        int codePoint;
        if (first is >= 0xC2 and <= 0xDF)
        {
            length = 2;
            codePoint = first & 0x1F;
        }
        else if (first is >= 0xE0 and <= 0xEF)
        {
            length = 3;
            codePoint = first & 0x0F;
        }
        else if (first is >= 0xF0 and <= 0xF4)
        {
            length = 4;
            codePoint = first & 0x07;
        }
        else
        {
            rune = null;
            consumed = 0;
            return false;
        }

        if (index + length > bytes.Count)
        {
            rune = null;
            consumed = 0;
            return false;
        }

        for (int offset = 1; offset < length; offset++)
        {
            byte next = bytes[index + offset];
            if ((next & 0xC0) != 0x80)
            {
                rune = null;
                consumed = 0;
                return false;
            }

            codePoint = (codePoint << 6) | (next & 0x3F);
        }

        // Reject overlong forms, surrogates, and code points above U+10FFFF.
        if ((length == 2 && codePoint < 0x80)
            || (length == 3 && codePoint < 0x800)
            || (length == 4 && codePoint < 0x10000)
            || codePoint > 0x10FFFF
            || (codePoint >= 0xD800 && codePoint <= 0xDFFF))
        {
            rune = null;
            consumed = 0;
            return false;
        }

        rune = char.ConvertFromUtf32(codePoint);
        consumed = length;
        return true;
    }

    /// <summary>Scans one quoted span.</summary>
    /// <param name="input">The text to scan.</param>
    /// <param name="openIndex">The index of the opening quote character.</param>
    /// <param name="decoded">Receives the decoded UTF-8 bytes, or null to scan only.</param>
    /// <returns>The index of the closing quote, or -1 when the span is never closed.</returns>
    private static int Scan(string input, int openIndex, List<byte> decoded)
    {
        char quote = input[openIndex];
        for (int i = openIndex + 1; i < input.Length; i++)
        {
            char c = input[i];
            if (c == quote)
            {
                if (i + 1 < input.Length && input[i + 1] == quote)
                {
                    decoded?.Add((byte)quote);
                    i++;
                    continue;
                }

                return i;
            }

            if (c == '\\' && i + 1 < input.Length)
            {
                i = AppendEscape(input, i, decoded);
                continue;
            }

            if (decoded is not null)
            {
                i = AppendUtf8(input, i, decoded);
            }
        }

        return -1;
    }

    /// <summary>Appends the UTF-8 bytes of the unescaped character at <paramref name="index"/>.</summary>
    /// <param name="input">The text to scan.</param>
    /// <param name="index">The index of the character.</param>
    /// <param name="decoded">Receives the bytes.</param>
    /// <returns>The index of the character's last UTF-16 code unit.</returns>
    private static int AppendUtf8(string input, int index, List<byte> decoded)
    {
        char c = input[index];
        if (c < 0x80)
        {
            decoded.Add((byte)c);
            return index;
        }

        int length = char.IsHighSurrogate(c) && index + 1 < input.Length && char.IsLowSurrogate(input[index + 1]) ? 2 : 1;
        Span<byte> buffer = stackalloc byte[4];
        int count = Encoding.UTF8.GetBytes(input.AsSpan(index, length), buffer);
        for (int k = 0; k < count; k++)
        {
            decoded.Add(buffer[k]);
        }

        return index + length - 1;
    }

    /// <summary>Decodes one escape sequence.</summary>
    /// <param name="input">The text to scan.</param>
    /// <param name="backslash">The index of the backslash.</param>
    /// <param name="decoded">Receives decoded UTF-8 bytes, or null to scan only.</param>
    /// <returns>The index of the sequence's last character.</returns>
    private static int AppendEscape(string input, int backslash, List<byte> decoded)
    {
        char c = input[backslash + 1];
        if (c == 'x'
            && backslash + 3 < input.Length
            && TryHexDigit(input[backslash + 2], out int high)
            && TryHexDigit(input[backslash + 3], out int low))
        {
            // One byte of the label: the server decodes the label bytes as UTF-8.
            decoded?.Add((byte)((high << 4) | low));
            return backslash + 3;
        }

        switch (c)
        {
            case 'a': decoded?.Add((byte)'\a'); break;
            case 'b': decoded?.Add((byte)'\b'); break;
            case 'e': decoded?.Add(0x1B); break;
            case 'f': decoded?.Add((byte)'\f'); break;
            case 'n': decoded?.Add((byte)'\n'); break;
            case 'r': decoded?.Add((byte)'\r'); break;
            case 't': decoded?.Add((byte)'\t'); break;
            case 'v': decoded?.Add((byte)'\v'); break;
            case '0': decoded?.Add(0); break;
            case '\\' or '\'' or '"' or '`' or '/': decoded?.Add((byte)c); break;

            // Preserve unknown escapes, matching the server lexer.
            default:
                decoded?.Add((byte)'\\');
                if (decoded is not null)
                {
                    return AppendUtf8(input, backslash + 1, decoded);
                }
                break;
        }

        return backslash + 1;
    }

    /// <summary>Reads one hexadecimal digit.</summary>
    /// <param name="c">The character.</param>
    /// <param name="value">The digit's value.</param>
    /// <returns>True when <paramref name="c"/> is a hexadecimal digit.</returns>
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
}
