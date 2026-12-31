using System;
using System.Globalization;

namespace ClickHouse.Driver.Common;

/// <summary>
/// Reads the digits of decimal text with the sign, the decimal separator and the digit groups of a number format.
/// </summary>
/// <remarks>
/// The text is read in place, as spans: the only allocation is the string of digits that the caller gets.
/// This code runs for each string value of a Decimal or float column in an insert, so it must not allocate
/// a string for each step.
/// </remarks>
internal static class DecimalText
{
    /// <summary>
    /// The largest exponent that the text can have. 10^1000 is far above the range of Decimal256, and a
    /// larger exponent would only allocate a large number before the server rejects it.
    /// </summary>
    private const int MaxExponent = 1000;

    /// <summary>The longest text that is read with buffers on the stack.</summary>
    private const int StackLimit = 256;

    // Separators that look the same to a person. A culture writes one of them, but text from an other
    // system, an older version of the culture data or a keyboard has an other one.
    private const string SpaceSeparators = " \u00A0\u202F";
    private const string ApostropheSeparators = "'\u2019";

    // Marks that some cultures put before the sign, for example "\u200E-" in he-IL. They are not visible,
    // so text that a person types does not have them.
    private const string BidiMarks = "\u200E\u200F\u061C";

    // Groups that every culture reads: of three digits, and of the Indian system (three digits, then two).
    // A number with one separator matches them only with a last group of three digits, so they add no
    // reading of a decimal separator as a thousands separator.
    private static readonly int[] GroupsOfThree = { 3 };
    private static readonly int[] IndianGroups = { 3, 2 };

    /// <summary>
    /// Reads the digits of a decimal number in the invariant form.
    /// </summary>
    /// <param name="text">The text to read.</param>
    /// <param name="digits">A '-' when the number is negative, then the integer digits, then the fractional digits.</param>
    /// <param name="scale">The number of fractional digits.</param>
    /// <returns>True when <paramref name="text"/> is one number in the invariant form; otherwise false.</returns>
    public static bool TryGetInvariantDigits(string text, out string digits, out int scale)
        => TryGetDigits(text, NumberFormatInfo.InvariantInfo, out digits, out scale);

    /// <summary>
    /// Reads the digits of a decimal number written with the sign, the decimal separator, the thousands
    /// separator and the currency symbol of <paramref name="format"/>.
    /// </summary>
    /// <param name="text">The text to read.</param>
    /// <param name="format">The format that supplies the sign, the separators and the digit groups.</param>
    /// <param name="digits">A '-' when the number is negative, then the integer digits, then the fractional digits.</param>
    /// <param name="scale">The number of fractional digits.</param>
    /// <returns>True when <paramref name="text"/> is one number in that format; otherwise false.</returns>
    /// <remarks>
    /// <para>
    /// The text has the forms that <see cref="NumberStyles.Any"/> reads: leading and trailing whitespace, a
    /// leading or trailing sign or parentheses, a currency symbol, a decimal separator, thousands separators
    /// and an exponent. The integer part or the fractional part can be empty, but not both.
    /// </para>
    /// <para>
    /// Unlike <see cref="NumberStyles.Any"/>, the thousands separator is read only between digit groups of the
    /// size that <paramref name="format"/> writes, of three digits, or of the Indian system (three digits, then
    /// two): the first group can be shorter, each next group has the exact size, and one separator can follow
    /// the last group. So "1,5" is not 15 in the invariant form: that text is 1.5 in many cultures, and reading
    /// it as 15 gives a wrong number with no error.
    /// </para>
    /// <para>
    /// The sign can also be ASCII '-' or '+', and a space, a no-break space and a narrow no-break space are
    /// the same thousands separator, as are ' and ’.
    /// </para>
    /// </remarks>
    public static bool TryGetDigits(string text, NumberFormatInfo format, out string digits, out int scale)
    {
        digits = null;
        scale = 0;
        if (text is null || format is null)
        {
            return false;
        }

        // NUL characters at the end, after any whitespace, are not part of the number: .NET number parsing,
        // which Convert.ToDecimal and Convert.ToDouble use, reads "1.5\0" as 1.5.
        ReadOnlySpan<char> body = text.AsSpan().TrimEnd('\0').Trim();
        bool negative = false;
        bool hasSign = false;

        if (body.Length >= 2 && body[0] == '(' && body[body.Length - 1] == ')')
        {
            negative = true;
            hasSign = true;
            body = body.Slice(1, body.Length - 2).Trim();
        }

        bool hasCurrency = false;
        StripAffixes(ref body, format, atStart: true, ref negative, ref hasSign, ref hasCurrency);
        StripAffixes(ref body, format, atStart: false, ref negative, ref hasSign, ref hasCurrency);
        if (body.IsEmpty)
        {
            return false;
        }

        int exponent = 0;
        int exponentIndex = body.IndexOfAny('e', 'E');
        if (exponentIndex >= 0)
        {
            if (!TryParseExponent(body.Slice(exponentIndex + 1), format, out exponent))
            {
                return false;
            }

            body = body.Slice(0, exponentIndex);
        }

        // Text with the currency symbol has the currency separators, which differ in some cultures:
        // in en-DE, 1234.5 is "1.234,50" as a number and "€1,234.50" as an amount.
        string separator = hasCurrency ? format.CurrencyDecimalSeparator : format.NumberDecimalSeparator;
        string groupSeparator = hasCurrency ? format.CurrencyGroupSeparator : format.NumberGroupSeparator;
        int[] groupSizes = hasCurrency ? format.CurrencyGroupSizes : format.NumberGroupSizes;

        ReadOnlySpan<char> integerPart = body;
        ReadOnlySpan<char> fractionalPart = default;
        bool hasSeparator = false;

        // In a few cultures, for example mn-Mong-MN, the decimal separator is also the thousands separator,
        // and the culture writes "1,500" for 1.5 and for 1500. The first separator is the decimal separator,
        // as before: the text of a culture that the caller names is read as it always was.
        if (separator.Length > 0)
        {
            int separatorIndex = body.IndexOf(separator.AsSpan(), StringComparison.Ordinal);
            if (separatorIndex >= 0)
            {
                hasSeparator = true;
                integerPart = body.Slice(0, separatorIndex);
                fractionalPart = body.Slice(separatorIndex + separator.Length);
            }
        }

        if (integerPart.IsEmpty && fractionalPart.IsEmpty)
        {
            return false;
        }

        int trailingZeros = Math.Max(0, exponent - fractionalPart.Length);
        int capacity = 1 + integerPart.Length + fractionalPart.Length + trailingZeros;
        Span<char> buffer = capacity <= StackLimit ? stackalloc char[capacity] : new char[capacity];

        int written = 0;
        if (negative)
        {
            buffer[written++] = '-';
        }

        if (!integerPart.IsEmpty || !hasSeparator)
        {
            if (!TryCopyIntegerDigits(integerPart, groupSeparator, groupSizes, buffer.Slice(written), out int integerDigits))
            {
                return false;
            }

            written += integerDigits;
        }

        foreach (char digit in fractionalPart)
        {
            if (!char.IsDigit(digit))
            {
                return false;
            }

            buffer[written++] = ToAsciiDigit(digit);
        }

        scale = fractionalPart.Length - exponent;
        if (scale < 0)
        {
            buffer.Slice(written, -scale).Fill('0');
            written += -scale;
            scale = 0;
        }

        digits = buffer.Slice(0, written).ToString();
        return true;
    }

    private static void StripAffixes(ref ReadOnlySpan<char> body, NumberFormatInfo format, bool atStart, ref bool negative, ref bool hasSign, ref bool hasCurrency)
    {
        bool stripped = true;
        while (stripped && !body.IsEmpty)
        {
            stripped = false;
            if (!hasSign && TryStripSign(ref body, format, atStart, out bool isNegative))
            {
                negative = isNegative;
                hasSign = true;
                stripped = true;
            }
            else if (!hasCurrency && TryStrip(ref body, format.CurrencySymbol, atStart, skipBidiMarks: false))
            {
                hasCurrency = true;
                stripped = true;
            }
        }
    }

    /// <summary>
    /// Removes a sign: the sign of the format, the same sign without its bidirectional marks, or the ASCII sign.
    /// </summary>
    private static bool TryStripSign(ref ReadOnlySpan<char> body, NumberFormatInfo format, bool atStart, out bool negative)
    {
        if (TryStrip(ref body, format.NegativeSign, atStart, skipBidiMarks: false)
            || TryStrip(ref body, format.NegativeSign, atStart, skipBidiMarks: true)
            || TryStrip(ref body, "-", atStart, skipBidiMarks: false))
        {
            negative = true;
            return true;
        }

        negative = false;
        return TryStrip(ref body, format.PositiveSign, atStart, skipBidiMarks: false)
            || TryStrip(ref body, format.PositiveSign, atStart, skipBidiMarks: true)
            || TryStrip(ref body, "+", atStart, skipBidiMarks: false);
    }

    /// <summary>
    /// Removes <paramref name="affix"/> from the start or the end of <paramref name="body"/>, then the whitespace
    /// next to it. A space, a no-break space and a narrow no-break space match each other, so "F CFA" matches the
    /// currency symbol "F\u00A0CFA". With <paramref name="skipBidiMarks"/>, the bidirectional marks of the affix
    /// are not part of it.
    /// </summary>
    private static bool TryStrip(ref ReadOnlySpan<char> body, string affix, bool atStart, bool skipBidiMarks)
    {
        if (string.IsNullOrEmpty(affix) || body.IsEmpty)
        {
            return false;
        }

        // Most affixes do not match: compare the character next to the end of the body first.
        char edge = atStart ? body[0] : body[body.Length - 1];
        char affixEdge = EdgeOf(affix, atStart, skipBidiMarks);
        if (affixEdge == '\0' || (edge != affixEdge && !(SpaceSeparators.Contains(edge) && SpaceSeparators.Contains(affixEdge))))
        {
            return false;
        }

        int length = 0;
        foreach (char c in affix)
        {
            if (!skipBidiMarks || !BidiMarks.Contains(c))
            {
                length++;
            }
        }

        if (length == 0 || body.Length < length)
        {
            return false;
        }

        int position = atStart ? 0 : body.Length - length;
        foreach (char a in affix)
        {
            if (skipBidiMarks && BidiMarks.Contains(a))
            {
                continue;
            }

            char c = body[position++];
            if (c != a && !(SpaceSeparators.Contains(c) && SpaceSeparators.Contains(a)))
            {
                return false;
            }
        }

        body = (atStart ? body.Slice(length) : body.Slice(0, body.Length - length)).Trim();
        return true;
    }

    /// <summary>
    /// The first character of <paramref name="affix"/> (or the last one, at the end of the text), with no
    /// bidirectional mark when <paramref name="skipBidiMarks"/> is set; '\0' when there is none.
    /// </summary>
    private static char EdgeOf(string affix, bool atStart, bool skipBidiMarks)
    {
        for (int i = 0; i < affix.Length; i++)
        {
            char c = affix[atStart ? i : affix.Length - 1 - i];
            if (!skipBidiMarks || !BidiMarks.Contains(c))
            {
                return c;
            }
        }

        return '\0';
    }

    private static bool TryParseExponent(ReadOnlySpan<char> text, NumberFormatInfo format, out int exponent)
    {
        exponent = 0;
        TryStripSign(ref text, format, atStart: true, out bool negative);

        // Leading zeros do not change the value: "1e00005" is 100000.
        int value = 0;
        int significantDigits = 0;
        bool significant = false;
        foreach (char c in text)
        {
            if (!char.IsDigit(c))
            {
                return false;
            }

            int digit = (int)char.GetNumericValue(c);
            if (!significant && digit == 0)
            {
                continue;
            }

            significant = true;
            if (++significantDigits > 4)
            {
                return false;
            }

            value = (value * 10) + digit;
        }

        if (text.IsEmpty || value > MaxExponent)
        {
            return false;
        }

        exponent = negative ? -value : value;
        return true;
    }

    /// <summary>
    /// Copies the integer digits without their thousands separators, and checks the sizes of the digit groups.
    /// </summary>
    private static bool TryCopyIntegerDigits(ReadOnlySpan<char> text, string separator, int[] sizes, Span<char> destination, out int written)
    {
        written = 0;
        if (separator.Length == 0 || sizes.Length == 0 || sizes[0] == 0)
        {
            foreach (char digit in text)
            {
                if (!char.IsDigit(digit))
                {
                    return false;
                }

                destination[written++] = ToAsciiDigit(digit);
            }

            return true;
        }

        // A space-like or an apostrophe-like separator also matches the characters that look the same.
        string equivalents = null;
        if (separator.Length == 1)
        {
            if (SpaceSeparators.Contains(separator[0]))
            {
                equivalents = SpaceSeparators;
            }
            else if (ApostropheSeparators.Contains(separator[0]))
            {
                equivalents = ApostropheSeparators;
            }
        }

        Span<int> groups = text.Length < StackLimit ? stackalloc int[text.Length + 1] : new int[text.Length + 1];
        int count = 0;
        int groupLength = 0;
        int i = 0;
        while (i < text.Length)
        {
            int separatorLength = SeparatorLengthAt(text, i, separator, equivalents);
            if (separatorLength > 0)
            {
                groups[count++] = groupLength;
                groupLength = 0;
                i += separatorLength;
                continue;
            }

            char c = text[i];
            if (!char.IsDigit(c))
            {
                return false;
            }

            destination[written++] = ToAsciiDigit(c);
            groupLength++;
            i++;
        }

        groups[count++] = groupLength;

        // One separator can follow the last group, as in "1,234,".
        if (count > 1 && groups[count - 1] == 0)
        {
            count--;
        }

        for (int g = 0; g < count; g++)
        {
            if (groups[g] == 0)
            {
                return false;
            }
        }

        return count == 1
            || HasGroupSizes(groups.Slice(0, count), sizes)
            || HasGroupSizes(groups.Slice(0, count), GroupsOfThree)
            || HasGroupSizes(groups.Slice(0, count), IndianGroups);
    }

    private static int SeparatorLengthAt(ReadOnlySpan<char> text, int index, string separator, string equivalents)
    {
        if (equivalents is not null)
        {
            return equivalents.Contains(text[index]) ? 1 : 0;
        }

        return text.Slice(index).StartsWith(separator.AsSpan(), StringComparison.Ordinal) ? separator.Length : 0;
    }

    /// <summary>
    /// Checks the groups from the right: size k of <paramref name="sizes"/> is for group k, the last size is for
    /// all next groups, and a size of 0 means that the digits to the left are not grouped.
    /// </summary>
    private static bool HasGroupSizes(ReadOnlySpan<int> groups, int[] sizes)
    {
        int count = groups.Length;
        for (int i = 0; i < count; i++)
        {
            int expected = sizes[Math.Min(count - 1 - i, sizes.Length - 1)];
            int length = groups[i];
            bool valid = i == 0
                ? expected == 0 || length <= expected
                : expected > 0 && length == expected;
            if (!valid)
            {
                return false;
            }
        }

        return true;
    }

    private static char ToAsciiDigit(char c) => c <= '9' ? c : (char)('0' + (int)char.GetNumericValue(c));
}
