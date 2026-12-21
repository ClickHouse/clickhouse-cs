using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace ClickHouse.Driver.Tests.Utilities;

/// <summary>
/// The decimal text that a culture writes, with the number that the text holds.
/// </summary>
internal static class CultureNumberTexts
{
    public static readonly decimal[] Values =
    [
        0m, 0.5m, -0.5m, 1.5m, -1.5m, -0.001m, 999.999m, 1000m, 1234.5m, -1234567.891m, 123456789.0123m,
        -12345678901234567.89m,
    ];

    public static readonly string[] Formats = ["G", "F3", "N0", "N2", "N5"];

    // Separators that look the same as a space, and as an apostrophe.
    private static readonly string[] SpaceSeparators = [" ", "\u00A0", "\u202F"];
    private static readonly string[] ApostropheSeparators = ["'", "\u2019"];

    /// <summary>
    /// The text that a culture writes for each value and format. The number is the value rounded as the format
    /// rounds it: the invariant text of the same format gives it.
    /// </summary>
    public static IEnumerable<(string Text, decimal Expected)> Numbers(CultureInfo culture)
    {
        foreach (var value in Values)
        {
            foreach (var format in Formats)
            {
                yield return (value.ToString(format, culture), decimal.Parse(value.ToString(format, CultureInfo.InvariantCulture), CultureInfo.InvariantCulture));
            }
        }
    }

    /// <summary>
    /// The amount that a culture writes for each value, with the currency symbol and the currency separators.
    /// </summary>
    public static IEnumerable<(string Text, decimal Expected)> Amounts(CultureInfo culture)
    {
        string fixedFormat = "F" + culture.NumberFormat.CurrencyDecimalDigits.ToString(CultureInfo.InvariantCulture);
        foreach (var value in Values)
        {
            yield return (value.ToString("C", culture), decimal.Parse(value.ToString(fixedFormat, CultureInfo.InvariantCulture), CultureInfo.InvariantCulture));
        }
    }

    /// <summary>
    /// The text, and the same text as a person types it: ASCII '-' for the minus sign of the culture, and an
    /// other space or apostrophe for the thousands separator.
    /// </summary>
    public static IEnumerable<(string Text, decimal Expected)> TypedVariants((string Text, decimal Expected) item, NumberFormatInfo format)
    {
        yield return item;

        string text = item.Text;
        if (format.NegativeSign != "-" && text.Contains(format.NegativeSign, StringComparison.Ordinal))
        {
            yield return (text.Replace(format.NegativeSign, "-", StringComparison.Ordinal), item.Expected);
        }

        foreach (var family in new[] { SpaceSeparators, ApostropheSeparators })
        {
            foreach (var separator in new[] { format.NumberGroupSeparator, format.CurrencyGroupSeparator }.Distinct())
            {
                if (!family.Contains(separator) || !text.Contains(separator, StringComparison.Ordinal))
                {
                    continue;
                }

                foreach (var other in family.Where(o => o != separator))
                {
                    yield return (text.Replace(separator, other, StringComparison.Ordinal), item.Expected);
                }
            }
        }
    }

    /// <summary>
    /// Every text of <see cref="Numbers"/> and <see cref="Amounts"/>, with its <see cref="TypedVariants"/>.
    /// </summary>
    public static IEnumerable<(string Text, decimal Expected)> All(CultureInfo culture)
        => Numbers(culture).Concat(Amounts(culture)).SelectMany(t => TypedVariants(t, culture.NumberFormat));

    public static bool HasTheSameDecimalAndGroupSeparator(NumberFormatInfo format) =>
        format.NumberDecimalSeparator == format.NumberGroupSeparator
        || format.CurrencyDecimalSeparator == format.CurrencyGroupSeparator;

    public static string Visible(string text) =>
        string.Concat(text.Select(c => c is >= ' ' and <= '~' ? c.ToString() : $"\\u{(int)c:X4}"));
}
