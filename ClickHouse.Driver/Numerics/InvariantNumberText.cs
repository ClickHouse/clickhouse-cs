using System;
using System.Globalization;
using ClickHouse.Driver.Common;

namespace ClickHouse.Driver.Numerics;

/// <summary>
/// Reads a <see cref="string"/> value that goes into a Decimal or a float column, with the rules of a Decimal
/// parameter: the invariant form, and a thousands separator only between digit groups.
/// </summary>
/// <remarks>
/// <see cref="Convert.ToDecimal(object, IFormatProvider)"/> and <see cref="Convert.ToDouble(object, IFormatProvider)"/>
/// read a thousands separator at any position: "1,5" is 15 and "1,23" is 123, with no error.
/// </remarks>
internal static class InvariantNumberText
{
    /// <summary>
    /// Reads the text of a Decimal value.
    /// </summary>
    /// <param name="text">The text.</param>
    /// <returns>The value.</returns>
    /// <exception cref="FormatException"><paramref name="text"/> is empty, or not one number in the invariant form.</exception>
    public static ClickHouseDecimal ParseDecimal(string text)
    {
        // ClickHouseDecimal.Parse returns zero for empty text. Convert.ToDecimal throws, so an empty string
        // is still an error and does not go into the column as 0.
        if (string.IsNullOrWhiteSpace(text))
        {
            return Convert.ToDecimal(text, CultureInfo.InvariantCulture);
        }

        return ClickHouseDecimal.Parse(text, CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Reads the text of a Float64 value.
    /// </summary>
    /// <param name="text">The text.</param>
    /// <returns>The value.</returns>
    /// <exception cref="FormatException"><paramref name="text"/> is not one number in the invariant form.</exception>
    public static double ParseDouble(string text)
        => double.Parse(ToFloatText(text), NumberStyles.Float, CultureInfo.InvariantCulture);

    /// <summary>
    /// Reads the text of a Float32 or a BFloat16 value.
    /// </summary>
    /// <param name="text">The text.</param>
    /// <returns>The value.</returns>
    /// <exception cref="FormatException"><paramref name="text"/> is not one number in the invariant form.</exception>
    public static float ParseSingle(string text)
        => float.Parse(ToFloatText(text), NumberStyles.Float, CultureInfo.InvariantCulture);

    /// <summary>
    /// Writes the checked digits as "digitsE-scale", which <see cref="double.Parse(string, NumberStyles, IFormatProvider)"/>
    /// reads to the same nearest value as the original text.
    /// </summary>
    private static string ToFloatText(string text)
    {
        if (DecimalText.TryGetInvariantDigits(text, out string digits, out int scale))
        {
            return digits + "E-" + scale.ToString(CultureInfo.InvariantCulture);
        }

        // NaN, Infinity, and an exponent too large or too small for DecimalText ("1e400" is Infinity, "1e-1001"
        // is 0) were read before the text was checked, and must still be read. NumberStyles.Float has no
        // thousands separator, so this reads no text that the check rejected for its separators.
        if (text is not null
            && double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out _))
        {
            return text;
        }

        throw new FormatException(
            $"Cannot parse '{text}' as a number: the text must be a number in the invariant form, " +
            "with '.' as the decimal separator and ',' between digit groups of three.");
    }
}
