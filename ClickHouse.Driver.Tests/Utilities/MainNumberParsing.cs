using System;
using System.Globalization;
using System.Numerics;
using ClickHouse.Driver.Numerics;

namespace ClickHouse.Driver.Tests.Utilities;

/// <summary>
/// The code of main that read decimal and float text before the culture fix, kept unchanged as the reference
/// of the regression tests: a text that main read to the right number must still be read to that number.
/// </summary>
internal static class MainNumberParsing
{
    /// <summary>
    /// ClickHouseDecimal.Parse(string, IFormatProvider) of main. It also read the string value of a Decimal
    /// parameter of the HTTP client, with the invariant culture.
    /// </summary>
    public static ClickHouseDecimal ParseDecimal(string input, IFormatProvider provider)
    {
        var numberFormat = (NumberFormatInfo)provider.GetFormat(typeof(NumberFormatInfo));

        if (string.IsNullOrWhiteSpace(input))
        {
            return ClickHouseDecimal.Zero;
        }

        input = input.Trim();

        string mantissaPart = input;
        string fractionalPart = string.Empty;

        int separatorIndex = input.IndexOf(numberFormat.NumberDecimalSeparator, StringComparison.InvariantCultureIgnoreCase);
        if (separatorIndex > 0)
        {
            fractionalPart = input.Substring(separatorIndex + 1);
            mantissaPart = input.Replace(numberFormat.NumberDecimalSeparator, string.Empty);
        }

        var mantissa = BigInteger.Parse(mantissaPart, NumberStyles.Any, provider);
        var scale = fractionalPart.Length;

        return new ClickHouseDecimal(mantissa, scale);
    }

    /// <summary>The string value of a Decimal column in an insert (DecimalType.Write of main).</summary>
    public static decimal InsertDecimal(string text) => Convert.ToDecimal(text, CultureInfo.InvariantCulture);

    /// <summary>The string value of a Float64 column in an insert (Float64Type.Write of main).</summary>
    public static double InsertDouble(string text) => Convert.ToDouble(text, CultureInfo.InvariantCulture);

    /// <summary>The string value of a Float32 column in an insert (Float32Type.Write of main).</summary>
    public static float InsertSingle(string text) => Convert.ToSingle(text, CultureInfo.InvariantCulture);

    /// <summary>Runs the code of main, and returns null when it threw.</summary>
    public static T? TryRun<T>(Func<T> parse)
        where T : struct
    {
        try
        {
            return parse();
        }
        catch (Exception ex) when (ex is FormatException or OverflowException or ArgumentException)
        {
            return null;
        }
    }
}
