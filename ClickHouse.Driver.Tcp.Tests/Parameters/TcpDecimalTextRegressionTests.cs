using System;
using System.Collections.Generic;
using System.Globalization;
using System.Numerics;
using ClickHouse.Driver.Tcp.Parameters;

namespace ClickHouse.Driver.Tcp.Tests.Parameters;

/// <summary>
/// Compares the text that the TCP client sends for a string value of a Decimal parameter with the code of main.
/// A text that main sent with the right number must still be sent the same way. A text that main sent with a
/// wrong number must now be sent with the right number, or be an error.
/// </summary>
public class TcpDecimalTextRegressionTests
{
    private const int GeneratedCount = 3000;

    // No regression: every generated text that main sent with the right number is sent with the same text.
    [Test]
    public void FormatSqlText_GeneratedDecimalTextThatMainSentRight_IsSentTheSameWay()
    {
        var failures = new List<string>();
        int mainRight = 0;
        foreach (var (text, expected) in GeneratedDecimalTexts())
        {
            string main = MainFormat(text);
            if (main is null || decimal.Parse(main, CultureInfo.InvariantCulture) != expected)
            {
                continue;
            }

            mainRight++;
            string now = Format(text);
            if (now != main)
            {
                failures.Add($"\"{text}\": main \"{main}\", now \"{now ?? "an error"}\"");
            }
        }

        Assert.Multiple(() =>
        {
            Assert.That(mainRight, Is.GreaterThan(GeneratedCount));
            Assert.That(failures, Is.Empty);
        });
    }

    // Texts of the forms that main read with NumberStyles.Any, sent the same way.
    [TestCase("1.5")]
    [TestCase("-1.5")]
    [TestCase("+1.5")]
    [TestCase(" 1.5 ")]
    [TestCase("1,234.50")]
    [TestCase("-1,234,567.89")]
    [TestCase(".5")]
    [TestCase("-.5")]
    [TestCase("5.")]
    [TestCase("1E2")]
    [TestCase("1.5e2")]
    [TestCase("1.5E-2")]
    [TestCase("(5)")]
    [TestCase("(1.5)")]
    [TestCase("1.5-")]
    [TestCase("0.000")]
    [TestCase("00012.50")]
    [TestCase("-0")]
    [TestCase("79228162514264337593543950335")]
    [TestCase("12345678901234567890123456789012345.6789")]
    public void FormatSqlText_TextThatMainSentRight_IsSentTheSameWay(string text)
    {
        Assert.That(Format(text), Is.EqualTo(MainFormat(text)));
    }

    // The silent errors of main: each row shows the text that main sent, and the text now (null: an error).
    [TestCase("1,5", "15", null)]
    [TestCase("123,4567", "1234567", null)]
    [TestCase("1,23.5", "123.5", null)]
    [TestCase("1e-30", "0.0000000000000000000000000000", "0.000000000000000000000000000001")]
    [TestCase("0.1234567890123456789012345678901", "0.1234567890123456789012345679", "0.1234567890123456789012345678901")]
    public void FormatSqlText_TextThatMainSentWrong_IsNowRightOrAnError(string text, string mainText, string nowText)
    {
        Assert.Multiple(() =>
        {
            Assert.That(MainFormat(text), Is.EqualTo(mainText), "the text of main");
            Assert.That(Format(text), Is.EqualTo(nowText), "the text now");
        });
    }

    private static string Format(string text)
    {
        try
        {
            return TcpParameterFormatter.FormatSqlText(text, "Decimal(76, 40)", "p");
        }
        catch (ArgumentException)
        {
            return null;
        }
    }

    // ParseDecimalText of main, then the text that FormatDecimal wrote from it.
    private static string MainFormat(string text)
    {
        if (decimal.TryParse(text, NumberStyles.Any, CultureInfo.InvariantCulture, out decimal narrow))
        {
            return ClickHouseTcpDecimal.FromDecimal(narrow).ToString(null, CultureInfo.InvariantCulture);
        }

        string trimmed = text.Trim();
        int point = trimmed.IndexOf('.', StringComparison.Ordinal);
        string digits = point < 0 ? trimmed : trimmed.Remove(point, 1);
        int scale = point < 0 ? 0 : trimmed.Length - point - 1;

        if (!BigInteger.TryParse(digits, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out BigInteger mantissa))
        {
            return null;
        }

        return new ClickHouseTcpDecimal(mantissa, scale).ToString(null, CultureInfo.InvariantCulture);
    }

    // Decimal values with 0 to 10 fractional digits, written in the invariant forms that a program writes.
    private static IEnumerable<(string Text, decimal Expected)> GeneratedDecimalTexts()
    {
        var random = new Random(20261219);
        for (int i = 0; i < GeneratedCount; i++)
        {
            int scale = random.Next(0, 11);
            long mantissa = random.NextInt64(-1_000_000_000_000_000, 1_000_000_000_000_000) >> random.Next(0, 60);
            decimal power = 1m;
            for (int s = 0; s < scale; s++)
            {
                power *= 10m;
            }

            decimal value = mantissa / power;
            foreach (var format in new[] { "G", "F" + scale.ToString(CultureInfo.InvariantCulture), "N" + scale.ToString(CultureInfo.InvariantCulture), "0.##########" })
            {
                string text = value.ToString(format, CultureInfo.InvariantCulture);
                yield return (text, decimal.Parse(text, NumberStyles.Number, CultureInfo.InvariantCulture));
            }
        }
    }
}
