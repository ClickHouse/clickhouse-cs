using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using ClickHouse.Driver.Numerics;
using ClickHouse.Driver.Tests.Utilities;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Numerics;

/// <summary>
/// Reads the decimal text of each culture with <see cref="ClickHouseDecimal.Parse(string, IFormatProvider)"/>.
/// The text comes from the culture data of the system, so the tests check every separator and sign that the
/// system has, and do not depend on one version of that data.
/// </summary>
public class ClickHouseDecimalCultureTests
{
    public static IEnumerable<TestCaseData> SeparatorCultureCases() =>
        AmbientCultures.SeparatorCultures.Select(name => new TestCaseData(name).SetArgDisplayNames(name));

    [TestCaseSource(nameof(SeparatorCultureCases))]
    public void Parse_TextThatTheCultureWrites_ReturnsTheNumberOfTheText(string cultureName)
    {
        var culture = AmbientCultures.GetOrIgnore(cultureName);

        Assert.That(Failures(culture, CultureNumberTexts.Numbers(culture)), Is.Empty);
    }

    [TestCaseSource(nameof(SeparatorCultureCases))]
    public void Parse_AmountThatTheCultureWrites_ReturnsTheNumberOfTheText(string cultureName)
    {
        var culture = AmbientCultures.GetOrIgnore(cultureName);

        Assert.That(Failures(culture, CultureNumberTexts.Amounts(culture)), Is.Empty);
    }

    // A person types ASCII '-', and a space or an apostrophe for a thousands separator that the culture writes
    // with an other character.
    [TestCaseSource(nameof(SeparatorCultureCases))]
    public void Parse_TextThatAPersonTypes_ReturnsTheNumberOfTheText(string cultureName)
    {
        var culture = AmbientCultures.GetOrIgnore(cultureName);

        Assert.That(Failures(culture, CultureNumberTexts.Numbers(culture).SelectMany(t => CultureNumberTexts.TypedVariants(t, culture.NumberFormat))), Is.Empty);
    }

    // The culture data of a new version of .NET or ICU can add a way of writing numbers. This test reads the
    // text of every culture of the system, so it finds that before a user does.
    [Test]
    public void Parse_TextOfEveryCultureOfTheSystem_ReturnsTheNumberOfTheText()
    {
        var failures = new List<string>();
        foreach (var culture in CultureInfo.GetCultures(CultureTypes.AllCultures))
        {
            if (CultureNumberTexts.HasTheSameDecimalAndGroupSeparator(culture.NumberFormat))
            {
                continue;
            }

            var texts = CultureNumberTexts.Numbers(culture).Concat(CultureNumberTexts.Amounts(culture));
            failures.AddRange(Failures(culture, texts.SelectMany(t => CultureNumberTexts.TypedVariants(t, culture.NumberFormat))));
        }

        Assert.That(failures, Is.Empty);
    }

    // In a few cultures, for example mn-Mong-MN, ',' is the decimal separator and the thousands separator, and the
    // culture writes "1,500" for 1.5 and for 1500. The first separator is the decimal separator, as main read it:
    // Parse returns the number of main, or throws where main read more separators into a wrong number.
    [Test]
    public void Parse_TextOfACultureWithTheSameDecimalAndGroupSeparator_ReadsTheFirstSeparatorAsMainDid()
    {
        var cultures = CultureInfo.GetCultures(CultureTypes.AllCultures)
            .Where(c => CultureNumberTexts.HasTheSameDecimalAndGroupSeparator(c.NumberFormat))
            .ToList();
        if (cultures.Count == 0)
        {
            Assert.Ignore("The culture data of this system has no culture with the same decimal and group separator.");
        }

        var wrong = new List<string>();
        foreach (var culture in cultures)
        {
            foreach (var (text, _) in CultureNumberTexts.Numbers(culture))
            {
                var now = MainNumberParsing.TryRun(() => ClickHouseDecimal.Parse(text, culture));
                if (now is null)
                {
                    continue;
                }

                var main = MainNumberParsing.TryRun(() => MainNumberParsing.ParseDecimal(text, culture));
                if (main is null || main.Value.CompareTo(now.Value) != 0)
                {
                    wrong.Add($"{culture.Name}: \"{text}\" was read as {now.Value.ToString(CultureInfo.InvariantCulture)}, main {(main is null ? "threw" : main.Value.ToString(CultureInfo.InvariantCulture))}");
                }
            }
        }

        Assert.That(wrong, Is.Empty);
    }

    // mn-Mong-MN: ',' is the decimal separator and the thousands separator. The methods with no culture use the
    // invariant form. The culture is read only when the caller passes it, and then the first ',' is the decimal
    // separator, as main read it.
    [TestCase("1,5", 1.5)]
    [TestCase("-1,5", -1.5)]
    [TestCase("1234,5", 1234.5)]
    [TestCase("-0,001", -0.001)]
    [TestCase("1,500", 1.5)]
    [TestCase("1500", 1500)]
    [TestCase(" 1,5 ", 1.5)]
    public void Parse_TextWithTheCultureMnMongMN_ReadsTheFirstCommaAsTheDecimalSeparator(string text, decimal expected)
    {
        var culture = AmbientCultures.GetWithCommaAsBothSeparatorsOrIgnore("mn-Mong-MN");

        Assert.Multiple(() =>
        {
            Assert.That((decimal)ClickHouseDecimal.Parse(text, culture), Is.EqualTo(expected));
            Assert.That(
                ClickHouseDecimal.Parse(text, culture).CompareTo(MainNumberParsing.ParseDecimal(text, culture)),
                Is.Zero,
                "the number of main");
        });
    }

    // Text with more than one ',' is not one number when the first ',' is the decimal separator. main read
    // "1,234,50" as 0.12345, with no error.
    [TestCase("1,234,50")]
    [TestCase("1,2,3")]
    public void Parse_TextWithTheCultureMnMongMNAndMoreCommas_ThrowsFormatException(string text)
    {
        var culture = AmbientCultures.GetWithCommaAsBothSeparatorsOrIgnore("mn-Mong-MN");

        Assert.That(() => ClickHouseDecimal.Parse(text, culture), Throws.TypeOf<FormatException>());
    }

    // The text that ToString writes with the culture has no thousands separator, so Parse with the same culture
    // reads it back to the same value.
    [Test]
    public void ToStringAndParse_WithTheCultureMnMongMN_ReturnTheSameValue()
    {
        var culture = AmbientCultures.GetOrIgnore("mn-Mong-MN");

        Assert.Multiple(() =>
        {
            foreach (var value in CultureNumberTexts.Values)
            {
                var text = ((ClickHouseDecimal)value).ToString(culture);
                Assert.That((decimal)ClickHouseDecimal.Parse(text, culture), Is.EqualTo(value), text);
            }
        });
    }

    // The methods with no culture do not use the culture of the machine, even when it is mn-Mong-MN.
    [Test]
    public void ParseAndToString_WithNoCultureUnderMnMongMN_UseTheInvariantForm()
    {
        AmbientCultures.GetOrIgnore("mn-Mong-MN");
        using var culture = AmbientCultures.Enter("mn-Mong-MN");

        Assert.Multiple(() =>
        {
            Assert.That((decimal)ClickHouseDecimal.Parse("-1,234.5"), Is.EqualTo(-1234.5m));
            Assert.That(() => ClickHouseDecimal.Parse("1,5"), Throws.TypeOf<FormatException>());
            Assert.That(((ClickHouseDecimal)(-1234.5m)).ToString(), Is.EqualTo("-1234.5"));
            Assert.That(
                ((ClickHouseDecimal)(-1234.5m)).ToString(CultureInfo.GetCultureInfo("mn-Mong-MN")),
                Is.EqualTo((-1234.5m).ToString(CultureInfo.GetCultureInfo("mn-Mong-MN"))));
        });
    }

    // Literal text, so that a change of the culture data of the system does not hide a regression of these forms.
    [TestCase("-1 234,5", "sv-SE", -1234.5)]
    [TestCase("\u22121\u00A0234,5", "sv-SE", -1234.5)]
    [TestCase("-1 234,5", "fi-FI", -1234.5)]
    [TestCase("-1 234,5", "nb-NO", -1234.5)]
    [TestCase("-1 234,5", "et-EE", -1234.5)]
    [TestCase("-1.234,5", "eu-ES", -1234.5)]
    [TestCase("\u22121.234,5", "eu-ES", -1234.5)]
    [TestCase("-1'234.5", "gsw-CH", -1234.5)]
    [TestCase("-1\u2019234.5", "gsw-CH", -1234.5)]
    [TestCase("1'234,5", "wae-CH", 1234.5)]
    [TestCase("1'234.5", "it-CH", 1234.5)]
    [TestCase("-1.234,5", "de-DE", -1234.5)]
    [TestCase("-1.234,5", "es-ES", -1234.5)]
    [TestCase("-1.234,5", "pt-BR", -1234.5)]
    [TestCase("-1.234,5", "tr-TR", -1234.5)]
    [TestCase("-1 234,5", "ru-RU", -1234.5)]
    [TestCase("-1 234,5", "pl-PL", -1234.5)]
    [TestCase("-1 234,5", "cs-CZ", -1234.5)]
    [TestCase("-1 234,5", "fr-CH", -1234.5)]
    [TestCase("-1,234.5", "en-GB", -1234.5)]
    [TestCase("-1,234.5", "ja-JP", -1234.5)]
    [TestCase("-1,234.5", "zh-CN", -1234.5)]
    [TestCase("-1,234.5", "th-TH", -1234.5)]
    [TestCase("-12,34,567.5", "bn-BD", -1234567.5)]
    [TestCase("-1.234,5", "ar-MA", -1234.5)]
    [TestCase("-1 234.5", "dje-NE", -1234.5)]
    [TestCase("-1234.5", "en-US-POSIX", -1234.5)]
    [TestCase("-1.234,5", "en-DE", -1234.5)]
    [TestCase("\u20AC1,234.50", "en-DE", 1234.5)]
    [TestCase("-\u20AC 1.234,50", "de-AT", -1234.5)]
    public void Parse_TextThatAPersonTypesInACulture_ReturnsTheValue(string text, string cultureName, decimal expected)
    {
        var culture = AmbientCultures.GetOrIgnore(cultureName);
        IgnoreUnlessTheCultureWritesTheSeparatorsOf(text, culture);

        Assert.That((decimal)ClickHouseDecimal.Parse(text, culture), Is.EqualTo(expected));
    }

    // Text of an other culture, where the separators have the other meaning. These gave a different number
    // with no error.
    [TestCase("1.5", "de-DE")]
    [TestCase("1.5", "es-ES")]
    [TestCase("1.5", "pt-BR")]
    [TestCase("1.5", "tr-TR")]
    [TestCase("1.5", "eu-ES")]
    [TestCase("1,234.5", "de-DE")]
    [TestCase("1,234.5", "eu-ES")]
    [TestCase("1,5", "en-GB")]
    [TestCase("1,5", "ja-JP")]
    [TestCase("1,5", "he-IL")]
    [TestCase("1.234,5", "en-GB")]
    [TestCase("1.234,5", "de-CH")]
    [TestCase("1,234.5", "fr-FR")]
    [TestCase("1,234.5", "sv-SE")]
    [TestCase("123,456,789", "ru-RU")]
    public void Parse_TextOfAnOtherCulture_ThrowsFormatException(string text, string cultureName)
    {
        var culture = AmbientCultures.GetOrIgnore(cultureName);

        Assert.That(() => ClickHouseDecimal.Parse(text, culture), Throws.TypeOf<FormatException>());
    }

    // The culture data comes from the system (NLS on Windows, ICU on Linux and macOS), and a version of it can
    // write other separators for a culture. The literal case is then ignored, not failed: it checks the reading
    // of the form, not the culture data.
    private static void IgnoreUnlessTheCultureWritesTheSeparatorsOf(string text, CultureInfo culture)
    {
        var format = culture.NumberFormat;
        bool currency = format.CurrencySymbol.Length > 0 && text.Contains(format.CurrencySymbol, StringComparison.Ordinal);
        string decimalSeparator = currency ? format.CurrencyDecimalSeparator : format.NumberDecimalSeparator;
        string groupSeparator = currency ? format.CurrencyGroupSeparator : format.NumberGroupSeparator;

        // The last run of digits is the fractional part, and the character before it is the decimal separator.
        int end = text.Length;
        while (end > 0 && !IsDigit(text[end - 1]))
        {
            end--;
        }

        int start = end;
        while (start > 0 && IsDigit(text[start - 1]))
        {
            start--;
        }

        int first = 0;
        while (first < text.Length && !IsDigit(text[first]))
        {
            first++;
        }

        string textSeparator = start > first ? text[start - 1].ToString() : decimalSeparator;
        var textGroupSeparators = start - 1 > first
            ? text.Substring(first, start - 1 - first).Where(c => !IsDigit(c)).Distinct()
            : Enumerable.Empty<char>();
        bool sameSign = !text.Contains('\u2212') || format.NegativeSign.Contains('\u2212');

        if (textSeparator != decimalSeparator
            || !textGroupSeparators.All(c => IsTheSameSeparator(c, groupSeparator))
            || !sameSign)
        {
            Assert.Ignore(
                $"The culture data of this system writes '{CultureNumberTexts.Visible(decimalSeparator)}', " +
                $"'{CultureNumberTexts.Visible(groupSeparator)}' and '{CultureNumberTexts.Visible(format.NegativeSign)}' " +
                $"for '{culture.Name}', not the separators of \"{CultureNumberTexts.Visible(text)}\".");
        }
    }

    // The thousands separators that Parse reads as the same one.
    private static bool IsTheSameSeparator(char c, string separator)
    {
        const string spaces = " \u00A0\u202F";
        const string apostrophes = "'\u2019";
        return separator.Length == 1
            && (c == separator[0]
                || (spaces.Contains(c) && spaces.Contains(separator[0]))
                || (apostrophes.Contains(c) && apostrophes.Contains(separator[0])));
    }

    private static bool IsDigit(char c) => c is >= '0' and <= '9';

    private static IEnumerable<string> Failures(CultureInfo culture, IEnumerable<(string Text, decimal Expected)> texts)
    {
        foreach (var (text, expected) in texts)
        {
            string failure = null;
            try
            {
                var read = (decimal)ClickHouseDecimal.Parse(text, culture);
                if (read != expected)
                {
                    failure = $"was read as {read.ToString(CultureInfo.InvariantCulture)}";
                }
            }
            catch (Exception ex)
            {
                failure = $"threw {ex.GetType().Name}";
            }

            if (failure != null)
            {
                yield return $"{culture.Name}: \"{CultureNumberTexts.Visible(text)}\" {failure}, expected {expected.ToString(CultureInfo.InvariantCulture)}";
            }
        }
    }
}
