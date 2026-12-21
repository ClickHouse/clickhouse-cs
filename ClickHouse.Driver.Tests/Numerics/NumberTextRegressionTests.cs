using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using ClickHouse.Driver.Numerics;
using ClickHouse.Driver.Tests.Utilities;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Numerics;

/// <summary>
/// Compares the new reading of decimal and float text with the code of main (<see cref="MainNumberParsing"/>).
/// A text that main read to the right number must still be read to that number. A text that main read to a
/// wrong number, or refused, must now be read to the right number or be an error.
/// </summary>
public class NumberTextRegressionTests
{
    private const int GeneratedCount = 3000;

    public static IEnumerable<TestCaseData> CultureCases() =>
        new[] { "invariant" }.Concat(AmbientCultures.SeparatorCultures).Concat(AmbientCultures.Names)
            .Distinct()
            .Select(name => new TestCaseData(name).SetArgDisplayNames(name));

    // No regression: every text that a culture writes, and that main read to the right number.
    [TestCaseSource(nameof(CultureCases))]
    public void Parse_TextThatMainReadToTheRightNumber_IsReadToTheSameNumber(string cultureName)
    {
        var culture = CultureOf(cultureName);
        int mainRight = 0;
        var failures = new List<string>();
        foreach (var (text, expected) in CultureNumberTexts.All(culture))
        {
            var main = MainNumberParsing.TryRun(() => MainNumberParsing.ParseDecimal(text, culture));
            if (main is null || main.Value.CompareTo(expected) != 0)
            {
                continue;
            }

            mainRight++;
            var now = MainNumberParsing.TryRun(() => ClickHouseDecimal.Parse(text, culture));
            if (now is null || now.Value.CompareTo(expected) != 0)
            {
                failures.Add($"\"{CultureNumberTexts.Visible(text)}\": main {expected.ToString(CultureInfo.InvariantCulture)}, now {Describe(now)}");
            }
        }

        Assert.Multiple(() =>
        {
            Assert.That(mainRight, Is.GreaterThan(0), "main read no text of this culture to the right number");
            Assert.That(failures, Is.Empty);
        });
    }

    // Opening: every text that a culture writes, and that main read to a wrong number or refused.
    [TestCaseSource(nameof(CultureCases))]
    public void Parse_TextThatMainReadWrongOrRefused_IsNowReadToTheRightNumber(string cultureName)
    {
        var culture = CultureOf(cultureName);
        int mainWrong = 0, mainRefused = 0;
        var failures = new List<string>();
        foreach (var (text, expected) in CultureNumberTexts.All(culture))
        {
            var main = MainNumberParsing.TryRun(() => MainNumberParsing.ParseDecimal(text, culture));
            if (main is not null && main.Value.CompareTo(expected) == 0)
            {
                continue;
            }

            if (main is null)
            {
                mainRefused++;
            }
            else
            {
                mainWrong++;
            }

            var now = MainNumberParsing.TryRun(() => ClickHouseDecimal.Parse(text, culture));
            if (now is null || now.Value.CompareTo(expected) != 0)
            {
                failures.Add($"\"{CultureNumberTexts.Visible(text)}\": main {Describe(main)}, now {Describe(now)}, expected {expected.ToString(CultureInfo.InvariantCulture)}");
            }
        }

        TestContext.Out.WriteLine($"{cultureName}: main read {mainWrong} texts to a wrong number and refused {mainRefused}.");
        Assert.That(failures, Is.Empty);
    }

    // No regression, on every culture of the system.
    [Test]
    public void Parse_TextOfEveryCultureThatMainReadToTheRightNumber_IsReadToTheSameNumber()
    {
        var failures = new List<string>();
        foreach (var culture in CultureInfo.GetCultures(CultureTypes.AllCultures))
        {
            foreach (var (text, expected) in CultureNumberTexts.All(culture))
            {
                var main = MainNumberParsing.TryRun(() => MainNumberParsing.ParseDecimal(text, culture));
                if (main is null || main.Value.CompareTo(expected) != 0)
                {
                    continue;
                }

                var now = MainNumberParsing.TryRun(() => ClickHouseDecimal.Parse(text, culture));
                if (now is null || now.Value.CompareTo(expected) != 0)
                {
                    failures.Add($"{culture.Name}: \"{CultureNumberTexts.Visible(text)}\": main {expected.ToString(CultureInfo.InvariantCulture)}, now {Describe(now)}");
                }
            }
        }

        Assert.That(failures, Is.Empty);
    }

    // No regression of the string value of a Decimal parameter (the invariant form), on generated values.
    [Test]
    public void ParseInvariant_GeneratedTextThatMainReadToTheRightNumber_IsReadToTheSameNumber()
    {
        var failures = new List<string>();
        foreach (var (text, expected) in GeneratedDecimalTexts())
        {
            var main = MainNumberParsing.TryRun(() => MainNumberParsing.ParseDecimal(text, CultureInfo.InvariantCulture));
            if (main is null || main.Value.CompareTo(expected) != 0)
            {
                continue;
            }

            var now = MainNumberParsing.TryRun(() => ClickHouseDecimal.Parse(text, CultureInfo.InvariantCulture));
            if (now is null || now.Value.CompareTo(expected) != 0)
            {
                failures.Add($"\"{text}\": main {expected.ToString(CultureInfo.InvariantCulture)}, now {Describe(now)}");
            }
        }

        Assert.That(failures, Is.Empty);
    }

    // The silent errors of main: each row shows the wrong number that main returned, and what happens now
    // (null: an error).
    [TestCase("1,5", "invariant", "15", null)]
    [TestCase("-1,5", "invariant", "-15", null)]
    [TestCase("123,4567", "invariant", "1234567", null)]
    [TestCase("1.2.3", "invariant", "0.123", null)]
    [TestCase("1.234,5", "invariant", "0.12345", null)]
    [TestCase("(1.5)", "invariant", "-0.15", "-1.5")]
    [TestCase("1.5-", "invariant", "-0.15", "-1.5")]
    [TestCase("1.5e2", "invariant", "1.5", "150")]
    [TestCase("1.5", "it-IT", "15", null)]
    [TestCase("-1.5", "it-IT", "-15", null)]
    [TestCase("1,234.5", "it-IT", "0.12345", null)]
    [TestCase("1,234e3", "de-DE", "12.34", "1234")]
    [TestCase("123,456,789", "fr-FR", "12.3456789", null)]
    public void Parse_TextThatMainReadToAWrongNumber_IsNowTheRightNumberOrAnError(string text, string cultureName, string mainValue, string nowValue)
    {
        var culture = CultureOf(cultureName);
        var main = MainNumberParsing.ParseDecimal(text, culture);
        var now = MainNumberParsing.TryRun(() => ClickHouseDecimal.Parse(text, culture));

        Assert.Multiple(() =>
        {
            Assert.That(main.CompareTo(ClickHouseDecimal.Parse(mainValue, CultureInfo.InvariantCulture)), Is.Zero, "the value of main");
            if (nowValue is null)
            {
                Assert.That(now, Is.Null, "an error now");
            }
            else
            {
                Assert.That(now?.CompareTo(ClickHouseDecimal.Parse(nowValue, CultureInfo.InvariantCulture)), Is.Zero, "the value now");
            }
        });
    }

    // No regression of the string value of a Decimal column in an insert, on generated values.
    [Test]
    public void InsertDecimal_GeneratedTextThatMainReadToTheRightNumber_IsReadToTheSameNumber()
    {
        var failures = new List<string>();
        foreach (var (text, expected) in GeneratedDecimalTexts())
        {
            var main = MainNumberParsing.TryRun(() => MainNumberParsing.InsertDecimal(text));
            if (main is null || main.Value != expected)
            {
                continue;
            }

            var now = MainNumberParsing.TryRun(() => InvariantNumberText.ParseDecimal(text));
            if (now is null || now.Value.CompareTo(expected) != 0)
            {
                failures.Add($"\"{text}\": main {expected.ToString(CultureInfo.InvariantCulture)}, now {Describe(now)}");
            }
        }

        Assert.That(failures, Is.Empty);
    }

    // No regression of the string value of a float column in an insert: every text that main read, it read to
    // the same bits as now, except the texts that put a thousands separator in a wrong place.
    [Test]
    public void InsertFloat_GeneratedTextThatMainRead_IsReadToTheSameBits()
    {
        var failures = new List<string>();
        foreach (var text in GeneratedFloatTexts())
        {
            var mainDouble = MainNumberParsing.TryRun(() => MainNumberParsing.InsertDouble(text));
            var mainSingle = MainNumberParsing.TryRun(() => MainNumberParsing.InsertSingle(text));
            if (mainDouble is not null)
            {
                var now = MainNumberParsing.TryRun(() => InvariantNumberText.ParseDouble(text));
                if (now is null || BitConverter.DoubleToInt64Bits(now.Value) != BitConverter.DoubleToInt64Bits(mainDouble.Value))
                {
                    failures.Add($"Float64 \"{text}\": main {mainDouble.Value:R}, now {(now is null ? "an error" : now.Value.ToString("R", CultureInfo.InvariantCulture))}");
                }
            }

            if (mainSingle is not null)
            {
                var now = MainNumberParsing.TryRun(() => InvariantNumberText.ParseSingle(text));
                if (now is null || BitConverter.SingleToInt32Bits(now.Value) != BitConverter.SingleToInt32Bits(mainSingle.Value))
                {
                    failures.Add($"Float32 \"{text}\": main {mainSingle.Value:R}, now {(now is null ? "an error" : now.Value.ToString("R", CultureInfo.InvariantCulture))}");
                }
            }
        }

        Assert.That(failures, Is.Empty);
    }

    // The silent errors of main in an insert: Convert read a thousands separator at any position.
    [TestCase("1,5", 15)]
    [TestCase("-1,5", -15)]
    [TestCase("1,23", 123)]
    [TestCase("1,23.5", 123.5)]
    [TestCase("123,4567", 1234567)]
    public void Insert_TextThatMainReadToAWrongNumber_IsNowAnError(string text, double mainValue)
    {
        Assert.Multiple(() =>
        {
            Assert.That(MainNumberParsing.InsertDecimal(text), Is.EqualTo((decimal)mainValue), "Decimal of main");
            Assert.That(MainNumberParsing.InsertDouble(text), Is.EqualTo(mainValue), "Float64 of main");
            Assert.That(() => InvariantNumberText.ParseDecimal(text), Throws.TypeOf<FormatException>());
            Assert.That(() => InvariantNumberText.ParseDouble(text), Throws.TypeOf<FormatException>());
            Assert.That(() => InvariantNumberText.ParseSingle(text), Throws.TypeOf<FormatException>());
        });
    }

    [TestCase("١٢٣.٤٥", "123.45")]
    [TestCase("١,٢٣٤.٥", "1234.5")]
    [TestCase("1.5e٢", "150")]
    public void Parse_UnicodeDecimalDigits_AreReadAsAsciiDigits(string text, string expected)
    {
        var actual = ClickHouseDecimal.Parse(text, CultureInfo.InvariantCulture);
        var expectedValue = ClickHouseDecimal.Parse(expected, CultureInfo.InvariantCulture);

        Assert.That(actual, Is.EqualTo(expectedValue));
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

    // Double values from random bits, and the special values, written in the invariant forms that a program writes.
    private static IEnumerable<string> GeneratedFloatTexts()
    {
        foreach (var special in new[] { "NaN", "Infinity", "-Infinity", "-0", "0", "1e400", "-1e400", "1e-400", "4.9E-324" })
        {
            yield return special;
        }

        var random = new Random(20261220);
        var bytes = new byte[8];
        for (int i = 0; i < GeneratedCount; i++)
        {
            random.NextBytes(bytes);
            double value = BitConverter.ToDouble(bytes, 0);
            if (!double.IsFinite(value))
            {
                continue;
            }

            foreach (var format in new[] { "R", "G", "E", "E3" })
            {
                yield return value.ToString(format, CultureInfo.InvariantCulture);
            }

            double small = random.NextDouble() * Math.Pow(10, random.Next(-3, 10)) * (random.Next(2) == 0 ? 1 : -1);
            foreach (var format in new[] { "R", "F2", "N2", "N4", "G7" })
            {
                yield return small.ToString(format, CultureInfo.InvariantCulture);
            }
        }
    }

    private static CultureInfo CultureOf(string name) =>
        name == "invariant" ? CultureInfo.InvariantCulture : AmbientCultures.GetOrIgnore(name);

    private static string Describe(ClickHouseDecimal? value) =>
        value is null ? "an error" : value.Value.ToString(CultureInfo.InvariantCulture);
}
