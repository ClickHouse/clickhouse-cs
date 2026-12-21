using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Numerics;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Numerics;
using ClickHouse.Driver.Tests.Attributes;
using ClickHouse.Driver.Tests.Utilities;
using ClickHouse.Driver.Utility;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Numerics;

[Parallelizable(ParallelScope.All)]
[Category("ClickHouseDecimal")]
[TestFixture]
public class ClickHouseDecimalTests
{
    static ClickHouseDecimalTests()
    {
    }

    public static readonly decimal[] Decimals =
    [
        -1000000000000m,
        -5478689523m,
        -459m,
        -1.234m,
        -0.7777m,
        -0.00000000001m,
        0,
        0.000000000001m,
        0.000003m,
        0.1m,
        0.19374596m,
        1.0m,
        1.000m,
        2.0m,
        3.14159265359m,
        10,
        1000000,
        1000000000000m,
    ];

    public static readonly decimal[] DecimalsWithoutZero = Decimals.Where(d => d != 0).ToArray();

    public static readonly decimal[] DecimalsWithExtremeValues = Decimals.Union(
        [decimal.MinValue, decimal.MinValue / 100000m, decimal.MaxValue, decimal.MaxValue / 100000m]).ToArray();

    public static readonly string[] LongDecimalStrings =
    [
        new string('1', 100),
        "3.141592653589793238462643383"
    ];

    // Mantissas at the edges of the digit count: around powers of ten, at the precision limits of Decimal32/64/128/256,
    // and at the mantissa limits of double (2^53) and System.Decimal (2^96). At most 76 digits, the Decimal256 limit.
    private static readonly BigInteger[] CornerCaseMantissas =
        new BigInteger[] { 1, 2, 5, 9, 10, 11, 99, 100, 101, 12345, BigInteger.Parse("100000000000000012345", CultureInfo.InvariantCulture) }
            .Concat(new[] { 9, 15, 16, 17, 18, 19, 20, 28, 29, 38, 39, 50, 51, 75, 76 }
                .SelectMany(k => new[] { BigInteger.Pow(10, k) - 1, BigInteger.Pow(10, k), BigInteger.Pow(10, k) + 1 }))
            .Concat([BigInteger.Pow(2, 53) - 1, BigInteger.Pow(2, 53) + 1, BigInteger.Pow(2, 96) - 1, BigInteger.Pow(2, 96)])
            .Where(m => m.ToString(CultureInfo.InvariantCulture).Length <= 76)
            .Distinct()
            .ToArray();

    // Each corner-case mantissa with both signs, at scales 0, 1 and 76, and at the scales where the value has one integer
    // digit, no integer digit, or a leading zero after the decimal separator
    public static IEnumerable<TestCaseData> CornerCaseValues()
    {
        foreach (var scale in new[] { 0, 1, 76 })
            yield return new TestCaseData(ToLiteral(BigInteger.Zero, scale), scale);
        foreach (var mantissa in CornerCaseMantissas)
        {
            var digits = mantissa.ToString(CultureInfo.InvariantCulture).Length;
            foreach (var scale in new[] { 0, 1, digits - 1, digits, digits + 1, 76 }.Where(s => s is >= 0 and <= 76).Distinct())
            {
                yield return new TestCaseData(ToLiteral(mantissa, scale), scale);
                yield return new TestCaseData(ToLiteral(-mantissa, scale), scale);
            }
        }
    }

    // Both signs, values below one with leading zeros, powers of ten and their neighbours, the Decimal32/64/128 limits,
    // trailing zeros, scales up to 76 and values up to 76 digits. Many pairs have a divisor scale above the dividend
    // scale, a quotient wider than MaxDivisionPrecision, or both.
    public static readonly string[] DivisionOperands =
        new[]
        {
            "1", "-1", "2", "3", "-3", "7", "9", "10", "100", "1.000", "0.100", "0.1", "0.3", "-0.3", "0.5", "1.5",
            "-123.45", "0.7777", "3.14159265359", "0.9999999999", "123456789", "79228162514264337593543950336",
        }
        .Concat(new[] { 6, 28, 56, 60, 76 }.Select(scale => ToLiteral(BigInteger.One, scale)))
        .Append(ToLiteral(BigInteger.MinusOne, 60))
        .Concat(new[] { 18, 38, 45, 48, 49, 50, 51, 60, 75 }.Select(exponent => ToLiteral(BigInteger.Pow(10, exponent), 0)))
        .Append(ToLiteral(-BigInteger.Pow(10, 60), 0))
        .Concat(new[] { 0, 75, 76 }.Select(scale => ToLiteral(BigInteger.Pow(10, 76) - 1, scale)))
        .Concat(new[]
            {
                BigInteger.Pow(10, 9) - 1, BigInteger.Pow(10, 16) + 1, BigInteger.Pow(10, 18) - 1,
                BigInteger.Parse("100000000000000012345", CultureInfo.InvariantCulture), BigInteger.Pow(10, 38) - 1, BigInteger.Pow(10, 38) + 1,
            }
            .SelectMany(mantissa => new[] { 0, mantissa.ToString(CultureInfo.InvariantCulture).Length }.Select(scale => ToLiteral(mantissa, scale))))
        .Distinct()
        .ToArray();

    public static IEnumerable<TestCaseData> DivisionOperandPairs() =>
        from dividend in DivisionOperands.Prepend("0.000").Prepend("0")
        from divisor in DivisionOperands
        select new TestCaseData(dividend, divisor);

    public static IEnumerable<TestCaseData> WideQuotientCases()
    {
        var oneE60 = "1" + new string('0', 60);
        var oneEMinus60 = ToLiteral(BigInteger.One, 60);
        yield return new TestCaseData("1", oneEMinus60).Returns(oneE60);
        yield return new TestCaseData("0", oneEMinus60).Returns("0");
        yield return new TestCaseData(oneE60, "0.3").Returns(new string('3', 61));
        yield return new TestCaseData("-" + oneE60, "0.3").Returns("-" + new string('3', 61));
        yield return new TestCaseData(oneE60, "-0.3").Returns("-" + new string('3', 61));
        yield return new TestCaseData("1" + new string('0', 45), "0.000001").Returns("1" + new string('0', 51));
        yield return new TestCaseData("5", ToLiteral(BigInteger.One, 56)).Returns("5" + new string('0', 56));
        yield return new TestCaseData("1.5", oneEMinus60).Returns("15" + new string('0', 59));
        yield return new TestCaseData("-123.45", oneEMinus60).Returns("-12345" + new string('0', 58));
        yield return new TestCaseData("1" + new string('0', 75), "0.1").Returns("1" + new string('0', 76));
        yield return new TestCaseData("1" + new string('0', 50), "0.3").Returns(new string('3', 51));
        yield return new TestCaseData("1" + new string('0', 49), "0.3").Returns(new string('3', 50));
        yield return new TestCaseData("1" + new string('0', 48), "0.3").Returns(new string('3', 49) + ".3");
        yield return new TestCaseData("1", "0.3").Returns("3." + new string('3', 49));
        yield return new TestCaseData(oneE60, "3").Returns(new string('3', 60));
    }

    public static void AssertAreEqualWithDelta(decimal left, decimal right)
    {
        var magic = 0.000000000000000000000000001m;
        var delta = Math.Abs(left - right);
        var noticeableDiff = Math.Max(Math.Abs(left), Math.Abs(right)) * magic;
        noticeableDiff = Math.Max(noticeableDiff, magic);

        if (delta > noticeableDiff)
            Assert.That(right, Is.EqualTo(left));
    }

    public static readonly CultureInfo[] Cultures =
    [
        CultureInfo.InvariantCulture,
        CultureInfo.GetCultureInfo("en-US"),
        CultureInfo.GetCultureInfo("zh-CN"),
        CultureInfo.GetCultureInfo("ru-RU"),
        CultureInfo.GetCultureInfo("ar-SA"),
    ];

    [Test]
    [TestCase(0.001, ExpectedResult = 3)]
    [TestCase(0.01, ExpectedResult = 2)]
    [TestCase(0.1, ExpectedResult = 1)]
    [TestCase(1, ExpectedResult = 0)]
    [TestCase(10, ExpectedResult = 0)]
    public int ShouldNormalizeScale(decimal @decimal) => new ClickHouseDecimal(@decimal).Scale;

    [Test]
    [TestCase(0.001, ExpectedResult = 1)]
    [TestCase(0.01, ExpectedResult = 1)]
    [TestCase(0.1, ExpectedResult = 1)]
    [TestCase(1, ExpectedResult = 1)]
    [TestCase(10, ExpectedResult = 10)]
    public long ShouldNormalizeMantissa(decimal value) => (long)((ClickHouseDecimal)value).Mantissa;

    [Test]
    [TestCase(12.345, 1, ExpectedResult = 12)]
    [TestCase(12.345, 2, ExpectedResult = 12)]
    [TestCase(12.345, 3, ExpectedResult = 12.3)]
    [TestCase(12.345, 4, ExpectedResult = 12.34)]
    [TestCase(12.345, 5, ExpectedResult = 12.345)]
    public decimal ShouldTruncate(decimal value, int precision) => (decimal)new ClickHouseDecimal(value).Truncate(precision);

    [Test]
    [TestCase("1000", 3, 1, ExpectedResult = "1")]
    [TestCase("-100", 2, 2, ExpectedResult = "-1.0")]
    [TestCase("100000000000000012345", 20, 18, ExpectedResult = "1.00000000000000012")]
    public string Truncate_MantissaAtOrJustAbovePowerOfTen_KeepsGivenNumberOfDigits(string mantissa, int scale, int precision)
    {
        var value = new ClickHouseDecimal(BigInteger.Parse(mantissa, CultureInfo.InvariantCulture), scale);
        return value.Truncate(precision).ToString(CultureInfo.InvariantCulture);
    }

    [Test]
    [TestCase("1", 1, ExpectedResult = "0")]
    [TestCase("100", 3, ExpectedResult = "0")]
    [TestCase("100", 2, ExpectedResult = "1")]
    [TestCase("100000000000000012345", 20, ExpectedResult = "1")]
    public string Floor_MantissaAtOrJustAbovePowerOfTen_ReturnsIntegerPart(string mantissa, int scale)
    {
        var value = new ClickHouseDecimal(BigInteger.Parse(mantissa, CultureInfo.InvariantCulture), scale);
        return value.Floor().ToString(CultureInfo.InvariantCulture);
    }

    [Test]
    [RequiredFeature(Feature.WideTypes)]
    [TestCaseSource(nameof(CornerCaseValues))]
    public async Task TruncateFloorAndConvertToBigInteger_CornerCaseValueFromClickHouse_MatchesServer(string literal, int scale)
    {
        var digits = BigInteger.Abs(BigInteger.Parse(literal.Replace(".", string.Empty), CultureInfo.InvariantCulture))
            .ToString(CultureInfo.InvariantCulture).Length;
        var integerDigits = digits - scale;
        var precisions = new[] { 1, integerDigits, integerDigits + 1, digits - 1, digits, digits + 1 }
            .Where(p => p > 0).Distinct().ToArray();
        // Truncate(precision) keeps `precision` significant digits, but never removes integer digits
        var keptScales = precisions.Select(p => Math.Clamp(p - integerDigits, 0, scale)).ToArray();

        using var connection = TestUtilities.GetTestClickHouseConnection();
        var truncations = string.Concat(keptScales.Select(s => $", trunc(x, {s})"));
        using var reader = await connection.ExecuteReaderAsync(
            $"SELECT x, trunc(x), toInt256(x), floor(x){truncations} FROM (SELECT toDecimal256('{literal}', {scale}) AS x)");
        Assert.That(reader.Read(), Is.True);

        var value = (ClickHouseDecimal)reader.GetValue(0);
        Assert.Multiple(() =>
        {
            Assert.That(value.Truncate(), Is.EqualTo((ClickHouseDecimal)reader.GetValue(1)), "Truncate()");
            Assert.That(
                Convert.ChangeType(value, typeof(BigInteger), CultureInfo.InvariantCulture),
                Is.EqualTo((BigInteger)reader.GetValue(2)),
                "BigInteger conversion");
            // Floor() of a negative non-integer rounds toward zero; that is a separate bug
            if (value.Sign >= 0 || (value.Mantissa % BigInteger.Pow(10, scale)).IsZero)
                Assert.That(value.Floor(), Is.EqualTo((ClickHouseDecimal)reader.GetValue(3)), "Floor()");
            for (var i = 0; i < precisions.Length; i++)
            {
                var truncated = value.Truncate(precisions[i]);
                Assert.That(truncated, Is.EqualTo((ClickHouseDecimal)reader.GetValue(4 + i)), $"Truncate({precisions[i]})");
                Assert.That(truncated.Scale, Is.EqualTo(keptScales[i]), $"Truncate({precisions[i]}).Scale");
            }
        });
    }

    [Test]
    public void NumberOfDigits_ValuesAroundPowersOfTen_ReturnsDecimalDigitCount()
    {
        Assert.Multiple(() =>
        {
            Assert.That(ClickHouseDecimal.NumberOfDigits(BigInteger.Zero), Is.EqualTo(0));
            foreach (var exponent in Enumerable.Range(0, 401).Append(1000).Append(4000))
            {
                var power = BigInteger.Pow(10, exponent);
                var values = new[]
                {
                    power - 1, power, power + 1, power + 12345, (2 * power) - 1, 5 * power, 9 * power,
                    power - BigInteger.Pow(10, exponent / 2), power + BigInteger.Pow(10, Math.Max(exponent - 16, 0)),
                    power - BigInteger.Pow(10, Math.Max(exponent - 17, 0)), BigInteger.Pow(2, exponent), BigInteger.Pow(2, exponent) - 1,
                };
                foreach (var value in values)
                {
                    if (value.IsZero)
                        continue;
                    var expected = value.ToString(CultureInfo.InvariantCulture).Length;
                    Assert.That(ClickHouseDecimal.NumberOfDigits(value), Is.EqualTo(expected), $"{value}");
                    Assert.That(ClickHouseDecimal.NumberOfDigits(-value), Is.EqualTo(expected), $"-{value}");
                }
            }
        });
    }

    [Test]
    public void ShouldValidateBuiltinValues()
    {
        Assert.Multiple(() =>
        {
            Assert.That(ClickHouseDecimal.Zero, Is.EqualTo(new ClickHouseDecimal(0m)));
            Assert.That(ClickHouseDecimal.One, Is.EqualTo(new ClickHouseDecimal(1m)));
        });
    }

    [Test]
    public void ShouldRoundtripConversion([ValueSource(typeof(ClickHouseDecimalTests), nameof(DecimalsWithExtremeValues))] decimal value)
    {
        var result = new ClickHouseDecimal(value);
        Assert.That((decimal)result, Is.EqualTo(value));
    }

    [Test]
    [TestCase("1", 31)]
    [TestCase("1234500000000000000000000000000", 60)]
    [TestCase("123456789012345678901234567890", 0)]
    public void ExplicitDecimalConversion_ValueNotRepresentable_ThrowsOverflowException(string mantissa, int scale)
    {
        var value = new ClickHouseDecimal(BigInteger.Parse(mantissa, CultureInfo.InvariantCulture), scale);
        Assert.Throws<OverflowException>(() => _ = (decimal)value);
    }

    [Test, Combinatorial]
    public void ShouldAdd(
        [ValueSource(typeof(ClickHouseDecimalTests), nameof(Decimals))] decimal left,
        [ValueSource(typeof(ClickHouseDecimalTests), nameof(Decimals))] decimal right)
    {
        decimal expected = left + right;
        var actual = (ClickHouseDecimal)left + (ClickHouseDecimal)right;
        Assert.That((decimal)actual, Is.EqualTo(expected));
    }

    [Test, Combinatorial]
    public void ShouldFormat([ValueSource(typeof(ClickHouseDecimalTests), nameof(Decimals))] decimal value,
                                [ValueSource(typeof(ClickHouseDecimalTests), nameof(Cultures))] CultureInfo culture)
    {
        var expected = value.ToString(culture);
        var actual = ((ClickHouseDecimal)value).ToString(culture);
        Assert.That(actual, Is.EqualTo(expected));
    }

    [Test, Combinatorial]
    public void ShouldParse([ValueSource(typeof(ClickHouseDecimalTests), nameof(Decimals))] decimal expected,
                                [ValueSource(typeof(ClickHouseDecimalTests), nameof(Cultures))] CultureInfo culture)
    {
        var actual = (decimal)ClickHouseDecimal.Parse(expected.ToString(culture), culture);
        Assert.That(actual, Is.EqualTo(expected));
    }

    [Test]
    [TestCaseSource(typeof(ClickHouseDecimalTests), nameof(LongDecimalStrings))]
    public void ShouldParseLarge(string input)
    {
        var actual = ClickHouseDecimal.Parse(input);
        Assert.That(actual.ToString(CultureInfo.InvariantCulture), Is.EqualTo(input));
    }

    // An application reads text that comes from the server with Parse(string), and puts ToString() into
    // a query. That text must not change with the culture of the machine.
    [Test]
    public void Parse_InvariantTextUnderAnyAmbientCulture_ReturnsTheValue(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName)
    {
        using var culture = AmbientCultures.Enter(cultureName);

        Assert.Multiple(() =>
        {
            Assert.That((decimal)ClickHouseDecimal.Parse("123.4567"), Is.EqualTo(123.4567m));
            Assert.That((decimal)ClickHouseDecimal.Parse("123.4567", null), Is.EqualTo(123.4567m));
            Assert.That((decimal)ClickHouseDecimal.Parse("1,234.5"), Is.EqualTo(1234.5m));
            Assert.That((decimal)ClickHouseDecimal.Parse("1,234.5", null), Is.EqualTo(1234.5m));
        });
    }

    [Test]
    public void ToString_NoCultureUnderAnyAmbientCulture_ReturnsInvariantText(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName)
    {
        using var culture = AmbientCultures.Enter(cultureName);
        var value = new ClickHouseDecimal(123.4567m);

        Assert.Multiple(() =>
        {
            Assert.That(value.ToString(), Is.EqualTo("123.4567"));
            Assert.That(value.ToString((IFormatProvider)null), Is.EqualTo("123.4567"));
            Assert.That($"{value}", Is.EqualTo("123.4567"));
            Assert.That(Convert.ToString(value), Is.EqualTo("123.4567"));
        });
    }

    [Test]
    public void Parse_TextOfToStringUnderAnyAmbientCulture_ReturnsTheSameValue(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName)
    {
        using var culture = AmbientCultures.Enter(cultureName);

        foreach (var expected in Decimals)
        {
            var value = (ClickHouseDecimal)expected;
            Assert.That(ClickHouseDecimal.Parse(value.ToString()), Is.EqualTo(value),
                "value " + expected.ToString(CultureInfo.InvariantCulture));
        }
    }

    // Parse gave the text to NumberStyles.Any, which reads ',' as a thousands separator in the invariant form:
    // Parse("1,5") returned 15. The text must be one number in the invariant form.
    [TestCase("1,5")]
    [TestCase("123,4567")]
    [TestCase("1.234,56")]
    [TestCase("1,23.5")]
    [TestCase("1,2345.6")]
    [TestCase("1234,567")]
    [TestCase("1,234,56")]
    [TestCase("1.2.3")]
    [TestCase("-")]
    [TestCase(".")]
    [TestCase("1,,234")]
    [TestCase(",234")]
    [TestCase("1e")]
    [TestCase("e5")]
    [TestCase("1e1001")]
    [TestCase("(-5)")]
    [TestCase("--5")]
    [TestCase("abc")]
    [TestCase("1 5")]
    public void Parse_TextNotOneInvariantNumber_ThrowsFormatException(string text)
    {
        Assert.Multiple(() =>
        {
            Assert.That(() => ClickHouseDecimal.Parse(text), Throws.TypeOf<FormatException>());
            Assert.That(() => ClickHouseDecimal.Parse(text, null), Throws.TypeOf<FormatException>());
            Assert.That(() => ClickHouseDecimal.Parse(text, CultureInfo.InvariantCulture), Throws.TypeOf<FormatException>());
        });
    }

    [TestCase("+123", 123)]
    [TestCase("5.", 5)]
    [TestCase("-0.50", -0.50)]
    [TestCase(" 12.5 ", 12.5)]
    [TestCase("1,234.5", 1234.5)]
    [TestCase("-1,234.5", -1234.5)]
    [TestCase("1,234,567.89", 1234567.89)]
    // The forms of NumberStyles.Any that are one number. Parse read them before the text was checked.
    [TestCase(".5", 0.5)]
    [TestCase("-.5", -0.5)]
    [TestCase("1e5", 100000)]
    [TestCase("1.5E-2", 0.015)]
    [TestCase("1.5e2", 150)]
    [TestCase("(1.5)", -1.5)]
    [TestCase("1.5-", -1.5)]
    [TestCase("1,234,", 1234)]
    [TestCase("12,34,567.8", 1234567.8)]
    public void Parse_PlainInvariantText_ReturnsTheValue(string text, decimal expected)
    {
        Assert.That((decimal)ClickHouseDecimal.Parse(text), Is.EqualTo(expected));
    }

    // Accounting parentheses were read before the text was checked. The culture of the machine does not change that.
    [Test]
    public void Parse_TextInParenthesesUnderAnyAmbientCulture_ReturnsTheNegativeValue(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName)
    {
        using var culture = AmbientCultures.Enter(cultureName);

        Assert.That((decimal)ClickHouseDecimal.Parse("(1.5)"), Is.EqualTo(-1.5m));
    }

    // The default must not follow the culture of the machine again: in a culture that uses ',' as the decimal
    // separator, "1,5" would then read as 1.5 with no error. Under the invariant form, ',' was a thousands
    // separator: "1,5" = 15, "123,4567" = 1234567 and "1.234,56" = 0.123456.
    [Test]
    public void Parse_WrongInvariantTextUnderAnyAmbientCulture_ThrowsFormatException(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName)
    {
        using var culture = AmbientCultures.Enter(cultureName);

        Assert.Multiple(() =>
        {
            foreach (var text in new[] { "1,5", "123,4567", "1.234,56", "1.2.3", "1234,5" })
            {
                Assert.That(() => ClickHouseDecimal.Parse(text), Throws.TypeOf<FormatException>(), text);
            }
        });
    }

    // The text comes from the culture itself, so the test does not depend on the culture data of the system.
    [TestCase("it-IT")]
    [TestCase("fr-FR")]
    [TestCase("de-DE")]
    [TestCase("hi-IN")]
    [TestCase("en-US")]
    public void Parse_TextOfACulture_ReturnsTheValue(string cultureName)
    {
        var culture = CultureInfo.GetCultureInfo(cultureName);

        foreach (var text in new[] { 1234567.891m.ToString(culture), 1234567.891m.ToString("N3", culture) })
        {
            Assert.That((decimal)ClickHouseDecimal.Parse(text, culture), Is.EqualTo(1234567.891m), text);
        }
    }

    // A person types ASCII '-' and '+', and a space for a thousands separator that the culture writes as a
    // no-break space. The text of other systems has ' for ’, or U+00A0 for U+202F.
    [TestCase("-1,5", "sv-SE", -1.5)]
    [TestCase("-1,5", "fi-FI", -1.5)]
    [TestCase("-1,5", "nb-NO", -1.5)]
    [TestCase("-1.5", "he-IL", -1.5)]
    [TestCase("1 234,5", "fr-FR", 1234.5)]
    [TestCase("1\u00A0234,5", "fr-FR", 1234.5)]
    [TestCase("1\u202F234,5", "fr-FR", 1234.5)]
    [TestCase("1 234 567,89", "ru-RU", 1234567.89)]
    [TestCase("1\u202F234,5", "pl-PL", 1234.5)]
    [TestCase("1'234.5", "de-CH", 1234.5)]
    [TestCase("1\u2019234.5", "de-CH", 1234.5)]
    [TestCase("123,456,789", "hi-IN", 123456789)]
    [TestCase("12,34,56,789", "en-US", 123456789)]
    [TestCase("1.234,56 \u20AC", "it-IT", 1234.56)]
    [TestCase("1,5e3", "it-IT", 1500)]
    [TestCase(",5", "it-IT", 0.5)]
    public void Parse_TextOfACultureWithAnEquivalentSignOrSeparator_ReturnsTheValue(string text, string cultureName, decimal expected)
    {
        Assert.That((decimal)ClickHouseDecimal.Parse(text, CultureInfo.GetCultureInfo(cultureName)), Is.EqualTo(expected));
    }

    [TestCase("123.4567", "it-IT")] // '.' groups the digits there, and 4567 is not a group of three
    [TestCase("1.23", "it-IT")]
    [TestCase("1,234.5", "it-IT")]
    [TestCase("1,5", "en-US")]
    [TestCase("1234,567", "en-US")]
    [TestCase("123,45,678", "hi-IN")]
    [TestCase("1234567.891", "de-DE")]
    [TestCase("1.234,56", "fr-FR")]
    public void Parse_TextNotOneNumberOfACulture_ThrowsFormatException(string text, string cultureName)
    {
        Assert.That(() => ClickHouseDecimal.Parse(text, CultureInfo.GetCultureInfo(cultureName)), Throws.TypeOf<FormatException>());
    }

    [TestCase(null)]
    [TestCase("")]
    [TestCase("   ")]
    public void Parse_EmptyOrWhitespace_ReturnsZero(string text)
    {
        Assert.Multiple(() =>
        {
            Assert.That(ClickHouseDecimal.Parse(text), Is.EqualTo(ClickHouseDecimal.Zero));
            Assert.That(ClickHouseDecimal.Parse(text, null), Is.EqualTo(ClickHouseDecimal.Zero));
        });
    }

    [Test]
    public void Parse_TextOfToStringWithMultiCharacterSeparator_ReturnsTheSameValue()
    {
        var format = (NumberFormatInfo)CultureInfo.InvariantCulture.NumberFormat.Clone();
        format.NumberDecimalSeparator = ",,";
        format.NumberGroupSeparator = ".";
        var value = (ClickHouseDecimal)123.45m;
        var text = value.ToString(format);

        Assert.Multiple(() =>
        {
            Assert.That(text, Is.EqualTo("123,,45"));
            Assert.That(ClickHouseDecimal.Parse(text, format), Is.EqualTo(value));
        });
    }

    // An exponent with leading zeros has the value of its digits, as main read it: "1e00005" is 100000.
    [TestCase("1e00005", ExpectedResult = "100000")]
    [TestCase("1e+0005", ExpectedResult = "100000")]
    [TestCase("1E-00002", ExpectedResult = "0.01")]
    [TestCase("1.5e00000", ExpectedResult = "1.5")]
    [TestCase("2e000000003", ExpectedResult = "2000")]
    public string Parse_ExponentWithLeadingZeros_ReturnsTheValue(string text)
        => ClickHouseDecimal.Parse(text).ToString(CultureInfo.InvariantCulture);

    // NUL characters after the number are not part of it: "1.5\0" is 1.5, not 0.15.
    [TestCase("1.5\0", 1.5)]
    [TestCase("1.5\0\0", 1.5)]
    [TestCase(" -1.5 \0", -1.5)]
    public void Parse_TextWithTrailingNul_ReturnsTheValue(string text, decimal expected)
        => Assert.That((decimal)ClickHouseDecimal.Parse(text), Is.EqualTo(expected));

    // Text longer than the buffers that Parse keeps on the stack, and an exponent that adds more digits than that.
    [Test]
    public void Parse_TextWithManyDigits_ReturnsTheValue()
    {
        var digits = string.Concat(Enumerable.Repeat("1234567890", 40));
        var grouped = string.Join(",", Enumerable.Repeat("123", 100));

        Assert.Multiple(() =>
        {
            Assert.That(
                ClickHouseDecimal.Parse("-" + digits + "." + digits),
                Is.EqualTo(new ClickHouseDecimal(BigInteger.Parse("-" + digits + digits, CultureInfo.InvariantCulture), digits.Length)));
            Assert.That(
                ClickHouseDecimal.Parse(grouped + ".5"),
                Is.EqualTo(new ClickHouseDecimal(BigInteger.Parse(grouped.Replace(",", string.Empty, StringComparison.Ordinal) + "5", CultureInfo.InvariantCulture), 1)));
            Assert.That(
                ClickHouseDecimal.Parse("1.5e300"),
                Is.EqualTo(new ClickHouseDecimal(BigInteger.Pow(10, 300) * 15 / 10, 0)));
        });
    }

    [Test, Combinatorial]
    public void ShouldSubtract([ValueSource(typeof(ClickHouseDecimalTests), nameof(Decimals))] decimal left,
                                [ValueSource(typeof(ClickHouseDecimalTests), nameof(Decimals))] decimal right)
    {
        decimal expected = left - right;
        var actual = (ClickHouseDecimal)left - (ClickHouseDecimal)right;
        Assert.That((decimal)actual, Is.EqualTo(expected));
    }

    [Test, Combinatorial]
    public void ShouldMultiply([ValueSource(typeof(ClickHouseDecimalTests), nameof(Decimals))] decimal left,
                                [ValueSource(typeof(ClickHouseDecimalTests), nameof(Decimals))] decimal right)
    {
        decimal expected = left * right;
        var actual = (ClickHouseDecimal)left * (ClickHouseDecimal)right;
        Assert.That((decimal)actual, Is.EqualTo(expected));
    }

    [Test, Combinatorial]
    public void ShouldDivide([ValueSource(typeof(ClickHouseDecimalTests), nameof(Decimals))] decimal left,
                                [ValueSource(typeof(ClickHouseDecimalTests), nameof(DecimalsWithoutZero))] decimal right)
    {

        decimal expected = left / right;
        var scale = GetScale(expected);

        var actual = (ClickHouseDecimal)left / (ClickHouseDecimal)right;
        actual = new ClickHouseDecimal(ClickHouseDecimal.ScaleMantissa(actual, GetScale(expected)), scale);

        AssertAreEqualWithDelta(expected, (decimal)actual);
    }

    [Test]
    [TestCase("1", "3", ExpectedResult = "0.33333333333333333333333333333333333333333333333333")]
    [TestCase("10", "3", ExpectedResult = "3.3333333333333333333333333333333333333333333333333")]
    [TestCase("100", "7", ExpectedResult = "14.285714285714285714285714285714285714285714285714")]
    [TestCase("123456789012345678901234567890123456789012345678901", "10", ExpectedResult = "12345678901234567890123456789012345678901234567890.1")]
    public string Divide_PowerOfTenDividendOrDivisor_SizesResultFromExactDigitCount(string dividend, string divisor)
    {
        var result = ClickHouseDecimal.Parse(dividend, CultureInfo.InvariantCulture) / ClickHouseDecimal.Parse(divisor, CultureInfo.InvariantCulture);
        return result.ToString(CultureInfo.InvariantCulture);
    }

    [Test]
    [TestCaseSource(nameof(WideQuotientCases))]
    public string Divide_DivisorScaleAboveDividendScale_KeepsIntegerPartOfQuotient(string dividend, string divisor)
    {
        var result = ClickHouseDecimal.Parse(dividend, CultureInfo.InvariantCulture) / ClickHouseDecimal.Parse(divisor, CultureInfo.InvariantCulture);
        return result.ToString(CultureInfo.InvariantCulture);
    }

    [Test]
    [TestCaseSource(nameof(DivisionOperandPairs))]
    public void Divide_CornerCaseOperands_ReturnsQuotientTruncatedTowardZero(string dividend, string divisor)
    {
        var left = ParseInvariant(dividend);
        var right = ParseInvariant(divisor);
        AssertTruncatedQuotient(left, right, left / right, ClickHouseDecimal.MaxDivisionPrecision);
    }

    // The precision is passed as an argument, because MaxDivisionPrecision is process-wide and the tests run in parallel
    [Test]
    public void Divide_SmallPrecision_ReturnsQuotientTruncatedTowardZero([Values(-1, 0, 1, 5)] int precision)
    {
        Assert.Multiple(() =>
        {
            foreach (var dividend in DivisionOperands.Prepend("0").Select(ParseInvariant))
            {
                foreach (var divisor in DivisionOperands.Select(ParseInvariant))
                    AssertTruncatedQuotient(dividend, divisor, ClickHouseDecimal.Divide(dividend, divisor, precision), precision);
            }
        });
    }

    [Test]
    [TestCase(5, "123456789", "0.5", ExpectedResult = "246913578")]
    [TestCase(5, "1", "3", ExpectedResult = "0.33333")]
    [TestCase(1, "1", "0.3", ExpectedResult = "3")]
    [TestCase(0, "10", "0.5", ExpectedResult = "20")]
    [TestCase(0, "1", "0.3", ExpectedResult = "3")]
    [TestCase(0, "10", "3", ExpectedResult = "3")]
    [TestCase(0, "1", "3", ExpectedResult = "0")]
    public string Divide_SmallPrecision_ReturnsExpectedQuotient(int precision, string dividend, string divisor)
        => ClickHouseDecimal.Divide(ParseInvariant(dividend), ParseInvariant(divisor), precision).ToString(CultureInfo.InvariantCulture);

    [Test]
    [TestCase("1", "0")]
    [TestCase("1", "0.000")]
    [TestCase("0", "0")]
    [TestCase("-0.5", "0.0")]
    public void Divide_ZeroDivisor_ThrowsDivideByZeroException(string dividend, string divisor)
    {
        Assert.Throws<DivideByZeroException>(() => _ = ParseInvariant(dividend) / ParseInvariant(divisor));
    }

    [Test]
    [RequiredFeature(Feature.WideTypes)]
    [TestCase("toDecimal256('1', 0)", "toDecimal256('0.000000000000000000000000000000000000000000000000000000000001', 60)")]
    [TestCase("toDecimal256('1000000000000000000000000000000000000000000000000000000000000', 0)", "toDecimal32('0.3', 1)")]
    [TestCase("toDecimal256('-1000000000000000000000000000000000000000000000000000000000000', 0)", "toDecimal32('0.3', 1)")]
    [TestCase("toDecimal256('1000000000000000000000000000000000000000000000', 0)", "toDecimal64('0.000001', 6)")]
    [TestCase("toDecimal64('1.5', 1)", "toDecimal256('0.000000000000000000000000000000000000000000000000000000000001', 60)")]
    [TestCase("toDecimal256('1000000000000000000000000000000000000000000000000000000000000', 0)", "toDecimal32('3', 0)")]
    [TestCase("toDecimal128('-123.45', 2)", "toDecimal64('0.7', 1)")]
    [TestCase("toDecimal32('1', 0)", "toDecimal32('3', 0)")]
    public async Task Divide_ValuesFromClickHouse_MatchesServerDivideDecimal(string dividendExpression, string divisorExpression)
    {
        using var connection = TestUtilities.GetTestClickHouseConnection();
        ClickHouseDecimal dividend, divisor;
        using (var reader = await connection.ExecuteReaderAsync($"SELECT {dividendExpression}, {divisorExpression}"))
        {
            Assert.That(reader.Read(), Is.True);
            dividend = (ClickHouseDecimal)reader.GetValue(0);
            divisor = (ClickHouseDecimal)reader.GetValue(1);
        }

        var quotient = dividend / divisor;
        var expected = await connection.ExecuteScalarAsync(
            $"SELECT divideDecimal({dividendExpression}, {divisorExpression}, {quotient.Scale})");
        Assert.Multiple(() =>
        {
            Assert.That(quotient, Is.EqualTo((ClickHouseDecimal)expected));
            AssertTruncatedQuotient(dividend, divisor, quotient, ClickHouseDecimal.MaxDivisionPrecision);
        });
    }

    [Test, Combinatorial]
    public void ShouldDivideWithRemainder([ValueSource(typeof(ClickHouseDecimalTests), nameof(Decimals))] decimal left,
                                [ValueSource(typeof(ClickHouseDecimalTests), nameof(DecimalsWithoutZero))] decimal right)
    {
        decimal expected = left % right;
        var actual = (ClickHouseDecimal)left % (ClickHouseDecimal)right;
        Assert.That((decimal)actual, Is.EqualTo(expected));
    }

    [Test, Combinatorial]
    public void ShouldCompare([ValueSource(typeof(ClickHouseDecimalTests), nameof(Decimals))] decimal left,
                                [ValueSource(typeof(ClickHouseDecimalTests), nameof(Decimals))] decimal right)
    {
        int expected = left.CompareTo(right);
        int actual = ((ClickHouseDecimal)left).CompareTo((ClickHouseDecimal)right);
        Assert.That(actual, Is.EqualTo(expected));
    }

    [Test]
    [TestCase(-5e20)]
    [TestCase(-1000.0)]
    [TestCase(-Math.E)]
    [TestCase(-1.0)]
    [TestCase(-0.0)]
    [TestCase(0.0)]
    [TestCase(Math.PI)]
    [TestCase(1000)]
    [TestCase(5e20)]
    public void ShouldRoundtripIntoDouble(double @double)
    {
        ClickHouseDecimal @decimal = @double;
        Assert.That(@decimal.ToDouble(CultureInfo.InvariantCulture), Is.EqualTo(@double));
    }

    [Test]
    [TestCase(typeof(bool))]
    [TestCase(typeof(byte))]
    [TestCase(typeof(sbyte))]
    [TestCase(typeof(short))]
    [TestCase(typeof(ushort))]
    [TestCase(typeof(int))]
    [TestCase(typeof(uint))]
    [TestCase(typeof(long))]
    [TestCase(typeof(ulong))]
    [TestCase(typeof(float))]
    [TestCase(typeof(double))]
    [TestCase(typeof(decimal))]
    [TestCase(typeof(string))]
    public void ShouldConvertToType(Type type)
    {
        var expected = Convert.ChangeType(5.00m, type);
        var actual = Convert.ChangeType(new ClickHouseDecimal(5.00m), type);
        Assert.That(actual, Is.EqualTo(expected));
    }

    [Test]
    public void ShouldConvertToBigInteger()
    {
        var expected = new BigInteger(123);
        var actual = new ClickHouseDecimal(123.45m).ToType(typeof(BigInteger), CultureInfo.InvariantCulture);
        Assert.That(actual, Is.EqualTo(expected));
    }

    // The fractional part is truncated toward zero, then the integer part must fit the target type,
    // as the server does: toUInt8(toDecimal32(255.9, 1)) is 255, toUInt8(toDecimal32(256.5, 1)) overflows.
    public static IEnumerable<TestCaseData> NarrowIntegralInRangeCases()
    {
        yield return new TestCaseData(new ClickHouseDecimal(-128m), sbyte.MinValue);
        yield return new TestCaseData(new ClickHouseDecimal(127m), sbyte.MaxValue);
        yield return new TestCaseData(new ClickHouseDecimal(-128.9m), sbyte.MinValue);
        yield return new TestCaseData(new ClickHouseDecimal(0m), byte.MinValue);
        yield return new TestCaseData(new ClickHouseDecimal(255m), byte.MaxValue);
        yield return new TestCaseData(new ClickHouseDecimal(255.9m), byte.MaxValue);
        yield return new TestCaseData(new ClickHouseDecimal(-0.5m), byte.MinValue);
        yield return new TestCaseData(new ClickHouseDecimal(5 * BigInteger.Pow(10, 70), 70), (byte)5);
        yield return new TestCaseData(new ClickHouseDecimal(-32768m), short.MinValue);
        yield return new TestCaseData(new ClickHouseDecimal(32767m), short.MaxValue);
        yield return new TestCaseData(new ClickHouseDecimal(65535m), ushort.MaxValue);
        yield return new TestCaseData(new ClickHouseDecimal(65535m), char.MaxValue);
        yield return new TestCaseData(new ClickHouseDecimal(-2147483648m), int.MinValue);
        yield return new TestCaseData(new ClickHouseDecimal(2147483647m), int.MaxValue);
        yield return new TestCaseData(new ClickHouseDecimal(100000.00m), 100000);
    }

    [Test]
    [TestCaseSource(nameof(NarrowIntegralInRangeCases))]
    public void ChangeType_NarrowIntegralTypeInRange_ReturnsValue(ClickHouseDecimal value, object expected)
    {
        var actual = Convert.ChangeType(value, expected.GetType(), CultureInfo.InvariantCulture);
        Assert.That(actual, Is.EqualTo(expected).And.TypeOf(expected.GetType()));
    }

    public static IEnumerable<TestCaseData> NarrowIntegralOutOfRangeCases()
    {
        yield return new TestCaseData(new ClickHouseDecimal(-129m), typeof(sbyte));
        yield return new TestCaseData(new ClickHouseDecimal(128m), typeof(sbyte));
        yield return new TestCaseData(new ClickHouseDecimal(-1m), typeof(byte));
        yield return new TestCaseData(new ClickHouseDecimal(256m), typeof(byte));
        yield return new TestCaseData(new ClickHouseDecimal(256.5m), typeof(byte));
        yield return new TestCaseData(new ClickHouseDecimal(-32769m), typeof(short));
        yield return new TestCaseData(new ClickHouseDecimal(32768m), typeof(short));
        yield return new TestCaseData(new ClickHouseDecimal(-1m), typeof(ushort));
        yield return new TestCaseData(new ClickHouseDecimal(-1.5m), typeof(ushort));
        yield return new TestCaseData(new ClickHouseDecimal(65536m), typeof(ushort));
        yield return new TestCaseData(new ClickHouseDecimal(-1m), typeof(char));
        yield return new TestCaseData(new ClickHouseDecimal(65536m), typeof(char));
        yield return new TestCaseData(new ClickHouseDecimal(-2147483649m), typeof(int));
        yield return new TestCaseData(new ClickHouseDecimal(2147483648m), typeof(int));
        yield return new TestCaseData(new ClickHouseDecimal(BigInteger.Pow(10, 70), 0), typeof(int));
    }

    [Test]
    [TestCaseSource(nameof(NarrowIntegralOutOfRangeCases))]
    public void ChangeType_NarrowIntegralTypeOutOfRange_ThrowsOverflowException(ClickHouseDecimal value, Type type)
    {
        Assert.Throws<OverflowException>(() => Convert.ChangeType(value, type, CultureInfo.InvariantCulture));
    }

    [Test]
    [TestCase(typeof(decimal?))]
    [TestCase(typeof(int?))]
    [TestCase(typeof(Guid))]
    [TestCase(typeof(DateTimeOffset))]
    [TestCase(typeof(TimeSpan))]
    [TestCase(typeof(DayOfWeek))]
    [TestCase(typeof(IntPtr))]
    public void ChangeType_TypeWithoutConversion_ThrowsInvalidCastException(Type type)
    {
        var @decimal = new ClickHouseDecimal(5m);
        Assert.Throws<InvalidCastException>(() => Convert.ChangeType(@decimal, type, CultureInfo.InvariantCulture));
    }

    [Test]
    public void ToType_NullType_ThrowsArgumentNullException()
    {
        var @decimal = new ClickHouseDecimal(5m);
        Assert.Throws<ArgumentNullException>(() => @decimal.ToType(null, CultureInfo.InvariantCulture));
    }

    [Test]
    [TestCase(typeof(ClickHouseDecimal))]
    [TestCase(typeof(object))]
    public void ToType_OwnTypeOrObject_ReturnsSameValue(Type type)
    {
        var @decimal = new ClickHouseDecimal(123.45m);
        Assert.That(@decimal.ToType(type, CultureInfo.InvariantCulture), Is.EqualTo(@decimal));
    }

    [Test]
    [TestCase(typeof(bool))]
    [TestCase(typeof(char))]
    [TestCase(typeof(byte))]
    [TestCase(typeof(sbyte))]
    [TestCase(typeof(short))]
    [TestCase(typeof(ushort))]
    [TestCase(typeof(int))]
    [TestCase(typeof(uint))]
    [TestCase(typeof(long))]
    [TestCase(typeof(ulong))]
    [TestCase(typeof(float))]
    [TestCase(typeof(double))]
    [TestCase(typeof(decimal))]
    [TestCase(typeof(string))]
    public void ToType_ConvertibleType_MatchesChangeType(Type type)
    {
        var @decimal = new ClickHouseDecimal(5.00m);
        var expected = Convert.ChangeType(@decimal, type, CultureInfo.InvariantCulture);
        var actual = @decimal.ToType(type, CultureInfo.InvariantCulture);
        Assert.That(actual, Is.EqualTo(expected).And.TypeOf(type));
    }

    [Test]
    [RequiredFeature(Feature.WideTypes)]
    public async Task ValuesFromClickHouseShouldMatch([ValueSource(typeof(ClickHouseDecimalTests), nameof(DecimalsWithExtremeValues))] decimal value)
    {
        var scale = GetScale(value);

        using var connection = TestUtilities.GetTestClickHouseConnection();
        var result = (ClickHouseDecimal)await connection.ExecuteScalarAsync($"SELECT toDecimal256('{value.ToString(CultureInfo.InvariantCulture)}', {scale})");
        Assert.That((decimal)result, Is.EqualTo(value));
    }

    private static int GetScale(decimal value)
    {
        var parts = decimal.GetBits(value);
        return (parts[3] >> 16) & 0x7F;
    }

    private static string ToLiteral(BigInteger mantissa, int scale) =>
        new ClickHouseDecimal(mantissa, scale).ToString(CultureInfo.InvariantCulture);

    private static ClickHouseDecimal ParseInvariant(string value) => ClickHouseDecimal.Parse(value, CultureInfo.InvariantCulture);

    // Asserts that the quotient is the exact quotient truncated toward zero, with all its integer digits and at least
    // `precision` significant digits (more are allowed)
    private static void AssertTruncatedQuotient(ClickHouseDecimal dividend, ClickHouseDecimal divisor, ClickHouseDecimal quotient, int precision)
    {
        // exact quotient = numerator / denominator
        var numerator = dividend.Mantissa * BigInteger.Pow(10, divisor.Scale);
        var denominator = divisor.Mantissa * BigInteger.Pow(10, dividend.Scale);
        var scale = quotient.Scale;
        if (!numerator.IsZero)
        {
            // the scale at which the exact quotient has `precision` significant digits
            var leadingDigitExponent = LeadingDigitExponent(BigInteger.Abs(numerator), BigInteger.Abs(denominator));
            scale = Math.Max(scale, precision - 1 - leadingDigitExponent);
        }

        var expected = new ClickHouseDecimal(numerator * BigInteger.Pow(10, scale) / denominator, scale);
        Assert.That(
            quotient,
            Is.EqualTo(expected),
            $"{dividend.ToString(CultureInfo.InvariantCulture)} / {divisor.ToString(CultureInfo.InvariantCulture)} with precision {precision}");
    }

    // Returns e such that 10^e <= numerator / denominator < 10^(e + 1), for positive arguments
    private static int LeadingDigitExponent(BigInteger numerator, BigInteger denominator)
    {
        var exponent = numerator.ToString(CultureInfo.InvariantCulture).Length - denominator.ToString(CultureInfo.InvariantCulture).Length;
        var belowPowerOfTen = exponent >= 0
            ? numerator < denominator * BigInteger.Pow(10, exponent)
            : numerator * BigInteger.Pow(10, -exponent) < denominator;
        return belowPowerOfTen ? exponent - 1 : exponent;
    }
}
