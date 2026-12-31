using System;
using System.Globalization;
using ClickHouse.Driver.Numerics;
using ClickHouse.Driver.Tests.Utilities;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Numerics;

/// <summary>
/// A string value of a Decimal or a float column is read with the rules of a Decimal parameter.
/// Convert.ToDecimal and Convert.ToDouble read a thousands separator at any position: "1,5" was 15.
/// </summary>
public class InvariantNumberTextTests
{
    // These texts gave a different number with no error.
    [TestCase("1,5")]
    [TestCase("1,23")]
    [TestCase("1,23.5")]
    [TestCase("123,4567")]
    [TestCase("1.234,5")]
    [TestCase("1.2.3")]
    public void Parse_TextNotOneInvariantNumber_ThrowsFormatException(string text)
    {
        Assert.Multiple(() =>
        {
            Assert.That(() => InvariantNumberText.ParseDecimal(text), Throws.TypeOf<FormatException>());
            Assert.That(() => InvariantNumberText.ParseDouble(text), Throws.TypeOf<FormatException>());
            Assert.That(() => InvariantNumberText.ParseSingle(text), Throws.TypeOf<FormatException>());
        });
    }

    // Empty text was an error, and must not go into the column as 0.
    [TestCase("")]
    [TestCase("   ")]
    public void Parse_EmptyText_ThrowsFormatException(string text)
    {
        Assert.Multiple(() =>
        {
            Assert.That(() => InvariantNumberText.ParseDecimal(text), Throws.TypeOf<FormatException>());
            Assert.That(() => InvariantNumberText.ParseDouble(text), Throws.TypeOf<FormatException>());
            Assert.That(() => InvariantNumberText.ParseSingle(text), Throws.TypeOf<FormatException>());
        });
    }

    [TestCase("1.5", 1.5)]
    [TestCase("-1.5", -1.5)]
    [TestCase("+1.5", 1.5)]
    [TestCase(" 1.5 ", 1.5)]
    [TestCase("1,234.5", 1234.5)]
    [TestCase("-1,234,567.89", -1234567.89)]
    [TestCase("12,34,567.8", 1234567.8)]
    [TestCase(".5", 0.5)]
    [TestCase("5.", 5)]
    [TestCase("1e5", 100000)]
    [TestCase("1.5E-2", 0.015)]
    [TestCase("(1.5)", -1.5)]
    [TestCase("1.5-", -1.5)]
    public void Parse_TextInTheInvariantForm_ReturnsTheValue(string text, decimal expected)
    {
        Assert.Multiple(() =>
        {
            Assert.That((decimal)InvariantNumberText.ParseDecimal(text), Is.EqualTo(expected));
            Assert.That(InvariantNumberText.ParseDouble(text), Is.EqualTo((double)expected));
            Assert.That(InvariantNumberText.ParseSingle(text), Is.EqualTo((float)expected));
        });
    }

    // The float values that Convert.ToDouble and Convert.ToSingle read stay the same, bit for bit.
    [TestCase("NaN")]
    [TestCase("Infinity")]
    [TestCase("-Infinity")]
    [TestCase("-0")]
    [TestCase("0.1")]
    [TestCase("1.7976931348623157E+308")]
    [TestCase("1.7976931348623157E+309")]
    [TestCase("4.9E-324")]
    [TestCase("1e-400")]
    [TestCase("1e400")]
    [TestCase("3.4028235E+38")]
    [TestCase("1.401298E-45")]
    [TestCase("9007199254740993")]
    [TestCase("16777217")]
    public void ParseFloat_TextThatConvertRead_ReturnsTheSameBits(string text)
    {
        Assert.Multiple(() =>
        {
            Assert.That(
                BitConverter.DoubleToInt64Bits(InvariantNumberText.ParseDouble(text)),
                Is.EqualTo(BitConverter.DoubleToInt64Bits(Convert.ToDouble(text, CultureInfo.InvariantCulture))));
            Assert.That(
                BitConverter.SingleToInt32Bits(InvariantNumberText.ParseSingle(text)),
                Is.EqualTo(BitConverter.SingleToInt32Bits(Convert.ToSingle(text, CultureInfo.InvariantCulture))));
        });
    }

    // An exponent too small or too large for the decimal text, NUL characters at the end, and an exponent with
    // leading zeros: Convert read these, and the float columns store the same value.
    [TestCase("1e-1001")]
    [TestCase("-1e-1001")]
    [TestCase("1e5000")]
    [TestCase("-1e5000")]
    [TestCase("1.5\0")]
    [TestCase("1.5\0\0")]
    [TestCase("1.5 \0")]
    [TestCase("1e00005")]
    [TestCase("1E-00002")]
    public void ParseFloat_TextWithAnExtremeExponentOrTrailingNul_ReturnsTheSameBitsAsConvert(string text)
    {
        Assert.Multiple(() =>
        {
            Assert.That(
                BitConverter.DoubleToInt64Bits(InvariantNumberText.ParseDouble(text)),
                Is.EqualTo(BitConverter.DoubleToInt64Bits(Convert.ToDouble(text, CultureInfo.InvariantCulture))));
            Assert.That(
                BitConverter.SingleToInt32Bits(InvariantNumberText.ParseSingle(text)),
                Is.EqualTo(BitConverter.SingleToInt32Bits(Convert.ToSingle(text, CultureInfo.InvariantCulture))));
        });
    }

    // NUL characters after the number, as Convert.ToDecimal reads them. A NUL character before whitespace or
    // inside the number is not one number.
    [TestCase("1.5\0", 1.5)]
    [TestCase("1.5\0\0", 1.5)]
    [TestCase("1.5 \0", 1.5)]
    [TestCase("-1,234.5\0", -1234.5)]
    public void ParseDecimal_TextWithTrailingNul_ReturnsTheValueOfConvert(string text, decimal expected)
    {
        Assert.Multiple(() =>
        {
            Assert.That((decimal)InvariantNumberText.ParseDecimal(text), Is.EqualTo(expected));
            Assert.That(Convert.ToDecimal(text, CultureInfo.InvariantCulture), Is.EqualTo(expected));
        });
    }

    [TestCase("1.5\0 ")]
    [TestCase("1\0.5")]
    [TestCase("\01.5")]
    [TestCase("\0")]
    public void ParseDecimal_TextWithANulThatIsNotAtTheEnd_ThrowsFormatException(string text)
    {
        Assert.Multiple(() =>
        {
            Assert.That(() => InvariantNumberText.ParseDecimal(text), Throws.TypeOf<FormatException>());
            Assert.That(() => InvariantNumberText.ParseDouble(text), Throws.TypeOf<FormatException>());
        });
    }

    // Decimal text wider than a CLR decimal keeps every digit.
    [Test]
    public void ParseDecimal_TextWiderThanADecimal_KeepsEveryDigit()
    {
        Assert.Multiple(() =>
        {
            Assert.That(InvariantNumberText.ParseDecimal("0.1234567890123456789012345678901").ToString(),
                Is.EqualTo("0.1234567890123456789012345678901"));
            Assert.That(InvariantNumberText.ParseDecimal("-123456789012345678901234567890.5").ToString(),
                Is.EqualTo("-123456789012345678901234567890.5"));
        });
    }

    [Test]
    public void Parse_TextUnderAnyAmbientCulture_ReturnsTheSameValue(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName)
    {
        using var culture = AmbientCultures.Enter(cultureName);

        Assert.Multiple(() =>
        {
            Assert.That((decimal)InvariantNumberText.ParseDecimal("-1,234.5"), Is.EqualTo(-1234.5m));
            Assert.That(InvariantNumberText.ParseDouble("-1,234.5"), Is.EqualTo(-1234.5));
            Assert.That(InvariantNumberText.ParseSingle("-1,234.5"), Is.EqualTo(-1234.5f));
            Assert.That(() => InvariantNumberText.ParseDecimal("1,5"), Throws.TypeOf<FormatException>());
            Assert.That(() => InvariantNumberText.ParseDouble("1,5"), Throws.TypeOf<FormatException>());
        });
    }
}
