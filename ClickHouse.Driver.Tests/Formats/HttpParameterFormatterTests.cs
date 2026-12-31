using ClickHouse.Driver.ADO.Parameters;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Numerics;
using ClickHouse.Driver.Tests.Utilities;
using ClickHouse.Driver.Types;
using NUnit.Framework;
using System;
using System.Collections.Generic;
using System.Globalization;

namespace ClickHouse.Driver.Tests.Formats;

public class HttpParameterFormatterTests
{
    // Server-side {name:Identifier} parameters are sent verbatim; the server substitutes the value
    // as a bare SQL identifier and owns all backtick quoting/escaping. The formatter must therefore
    // emit the raw value with no quoting and no escaping.
    [TestCase("test_db", ExpectedResult = "test_db", TestName = "Format_IdentifierType_PlainName_ReturnsRawValue")]
    [TestCase("O'Brien", ExpectedResult = "O'Brien", TestName = "Format_IdentifierType_SingleQuote_NotEscaped")]
    [TestCase("weird`col", ExpectedResult = "weird`col", TestName = "Format_IdentifierType_Backtick_NotEscaped")]
    [TestCase(@"a\b", ExpectedResult = @"a\b", TestName = "Format_IdentifierType_Backslash_NotEscaped")]
    public string Format_IdentifierType_ReturnsRawUnquotedUnescapedValue(string value)
    {
        var parameter = new ClickHouseDbParameter { ParameterName = "id", Value = value, ClickHouseType = "Identifier" };
        return HttpParameterFormatter.Format(parameter, "Identifier", TypeSettings.Default);
    }

    [Test]
    public void Format_StringType_SingleQuote_EscapesValue()
    {
        // Contrast with the sibling String type, whose behavior is unchanged: String escapes special
        // characters (here ' -> \'), confirming the new Identifier arm is a deliberate no-escape path
        // and not a blanket change to string-valued formatting.
        var parameter = new ClickHouseDbParameter { ParameterName = "s", Value = "O'Brien", ClickHouseType = "String" };
        var formatted = HttpParameterFormatter.Format(parameter, "String", TypeSettings.Default);
        Assert.That(formatted, Is.EqualTo(@"O\'Brien"));
    }

    // Issue #483: a byte[] bound to String used to fall through to value.ToString() and format as the
    // literal text "System.Byte[]". Byte payloads are now escaped byte-for-byte (printable ASCII
    // verbatim, ' and \ backslash-escaped, anything else \xHH), so data that is not valid UTF-8
    // survives instead of collapsing to U+FFFD as UTF-8 decoding would produce.
    [TestCaseSource(nameof(BytePayloadCases))]
    public string Format_BytesBoundToStringLikeType_EscapesRawBytes(object value, string clickHouseType)
        => HttpParameterFormatter.Format(
            new ClickHouseDbParameter { ParameterName = "b", Value = value }, clickHouseType, TypeSettings.Default);

    private static IEnumerable<TestCaseData> BytePayloadCases()
    {
        static TestCaseData Case(string name, object value, string clickHouseType, string expected)
            => new TestCaseData(value, clickHouseType).Returns(expected).SetName($"Format_Bytes_{name}");

        yield return Case("ByteArrayToString", new byte[] { 0x41, 0x42, 0x43 }, "String", "ABC");
        yield return Case("ByteArrayToFixedString", new byte[] { 0x41, 0x42, 0x43 }, "FixedString(3)", "ABC");
        yield return Case("ReadOnlyMemoryToString", (ReadOnlyMemory<byte>)new byte[] { 0x41, 0x42, 0x43 }, "String", "ABC");
        yield return Case("ReadOnlyMemoryNonUtf8", (ReadOnlyMemory<byte>)new byte[] { 0xFF, 0x00, 0x41 }, "String", @"\xFF\x00A");
        yield return Case("Empty", Array.Empty<byte>(), "String", "");
        yield return Case("SingleInvalidUtf8Byte", new byte[] { 0xFF }, "String", @"\xFF");
        yield return Case("InvalidUtf8Sequence", new byte[] { 0xFF, 0xFE }, "String", @"\xFF\xFE");
        yield return Case("PrintableAroundInvalidByte", new byte[] { 0x41, 0xFF, 0x42 }, "String", @"A\xFFB");
        yield return Case("ValidUtf8Multibyte", new byte[] { 0xC3, 0xA9 }, "String", @"\xC3\xA9"); // "é"
        yield return Case("ControlAndDelBytes", new byte[] { 0x00, 0x0A, 0x09, 0x7F }, "String", @"\x00\x0A\x09\x7F");
        yield return Case("QuoteAndBackslash", new byte[] { 0x27, 0x5C }, "String", @"\'\\");
    }

    [Test]
    public void Format_ByteArrayBoundToStringInQuotedContext_IsSingleQuoted()
    {
        // Composite contexts (e.g. Array(String)) format elements with quote=true.
        var formatted = HttpParameterFormatter.Format(new StringType(), new byte[] { 0x41, 0x42, 0x43 }, true);
        Assert.That(formatted, Is.EqualTo("'ABC'"));
    }

    // Issue #483: TimeOnly does not implement IConvertible, so it used to throw InvalidCastException
    // (Time) or hit the default throw (Time64), even with an explicit {name:Time} hint.
    [TestCase("Time", 14, 30, 0, 0, ExpectedResult = "14:30:00", TestName = "Format_TimeOnly_Time")]
    [TestCase("Time64(3)", 14, 30, 0, 500, ExpectedResult = "14:30:00.500", TestName = "Format_TimeOnly_Time64WithFraction")]
    public string Format_TimeOnly_ReturnsFormattedTime(string clickHouseType, int hour, int minute, int second, int millisecond)
        => HttpParameterFormatter.Format(
            new ClickHouseDbParameter { ParameterName = "t", Value = new TimeOnly(hour, minute, second, millisecond) },
            clickHouseType,
            TypeSettings.Default);

    [TestCase("en-US")]
    [TestCase("th-TH")]
    [TestCase("ar-SA")]
    [TestCase("fa-IR")]
    [TestCase("fi-FI")]
    [TestCase("da-DK")]
    public void DateTime64_UsesInvariantCulture(string cultureName)
    {
        var originalCulture = CultureInfo.CurrentCulture;
        var originalUICulture = CultureInfo.CurrentUICulture;

        try
        {
            var culture = CultureInfo.GetCultureInfo(cultureName);

            CultureInfo.CurrentCulture = culture;
            CultureInfo.CurrentUICulture = culture;

            var parameter = new ClickHouseDbParameter
            {
                ParameterName = "date",
                Value = new DateTime(
                    2024, 1, 15, 12, 30, 45, 123,
                    DateTimeKind.Unspecified)
            };

            var result = HttpParameterFormatter.Format(
                parameter,
                "DateTime64(3)",
                TypeSettings.Default);

            Assert.That(
                result,
                Is.EqualTo("2024-01-15 12:30:45.1230000"));
        }
        finally
        {
            CultureInfo.CurrentCulture = originalCulture;
            CultureInfo.CurrentUICulture = originalUICulture;
        }
    }

    [TestCase(1230000, "2024-01-15 12:30:45.1230000")]
    [TestCase(1234560, "2024-01-15 12:30:45.1234560")]
    [TestCase(1234567, "2024-01-15 12:30:45.1234567")]
    [TestCase(1, "2024-01-15 12:30:45.0000001")]
    [TestCase(0, "2024-01-15 12:30:45.0000000")]
    public void DateTime64_Unspecified_PreservesFractionalPrecision(
        int fractionalTicks,
        string expected)
    {
        var value = new DateTime(
            2024, 1, 15, 12, 30, 45,
            DateTimeKind.Unspecified).AddTicks(fractionalTicks);

        var parameter = new ClickHouseDbParameter
        {
            ParameterName = "date",
            Value = value
        };

        var result = HttpParameterFormatter.Format(
            parameter,
            "DateTime64(7)",
            TypeSettings.Default);

        Assert.That(result, Is.EqualTo(expected));
    }

    [Test]
    public void DateTime64_DateTimeOffset_UsesInvariantCulture()
    {
        var originalCulture = CultureInfo.CurrentCulture;
        var originalUICulture = CultureInfo.CurrentUICulture;

        try
        {
            var culture = CultureInfo.GetCultureInfo("th-TH");

            CultureInfo.CurrentCulture = culture;
            CultureInfo.CurrentUICulture = culture;

            var parameter = new ClickHouseDbParameter
            {
                ParameterName = "date",
                Value = new DateTimeOffset(
                    2024, 1, 15, 12, 30, 45, 123,
                    TimeSpan.FromHours(2))
            };

            var result = HttpParameterFormatter.Format(
                parameter,
                "DateTime64(3, 'UTC')",
                TypeSettings.Default);

            Assert.That(
                result,
                Is.EqualTo("2024-01-15 10:30:45.1230000"));
        }
        finally
        {
            CultureInfo.CurrentCulture = originalCulture;
            CultureInfo.CurrentUICulture = originalUICulture;
        }
    }

    [Test]
    public void DateTime64_Utc_UsesInvariantCulture()
    {
        var originalCulture = CultureInfo.CurrentCulture;
        var originalUICulture = CultureInfo.CurrentUICulture;

        try
        {
            var culture = CultureInfo.GetCultureInfo("ar-SA");

            CultureInfo.CurrentCulture = culture;
            CultureInfo.CurrentUICulture = culture;

            var parameter = new ClickHouseDbParameter
            {
                ParameterName = "date",
                Value = new DateTime(
                    2024, 1, 15, 12, 30, 45, 123,
                    DateTimeKind.Utc)
            };

            var result = HttpParameterFormatter.Format(
                parameter,
                "DateTime64(3, 'UTC')",
                TypeSettings.Default);

            Assert.That(
                result,
                Is.EqualTo("2024-01-15 12:30:45.1230000"));
        }
        finally
        {
            CultureInfo.CurrentCulture = originalCulture;
            CultureInfo.CurrentUICulture = originalUICulture;
        }
    }

    // A value with a decimal separator or a date must reach the server in one form, whatever the culture
    // of the machine is. Each case is one type whose text holds such a value.
    private static readonly (string ClickHouseType, object Value, string Expected)[] NumberAndDateValues =
    [
        ("Float32", 1.5f, "1.5"),
        ("Float64", 52.33676, "52.33676"),
        ("Decimal32(4)", 123.4567m, "123.4567"),
        ("Decimal64(4)", new ClickHouseDecimal(123.4567m), "123.4567"),
        ("Date", new DateOnly(2024, 1, 15), "2024-01-15"),
        ("DateTime", new DateTime(2024, 1, 15, 14, 30, 0, DateTimeKind.Unspecified), "2024-01-15T14:30:00"),
        ("Array(Float64)", new[] { 1.5, 2.25 }, "[1.5,2.25]"),
        ("Map(String, Float64)", new Dictionary<string, double> { ["a"] = 1.5 }, "{'a' : 1.5}"),
    ];

    public static IEnumerable<TestCaseData> NumberAndDateCases()
    {
        foreach (var cultureName in AmbientCultures.Names)
        {
            foreach (var (clickHouseType, value, expected) in NumberAndDateValues)
            {
                yield return new TestCaseData(cultureName, clickHouseType, value, expected)
                    .SetName($"Format_NumberOrDate_{clickHouseType}_Under{cultureName}_ReturnsInvariantText");
            }
        }
    }

    [TestCaseSource(nameof(NumberAndDateCases))]
    public void Format_NumberOrDateUnderAnyAmbientCulture_ReturnsInvariantText(
        string cultureName, string clickHouseType, object value, string expected)
    {
        using var culture = AmbientCultures.Enter(cultureName);
        var parameter = new ClickHouseDbParameter { ParameterName = "p", Value = value };

        Assert.That(HttpParameterFormatter.Format(parameter, clickHouseType, TypeSettings.Default), Is.EqualTo(expected));
    }

    // A string parameter of a Decimal column is read in the invariant form. "1,5" is not that form: before
    // the text was checked, it was sent as 15.
    [TestCase("1,5")]
    [TestCase("123,4567")]
    [TestCase("1.234,56")]
    [TestCase("1.2.3")]
    [TestCase("1,23.5")]
    [TestCase("1,2345.6")]
    [TestCase("1234,567")]
    [TestCase("1e1001")]
    public void Format_DecimalStringNotOneInvariantNumber_ThrowsFormatException(string text)
    {
        var parameter = new ClickHouseDbParameter { ParameterName = "p", Value = text };

        var exception = Assert.Throws<FormatException>(
            () => HttpParameterFormatter.Format(parameter, "Decimal(18, 4)", TypeSettings.Default));

        Assert.Multiple(() =>
        {
            Assert.That(exception.Message, Does.Contain("'p'"));
            Assert.That(exception.Message, Does.Contain("Decimal64(4)"));
        });
    }

    public static IEnumerable<TestCaseData> DecimalStringNotOneInvariantNumberCases()
    {
        foreach (var cultureName in AmbientCultures.Names)
        {
            foreach (var text in new[] { "1,5", "123,4567", "1.234,56", "1.2.3", "1234,567" })
            {
                yield return new TestCaseData(cultureName, text)
                    .SetName($"Format_DecimalStringNotOneInvariantNumber_Under{cultureName}_ThrowsFormatException");
            }
        }
    }

    [TestCaseSource(nameof(DecimalStringNotOneInvariantNumberCases))]
    public void Format_DecimalStringNotOneInvariantNumberUnderAnyAmbientCulture_ThrowsFormatException(
        string cultureName, string text)
    {
        using var culture = AmbientCultures.Enter(cultureName);
        var parameter = new ClickHouseDbParameter { ParameterName = "p", Value = text };

        Assert.That(() => HttpParameterFormatter.Format(parameter, "Decimal(18, 4)", TypeSettings.Default),
            Throws.TypeOf<FormatException>());
    }

    [TestCase("123.4567", ExpectedResult = "123.4567")]
    [TestCase("1,234.5", ExpectedResult = "1234.5")]
    [TestCase("-12", ExpectedResult = "-12")]
    // These forms were read before the text was checked, and must still be read: they are one number.
    [TestCase(".5", ExpectedResult = "0.5")]
    [TestCase("-.5", ExpectedResult = "-0.5")]
    [TestCase("1e5", ExpectedResult = "100000")]
    [TestCase("1.5E-2", ExpectedResult = "0.015")]
    [TestCase("12,34,567.8", ExpectedResult = "1234567.8")]
    [TestCase("1,234,", ExpectedResult = "1234")]
    // These forms gave a different number with no error: 1.5 and -0.15.
    [TestCase("1.5e2", ExpectedResult = "150")]
    [TestCase("(1.5)", ExpectedResult = "-1.5")]
    [TestCase("1.5-", ExpectedResult = "-1.5")]
    [TestCase("(5)", ExpectedResult = "-5")]
    public string Format_DecimalStringInInvariantForm_ReturnsInvariantText(string text)
    {
        var parameter = new ClickHouseDbParameter { ParameterName = "p", Value = text };

        return HttpParameterFormatter.Format(parameter, "Decimal(18, 4)", TypeSettings.Default);
    }

    [Test]
    public void Format_GroupedDecimalStringUnderAnyAmbientCulture_ReturnsInvariantText(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName)
    {
        using var culture = AmbientCultures.Enter(cultureName);
        var parameter = new ClickHouseDbParameter { ParameterName = "p", Value = "1,234.5" };

        Assert.That(HttpParameterFormatter.Format(parameter, "Decimal(18, 4)", TypeSettings.Default), Is.EqualTo("1234.5"));
    }

    // The HTTP client and the TCP client send the same text for a decimal string, with every digit.
    [TestCase("0.1234567890123456789012345678901", ExpectedResult = "0.1234567890123456789012345678901")]
    [TestCase("1e-30", ExpectedResult = "0.000000000000000000000000000001")]
    [TestCase("1e30", ExpectedResult = "1000000000000000000000000000000")]
    [TestCase("-123456789012345678901234567890.5", ExpectedResult = "-123456789012345678901234567890.5")]
    public string Format_DecimalStringWiderThanAClrDecimal_KeepsEveryDigit(string text)
    {
        var parameter = new ClickHouseDbParameter { ParameterName = "p", Value = text };

        return HttpParameterFormatter.Format(parameter, "Decimal(76, 40)", TypeSettings.Default);
    }

    // Accounting parentheses were read before the text was checked. The culture of the machine does not change that.
    [Test]
    public void Format_DecimalStringInParenthesesUnderAnyAmbientCulture_ReturnsInvariantText(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName)
    {
        using var culture = AmbientCultures.Enter(cultureName);
        var parameter = new ClickHouseDbParameter { ParameterName = "p", Value = "(1.5)" };

        Assert.That(HttpParameterFormatter.Format(parameter, "Decimal(18, 4)", TypeSettings.Default), Is.EqualTo("-1.5"));
    }
}
