using System;
using System.Collections.Generic;
using System.Globalization;
using ClickHouse.Driver.Tcp.Parameters;

namespace ClickHouse.Driver.Tcp.Tests.Parameters;

// Covers the inner SQL representation shared with HTTP, and the wire value the native protocol wraps it in.
[TestFixture]
public class TcpParameterFormatterTests
{
    private static readonly DateTime Unspecified = new(2024, 1, 2, 3, 4, 5, DateTimeKind.Unspecified);

    // Only the forms a round-trip cannot show: text the server rewrites when it reads the value back, and the
    // escaping it undoes. Every value form itself has a live case in ClickHouseTcpParameterIntegrationTests.
    private static IEnumerable<TestCaseData> SqlTextCases()
    {
        // A top-level string is escaped but not quoted; the quoting is the composite's job.
        yield return new TestCaseData("O'Brien", "String").Returns(@"O\'Brien").SetName("String with a quote");
        yield return new TestCaseData(@"a\b", "String").Returns(@"a\\b").SetName("String with a backslash");
        yield return new TestCaseData("a\nb", "String").Returns(@"a\nb").SetName("String with a newline");
        yield return new TestCaseData("a\tb", "String").Returns(@"a\tb").SetName("String with a tab");

        // An Unspecified DateTime is a wall clock with no instant attached, which is what a type declaring no
        // timezone carries, so it stays legal. The ISO separator and the fixed fraction are the client's form.
        yield return new TestCaseData(Unspecified, "DateTime").Returns("2024-01-02T03:04:05").SetName("DateTime unspecified");
        yield return new TestCaseData(Unspecified, "DateTime64(3)").Returns("2024-01-02 03:04:05.0000000").SetName("DateTime64 unspecified");

        // A kinded value names an instant, so it is moved into the type's timezone to keep that instant.
        yield return new TestCaseData(new DateTime(2024, 1, 2, 3, 4, 5, DateTimeKind.Utc), "DateTime('Europe/Amsterdam')")
            .Returns("2024-01-02T04:04:05").SetName("DateTime shifted into the type timezone");
        yield return new TestCaseData(new DateTimeOffset(2024, 1, 2, 3, 4, 5, TimeSpan.Zero), "DateTime('UTC')")
            .Returns("2024-01-02T03:04:05").SetName("DateTimeOffset in a UTC type");

        // A composite writes null as the literal the server reads inside one, and prints it back as NULL.
        yield return new TestCaseData(new int?[] { 1, null, 3 }, "Array(Nullable(Int32))").Returns("[1,null,3]").SetName("Array with a null element");
    }

    [TestCaseSource(nameof(SqlTextCases))]
    public string FormatSqlText_ValueOfDeclaredType_ProducesTheInnerSqlText(object value, string typeName)
        => TcpParameterFormatter.FormatSqlText(value, typeName, "p");

    [Test]
    public void FormatSqlText_MapValue_SpacesTheKeyFromTheValue()
    {
        var value = new Dictionary<string, int> { ["a"] = 1 };

        Assert.That(TcpParameterFormatter.FormatSqlText(value, "Map(String, Int32)", "p"), Is.EqualTo("{'a' : 1}"));
    }

    // A value with a decimal separator or a date must reach the server in one form, whatever the culture
    // of the machine is. A round-trip runs under the culture of the machine only, so the text itself is
    // checked here under cultures that write ',' as the decimal separator.
    [TestCase("it-IT")]
    [TestCase("fr-FR")]
    [TestCase("ar-SA")]
    public void FormatSqlText_NumberOrDateUnderAmbientCulture_ProducesInvariantText(string cultureName)
    {
        var originalCulture = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(cultureName);
            var unspecified = new DateTime(2024, 1, 15, 14, 30, 0, DateTimeKind.Unspecified);

            Assert.Multiple(() =>
            {
                Assert.That(TcpParameterFormatter.FormatSqlText(52.33676, "Float64", "p"), Is.EqualTo("52.33676"));
                Assert.That(TcpParameterFormatter.FormatSqlText(123.4567m, "Decimal32(4)", "p"), Is.EqualTo("123.4567"));
                Assert.That(TcpParameterFormatter.FormatSqlText(unspecified, "DateTime64(3)", "p"),
                    Is.EqualTo("2024-01-15 14:30:00.0000000"));
            });
        }
        finally
        {
            CultureInfo.CurrentCulture = originalCulture;
        }
    }

    // A string parameter of a decimal type is read in the invariant form. "1,5" is not that form: before the
    // text was checked, it was sent as 15.
    [TestCase("1,5")]
    [TestCase("123,4567")]
    [TestCase("1.234,56")]
    [TestCase("1.2.3")]
    [TestCase("1,23.5")]
    [TestCase("1,2345.6")]
    [TestCase("1234,567")]
    [TestCase("1e1001")]
    public void FormatSqlText_DecimalStringNotOneInvariantNumber_ThrowsArgumentException(string text)
    {
        var exception = Assert.Throws<ArgumentException>(
            () => TcpParameterFormatter.FormatSqlText(text, "Decimal(18, 4)", "p"));

        Assert.Multiple(() =>
        {
            Assert.That(exception.Message, Does.Contain("'p'"));
            Assert.That(exception.Message, Does.Contain("invariant form"));
        });
    }

    [TestCase("1,5", "it-IT")]
    [TestCase("123,4567", "it-IT")]
    [TestCase("1.234,56", "it-IT")]
    [TestCase("1.2.3", "it-IT")]
    [TestCase("1,23.5", "it-IT")]
    [TestCase("1234,567", "it-IT")]
    [TestCase("1,5", "en-US")]
    [TestCase("123,4567", "en-US")]
    [TestCase("1234,567", "en-US")]
    public void FormatSqlText_DecimalStringNotOneInvariantNumberUnderAmbientCulture_ThrowsArgumentException(
        string text, string cultureName)
    {
        var originalCulture = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(cultureName);

            Assert.Throws<ArgumentException>(() => TcpParameterFormatter.FormatSqlText(text, "Decimal(18, 4)", "p"));
        }
        finally
        {
            CultureInfo.CurrentCulture = originalCulture;
        }
    }

    [TestCase("-1.2345", ExpectedResult = "-1.2345")]
    [TestCase("+1.2345", ExpectedResult = "1.2345")]
    [TestCase("1.2345", ExpectedResult = "1.2345")]
    [TestCase("1,234.5", ExpectedResult = "1234.5")]
    [TestCase("1,234,567.89", ExpectedResult = "1234567.89")]
    // These forms were read before the text was checked, and must still be read with the same value.
    [TestCase(".5", ExpectedResult = "0.5")]
    [TestCase("-.5", ExpectedResult = "-0.5")]
    [TestCase("1e5", ExpectedResult = "100000")]
    [TestCase("1.5e2", ExpectedResult = "150")]
    [TestCase("(1.5)", ExpectedResult = "-1.5")]
    [TestCase("1.5-", ExpectedResult = "-1.5")]
    [TestCase("12,34,567.8", ExpectedResult = "1234567.8")]
    public string FormatSqlText_DecimalStringInPlainInvariantForm_ReturnsInvariantText(string text)
        => TcpParameterFormatter.FormatSqlText(text, "Decimal(18, 4)", "p");

    [TestCase("it-IT", ExpectedResult = "1234.5")]
    [TestCase("en-US", ExpectedResult = "1234.5")]
    public string FormatSqlText_GroupedDecimalStringUnderAmbientCulture_ReturnsInvariantText(string cultureName)
    {
        var originalCulture = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(cultureName);

            return TcpParameterFormatter.FormatSqlText("1,234.5", "Decimal(18, 4)", "p");
        }
        finally
        {
            CultureInfo.CurrentCulture = originalCulture;
        }
    }

    // A decimal string keeps every digit, as with the HTTP client. Before, it went through a CLR decimal, which
    // keeps 28 digits: "1e-30" reached the server as 0, with no error.
    [TestCase("0.1234567890123456789012345678901", ExpectedResult = "0.1234567890123456789012345678901")]
    [TestCase("1e-30", ExpectedResult = "0.000000000000000000000000000001")]
    [TestCase("1e30", ExpectedResult = "1000000000000000000000000000000")]
    [TestCase("-123456789012345678901234567890.5", ExpectedResult = "-123456789012345678901234567890.5")]
    public string FormatSqlText_DecimalStringWiderThanAClrDecimal_KeepsEveryDigit(string text)
        => TcpParameterFormatter.FormatSqlText(text, "Decimal(76, 40)", "p");

    // Zeros at the end of the fractional part can make the text wider than Decimal256 when the value is not:
    // the value keeps every digit, as with the HTTP client, instead of being rounded to 28 digits. Only the
    // zeros over the 76 digits of Decimal256 are removed.
    [Test]
    public void FormatSqlText_DecimalStringWithTrailingZerosWiderThanDecimal256_KeepsEveryDigit()
    {
        var text = "0.1234567890123456789012345678901" + new string('0', 46);

        Assert.Multiple(() =>
        {
            Assert.That(TcpParameterFormatter.FormatSqlText(text, "Decimal(76, 40)", "p"), Is.EqualTo("0.1234567890123456789012345678901" + new string('0', 45)));
            Assert.That(TcpParameterFormatter.FormatSqlText("-1" + new string('0', 75) + ".000", "Decimal(76, 0)", "p"), Is.EqualTo("-1" + new string('0', 75)));
        });
    }

    // A number wider than Decimal256 even without its trailing zeros goes through a CLR decimal, as before. The
    // zeros do not move the decimal point: the value is the one of the same text with no trailing zeros.
    [TestCase("0.")]
    [TestCase("-0.")]
    [TestCase("12.")]
    public void FormatSqlText_DecimalStringWiderThanDecimal256WithTrailingZeros_SendsTheValueOfTheTextWithNoZeros(string head)
    {
        var significant = head + new string('1', 80);
        var withZeros = significant + "000";

        Assert.That(
            TcpParameterFormatter.FormatSqlText(withZeros, "Decimal(76, 40)", "p"),
            Is.EqualTo(TcpParameterFormatter.FormatSqlText(significant, "Decimal(76, 40)", "p")));
    }

    [Test]
    public void FormatSqlText_DecimalStringWiderThanDecimal256_ThrowsArgumentException()
        => Assert.Throws<ArgumentException>(() => TcpParameterFormatter.FormatSqlText("1e80", "Decimal(76, 0)", "p"));

    // Accounting parentheses were read before the text was checked. The culture of the machine does not change that.
    [TestCase("(1.5)", "it-IT", ExpectedResult = "-1.5")]
    [TestCase("(1.5)", "en-US", ExpectedResult = "-1.5")]
    public string FormatSqlText_DecimalStringInParenthesesUnderAmbientCulture_ReturnsInvariantText(string text, string cultureName)
    {
        var originalCulture = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(cultureName);

            return TcpParameterFormatter.FormatSqlText(text, "Decimal(18, 4)", "p");
        }
        finally
        {
            CultureInfo.CurrentCulture = originalCulture;
        }
    }

    [TestCase(null)]
    public void FormatSqlText_NullValue_ProducesTheNullMarker(object value)
        => Assert.That(TcpParameterFormatter.FormatSqlText(value, "Nullable(String)", "p"), Is.EqualTo(@"\N"));

    [Test]
    public void FormatSqlText_DBNullValue_ProducesTheNullMarker()
        => Assert.That(TcpParameterFormatter.FormatSqlText(DBNull.Value, "Nullable(String)", "p"), Is.EqualTo(@"\N"));

    [Test]
    public void FormatSqlText_NullInsideAComposite_ProducesTheLiteralNull()
    {
        // Nested in a composite the marker would be read as text, so the literal null is used instead.
        Assert.That(TcpParameterFormatter.FormatSqlText(new string[] { null }, "Array(Nullable(String))", "p"), Is.EqualTo("[null]"));
    }

    [Test]
    public void FormatSqlText_IdentifierType_LeavesTheValueUnescaped()
    {
        // The server quotes Identifier values, so client-side escaping would change the name.
        Assert.That(TcpParameterFormatter.FormatSqlText(@"we'ird\name", "Identifier", "p"), Is.EqualTo(@"we'ird\name"));
    }

    [Test]
    public void FormatSqlText_ValueOfAnIncompatibleType_ThrowsNamingTheParameter()
    {
        var exception = Assert.Throws<ArgumentException>(
            () => TcpParameterFormatter.FormatSqlText(new object(), "Array(Int32)", "ids"));

        Assert.Multiple(() =>
        {
            Assert.That(exception.Message, Does.Contain("ids"));
            Assert.That(exception.Message, Does.Contain("Array(Int32)"));
        });
    }

    [Test]
    public void FormatSqlText_MalformedTypeName_ThrowsFormatException()
        => Assert.Throws<FormatException>(() => TcpParameterFormatter.FormatSqlText(1, "Array(", "p"));

    // Native parameter values add a second escape pass and an outer quote.
    private static IEnumerable<TestCaseData> WireValueCases()
    {
        yield return new TestCaseData(42, "Int32").Returns("'42'").SetName("Int32 is quoted too");
        yield return new TestCaseData("plain", "String").Returns("'plain'").SetName("Plain string");
        yield return new TestCaseData("O'Brien", "String").Returns(@"'O\\\'Brien'").SetName("Quote is escaped twice");
        yield return new TestCaseData(@"a\b", "String").Returns(@"'a\\\\b'").SetName("Backslash is escaped twice");
        yield return new TestCaseData("a\nb", "String").Returns(@"'a\\nb'").SetName("Newline survives as an escape");
        yield return new TestCaseData("a\tb", "String").Returns(@"'a\\tb'").SetName("Tab survives as an escape");
        yield return new TestCaseData("' OR 1=1 --", "String").Returns(@"'\\\' OR 1=1 --'").SetName("Injection attempt stays data");
        yield return new TestCaseData(new[] { "a" }, "Array(String)").Returns(@"'[\'a\']'").SetName("Array element quotes are escaped");
        yield return new TestCaseData(null, "Nullable(String)").Returns(@"'\\N'").SetName("Null marker is escaped");
    }

    [TestCaseSource(nameof(WireValueCases))]
    public string Format_AnyValue_EscapesAndQuotesForTheFieldStage(object value, string typeName)
        => TcpParameterFormatter.Format(value, typeName, "p");
}
