using ClickHouse.Driver.ADO.Parameters;
using ClickHouse.Driver.Formats;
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

    // Issue #835: a SimpleAggregateFunction(func, T) parameter stores a value of T, and the server
    // accepts the text of T for a {name:SimpleAggregateFunction(...)} placeholder. The formatter used
    // to have no arm for the type, so every non-null value hit the default arm and threw
    // ArgumentException before the request was sent. It now delegates to the inner type, as the
    // binary write path and TcpParameterFormatter already do.
    private static IEnumerable<TestCaseData> SimpleAggregateFunctionCases()
    {
        static TestCaseData Case(string name, object value, string clickHouseType, string expected)
            => new TestCaseData(value, clickHouseType).Returns(expected).SetName($"Format_SimpleAggregateFunction_{name}");

        yield return Case("UInt64FromInt", 42, "SimpleAggregateFunction(sum, UInt64)", "42");
        yield return Case("UInt64FromUlong", 42UL, "SimpleAggregateFunction(sum, UInt64)", "42");
        yield return Case("DateFromDateOnly", new DateOnly(2024, 1, 15), "SimpleAggregateFunction(max, Date)", "2024-01-15");
        yield return Case("DateFromString", "2024-01-15", "SimpleAggregateFunction(max, Date)", "2024-01-15");
        yield return Case("String", "O'Brien", "SimpleAggregateFunction(any, String)", @"O\'Brien");
        yield return Case(
            "DateTime64",
            new DateTime(2024, 1, 15, 12, 30, 45, 123, DateTimeKind.Unspecified),
            "SimpleAggregateFunction(max, DateTime64(3))",
            "2024-01-15 12:30:45.1230000");
        yield return Case("NullableInt32", 5, "SimpleAggregateFunction(sum, Nullable(Int32))", "5");
        yield return Case("ArrayUInt8", new byte[] { 1, 2, 3 }, "SimpleAggregateFunction(any, Array(UInt8))", "[1,2,3]");
        yield return Case(
            "TupleOfArrays",
            Tuple.Create<object, object>(new byte[] { 1 }, new ulong[] { 2 }),
            "SimpleAggregateFunction(any, Tuple(Array(UInt8), Array(UInt64)))",
            "([1],[2])");
        yield return Case("LowCardinalityString", "abc", "SimpleAggregateFunction(any, LowCardinality(String))", "abc");
    }

    [TestCaseSource(nameof(SimpleAggregateFunctionCases))]
    public string Format_SimpleAggregateFunction_DelegatesToInnerType(object value, string clickHouseType)
        => HttpParameterFormatter.Format(
            new ClickHouseDbParameter { ParameterName = "p", Value = value }, clickHouseType, TypeSettings.Default);

    // The null short-circuit runs before the type is parsed, so a null value kept working even when
    // the non-null path threw; pin that behavior so the new arm does not regress it.
    [TestCase("SimpleAggregateFunction(sum, Nullable(Int32))")]
    [TestCase("SimpleAggregateFunction(sum, UInt64)")]
    public void Format_SimpleAggregateFunction_NullValue_ReturnsNullMarker(string clickHouseType)
    {
        var parameter = new ClickHouseDbParameter { ParameterName = "p", Value = null, ClickHouseType = clickHouseType };
        Assert.That(HttpParameterFormatter.Format(parameter, clickHouseType, TypeSettings.Default), Is.EqualTo("\\N"));
    }

    // A wrapper is transparent: the custom formatter must see the inner type name, exactly as it does
    // for LowCardinality(T), and the delegated default formatting is used when it returns null.
    [Test]
    public void Format_SimpleAggregateFunction_CustomFormatterSeesInnerType()
    {
        var formatter = new CapturingParameterFormatter();
        var formatted = HttpParameterFormatter.Format(
            new ClickHouseDbParameter { ParameterName = "p", Value = 42UL },
            "SimpleAggregateFunction(sum, UInt64)",
            TypeSettings.Default,
            formatter);

        Assert.That(formatter.SeenTypes, Is.EqualTo(new[] { "UInt64" }));
        Assert.That(formatted, Is.EqualTo("42"));
    }

    private sealed class CapturingParameterFormatter : global::ClickHouse.Driver.ADO.Parameters.IParameterFormatter
    {
        public System.Collections.Generic.List<string> SeenTypes { get; } = new();

        public string Format(object value, string typeName, string parameterName)
        {
            SeenTypes.Add(typeName);
            return null;
        }
    }
}
