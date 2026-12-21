using System;
using System.Globalization;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Utilities;

/// <summary>
/// Cultures chosen for how they write numbers and dates, so that a test which runs under each of them
/// gives the same result on every machine, whatever the culture of that machine is.
/// </summary>
internal static class AmbientCultures
{
    public static readonly string[] Names =
    [
        "invariant",
        "en-US", // '.' is the decimal separator and ',' the group separator
        "it-IT", // ',' is the decimal separator and '.' the group separator
        "fr-FR", // ',' is the decimal separator and a space the group separator
        "sv-SE", // U+2212 is the minus sign, and a no-break space the group separator
        "eu-ES", // U+2212 is the minus sign, and '.' the group separator
        "de-CH", // '.' is the decimal separator and U+2019 the group separator
        "hi-IN", // groups of three digits, then of two
        "he-IL", // a bidirectional mark before the minus sign
        "fa-IR", // Arabic separators, and a bidirectional mark before U+2212
        "ar-SA", // Arabic decimal and group separators
        "th-TH", // Buddhist calendar
    ];

    /// <summary>
    /// One culture for each way of writing a number that the culture data of .NET has: the decimal separator,
    /// the group separator, the group sizes, the minus sign, and the currency separators.
    /// </summary>
    public static readonly string[] SeparatorCultures =
    [
        "en-US",       // '.' and ','
        "en-GB",
        "ja-JP",
        "zh-CN",
        "th-TH",
        "it-IT",       // ',' and '.'
        "de-DE",
        "es-ES",
        "pt-BR",
        "tr-TR",
        "fr-FR",       // ',' and U+202F
        "fr-CH",       // ',' and U+202F, with '.' as the currency decimal separator
        "ru-RU",       // ',' and U+00A0
        "pl-PL",
        "cs-CZ",
        "de-AT",       // ',' and U+00A0, with '.' as the currency group separator
        "sv-SE",       // ',' and U+00A0, with U+2212 as the minus sign
        "fi-FI",
        "nb-NO",
        "et-EE",
        "eu-ES",       // ',' and '.', with U+2212 as the minus sign
        "de-CH",       // '.' and U+2019
        "it-CH",
        "gsw-CH",      // '.' and U+2019, with U+2212 as the minus sign
        "wae-CH",      // ',' and U+2019
        "en-DE",       // ',' and '.' for numbers, '.' and ',' for amounts
        "kea-CV",      // '$' as the currency decimal separator
        "hi-IN",       // groups of three digits, then of two
        "bn-BD",
        "dje-NE",      // '.' and U+00A0
        "ff-Adlm-GN",  // '.' and U+2E41
        "nqo-GN",      // '.' and U+060C
        "en-US-POSIX", // no digit groups
        "ar-SA",       // U+066B and U+066C, with U+061C before the minus sign
        "fa-IR",       // U+066B and U+066C, with U+200E before U+2212
        "ckb-IQ",      // U+066B and U+066C, with U+200F before the minus sign
        "ks-Arab-IN",  // U+066B and U+066C, with U+200E on both sides of the minus sign
        "ar-MA",       // ',' and '.', with U+200E before the minus sign
        "he-IL",       // '.' and ',', with U+200E before the minus sign
    ];

    /// <summary>
    /// Returns the culture, or ignores the test when the culture data of this system does not have it.
    /// </summary>
    public static CultureInfo GetOrIgnore(string name)
    {
        try
        {
            // predefinedOnly: a name that the culture data does not have throws, instead of giving a culture
            // with the invariant data. An alias such as zh-CN (zh-Hans-CN in ICU) is found.
            return CultureInfo.GetCultureInfo(name, predefinedOnly: true);
        }
        catch (CultureNotFoundException)
        {
            Assert.Ignore($"The culture data of this system has no culture '{name}'.");
            return null;
        }
    }

    /// <summary>
    /// Returns the culture, or ignores the test when the culture data of this system does not write ',' as its
    /// decimal separator and as its thousands separator. NLS on Windows writes both for mn-Mong-MN; ICU on Linux
    /// and macOS can write other separators, and then the test has no such culture to read.
    /// </summary>
    public static CultureInfo GetWithCommaAsBothSeparatorsOrIgnore(string name)
    {
        var culture = GetOrIgnore(name);
        var format = culture.NumberFormat;
        if (format.NumberDecimalSeparator != "," || format.NumberGroupSeparator != ",")
        {
            Assert.Ignore(
                $"The culture data of this system writes '{format.NumberDecimalSeparator}' and " +
                $"'{format.NumberGroupSeparator}' for '{name}', not ',' for both separators.");
        }

        return culture;
    }

    /// <summary>
    /// Makes a culture of <see cref="Names"/> the current culture and the current UI culture, until the
    /// returned object is disposed.
    /// </summary>
    public static IDisposable Enter(string name)
    {
        var culture = name == "invariant" ? CultureInfo.InvariantCulture : CultureInfo.GetCultureInfo(name);
        var previousCulture = CultureInfo.CurrentCulture;
        var previousUICulture = CultureInfo.CurrentUICulture;
        CultureInfo.CurrentCulture = culture;
        CultureInfo.CurrentUICulture = culture;

        return new Restore(previousCulture, previousUICulture);
    }

    private sealed class Restore : IDisposable
    {
        private readonly CultureInfo culture;
        private readonly CultureInfo uiCulture;

        public Restore(CultureInfo culture, CultureInfo uiCulture)
        {
            this.culture = culture;
            this.uiCulture = uiCulture;
        }

        public void Dispose()
        {
            CultureInfo.CurrentCulture = culture;
            CultureInfo.CurrentUICulture = uiCulture;
        }
    }
}
