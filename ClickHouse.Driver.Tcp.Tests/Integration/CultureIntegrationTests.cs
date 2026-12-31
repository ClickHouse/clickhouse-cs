using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace ClickHouse.Driver.Tcp.Tests.Integration;

/// <summary>
/// Sends numbers, decimals and dates to a live server under each culture of the machine, and reads them back.
/// The server must get and return the same values, whatever the culture of the machine is.
/// </summary>
[TestFixture]
[Category("Integration")]
[Category("Cloud")]
public class CultureIntegrationTests
{
    private static readonly CancellationToken None = CancellationToken.None;

    // One culture for each way of writing a number that changes the text of a parameter: the decimal separator,
    // the group separator, the group sizes and the minus sign.
    private static readonly string[] Cultures =
    [
        "invariant", "en-US", "it-IT", "de-DE", "fr-FR", "sv-SE", "fi-FI", "eu-ES", "de-CH", "gsw-CH", "hi-IN",
        "ar-SA", "fa-IR", "he-IL", "th-TH", "tr-TR", "ja-JP", "mn-Mong-MN",
    ];

    [TestCaseSource(nameof(Cultures))]
    public async Task QueryAsync_ParametersUnderAmbientCulture_ReachTheServerWithTheirValue(string cultureName)
    {
        using var culture = EnterCulture(cultureName);
        await using var client = TcpServerFixture.CreateClient();
        var options = new ClickHouseTcpQueryOptions
        {
            Parameters = new ClickHouseTcpParameterCollection
            {
                { "d", 1234.5678m },
                { "c", new ClickHouseTcpDecimal(-12345678, 4) },
                { "s", "1,234.5678" },
                { "e", "1E2" },
                { "f", 52.33676 },
                { "n", -1.5f },
                { "t", new DateTime(2024, 1, 15, 14, 30, 0, 123, DateTimeKind.Unspecified) },
                { "a", new[] { 1.5, -2.25 } },
            },
        };

        var row = await FirstRowAsync(
            client,
            "SELECT toString({d:Decimal(18, 4)}), toString({c:Decimal(18, 4)}), toString({s:Decimal(18, 4)}), " +
            "toString({e:Decimal(18, 4)}), toString({f:Float64}), toString({n:Float32}), toString({t:DateTime64(3)}), " +
            "toString({a:Array(Float64)})",
            options);

        Assert.That(row, Is.EqualTo(new object[]
        {
            "1234.5678", "-1234.5678", "1234.5678", "100", "52.33676", "-1.5", "2024-01-15 14:30:00.123", "[1.5,-2.25]",
        }));
    }

    [TestCaseSource(nameof(Cultures))]
    public async Task QueryAsync_DecimalAndFloatUnderAmbientCulture_ReturnsTheValue(string cultureName)
    {
        using var culture = EnterCulture(cultureName);
        await using var client = TcpServerFixture.CreateClient();

        var row = await FirstRowAsync(client, "SELECT toDecimal64('-1234.5678', 4), toFloat64('52.33676'), toDecimal256('-0.0001', 4)", null);

        Assert.Multiple(() =>
        {
            Assert.That(string.Format(CultureInfo.InvariantCulture, "{0}", row[0]), Is.EqualTo("-1234.5678"));
            Assert.That(row[1], Is.EqualTo(52.33676));
            Assert.That(string.Format(CultureInfo.InvariantCulture, "{0}", row[2]), Is.EqualTo("-0.0001"));
        });
    }

    // No regression, end to end: forms of a string value that main sent with the right number reach the server
    // with the same number, under each ambient culture.
    [TestCaseSource(nameof(Cultures))]
    public async Task QueryAsync_StringValuesThatMainSentRight_ReachTheServerWithTheSameNumber(string cultureName)
    {
        (string Text, decimal Expected)[] cases =
        [
            ("1.5", 1.5m), ("-1.5", -1.5m), ("+1.5", 1.5m), (" 1.5 ", 1.5m), ("1,234.5", 1234.5m),
            ("-1,234,567.89", -1234567.89m), (".5", 0.5m), ("-.5", -0.5m), ("5.", 5m), ("1E2", 100m), ("1.5e2", 150m),
            ("1.5E-2", 0.015m), ("(5)", -5m), ("(1.5)", -1.5m), ("1.5-", -1.5m), ("0.000", 0m), ("00012.50", 12.5m), ("-0", 0m),
        ];
        using var culture = EnterCulture(cultureName);
        await using var client = TcpServerFixture.CreateClient();
        var parameters = new ClickHouseTcpParameterCollection();
        var columns = new List<string>();
        for (int i = 0; i < cases.Length; i++)
        {
            string name = "p" + i.ToString(CultureInfo.InvariantCulture);
            parameters.Add(name, cases[i].Text);
            columns.Add($"toString({{{name}:Decimal(38, 10)}})");
        }

        var row = await FirstRowAsync(client, "SELECT " + string.Join(", ", columns), new ClickHouseTcpQueryOptions { Parameters = parameters });

        Assert.Multiple(() =>
        {
            for (int i = 0; i < cases.Length; i++)
            {
                Assert.That(decimal.Parse((string)row[i], CultureInfo.InvariantCulture), Is.EqualTo(cases[i].Expected), cases[i].Text);
            }
        });
    }

    // A decimal string keeps every digit. Before, it went through a CLR decimal: "1e-30" reached the server as 0.
    [Test]
    public async Task QueryAsync_DecimalStringWiderThanAClrDecimal_ReachesTheServerWithEveryDigit()
    {
        await using var client = TcpServerFixture.CreateClient();
        var options = new ClickHouseTcpQueryOptions
        {
            Parameters = new ClickHouseTcpParameterCollection
            {
                { "a", "0.1234567890123456789012345678901" },
                { "b", "1e-30" },
            },
        };

        var row = await FirstRowAsync(client, "SELECT toString({a:Decimal(38, 31)}), toString({b:Decimal(38, 30)})", options);

        Assert.That(row, Is.EqualTo(new object[] { "0.1234567890123456789012345678901", "0.000000000000000000000000000001" }));
    }

    // Text of a culture that uses ',' as the decimal separator is not the invariant form. Before the text was
    // checked, "1,5" reached the server as 15. It must not reach the server.
    [TestCaseSource(nameof(Cultures))]
    public async Task QueryAsync_DecimalStringOfAnOtherCultureUnderAmbientCulture_ThrowsBeforeTheServer(string cultureName)
    {
        using var culture = EnterCulture(cultureName);
        await using var client = TcpServerFixture.CreateClient();
        var options = new ClickHouseTcpQueryOptions
        {
            Parameters = new ClickHouseTcpParameterCollection { { "p", "1,5" } },
        };

        Assert.That(
            async () => await FirstRowAsync(client, "SELECT toString({p:Decimal(18, 4)})", options),
            Throws.InstanceOf<ArgumentException>());
    }

    private static async Task<object[]> FirstRowAsync(ClickHouseTcpClient client, string sql, ClickHouseTcpQueryOptions options)
    {
        await foreach (object[] row in client.QueryAsync(sql, options, None))
        {
            return row;
        }

        return null;
    }

    private static IDisposable EnterCulture(string name)
    {
        CultureInfo culture = name == "invariant" ? CultureInfo.InvariantCulture : CultureInfo.GetCultureInfo(name);
        var previous = (CultureInfo.CurrentCulture, CultureInfo.CurrentUICulture);
        CultureInfo.CurrentCulture = culture;
        CultureInfo.CurrentUICulture = culture;
        return new Restore(previous.CurrentCulture, previous.CurrentUICulture);
    }

    private sealed class Restore(CultureInfo culture, CultureInfo uiCulture) : IDisposable
    {
        public void Dispose()
        {
            CultureInfo.CurrentCulture = culture;
            CultureInfo.CurrentUICulture = uiCulture;
        }
    }
}
