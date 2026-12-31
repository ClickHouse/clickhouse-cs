using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.ADO.Parameters;
using ClickHouse.Driver.Copy;
using ClickHouse.Driver.Numerics;
using ClickHouse.Driver.Tests.Utilities;
using ClickHouse.Driver.Utility;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.SQL;

/// <summary>
/// Sends numbers, decimals and dates to a live server under each culture of the machine, and reads them back.
/// The server must get and return the same values, whatever the culture of the machine is.
/// </summary>
public class CultureIntegrationTests : AbstractConnectionTestFixture
{
    private const string Select =
        "SELECT toString({d:Decimal(18, 4)}), toString({c:Decimal(18, 4)}), toString({s:Decimal(18, 4)}), " +
        "toString({f:Float64}), toString({n:Float32}), toString({t:DateTime64(3)}), toString({a:Array(Float64)})";

    private static readonly string[] Expected =
        ["1234.5678", "-1234.5678", "1234.5678", "52.33676", "-1.5", "2024-01-15 14:30:00.123", "[1.5,-2.25]"];

    [Test]
    public async Task Parameters_UnderAnyAmbientCulture_ReachTheServerWithTheirValue(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName,
        [Values(false, true)] bool useFormDataParameters)
    {
        using var culture = AmbientCultures.Enter(cultureName);
        using var formClient = TestUtilities.GetTestClickHouseClient(useFormDataParameters: useFormDataParameters);
        var parameters = new ClickHouseParameterCollection();
        parameters.AddParameter("d", 1234.5678m);
        parameters.AddParameter("c", new ClickHouseDecimal(-1234.5678m));
        parameters.AddParameter("s", "1,234.5678");
        parameters.AddParameter("f", 52.33676);
        parameters.AddParameter("n", -1.5f);
        parameters.AddParameter("t", new DateTime(2024, 1, 15, 14, 30, 0, 123, DateTimeKind.Unspecified));
        parameters.AddParameter("a", new[] { 1.5, -2.25 });

        using var reader = await formClient.ExecuteReaderAsync(Select, parameters);

        Assert.That(reader.Read(), Is.True);
        Assert.That(Enumerable.Range(0, Expected.Length).Select(reader.GetString), Is.EqualTo(Expected));
    }

    [Test]
    public async Task Read_DecimalAndFloatUnderAnyAmbientCulture_ReturnsTheValue(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName)
    {
        using var culture = AmbientCultures.Enter(cultureName);

        using var reader = await client.ExecuteReaderAsync(
            "SELECT toDecimal64('-1234.5678', 4), toFloat64('52.33676'), toDecimal128('-0.0001', 4)");

        Assert.That(reader.Read(), Is.True);
        Assert.Multiple(() =>
        {
            Assert.That(reader.GetDecimal(0), Is.EqualTo(-1234.5678m));
            Assert.That(reader.GetDouble(1), Is.EqualTo(52.33676));
            Assert.That(reader.GetDecimal(2), Is.EqualTo(-0.0001m));

            // ToString() with no culture writes the invariant form, so the text can go back to the server.
            Assert.That(reader.GetValue(0).ToString(), Is.EqualTo("-1234.5678"));
            Assert.That(reader.GetValue(2).ToString(), Is.EqualTo("-0.0001"));
        });
    }

    [Test]
    public async Task InsertBinary_DecimalAndFloatUnderAnyAmbientCulture_StoresTheValue(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName)
    {
        using var culture = AmbientCultures.Enter(cultureName);
        var table = CreateTableName(cultureName);
        await client.ExecuteNonQueryAsync(
            $"CREATE TABLE {table} (id UInt32, d Decimal(18, 4), f Float64, a Array(Float64)) ENGINE = MergeTree ORDER BY id");
        var rows = new List<object[]>
        {
            new object[] { 1u, -1234.5678m, 52.33676, new[] { 1.5, -2.25 } },
            new object[] { 2u, new ClickHouseDecimal(1234.5678m), -0.5, Array.Empty<double>() },
        };

        await client.InsertBinaryAsync(table, ["id", "d", "f", "a"], rows);

        using var reader = await client.ExecuteReaderAsync(
            $"SELECT toString(d), toString(f), toString(a) FROM {table} ORDER BY id");
        var read = new List<string>();
        while (reader.Read())
        {
            read.Add($"{reader.GetString(0)} {reader.GetString(1)} {reader.GetString(2)}");
        }

        Assert.That(read, Is.EqualTo(new[] { "-1234.5678 52.33676 [1.5,-2.25]", "1234.5678 -0.5 []" }));
    }

    // A string value of a Decimal or a float column is read with the rules of a Decimal parameter. Before,
    // Convert.ToDecimal and Convert.ToDouble read "1,5" as 15.
    [Test]
    public async Task InsertBinary_StringValuesUnderAnyAmbientCulture_StoresTheValue(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName)
    {
        using var culture = AmbientCultures.Enter(cultureName);
        var table = CreateTableName(cultureName);
        await client.ExecuteNonQueryAsync(
            $"CREATE TABLE {table} (id UInt32, d Decimal(18, 4), f Float64, r Float32) ENGINE = MergeTree ORDER BY id");
        string[] texts = ["1.5", "-1,234.5", "12,34,567.8", "1e5", "(1.5)", ".5"];
        var rows = texts.Select((t, i) => new object[] { (uint)i, t, t, t }).ToList();

        await client.InsertBinaryAsync(table, ["id", "d", "f", "r"], rows);

        using var reader = await client.ExecuteReaderAsync(
            $"SELECT toString(d), toString(f), toString(r) FROM {table} ORDER BY id");
        var read = new List<string>();
        while (reader.Read())
        {
            read.Add($"{reader.GetString(0)} {reader.GetString(1)} {reader.GetString(2)}");
        }

        Assert.That(read, Is.EqualTo(new[]
        {
            "1.5 1.5 1.5", "-1234.5 -1234.5 -1234.5", "1234567.8 1234567.8 1234567.8", "100000 100000 100000",
            "-1.5 -1.5 -1.5", "0.5 0.5 0.5",
        }));
    }

    [TestCase("d", "1,5")]
    [TestCase("f", "1,5")]
    [TestCase("r", "1,23")]
    public async Task InsertBinary_StringOfAnOtherCulture_ThrowsAndStoresNothing(string column, string text)
    {
        var table = CreateTableName(column);
        await client.ExecuteNonQueryAsync(
            $"CREATE TABLE {table} (id UInt32, d Decimal(18, 4), f Float64, r Float32) ENGINE = MergeTree ORDER BY id");
        var row = new object[] { 1u, "1.5", "1.5", "1.5" };
        row[Array.IndexOf(new[] { "id", "d", "f", "r" }, column)] = text;

        var exception = Assert.ThrowsAsync<ClickHouseBulkCopySerializationException>(
            async () => await client.InsertBinaryAsync(table, ["id", "d", "f", "r"], [row]));

        Assert.That(exception.InnerException, Is.TypeOf<FormatException>());
        Assert.That(await client.ExecuteScalarAsync($"SELECT count() FROM {table}"), Is.EqualTo(0UL));
    }

    // A POCO with string properties goes through the same conversion.
    [Test]
    public async Task InsertBinary_PocoWithStringPropertiesUnderAnyAmbientCulture_StoresTheValue(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName)
    {
        using var culture = AmbientCultures.Enter(cultureName);
        var table = CreateTableName(cultureName);
        await client.ExecuteNonQueryAsync(
            $"CREATE TABLE {table} (Id UInt32, D Decimal(18, 4), F Float64) ENGINE = MergeTree ORDER BY Id");
        client.RegisterBinaryInsertType<StringNumbers>();

        await client.InsertBinaryAsync(table, new[]
        {
            new StringNumbers { Id = 1, D = "-1,234.5", F = "52.33676" },
            new StringNumbers { Id = 2, D = "1e2", F = "(1.5)" },
        });

        using var reader = await client.ExecuteReaderAsync($"SELECT toString(D), toString(F) FROM {table} ORDER BY Id");
        var read = new List<string>();
        while (reader.Read())
        {
            read.Add($"{reader.GetString(0)} {reader.GetString(1)}");
        }

        Assert.That(read, Is.EqualTo(new[] { "-1234.5 52.33676", "100 -1.5" }));
    }

    // No regression, end to end: a string value that main read to the right number reaches the server, and goes
    // into a column, with the same number. Each row is checked against the code of main first.
    [TestCase("1.5", "1.5")]
    [TestCase("-1.5", "-1.5")]
    [TestCase("+1.5", "1.5")]
    [TestCase(" 1.5 ", "1.5")]
    [TestCase("1,234.5", "1234.5")]
    [TestCase("-1,234,567.89", "-1234567.89")]
    [TestCase("1234567.891", "1234567.891")]
    [TestCase("5.", "5")]
    [TestCase("0.000", "0")]
    [TestCase("00012.50", "12.5")]
    [TestCase("-0", "0")]
    [TestCase("12345678901234567890.0123456789", "12345678901234567890.0123456789")]
    public async Task StringValueThatMainReadRight_ReachesTheServerWithTheSameNumber(string text, string expected)
    {
        Assert.That(
            MainNumberParsing.ParseDecimal(text, CultureInfo.InvariantCulture).CompareTo(ClickHouseDecimal.Parse(expected)),
            Is.Zero,
            "main read this text to the right number");
        var table = CreateTableName();
        await client.ExecuteNonQueryAsync(
            $"CREATE TABLE {table} (id UInt32, d Decimal(38, 10), f Float64) ENGINE = MergeTree ORDER BY id");
        await client.InsertBinaryAsync(table, ["id", "d", "f"], [new object[] { 1u, text, text }]);
        var parameters = new ClickHouseParameterCollection();
        parameters.AddParameter("p", text);

        using var reader = await client.ExecuteReaderAsync(
            $"SELECT toString({{p:Decimal(38, 10)}}), toString(d), f FROM {table}", parameters);

        Assert.That(reader.Read(), Is.True);
        Assert.Multiple(() =>
        {
            Assert.That(ClickHouseDecimal.Parse(reader.GetString(0)).CompareTo(ClickHouseDecimal.Parse(expected)), Is.Zero, "parameter");
            Assert.That(ClickHouseDecimal.Parse(reader.GetString(1)).CompareTo(ClickHouseDecimal.Parse(expected)), Is.Zero, "insert into Decimal");
            Assert.That(reader.GetDouble(2), Is.EqualTo(MainNumberParsing.InsertDouble(text)), "insert into Float64");
        });
    }

    // End to end, per culture: texts that the culture writes and that main read to the right number (no
    // regression), and texts that main read to a wrong number or refused (opening). Each group reaches the
    // server with the number that the text holds.
    [Test]
    public async Task TextOfACulture_ReadWithThatCulture_ReachesTheServerWithTheRightNumber(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.SeparatorCultures))] string cultureName,
        [Values(true, false)] bool mainReadItRight)
    {
        var culture = AmbientCultures.GetOrIgnore(cultureName);
        var texts = CultureNumberTexts.All(culture)
            .Where(t =>
            {
                var main = MainNumberParsing.TryRun(() => MainNumberParsing.ParseDecimal(t.Text, culture));
                return (main is not null && main.Value.CompareTo(t.Expected) == 0) == mainReadItRight;
            })
            .Take(20)
            .ToList();
        if (texts.Count == 0)
        {
            Assert.Pass(mainReadItRight ? "main read no text of this culture to the right number." : "main read every text of this culture to the right number.");
        }

        var parameters = new ClickHouseParameterCollection();
        var columns = new List<string>();
        for (int i = 0; i < texts.Count; i++)
        {
            string name = "p" + i.ToString(CultureInfo.InvariantCulture);
            parameters.AddParameter(name, ClickHouseDecimal.Parse(texts[i].Text, culture));
            columns.Add($"toString({{{name}:Decimal(38, 5)}})");
        }

        using var reader = await client.ExecuteReaderAsync("SELECT " + string.Join(", ", columns), parameters);

        Assert.That(reader.Read(), Is.True);
        Assert.Multiple(() =>
        {
            for (int i = 0; i < texts.Count; i++)
            {
                Assert.That(
                    decimal.Parse(reader.GetString(i), CultureInfo.InvariantCulture),
                    Is.EqualTo(texts[i].Expected),
                    CultureNumberTexts.Visible(texts[i].Text));
            }
        });
    }

    // mn-Mong-MN: ',' is the decimal and the thousands separator. Text read with that culture, and the text that
    // ToString writes with it, reach the server with the value.
    [Test]
    public async Task Parameter_TextReadWithTheCultureMnMongMN_ReachesTheServerWithItsValue()
    {
        var culture = AmbientCultures.GetWithCommaAsBothSeparatorsOrIgnore("mn-Mong-MN");
        (string Text, decimal Expected)[] cases =
        [
            ("1,5", 1.5m), ("-1,5", -1.5m), ("1234,5", 1234.5m), ("-0,001", -0.001m), ("1500", 1500m),
            (((ClickHouseDecimal)(-1234567.891m)).ToString(culture), -1234567.891m),
            (((ClickHouseDecimal)123456789.0123m).ToString(culture), 123456789.0123m),
        ];
        var parameters = new ClickHouseParameterCollection();
        var columns = new List<string>();
        for (int i = 0; i < cases.Length; i++)
        {
            string name = "p" + i.ToString(CultureInfo.InvariantCulture);
            parameters.AddParameter(name, ClickHouseDecimal.Parse(cases[i].Text, culture));
            columns.Add($"toString({{{name}:Decimal(38, 5)}})");
        }

        using var reader = await client.ExecuteReaderAsync("SELECT " + string.Join(", ", columns), parameters);

        Assert.That(reader.Read(), Is.True);
        Assert.Multiple(() =>
        {
            for (int i = 0; i < cases.Length; i++)
            {
                Assert.That(decimal.Parse(reader.GetString(i), CultureInfo.InvariantCulture), Is.EqualTo(cases[i].Expected), cases[i].Text);
            }
        });
    }

    // With mn-Mong-MN as the culture of the machine, parameters, reads and inserts use the invariant form.
    [Test]
    public async Task ParametersReadAndInsert_UnderMnMongMN_UseTheInvariantForm()
    {
        AmbientCultures.GetOrIgnore("mn-Mong-MN");
        using var culture = AmbientCultures.Enter("mn-Mong-MN");
        var table = CreateTableName();
        await client.ExecuteNonQueryAsync(
            $"CREATE TABLE {table} (id UInt32, d Decimal(18, 4), f Float64) ENGINE = MergeTree ORDER BY id");
        await client.InsertBinaryAsync(table, ["id", "d", "f"],
        [
            new object[] { 1u, -1234.5678m, 52.33676 },
            new object[] { 2u, "1,234.5", "-1.5" },
        ]);
        var parameters = new ClickHouseParameterCollection();
        parameters.AddParameter("d", 1234.5678m);
        parameters.AddParameter("s", "1,234.5678");
        parameters.AddParameter("f", 52.33676);

        using var reader = await client.ExecuteReaderAsync(
            $"SELECT toString({{d:Decimal(18, 4)}}), toString({{s:Decimal(18, 4)}}), toString({{f:Float64}}), " +
            $"arrayStringConcat(groupArray(concat(toString(d), ' ', toString(f))), '; ') FROM (SELECT * FROM {table} ORDER BY id)",
            parameters);

        Assert.That(reader.Read(), Is.True);
        Assert.Multiple(() =>
        {
            Assert.That(reader.GetString(0), Is.EqualTo("1234.5678"));
            Assert.That(reader.GetString(1), Is.EqualTo("1234.5678"));
            Assert.That(reader.GetString(2), Is.EqualTo("52.33676"));
            Assert.That(reader.GetString(3), Is.EqualTo("-1234.5678 52.33676; 1234.5 -1.5"));
        });
    }

    // The text that each culture writes, read with that culture, reaches the server with its value.
    [Test]
    public async Task Parameter_TextOfACultureReadWithThatCulture_ReachesTheServerWithItsValue(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.SeparatorCultures))] string cultureName)
    {
        var culture = AmbientCultures.GetOrIgnore(cultureName);
        var texts = new[]
        {
            (-1234567.891m).ToString("N3", culture),
            (-1234567.891m).ToString("F3", culture),
            (-1234567.891m).ToString(culture),
        };
        var parameters = new ClickHouseParameterCollection();
        for (int i = 0; i < texts.Length; i++)
        {
            parameters.AddParameter("p" + i.ToString(CultureInfo.InvariantCulture), ClickHouseDecimal.Parse(texts[i], culture));
        }

        using var reader = await client.ExecuteReaderAsync(
            "SELECT toString({p0:Decimal(38, 3)}), toString({p1:Decimal(38, 3)}), toString({p2:Decimal(38, 3)})", parameters);

        Assert.That(reader.Read(), Is.True);
        Assert.That(Enumerable.Range(0, texts.Length).Select(reader.GetString), Is.All.EqualTo("-1234567.891"), string.Join(" | ", texts));
    }

    // Text of a culture that uses ',' as the decimal separator is not the invariant form. Before the text was
    // checked, "1,5" reached the server as 15. It must not reach the server.
    [Test]
    public void Parameter_DecimalStringOfAnOtherCultureUnderAnyAmbientCulture_ThrowsBeforeTheServer(
        [ValueSource(typeof(AmbientCultures), nameof(AmbientCultures.Names))] string cultureName)
    {
        using var culture = AmbientCultures.Enter(cultureName);
        var parameters = new ClickHouseParameterCollection();
        parameters.AddParameter("p", "1,5");

        Assert.That(
            async () => await client.ExecuteScalarAsync("SELECT toString({p:Decimal(18, 4)})", parameters),
            Throws.TypeOf<FormatException>());
    }

    public class StringNumbers
    {
        public uint Id { get; set; }

        public string D { get; set; }

        public string F { get; set; }
    }
}
