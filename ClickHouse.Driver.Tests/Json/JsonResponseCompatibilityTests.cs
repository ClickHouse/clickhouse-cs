using System.Net.Http;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.ADO.Parameters;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Tests.Json.Models;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Json;

/// <summary>
/// Golden compatibility tests for the production System.Text.Json call sites in ClickHouse.Driver:
/// the query summary header deserialization and the JSON HTTP parameter serialization must produce
/// the same results after the upgrade to System.Text.Json 10.0.16.
/// </summary>
[TestFixture]
public class JsonResponseCompatibilityTests
{
    private const string ExpectedRichPocoJson =
        "{\"id\":42,\"name\":\"Alice\",\"active\":true,\"balance\":123.45,\"tags\":[\"a\",\"b\"],\"metadata\":{\"x\":1,\"y\":2},\"nickname\":null}";

    [Test]
    public void QueryResult_SummaryHeader_ParsesQueryStatsUnchanged()
    {
        const string summaryJson =
            "{\"read_rows\":\"10\",\"read_bytes\":\"20\",\"written_rows\":\"30\",\"written_bytes\":\"40\"," +
            "\"total_rows_to_read\":\"50\",\"result_rows\":\"60\",\"result_bytes\":\"70\",\"elapsed_ns\":\"80\"," +
            "\"unknown_future_field\":\"ignored\"}";

        using var response = new HttpResponseMessage();
        response.Headers.TryAddWithoutValidation("X-ClickHouse-Summary", summaryJson);

        var result = new QueryResult(response);

        Assert.That(result.QueryStats, Is.EqualTo(new QueryStats(10, 20, 30, 40, 50, 60, 70, 80)));
    }

    [Test]
    public void HttpParameterFormatter_JsonParameter_SerializesPocoUnchanged()
    {
        var parameter = new ClickHouseDbParameter
        {
            ParameterName = "payload",
            Value = new JsonCompatibilityPoco(),
            ClickHouseType = "Json",
        };

        var formatted = HttpParameterFormatter.Format(parameter, "Json", TypeSettings.Default);

        Assert.That(formatted, Is.EqualTo(ExpectedRichPocoJson));
    }
}
