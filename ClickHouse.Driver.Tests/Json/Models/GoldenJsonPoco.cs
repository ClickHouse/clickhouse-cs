using System.Text.Json.Serialization;

namespace ClickHouse.Driver.Tests.Json.Models;

/// <summary>
/// Golden POCO for the System.Text.Json write-mode serialization regression test.
/// </summary>
internal sealed class GoldenJsonPoco
{
    [JsonPropertyName("id")]
    public int Id { get; set; } = 42;

    [JsonPropertyName("name")]
    public string Name { get; set; } = "Alice";

    [JsonPropertyName("tags")]
    public string[] Tags { get; set; } = ["a", "b"];
}
