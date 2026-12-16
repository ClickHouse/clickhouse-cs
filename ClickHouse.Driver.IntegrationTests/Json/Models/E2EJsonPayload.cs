using System.Text.Json.Serialization;

namespace ClickHouse.Driver.IntegrationTests.Json.Models;

/// <summary>
/// Rich payload used by the end-to-end System.Text.Json compatibility test against a real ClickHouse server.
/// </summary>
internal sealed class E2EJsonPayload
{
    [JsonPropertyName("id")]
    public int Id { get; set; } = 42;

    [JsonPropertyName("name")]
    public string Name { get; set; } = "Alice";

    [JsonPropertyName("tags")]
    public string[] Tags { get; set; } = ["a", "b"];
}
