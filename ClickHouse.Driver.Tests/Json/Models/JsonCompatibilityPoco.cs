using System.Collections.Generic;
using System.Text.Json.Serialization;

namespace ClickHouse.Driver.Tests.Json.Models;

/// <summary>
/// Rich POCO used by the JSON serialization compatibility golden tests.
/// </summary>
internal sealed class JsonCompatibilityPoco
{
    [JsonPropertyName("id")]
    public int Id { get; set; } = 42;

    [JsonPropertyName("name")]
    public string Name { get; set; } = "Alice";

    [JsonPropertyName("active")]
    public bool Active { get; set; } = true;

    [JsonPropertyName("balance")]
    public decimal Balance { get; set; } = 123.45m;

    [JsonPropertyName("tags")]
    public string[] Tags { get; set; } = ["a", "b"];

    [JsonPropertyName("metadata")]
    public Dictionary<string, int> Metadata { get; set; } = new() { ["x"] = 1, ["y"] = 2 };

    [JsonPropertyName("nickname")]
    public string Nickname { get; set; }

    [JsonIgnore]
    public string Ignored { get; set; } = "secret";
}
