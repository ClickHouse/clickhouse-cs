namespace ClickHouse.Driver.Tests.Json.Models;

/// <summary>
/// Dedicated model type for the System.Text.Json security tests: the property-name cache is per type,
/// so using a type only those tests touch keeps the cache state isolated from other serialization tests.
/// </summary>
internal sealed class PropertyCacheProbe
{
    public int Value { get; set; }
}
