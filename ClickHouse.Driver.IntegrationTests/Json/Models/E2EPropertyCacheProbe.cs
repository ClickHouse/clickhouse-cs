namespace ClickHouse.Driver.IntegrationTests.Json.Models;

/// <summary>
/// Dedicated model type for the end-to-end System.Text.Json security test: the property-name cache is
/// per type, so a type only this test touches keeps its cache state isolated.
/// </summary>
internal sealed class E2EPropertyCacheProbe
{
    public int Value { get; set; }
}
