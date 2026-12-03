namespace ClickHouse.Driver;

/// <summary>
/// Specifies whether a typed JSON path whose value is NULL appears in the returned JsonObject.
/// Applies to <see cref="JsonReadMode.Binary"/> and <see cref="JsonReadMode.None"/>;
/// <see cref="JsonReadMode.String"/> returns the server's own JSON text and is not affected.
/// </summary>
public enum JsonNullPathMode
{
    /// <summary>
    /// The path is present, holding a JSON null. This matches the server's own JSON rendering.
    /// A document that does not have the path reads the same, because the server stores NULL
    /// for it too: under JSON(x Nullable(Int64)), both {} and {"x":null} read as {"x":null}.
    /// </summary>
    Include = 0,

    /// <summary>
    /// The path is left out, as a dynamic path whose value is null already is. A parent object
    /// that has nothing else under it is left out too, so JSON(a.b Nullable(Int64)) holding a
    /// null reads as an empty object rather than {"a":{"b":null}}. A sibling path that holds a
    /// value keeps the parent: {"a":{"b":null,"c":1}} reads as {"a":{"c":1}}.
    /// </summary>
    Omit = 1,
}
