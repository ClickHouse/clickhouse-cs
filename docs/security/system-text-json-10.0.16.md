# System.Text.Json 10.0.16 security fix

## Problem

`ClickHouse.Driver` referenced `System.Text.Json` directly, and `Directory.Packages.props` pinned the
package to **10.0.15**. Versions **10.0.0 – 10.0.15** (and `11.0.0` on the .NET 11 line) are affected
by two High-severity advisories fixed in **10.0.16**:

| Advisory | CVE | CWE | Description |
|---|---|---|---|
| `GHSA-mr7c-36pq-2g89` | CVE-2026-136570 | CWE-770 | Unbounded caching of unmatched JSON property names in `JsonTypeInfo`, enum-name sets and `JsonDocument` duplicate sets. Untrusted JSON with very long unknown property names can exhaust memory. 10.0.16 stops caching unknown names longer than 256 characters (1024 for enums, 10,000 names for `JsonDocument`). |
| `GHSA-jhxf-6qff-p2jg` | CVE-2026-128145 | CWE-407 | Crafted JSON/CBOR can consume disproportionate CPU during validation. 10.0.16 adds `CborReader` default `MaxDepth` 64 and removes disproportionate map-key revalidation; JSON keeps the default `MaxDepth` 64 guard. |

Because the package was pinned at 10.0.15, every target framework (`net6.0`, `net8.0`, `net9.0`,
`net10.0`) resolved the vulnerable version and NuGet Audit reported `NU1903`.

## Resolution

`Directory.Packages.props`:

```diff
-    <PackageVersion Include="System.Text.Json" Version="10.0.15" />
+    <PackageVersion Include="System.Text.Json" Version="10.0.16" />
```

No production code changes were needed. All `project.assets.json` files resolve `System.Text.Json`
to **10.0.16** for every target framework.

## Tests

### Unit tests

- `ClickHouse.Driver.Tests/Json/SystemTextJsonSecurityTests.cs` — regression guards for both
  advisories: verifies that short unknown property names are still cached while a 1000-character
  unknown name is not cached (`JsonTypeInfo._utf8PropertyCache` size unchanged), and that JSON nested
  to depth 64 is accepted while depth 65 throws `JsonException` quickly.
- `ClickHouse.Driver.Tests/Json/JsonSerializationCompatibilityTests.cs` — golden compatibility tests
  pinning the driver's JSON write output byte-for-byte (rich POCO, escaping/unicode, raw strings and
  `JsonNode` pass-through).
- Models in `ClickHouse.Driver.Tests/Json/Models/`.

### End-to-end tests

`ClickHouse.Driver.IntegrationTests/Json/` exercises the real ClickHouse server path:

- `SystemTextJsonE2ESecurityTests.cs` — stores JSON in ClickHouse, reads it back, then deserializes
  it with System.Text.Json: a 1000-character unknown property name read back from the server is not
  cached, and an over-deep payload read back from the server is rejected quickly.
- `JsonSerializationE2ECompatibilityTests.cs` — writes a rich POCO into a `JSON` column and reads it
  back as `JsonObject`, checking that all golden values are preserved.
- Models in `ClickHouse.Driver.IntegrationTests/Json/Models/`.

Results (net10.0): new end-to-end tests **3/3 passed**. The existing `ClickHouse.Driver.Tests`
suite passed (15254 passed / 0 failed / 146 skipped) and the JSON subset passed (661/661).

## References

- GitHub Security Advisory [GHSA-mr7c-36pq-2g89](https://github.com/advisories/GHSA-mr7c-36pq-2g89) / [CVE-2026-136570](https://nvd.nist.gov/vuln/detail/CVE-2026-136570)
- GitHub Security Advisory [GHSA-jhxf-6qff-p2jg](https://github.com/advisories/GHSA-jhxf-6qff-p2jg) / [CVE-2026-128145](https://nvd.nist.gov/vuln/detail/CVE-2026-128145)

## Branch

- `fix/system-text-json-10.0.16`
