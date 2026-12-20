using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Linq;

namespace ClickHouse.Driver.ADO;

#pragma warning disable CA1010 // Type inherits ICollection without implementing generic version - inherent to DbConnectionStringBuilder
public class ClickHouseConnectionStringBuilder : DbConnectionStringBuilder
#pragma warning restore CA1010
{
    public ClickHouseConnectionStringBuilder()
    {
    }

    public ClickHouseConnectionStringBuilder(string connectionString)
    {
        ConnectionString = connectionString;
    }

    public string Database
    {
        get => GetStringOrDefault("Database", ClickHouseDefaults.Database);
        set => this["Database"] = value;
    }

    public string Username
    {
        get => GetStringOrDefault("Username", ClickHouseDefaults.Username);
        set => this["Username"] = value;
    }

    public string Password
    {
        get => GetStringOrDefault("Password", ClickHouseDefaults.Password);
        set => this["Password"] = value;
    }

    /// <summary>
    /// Gets or sets the bearer token (for example a JWT) sent as <c>Authorization: Bearer &lt;token&gt;</c>.
    /// Maps onto <see cref="ClickHouseClientSettings.BearerToken"/>: when set, it is used instead of
    /// <see cref="Username"/> and <see cref="Password"/>.
    /// Default: null
    /// </summary>
    public string BearerToken
    {
        get => GetStringOrDefault("BearerToken", null);
        set => this["BearerToken"] = value;
    }

    public string Protocol
    {
        get => GetStringOrDefault("Protocol", "http");
        set => this["Protocol"] = value;
    }

    public string Host
    {
        get => GetStringOrDefault("Host", "localhost");
        set => this["Host"] = value;
    }

    public string Path
    {
        get => GetStringOrDefault("Path", null);
        set => this["Path"] = value;
    }

    public bool Compression
    {
        get => GetBooleanOrDefault("Compression", true);
        set => this["Compression"] = value;
    }

    public bool UseSession
    {
        get => GetBooleanOrDefault("UseSession", false);
        set => this["UseSession"] = value;
    }

    public string SessionId
    {
        get => GetStringOrDefault("SessionId", null);
        set => this["SessionId"] = value;
    }

    public ushort Port
    {
        get
        {
            var port = GetIntOrDefault("Port", Protocol == "https" ? 8443 : 8123);
            return port is >= ushort.MinValue and <= ushort.MaxValue
                ? (ushort)port
                : throw new ArgumentException($"Connection-string key 'Port' has value '{this["Port"]}', which is not a port number.");
        }

        set => this["Port"] = value;
    }

    public bool UseCustomDecimals
    {
        get => GetBooleanOrDefault("UseCustomDecimals", true);
        set => this["UseCustomDecimals"] = value;
    }

    public bool UseFormDataParameters
    {
        get => GetBooleanOrDefault("UseFormDataParameters", ClickHouseDefaults.UseFormDataParameters);
        set => this["UseFormDataParameters"] = value;
    }

    public bool ReadStringsAsByteArrays
    {
        get => GetBooleanOrDefault("ReadStringsAsByteArrays", ClickHouseDefaults.ReadStringsAsByteArrays);
        set => this["ReadStringsAsByteArrays"] = value;
    }

    public bool AllowDuplicateJsonKeys
    {
        get => GetBooleanOrDefault("AllowDuplicateJsonKeys", ClickHouseDefaults.AllowDuplicateJsonKeys);
        set => this["AllowDuplicateJsonKeys"] = value;
    }

    /// <summary>
    /// Gets or sets the size, in bytes, of the buffer used when reading HTTP query responses.
    /// Default: 8 KiB
    /// </summary>
    public int ReadBufferSize
    {
        get => GetIntOrDefault("ReadBufferSize", ClickHouseDefaults.ReadBufferSize);
        set => this["ReadBufferSize"] = value;
    }

    /// <summary>
    /// Gets or sets the ClickHouse roles to use for queries.
    /// Multiple roles can be specified as a comma-separated string.
    /// </summary>
    public IReadOnlyList<string> Roles
    {
        get
        {
            var rolesString = GetStringOrDefault("Roles", null);
            if (string.IsNullOrEmpty(rolesString))
                return Array.Empty<string>();

            return rolesString
                .Split(',')
                .Select(r => r.Trim())
                .Where(r => !string.IsNullOrEmpty(r))
                .ToArray();
        }

        set
        {
            if (value == null || value.Count == 0)
                Remove("Roles");
            else
                this["Roles"] = string.Join(",", value);
        }
    }

    public TimeSpan Timeout
    {
        get
        {
            if (!TryGetValue("Timeout", out var value))
                return TimeSpan.FromMinutes(2);

            return value is string @string && double.TryParse(@string, NumberStyles.Any, CultureInfo.InvariantCulture, out var timeout)
                ? TimeSpan.FromSeconds(timeout)
                : throw new ArgumentException($"Connection-string key 'Timeout' has value '{value}', which is not a number of seconds.");
        }
        set => this["Timeout"] = value.TotalSeconds;
    }

    /// <summary>
    /// Gets or sets how JSON columns are returned when reading data.
    /// Default: Binary
    /// </summary>
    public JsonReadMode JsonReadMode
    {
        get => GetEnumOrDefault("JsonReadMode", JsonReadMode.Binary);
        set => this["JsonReadMode"] = value.ToString();
    }

    /// <summary>
    /// Gets or sets how Map columns are returned when reading data.
    /// Default: Dictionary
    /// </summary>
    public MapReadMode MapReadMode
    {
        get => GetEnumOrDefault("MapReadMode", ClickHouseDefaults.MapReadMode);
        set => this["MapReadMode"] = value.ToString();
    }

    /// <summary>
    /// Gets or sets whether a typed JSON path whose value is NULL is present in the returned
    /// JsonObject. Not applicable to <see cref="JsonReadMode.String"/>.
    /// Default: Include
    /// </summary>
    public JsonNullPathMode JsonNullPathMode
    {
        get => GetEnumOrDefault("JsonNullPathMode", ClickHouseDefaults.JsonNullPathMode);
        set => this["JsonNullPathMode"] = value.ToString();
    }

    /// <summary>
    /// Gets or sets how JSON data is sent when writing.
    /// Default: String
    /// </summary>
    public JsonWriteMode JsonWriteMode
    {
        get => GetEnumOrDefault("JsonWriteMode", JsonWriteMode.String);
        set => this["JsonWriteMode"] = value.ToString();
    }

    /// <summary>
    /// Gets or sets the <c>Accept-Encoding</c> sent with every request, e.g. <c>lz4</c> or
    /// <c>br, gzip</c>. Maps onto <see cref="ClickHouseClientSettings.AcceptEncoding"/>: it replaces the
    /// codecs the driver advertises by default and forces <c>enable_http_compression=1</c>.
    /// Default: null (advertise the codecs the driver can decode)
    /// </summary>
    public string AcceptEncoding
    {
        get => GetStringOrDefault("AcceptEncoding", null);
        set => this["AcceptEncoding"] = value;
    }

    // A present value that cannot be read throws instead of falling back to the default: 'Compression=yes'
    // reading as false would silently turn off a feature that is on by default.
    private bool GetBooleanOrDefault(string name, bool @default)
    {
        if (!TryGetValue(name, out var value))
            return @default;

        return value switch
        {
            string s when bool.TryParse(s, out var parsed) => parsed,
            "1" => true,
            "0" => false,
            _ => throw new ArgumentException($"Connection-string key '{name}' has value '{value}', which is not a boolean. Use true, false, 1, or 0."),
        };
    }

    private string GetStringOrDefault(string name, string @default)
    {
        if (TryGetValue(name, out var value))
            return (string)value;
        else
            return @default;
    }

    private int GetIntOrDefault(string name, int @default)
    {
        if (!TryGetValue(name, out object o))
            return @default;

        return o is string s && int.TryParse(s, NumberStyles.Any, CultureInfo.InvariantCulture, out int @int)
            ? @int
            : throw new ArgumentException($"Connection-string key '{name}' has value '{o}', which is not an integer.");
    }

    // Enum.TryParse also accepts a number that no member declares, so check that the result is defined.
    private T GetEnumOrDefault<T>(string name, T @default)
        where T : struct, Enum
    {
        if (!TryGetValue(name, out var value))
            return @default;

        return value is string s && Enum.TryParse<T>(s, ignoreCase: true, out var result) && Enum.IsDefined(result)
            ? result
            : throw new ArgumentException($"Connection-string key '{name}' has value '{value}', which is not one of: {string.Join(", ", Enum.GetNames<T>())}.");
    }

    /// <summary>
    /// Converts this connection string builder to a ClickHouseClientSettings object.
    /// </summary>
    /// <returns>A ClickHouseClientSettings instance with values from this builder</returns>
    public ClickHouseClientSettings ToSettings()
    {
        return ClickHouseClientSettings.FromConnectionStringBuilder(this);
    }

    /// <summary>
    /// Creates a connection string builder from a ClickHouseClientSettings object.
    /// </summary>
    /// <param name="settings">The settings to convert</param>
    /// <returns>A ClickHouseConnectionStringBuilder instance</returns>
    public static ClickHouseConnectionStringBuilder FromSettings(ClickHouseClientSettings settings)
    {
        if (settings == null)
            throw new ArgumentNullException(nameof(settings));

        var builder = new ClickHouseConnectionStringBuilder
        {
            Host = settings.Host,
            Port = settings.Port,
            Protocol = settings.Protocol,
            Database = settings.Database,
            Username = settings.Username,
            Password = settings.Password,
            BearerToken = settings.BearerToken,
            Path = settings.Path,
            Compression = settings.UseCompression,
            UseSession = settings.UseSession,
            SessionId = settings.SessionId,
            Timeout = settings.Timeout,
            UseCustomDecimals = settings.UseCustomDecimals,
            UseFormDataParameters = settings.UseFormDataParameters,
            ReadStringsAsByteArrays = settings.ReadStringsAsByteArrays,
            ReadBufferSize = settings.ReadBufferSize,
            Roles = settings.Roles,
            JsonReadMode = settings.JsonReadMode,
            JsonWriteMode = settings.JsonWriteMode,
            JsonNullPathMode = settings.JsonNullPathMode,
            MapReadMode = settings.MapReadMode,
            AllowDuplicateJsonKeys = settings.AllowDuplicateJsonKeys,
            AcceptEncoding = settings.AcceptEncoding,
        };

        // Add custom settings with the set_ prefix.
        // DbConnectionStringBuilder accepts only strings: its object indexer casts the value to
        // IConvertible and throws ArgumentException for Guid, TimeSpan, DateTimeOffset, arrays and
        // application classes. Format the value exactly as ClickHouseUriBuilder sends it instead.
        const string customSettingPrefix = "set_";
        foreach (var kvp in settings.CustomSettings)
        {
            var value = kvp.Value;
            builder[customSettingPrefix + kvp.Key] = value is null
                ? null
                : Convert.ToString(value, CultureInfo.InvariantCulture);
        }

        return builder;
    }
}
