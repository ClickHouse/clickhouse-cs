using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Diagnostic;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.ADO;

public class ConnectionStringBuilderTests
{
    [Test]
    public void ShouldHaveReasonableDefaults()
    {
        Assert.Multiple(() =>
        {
            Assert.That(new ClickHouseConnectionStringBuilder().Port, Is.EqualTo(8123));
            Assert.That(new ClickHouseConnectionStringBuilder("Protocol=https").Port, Is.EqualTo(8443));
            Assert.That(new ClickHouseConnectionStringBuilder().Database, Is.EqualTo(""));
            Assert.That(new ClickHouseConnectionStringBuilder().Username, Is.EqualTo("default"));
            Assert.That(new ClickHouseConnectionStringBuilder().ReadBufferSize, Is.EqualTo(ClickHouseDefaults.ReadBufferSize));
            Assert.That(new ClickHouseConnectionStringBuilder().UseFormDataParameters, Is.EqualTo(ClickHouseDefaults.UseFormDataParameters));
        });
    }

    [TestCase("lz4")]
    [TestCase("br, gzip")]
    [TestCase("identity")]
    public void ConnectionStringBuilder_AcceptEncoding_ShouldRoundTripThroughConnectionStringAndSettings(string acceptEncoding)
    {
        var builder = new ClickHouseConnectionStringBuilder { AcceptEncoding = acceptEncoding };

        var reparsed = new ClickHouseConnectionStringBuilder(builder.ConnectionString);
        var settings = ClickHouseClientSettings.FromConnectionString(builder.ConnectionString);
        var backToBuilder = ClickHouseConnectionStringBuilder.FromSettings(settings);

        Assert.Multiple(() =>
        {
            Assert.That(reparsed.AcceptEncoding, Is.EqualTo(acceptEncoding));
            Assert.That(settings.AcceptEncoding, Is.EqualTo(acceptEncoding));
            Assert.That(backToBuilder.AcceptEncoding, Is.EqualTo(acceptEncoding));
        });
    }

    [Test]
    public void ConnectionStringBuilder_WithoutAcceptEncoding_LeavesTheSettingUnset()
    {
        var settings = ClickHouseClientSettings.FromConnectionString("Host=localhost");

        Assert.That(settings.AcceptEncoding, Is.Null, "null is what selects the driver's default codec list");
    }

    // A JWT (base64url segments joined by dots), and an opaque token with the characters the
    // connection string syntax must quote.
    [TestCase("eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJjaS10ZXN0In0.c2ln-bmF0_dXJl")]
    [TestCase("opaque;token=with=\"quotes\"")]
    public void ConnectionStringBuilder_BearerToken_ShouldRoundTripThroughConnectionStringAndSettings(string bearerToken)
    {
        var builder = new ClickHouseConnectionStringBuilder { BearerToken = bearerToken };

        var reparsed = new ClickHouseConnectionStringBuilder(builder.ConnectionString);
        var settings = ClickHouseClientSettings.FromConnectionString(builder.ConnectionString);
        var backToBuilder = ClickHouseConnectionStringBuilder.FromSettings(settings);

        Assert.Multiple(() =>
        {
            Assert.That(reparsed.BearerToken, Is.EqualTo(bearerToken));
            Assert.That(settings.BearerToken, Is.EqualTo(bearerToken));
            Assert.That(backToBuilder.BearerToken, Is.EqualTo(bearerToken));
        });
    }

    [Test]
    public void ConnectionStringBuilder_WithoutBearerToken_ShouldLeaveTheSettingUnset()
    {
        var settings = ClickHouseClientSettings.FromConnectionString("Host=localhost;Username=user;Password=secret");
        var builder = ClickHouseConnectionStringBuilder.FromSettings(settings);

        Assert.Multiple(() =>
        {
            Assert.That(settings.BearerToken, Is.Null, "null is what selects Basic authentication");
            Assert.That(builder.ContainsKey("BearerToken"), Is.False);
        });
    }

    [Test]
    public void ConnectionStringBuilder_ReadBufferSize_ShouldRoundTripThroughConnectionString()
    {
        var builder = new ClickHouseConnectionStringBuilder { ReadBufferSize = 65536 };

        var reparsed = new ClickHouseConnectionStringBuilder(builder.ConnectionString);

        Assert.That(reparsed.ReadBufferSize, Is.EqualTo(65536));
    }
    
    [Test]
    [TestCase(true)]
    [TestCase(false)]
    public void ConnectionStringBuilder_UseFormDataParameters_ShouldRoundTripThroughConnectionString(bool useFormDataParameters)
    {
        var builder = new ClickHouseConnectionStringBuilder { UseFormDataParameters = useFormDataParameters };

        var reparsed = new ClickHouseConnectionStringBuilder(builder.ConnectionString);

        Assert.That(reparsed.UseFormDataParameters, Is.EqualTo(useFormDataParameters));
    }
    
    [Test]
    [TestCase(true)]
    [TestCase(false)]
    public void ConnectionStringBuilder_UseFormDataParameters_ShouldParseUseFormDataParameters(bool useFormDataParameters)
    {
        var builder = new ClickHouseConnectionStringBuilder($"UseFormDataParameters={useFormDataParameters}");

        Assert.That(builder.UseFormDataParameters, Is.EqualTo(useFormDataParameters));
    }
    
    [TestCase("true", true)]
    [TestCase("TRUE", true)]
    [TestCase("1", true)]
    [TestCase("false", false)]
    [TestCase("False", false)]
    [TestCase("0", false)]
    public void ConnectionStringBuilder_BooleanValue_ShouldParseAcceptedSpellings(string value, bool expected)
    {
        // Compression defaults to true and UseSession to false, so neither result can come from the default.
        var settings = ClickHouseClientSettings.FromConnectionString($"Host=localhost;Compression={value};UseSession={value}");

        Assert.Multiple(() =>
        {
            Assert.That(settings.UseCompression, Is.EqualTo(expected));
            Assert.That(settings.UseSession, Is.EqualTo(expected));
        });
    }

    [TestCase("string")]
    [TestCase("1")]
    public void ConnectionStringBuilder_EnumValue_ShouldParseNameInAnyCaseOrDefinedNumber(string value)
    {
        var settings = ClickHouseClientSettings.FromConnectionString($"Host=localhost;JsonReadMode={value}");

        Assert.That(settings.JsonReadMode, Is.EqualTo(JsonReadMode.String));
    }

    [TestCase("Compression=yes", "Compression")]
    [TestCase("Compression=ture", "Compression")]
    [TestCase("Compression=lz4", "Compression")]
    [TestCase("UseSession=on", "UseSession")]
    [TestCase("Port=abc", "Port")]
    [TestCase("Port=65536", "Port")]
    [TestCase("Port=-1", "Port")]
    [TestCase("ReadBufferSize=lots", "ReadBufferSize")]
    [TestCase("Timeout=abc", "Timeout")]
    [TestCase("JsonReadMode=bogus", "JsonReadMode")]
    [TestCase("JsonReadMode=42", "JsonReadMode")]
    [TestCase("JsonWriteMode=xyz", "JsonWriteMode")]
    [TestCase("MapReadMode=nonsense", "MapReadMode")]
    [TestCase("JsonNullPathMode=drop", "JsonNullPathMode")]
    public void ConnectionStringBuilder_UnparseableValue_ShouldThrowNamingTheKey(string pair, string key)
    {
        var ex = Assert.Throws<ArgumentException>(() => new ClickHouseClient($"Host=localhost;{pair}"));

        Assert.That(ex.Message, Does.Contain($"'{key}'"));
    }

    [Test]
    public void ConnectionStringBuilder_JsonNullPathMode_ShouldReadAndWriteTheKey()
    {
        Assert.That(new ClickHouseConnectionStringBuilder("Host=localhost").JsonNullPathMode, Is.EqualTo(JsonNullPathMode.Include));
        Assert.That(new ClickHouseConnectionStringBuilder("Host=localhost;JsonNullPathMode=Omit").JsonNullPathMode, Is.EqualTo(JsonNullPathMode.Omit));

        var settings = new ClickHouseClientSettings("Host=localhost") { JsonNullPathMode = JsonNullPathMode.Omit };
        Assert.That(ClickHouseConnectionStringBuilder.FromSettings(settings).ToSettings().JsonNullPathMode, Is.EqualTo(JsonNullPathMode.Omit));
    }

    [Test]
    public void ConnectionStringBuilder_ShouldParseRoles_SingleRole()
    {
        var connectionString = "Host=localhost;Roles=admin";
        var builder = new ClickHouseConnectionStringBuilder(connectionString);

        Assert.That(builder.Roles, Has.Count.EqualTo(1));
        Assert.That(builder.Roles[0], Is.EqualTo("admin"));
    }

    [Test]
    public void ConnectionStringBuilder_ShouldParseRoles_MultipleRoles()
    {
        var connectionString = "Host=localhost;Roles=admin,reader,writer";
        var builder = new ClickHouseConnectionStringBuilder(connectionString);

        Assert.That(builder.Roles, Has.Count.EqualTo(3));
        Assert.That(builder.Roles, Contains.Item("admin"));
        Assert.That(builder.Roles, Contains.Item("reader"));
        Assert.That(builder.Roles, Contains.Item("writer"));
    }

    [Test]
    public void ConnectionStringBuilder_ShouldTrimRoles()
    {
        var connectionString = "Host=localhost;Roles= admin , reader ";
        var builder = new ClickHouseConnectionStringBuilder(connectionString);

        Assert.That(builder.Roles, Has.Count.EqualTo(2));
        Assert.That(builder.Roles[0], Is.EqualTo("admin"));
        Assert.That(builder.Roles[1], Is.EqualTo("reader"));
    }

    [Test]
    public void ConnectionStringBuilder_ShouldIgnoreEmptyRoles()
    {
        var connectionString = "Host=localhost;Roles=admin,,reader,";
        var builder = new ClickHouseConnectionStringBuilder(connectionString);

        Assert.That(builder.Roles, Has.Count.EqualTo(2));
        Assert.That(builder.Roles, Contains.Item("admin"));
        Assert.That(builder.Roles, Contains.Item("reader"));
    }

    [Test]
    public void ConnectionStringBuilder_Roles_ShouldBeSettable()
    {
        var builder = new ClickHouseConnectionStringBuilder();
        builder.Roles = new[] { "admin", "reader" };

        Assert.That(builder.Roles, Has.Count.EqualTo(2));
        Assert.That(builder.ConnectionString, Does.Contain("Roles=admin,reader"));
    }

    [Test]
    public void ConnectionStringBuilder_Roles_SetToEmpty_ShouldRemoveKey()
    {
        var builder = new ClickHouseConnectionStringBuilder("Host=localhost;Roles=admin");
        builder.Roles = Array.Empty<string>();

        Assert.That(builder.Roles, Is.Empty);
        Assert.That(builder.ConnectionString, Does.Not.Contain("Roles"));
    }

    [Test]
    public void ConnectionStringBuilder_Roles_SetToNull_ShouldRemoveKey()
    {
        var builder = new ClickHouseConnectionStringBuilder("Host=localhost;Roles=admin");
        builder.Roles = null;

        Assert.That(builder.Roles, Is.Empty);
        Assert.That(builder.ConnectionString, Does.Not.Contain("Roles"));
    }

    [Test]
    public void ConnectionStringBuilder_RoundToSettingsTrip_ShouldPreserveRoles()
    {
        var originalSettings = new ClickHouseClientSettings { Roles = new[] { "admin", "reader" } };
        var builder = ClickHouseConnectionStringBuilder.FromSettings(originalSettings);
        var restoredSettings = builder.ToSettings();

        Assert.That(restoredSettings.Roles, Is.EqualTo(originalSettings.Roles));
    }

    public sealed class CustomSettingValue
    {
        public override string ToString() => "custom-value";
    }

    [Test]
    public void FromSettings_WithNonConvertibleCustomSettings_ShouldFormatValuesAsTheUriBuilderDoes()
    {
        var guid = Guid.Parse("12345678-1234-1234-1234-123456789abc");
        var timeSpan = new TimeSpan(1, 2, 3, 4);
        var dateTimeOffset = new DateTimeOffset(2026, 12, 20, 10, 11, 12, TimeSpan.FromHours(2));
        var array = new[] { 1, 2, 3 };
        var custom = new CustomSettingValue();
        var settings = new ClickHouseClientSettings("Host=localhost;Port=8123")
        {
            CustomSettings = new Dictionary<string, object>
            {
                ["guid_setting"] = guid,
                ["timespan_setting"] = timeSpan,
                ["dto_setting"] = dateTimeOffset,
                ["array_setting"] = array,
                ["custom_setting"] = custom,
            },
        };

        var builder = ClickHouseConnectionStringBuilder.FromSettings(settings);
        var connectionString = new ClickHouseConnection(settings).ConnectionString;
#if NET7_0_OR_GREATER
        var dataSourceConnectionString = new ClickHouseDataSource(settings).ConnectionString;
#endif
        var roundTripped = builder.ToSettings();

        Assert.Multiple(() =>
        {
            Assert.That(builder["set_guid_setting"], Is.EqualTo(Convert.ToString(guid, CultureInfo.InvariantCulture)));
            Assert.That(builder["set_timespan_setting"], Is.EqualTo(Convert.ToString(timeSpan, CultureInfo.InvariantCulture)));
            Assert.That(builder["set_dto_setting"], Is.EqualTo(Convert.ToString(dateTimeOffset, CultureInfo.InvariantCulture)));
            Assert.That(builder["set_array_setting"], Is.EqualTo(Convert.ToString(array, CultureInfo.InvariantCulture)));
            Assert.That(builder["set_custom_setting"], Is.EqualTo("custom-value"));
            Assert.That(connectionString, Does.Contain("set_guid_setting=" + guid.ToString()));
#if NET7_0_OR_GREATER
            Assert.That(dataSourceConnectionString, Does.Contain("set_guid_setting=" + guid.ToString()));
#endif
            Assert.That(roundTripped.CustomSettings["guid_setting"], Is.EqualTo(guid.ToString()));
            Assert.That(roundTripped.CustomSettings["timespan_setting"], Is.EqualTo(timeSpan.ToString()));
            Assert.That(roundTripped.CustomSettings["dto_setting"], Is.EqualTo(Convert.ToString(dateTimeOffset, CultureInfo.InvariantCulture)));
            Assert.That(roundTripped.CustomSettings["array_setting"], Is.EqualTo(array.ToString()));
            Assert.That(roundTripped.CustomSettings["custom_setting"], Is.EqualTo("custom-value"));
        });
    }

    [Test]
    public void FromSettings_WithConvertibleCustomSettings_ShouldKeepExistingText()
    {
        var dateTime = new DateTime(2026, 12, 20, 10, 11, 12, DateTimeKind.Utc);
        var settings = new ClickHouseClientSettings("Host=localhost")
        {
            CustomSettings = new Dictionary<string, object>
            {
                ["string_setting"] = "text",
                ["int_setting"] = 42,
                ["bool_setting"] = true,
                ["datetime_setting"] = dateTime,
            },
        };

        var builder = ClickHouseConnectionStringBuilder.FromSettings(settings);

        Assert.Multiple(() =>
        {
            Assert.That(builder["set_string_setting"], Is.EqualTo("text"));
            Assert.That(builder["set_int_setting"], Is.EqualTo("42"));
            Assert.That(builder["set_bool_setting"], Is.EqualTo("True"));
            Assert.That(builder["set_datetime_setting"], Is.EqualTo(Convert.ToString(dateTime, CultureInfo.InvariantCulture)));
        });
    }

    [Test]
    public void FromSettings_WithNullCustomSetting_ShouldNotAddTheKey()
    {
        var settings = new ClickHouseClientSettings("Host=localhost")
        {
            CustomSettings = new Dictionary<string, object> { ["null_setting"] = null },
        };

        var builder = ClickHouseConnectionStringBuilder.FromSettings(settings);

        Assert.That(builder.ContainsKey("set_null_setting"), Is.False);
    }

    [Test]
    public void StartActivity_WithNonConvertibleCustomSetting_ShouldSetConnectionStringTag()
    {
        var guid = Guid.Parse("12345678-1234-1234-1234-123456789abc");
        var settings = new ClickHouseClientSettings("Host=localhost;Port=8123")
        {
            CustomSettings = new Dictionary<string, object> { ["log_comment"] = guid },
        };
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == "ClickHouse.Driver",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);
        using var client = new ClickHouseClient(settings);

        using var activity = client.StartActivity("test");

        Assert.Multiple(() =>
        {
            Assert.That(activity, Is.Not.Null);
            Assert.That(activity.GetTagItem("db.connection_string") as string, Does.Contain("set_log_comment=" + guid.ToString()));
        });
    }
}
