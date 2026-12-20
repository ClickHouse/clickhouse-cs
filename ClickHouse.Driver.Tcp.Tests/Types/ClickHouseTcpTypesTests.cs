using System;

namespace ClickHouse.Driver.Tcp.Tests.Types;

/// <summary>
/// Covers the public argument and error contracts of <see cref="ClickHouseTcpTypes"/>.
/// </summary>
[TestFixture]
public class ClickHouseTcpTypesTests
{
    [Test]
    public void CanWriteAndCanRead_EnumWithHexEscapedUtf8Labels_AgreeWithTheServer()
    {
        // '\xC3\xA9' is é on the server and 'Ã©' is a different label, so the first type has two labels and
        // the second declares é twice. Also inside Nullable.
        Assert.Multiple(() =>
        {
            Assert.That(ClickHouseTcpTypes.CanWrite("Enum8('\\xC3\\xA9' = 1, 'Ã©' = 2)", typeof(string)), Is.True);
            Assert.That(ClickHouseTcpTypes.CanRead("Enum8('\\xC3\\xA9' = 1, 'Ã©' = 2)", typeof(string)), Is.True);
            Assert.That(ClickHouseTcpTypes.CanWrite("Nullable(Enum8('\\xC3\\xA9' = 1, 'Ã©' = 2))", typeof(string)), Is.True);
            Assert.That(ClickHouseTcpTypes.CanRead("Nullable(Enum8('\\xC3\\xA9' = 1, 'Ã©' = 2))", typeof(string)), Is.True);
            Assert.Throws<FormatException>(() =>
                ClickHouseTcpTypes.CanWrite("Enum8('\\xC3\\xA9' = 1, 'é' = 2)", typeof(string)));
            Assert.Throws<FormatException>(() =>
                ClickHouseTcpTypes.CanRead("Enum8('\\xC3\\xA9' = 1, 'é' = 2)", typeof(string)));
            Assert.Throws<FormatException>(() =>
                ClickHouseTcpTypes.CanWrite("Nullable(Enum8('\\xC3\\xA9' = 1, 'é' = 2))", typeof(string)));
            Assert.Throws<FormatException>(() =>
                ClickHouseTcpTypes.CanRead("Nullable(Enum8('\\xC3\\xA9' = 1, 'é' = 2))", typeof(string)));
        });
    }

    [Test]
    public void CanReadAndCanWrite_AnAliasOrACaseVariant_AnswerForTheTypeItNames()
    {
        // A caller asking about a type writes it the way their query does, and the server takes any of these.
        Assert.Multiple(() =>
        {
            Assert.That(ClickHouseTcpTypes.CanWrite("VARCHAR", typeof(string)), Is.True);
            Assert.That(ClickHouseTcpTypes.CanRead("BIGINT", typeof(long)), Is.True);
            Assert.That(ClickHouseTcpTypes.CanRead("datetime64(3)", typeof(long)), Is.True);
            Assert.That(ClickHouseTcpTypes.CanWrite("Array(TINYINT UNSIGNED)", typeof(byte[])), Is.True);
            Assert.That(ClickHouseTcpTypes.CanWrite("VARCHAR", typeof(int)), Is.False, "the alias does not change what fits");
        });
    }

    [Test]
    public void CanReadAndCanWrite_NullArgument_Throws()
    {
        Assert.Multiple(() =>
        {
            Assert.Throws<ArgumentNullException>(() => ClickHouseTcpTypes.CanWrite(null, typeof(int)));
            Assert.Throws<ArgumentNullException>(() => ClickHouseTcpTypes.CanWrite("Int32", null));
            Assert.Throws<ArgumentNullException>(() => ClickHouseTcpTypes.CanRead(null, typeof(int)));
            Assert.Throws<ArgumentNullException>(() => ClickHouseTcpTypes.CanRead("Int32", null));
        });
    }

    /// <summary>
    /// A type string the client cannot resolve is not a "no": it is a different failure, and reporting it as false
    /// would send a caller looking for a CLR type that would satisfy it.
    /// </summary>
    [Test]
    public void CanReadAndCanWrite_TypeThisClientCannotResolve_ThrowsRatherThanAnsweringFalse()
    {
        Assert.Multiple(() =>
        {
            Assert.Throws<FormatException>(() => ClickHouseTcpTypes.CanWrite("Array(", typeof(int[])));
            Assert.Throws<NotSupportedException>(() => ClickHouseTcpTypes.CanWrite("NoSuchType", typeof(int)));
            Assert.Throws<FormatException>(() => ClickHouseTcpTypes.CanRead("Array(", typeof(int[])));
            Assert.Throws<NotSupportedException>(() => ClickHouseTcpTypes.CanRead("NoSuchType", typeof(int)));
        });
    }

    /// <summary>
    /// Verifies that capability checks succeed before an unrepresentable timezone is needed for a row.
    /// </summary>
    [TestCase("DateTime('Fixed/UTC+19:00:00')")]
    [TestCase("DateTime64(3, 'Fixed/UTC+05:30:15')")]
    public void CanRead_ACalendarReadingOfAZoneTimeZoneInfoCannotHold_AnswersYes(string clickHouseType)
    {
        Assert.Multiple(() =>
        {
            Assert.That(ClickHouseTcpTypes.CanRead(clickHouseType, typeof(DateTimeOffset)), Is.True);
            Assert.That(ClickHouseTcpTypes.CanRead(clickHouseType, typeof(DateTime)), Is.True);
        });
    }
}
