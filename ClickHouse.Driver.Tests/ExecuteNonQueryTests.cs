using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Utility;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests;

/// <summary>
/// The return value of <c>ExecuteNonQuery</c> on a real server. The server writes no row count into the response
/// body: a statement with output writes its output there. The old reader parsed those bytes as a 7-bit encoded count,
/// so a SELECT returned its column count or the first byte of its output, or threw (issue #855).
/// </summary>
[TestFixture]
public class ExecuteNonQueryTests : AbstractConnectionTestFixture
{
    [TestCase("SELECT 1, 2, 3", TestName = "{m}(default format, three columns)")]
    [TestCase("SELECT number FROM numbers(5)", TestName = "{m}(default format, rows)")]
    [TestCase("SELECT 1 WHERE 0", TestName = "{m}(default format, no rows)")]
    [TestCase("SELECT 'x' FORMAT TabSeparated", TestName = "{m}(FORMAT, first byte is 'x')")]
    [TestCase("SELECT 'ééé' FORMAT TabSeparated", TestName = "{m}(FORMAT, non-ASCII output)")]
    [TestCase("SELECT toInt8(-1) FORMAT RowBinary", TestName = "{m}(FORMAT, single binary byte)")]
    public async Task ExecuteNonQueryAsync_WithAStatementThatHasOutput_ReturnsZero(string sql)
    {
        Assert.That(await client.ExecuteNonQueryAsync(sql), Is.EqualTo(0));
    }

    [Test]
    public async Task ExecuteNonQueryAsync_WithInsertAndDdl_ReturnsZero()
    {
        var table = CreateTableName();

        Assert.That(await client.ExecuteNonQueryAsync($"CREATE TABLE {table} (id Int32, s String) ENGINE = Memory"), Is.EqualTo(0));
        Assert.That(await client.ExecuteNonQueryAsync($"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c')"), Is.EqualTo(0));
    }

    [Test]
    public async Task ExecuteNonQueryAsync_WithAServerError_Throws()
    {
        var ex = Assert.ThrowsAsync<ClickHouseServerException>(
            () => client.ExecuteNonQueryAsync("SELECT bad_syntax"));

        Assert.That(ex.ErrorCode, Is.GreaterThan(0));
    }

    [Test]
    public async Task ExecuteStatementAsync_WithAStatementThatHasOutput_ReturnsZero()
    {
        Assert.That(await connection.ExecuteStatementAsync("SELECT 'x' FORMAT TabSeparated"), Is.EqualTo(0));
    }

    [Test]
    public async Task ClickHouseCommand_ExecuteNonQueryAsync_WithAStatementThatHasOutput_ReturnsZero()
    {
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT toInt8(-1) FORMAT RowBinary";

        Assert.That(await command.ExecuteNonQueryAsync(), Is.EqualTo(0));
    }
}
