using System.Threading.Tasks;
using ClickHouse.Driver.ADO.Parameters;
using ClickHouse.Driver.Utility;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.SQL;

/// <summary>
/// The inline data of an <c>INSERT ... FORMAT &lt;name&gt;</c> statement with bound parameters: the server does
/// not substitute parameters there, so the client must send the data as written.
/// </summary>
public class InsertFormatDataParameterTests : AbstractConnectionTestFixture
{
    [Test]
    [TestCase("TSV", "x\tbob@t.example\n", "bob@t.example")]
    [TestCase("CSV", "x,bob@t.example\n", "bob@t.example")]
    [TestCase("TSKV", "k=x\ts=bob@t.example\n", "bob@t.example")]
    [TestCase("TSV", "x\tbob{t:String}.example\n", "bob{t:String}.example")]
    public async Task ExecuteNonQueryAsync_PlaceholderTextInInsertFormatData_StoresDataAsWritten(string format, string data, string expected)
    {
        var table = CreateTableName(format);
        await client.ExecuteNonQueryAsync($"CREATE TABLE {table} (k String, s String) ENGINE = MergeTree ORDER BY k");

        var dot = table.IndexOf('.');
        var parameters = new ClickHouseParameterCollection();
        parameters.AddParameter("db", table[..dot]);
        parameters.AddParameter("t", table[(dot + 1)..]);

        await client.ExecuteNonQueryAsync($"INSERT INTO {{db:Identifier}}.{{t:Identifier}} (k, s) FORMAT {format}\n{data}", parameters);

        var stored = await client.ExecuteScalarAsync($"SELECT s FROM {table}");
        Assert.That(stored, Is.EqualTo(expected));
    }
}
