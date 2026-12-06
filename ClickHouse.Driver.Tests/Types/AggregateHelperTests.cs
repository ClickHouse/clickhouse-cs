using System.Threading.Tasks;
using ClickHouse.Driver.Utility;
using NUnit.Framework;
using ClickHouse.Driver.Types;

namespace ClickHouse.Driver.Tests.Types;
public class AggregateHelperTests : AbstractConnectionTestFixture
{
    [Test]
    public async Task ShouldThrowCorrectExceptionWhenSelectingAggregateFunction()
    {
        var targetTable = CreateTableName();

        await connection.ExecuteStatementAsync($"CREATE TABLE {targetTable} (value AggregateFunction(uniq, UInt8)) ENGINE Memory");
        await connection.ExecuteStatementAsync($"INSERT INTO {targetTable} SELECT uniqState(1)");

        using var reader = await connection.ExecuteReaderAsync($"SELECT * from {targetTable}");
        Assert.Throws<AggregateFunctionType.AggregateFunctionException>(() => reader.GetEnsureSingleRow());
    }

    [Test]
    public async Task Read_AggregateFunctionColumn_ThrowsAggregateFunctionExceptionThatPointsAtMerge()
    {
        using var reader = await connection.ExecuteReaderAsync("SELECT sumState(number) AS value FROM numbers(2)");

        var exception = Assert.Throws<AggregateFunctionType.AggregateFunctionException>(() =>
        {
            reader.Read();
            reader.GetValue(0);
        });
        Assert.That(exception.Message, Is.EqualTo("Unable to directly query column with type AggregateFunction(sum). Use sumMerge() function to query this value"));
    }
}
