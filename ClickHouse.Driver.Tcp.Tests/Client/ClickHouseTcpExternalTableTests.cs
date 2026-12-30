using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace ClickHouse.Driver.Tcp.Tests.Client;

[TestFixture]
public class ClickHouseTcpExternalTableTests
{
    [Test]
    public void Constructor_SourceListChanges_PreservesColumnOrderAndBorrowsValues()
    {
        string name = UniqueTableName();
        var ids = new ulong[] { 1 };
        using IColumn<ulong> id = ClickHouseTcpColumn.Create("id", "UInt64", ids);
        using IColumn<string> label = ClickHouseTcpColumn.Create("ID", "String", new[] { "one" });
        IColumn[] columns = [id, label];
        var table = new ClickHouseTcpExternalTable(name, columns);

        columns[0] = label;
        ids[0] = 2;

        Assert.Multiple(() =>
        {
            Assert.That(table.Name, Is.EqualTo(name));
            Assert.That(table.Columns[0], Is.SameAs(id));
            Assert.That(table.Columns[1], Is.SameAs(label));
            Assert.That(table.Columns[0].TypeName, Is.EqualTo("UInt64"));
            Assert.That(table.Columns[0].GetValue(0), Is.EqualTo(2UL));
        });
    }

    [Test]
    public async Task InsertAsync_ExternalTablesInInsertOptions_RejectsBeforeConnecting()
    {
        await using var client = new ClickHouseTcpClient(new ClickHouseTcpClientOptions());
        using IColumn<int> id = ClickHouseTcpColumn.Create("id", "Int32", new[] { 1 });
        var options = new ClickHouseTcpInsertOptions { ExternalTables = [new(UniqueTableName(), [id])] };
        string sql = $"INSERT INTO {UniqueTableName()} VALUES";

        Assert.That(
            async () => await client.InsertAsync(sql, [id], options, CancellationToken.None),
            Throws.TypeOf<ArgumentException>().With.Message.Contains("ExecuteAsync"));
    }

    [Test]
    public void Create_ExplicitTypeAndSequence_MaterializesOnlyNonArrayInputs()
    {
        var values = new[] { 1 };
        using IColumn<int> array = ClickHouseTcpColumn.Create("id", "Int32", values.AsEnumerable());
        using IColumn<int> sequence = ClickHouseTcpColumn.Create("id", "Int32", values.Select(x => x + 1));

        values[0] = 3;

        Assert.Multiple(() =>
        {
            Assert.That(array[0], Is.EqualTo(3));
            Assert.That(sequence[0], Is.EqualTo(2));
            Assert.That(sequence.TypeName, Is.EqualTo("Int32"));
        });
    }

    [Test]
    public void Create_ExplicitTypeAndArraySegment_BorrowsOnlyTheRange()
    {
        var buffer = new ulong[] { 1, 2, 3, 4, 5 };
        IColumn<ulong> column = ClickHouseTcpColumn.Create("id", "UInt64", new ArraySegment<ulong>(buffer, 1, 3));

        buffer[2] = 30;

        Assert.Multiple(() =>
        {
            Assert.That(column.RowCount, Is.EqualTo(3));
            Assert.That(column.TypeName, Is.EqualTo("UInt64"));
            Assert.That(column[0], Is.EqualTo(2UL));
            Assert.That(column[1], Is.EqualTo(30UL));
            Assert.That(column.GetValue(2), Is.EqualTo(4UL));
            Assert.That(() => column[3], Throws.InstanceOf<IndexOutOfRangeException>());
        });

        column.Dispose();
        Assert.That(buffer, Is.EqualTo(new ulong[] { 1, 2, 30, 4, 5 }));
    }

    [Test]
    public void Create_NullArgumentsWithExplicitType_ThrowsArgumentNullException()
    {
        Assert.Multiple(() =>
        {
            Assert.Throws<ArgumentNullException>(() => ClickHouseTcpColumn.Create(null, "Int32", new[] { 1 }));
            Assert.Throws<ArgumentNullException>(() => ClickHouseTcpColumn.Create("id", null, new[] { 1 }));
            Assert.Throws<ArgumentNullException>(() => ClickHouseTcpColumn.Create<int>("id", "Int32", (int[])null));
            Assert.Throws<ArgumentNullException>(() => ClickHouseTcpColumn.Create<int>("id", "Int32", (IEnumerable<int>)null));
            Assert.Throws<ArgumentNullException>(() => ClickHouseTcpColumn.Create("id", "Int32", default(ArraySegment<int>)));
        });
    }

    [TestCase("", "Int32", "name")]
    [TestCase("id", " ", "typeName")]
    public void Create_BlankNameOrType_IdentifiesArgument(string name, string typeName, string parameter)
    {
        var exception = Assert.Throws<ArgumentException>(() => ClickHouseTcpColumn.Create(name, typeName, new[] { 1 }));
        Assert.That(exception.ParamName, Is.EqualTo(parameter));
    }

    [Test]
    public void Constructor_MissingTableNameOrColumns_RejectsInput()
    {
        using IColumn<int> id = ClickHouseTcpColumn.Create("id", "Int32", new[] { 1 });
        Assert.Multiple(() =>
        {
            Assert.Throws<ArgumentNullException>(() => new ClickHouseTcpExternalTable(null, [id]));
            Assert.Throws<ArgumentException>(() => new ClickHouseTcpExternalTable(" ", [id]));
            Assert.Throws<ArgumentNullException>(() => new ClickHouseTcpExternalTable(UniqueTableName(), null));
        });
    }

    [TestCaseSource(nameof(InvalidColumns))]
    public void Constructor_InvalidColumns_IdentifiesTableAndProblem(IColumn[] columns, string problem)
    {
        string name = UniqueTableName();
        var exception = Assert.Throws<ArgumentException>(() => new ClickHouseTcpExternalTable(name, columns));
        Assert.That(exception.Message, Does.Contain(name).And.Contain(problem));
    }

    [Test]
    public void Constructor_UnpairedSurrogateInSchema_RejectsNamesThatWouldChangeOnTheWire()
    {
        string name = UniqueTableName() + "🐦";
        using IColumn<int> id = ClickHouseTcpColumn.Create("id", "Int32", new[] { 1 });
        using IColumn<int> invalidName = ClickHouseTcpColumn.Create("id\uDC00", "Int32", new[] { 1 });
        using IColumn<int> invalidType = ClickHouseTcpColumn.Create("id", "Enum8('a\uD800' = 1)", new[] { 1 });

        Assert.Multiple(() =>
        {
            Assert.That(new ClickHouseTcpExternalTable(name, [id]).Name, Is.EqualTo(name));
            Assert.Throws<ArgumentException>(() => new ClickHouseTcpExternalTable(name + "\uD800", [id]));
            Assert.Throws<ArgumentException>(() => new ClickHouseTcpExternalTable(name, [invalidName]));
            Assert.Throws<ArgumentException>(() => new ClickHouseTcpExternalTable(name, [invalidType]));
        });
    }

    private static IEnumerable<TestCaseData> InvalidColumns()
    {
        IColumn<int> id = ClickHouseTcpColumn.Create("id", "Int32", new[] { 1 });
        yield return new TestCaseData(Array.Empty<IColumn>(), "at least one column");
        yield return new TestCaseData(new IColumn[] { null }, "index 0");
        yield return new TestCaseData(new IColumn[] { ClickHouseTcpColumn.Create("", new[] { 1 }) }, "index 0");
        yield return new TestCaseData(new IColumn[] { ClickHouseTcpColumn.Create("id", new[] { 1 }) }, "ClickHouse type");
        yield return new TestCaseData(new IColumn[] { id, id }, "duplicate column");
        yield return new TestCaseData(new IColumn[] { id, ClickHouseTcpColumn.Create("score", "Int32", Array.Empty<int>()) }, "same number of rows");
    }

    private static string UniqueTableName() => $"tcp_external_{Guid.NewGuid():N}";
}
