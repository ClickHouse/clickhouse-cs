using ClickHouse.Driver.Utility;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Utility;

public class StringExtensionsTests
{
    [TestCase("table", ExpectedResult = "`table`")]
    [TestCase("my-table", ExpectedResult = "`my-table`")]
    [TestCase("db.table", ExpectedResult = "`db`.`table`")]
    [TestCase("db.my-table", ExpectedResult = "`db`.`my-table`")]
    [TestCase("my-db.my-table", ExpectedResult = "`my-db`.`my-table`")]
    [TestCase("`my-table`", ExpectedResult = "`my-table`")]
    [TestCase("`db`.`table`", ExpectedResult = "`db`.`table`")]
    [TestCase("db.`my-table`", ExpectedResult = "`db`.`my-table`")]
    [TestCase("`my.table`", ExpectedResult = "`my.table`")]
    [TestCase("`db`.`my.table`", ExpectedResult = "`db`.`my.table`")]
    [TestCase("db.back`tick", ExpectedResult = "`db`.`back\\`tick`")]
    [TestCase("`back\\`tick`.table", ExpectedResult = "`back\\`tick`.`table`")]
    [TestCase("\"my-table\"", ExpectedResult = "\"my-table\"")]
    [TestCase("db.\"my.table\"", ExpectedResult = "`db`.\"my.table\"")]
    [TestCase("db.back\\slash", ExpectedResult = "`db`.`back\\\\slash`")]
    [TestCase("db.\"quote-and-backslash\\", ExpectedResult = "`db`.`\"quote-and-backslash\\\\`")]
    [TestCase("`my``.table`", ExpectedResult = "`my``.table`")]
    [TestCase("\"my\"\".table\"", ExpectedResult = "\"my\"\".table\"")]
    [TestCase("`db` . `table`", ExpectedResult = "`db`.`table`")]
    [TestCase("db . user events", ExpectedResult = "`db`.`user events`")]
    [TestCase(".table", ExpectedResult = ".`table`")]
    [TestCase("FUNCTION remote('127.0.0.1', db, table)", ExpectedResult = "FUNCTION remote('127.0.0.1', db, table)")]
    [TestCase(" table function s3 ('https://bucket/a.tsv')", ExpectedResult = " table function s3 ('https://bucket/a.tsv')")]
    [TestCase("function_table.t", ExpectedResult = "`function_table`.`t`")]
    [TestCase("", ExpectedResult = "")]
    [TestCase(null, ExpectedResult = null)]
    public string EncloseQualifiedName_Name_ShouldEncloseEveryPartOnce(string name) =>
        name.EncloseQualifiedName();

    /// <summary>
    /// The three insert paths enclose independently, and the schema cache key is built from the same
    /// name, so enclosing an enclosed name must not add another layer of quoting.
    /// </summary>
    [TestCase("table")]
    [TestCase("my-table")]
    [TestCase("db.my-table")]
    [TestCase("`db`.`my.table`")]
    [TestCase("\"my-table\"")]
    [TestCase("db.back\\slash")]
    [TestCase("`my``.table`")]
    public void EncloseQualifiedName_AlreadyEnclosedName_ShouldBeIdempotent(string name)
    {
        var enclosed = name.EncloseQualifiedName();

        Assert.That(enclosed.EncloseQualifiedName(), Is.EqualTo(enclosed));
    }

    [TestCase("value", ExpectedResult = "`value`")]
    [TestCase("value-column", ExpectedResult = "`value-column`")]
    [TestCase("n.a", ExpectedResult = "`n`.`a`")]
    [TestCase("`n`.a", ExpectedResult = "`n`.`a`")]
    [TestCase("`n.a`", ExpectedResult = "`n.a`")]
    [TestCase("FUNCTION f(x)", ExpectedResult = "`FUNCTION f(x)`")]
    [TestCase("back\\slash", ExpectedResult = "`back\\\\slash`")]
    [TestCase("back`tick", ExpectedResult = "`back\\`tick`")]
    [TestCase(" value ", ExpectedResult = "`value`")]
    [TestCase("`value-column`", ExpectedResult = "`value-column`")]
    [TestCase("\"value-column\"", ExpectedResult = "\"value-column\"")]
    [TestCase("`n`.`a`", ExpectedResult = "`n`.`a`")]
    [TestCase("", ExpectedResult = "")]
    public string EncloseInsertColumnName_Name_ShouldEncloseOnce(string name) =>
        name.EncloseInsertColumnName();
}
