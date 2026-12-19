using NUnit.Framework;

namespace ClickHouse.Driver.Tests;

public class ServerExceptionParsingTests
{
    [TestCase("Code: 60", 60)]
    [TestCase("error code: 1015", 1015)]
    [TestCase("5", 5)]
    [TestCase("Code: 60\n", 60)]
    [TestCase("Code: 60. DB::Exception: Table default.t1 does not exist", 60)]
    [TestCase("no digits here", -1)]
    [TestCase("", -1)]
    public void FromServerResponse_ParsesFirstNumber(string text, int expected)
    {
        var ex = ClickHouseServerException.FromServerResponse(text, null);
        Assert.That(ex.ErrorCode, Is.EqualTo(expected));
    }
}