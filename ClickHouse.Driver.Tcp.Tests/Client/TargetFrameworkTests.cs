using System;
using System.Reflection;
using System.Runtime.Versioning;
using ClickHouse.Driver.Compression;

namespace ClickHouse.Driver.Tcp.Tests.Client;

// The test project and the driver projects list their target frameworks separately. When a driver project
// does not list a framework of the test project, NuGet gives the tests of that framework the nearest lower
// build of the driver, so they pass while the package has no build for that framework.
[TestFixture]
public class TargetFrameworkTests
{
    [TestCase(typeof(ClickHouseTcpClient), "ClickHouse.Driver.Tcp")]
    [TestCase(typeof(Lz4Compressor), "ClickHouse.Driver.Common")]
    public void DriverAssembly_LoadedByTheTests_IsBuiltForTheTestFramework(Type driverType, string assemblyName)
    {
        var assembly = driverType.Assembly;

        Assert.That(assembly.GetName().Name, Is.EqualTo(assemblyName));
        var testFramework = FrameworkOf(typeof(TargetFrameworkTests).Assembly);
        Assert.That(testFramework, Is.Not.Null);
        Assert.That(FrameworkOf(assembly), Is.EqualTo(testFramework));
    }

    private static string FrameworkOf(Assembly assembly) =>
        assembly.GetCustomAttribute<TargetFrameworkAttribute>()?.FrameworkName;
}
