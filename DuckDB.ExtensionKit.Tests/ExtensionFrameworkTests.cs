using System.Reflection;

namespace DuckDB.ExtensionKit.Tests;

[ClassDataSource<ExtensionFixture>(Shared = SharedType.PerAssembly)]
public class ExtensionFrameworkTests(ExtensionFixture fixture) : ExtensionTestBase(fixture)
{
    // The loaded extension is the one built for the framework that this project was built to test
    // (-p:TestExtensionFramework), and not one that an earlier run installed.
    [Test]
    public async Task LoadedExtensionIsBuiltForTheTestedFramework()
    {
        var expected = typeof(ExtensionFrameworkTests).Assembly.GetCustomAttributes<AssemblyMetadataAttribute>()
            .Single(a => a.Key == "TestExtensionFramework").Value;

        var version = Version.Parse((string)Scalar("SELECT dotnet_version()")!);

        await Assert.That($"net{version.Major}.{version.Minor}").IsEqualTo(expected);
    }
}
