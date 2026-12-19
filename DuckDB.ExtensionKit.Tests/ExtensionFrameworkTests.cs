using System.Reflection;

namespace DuckDB.ExtensionKit.Tests;

[ClassDataSource<ExtensionFixture>(Shared = SharedType.PerAssembly)]
public class ExtensionFrameworkTests(ExtensionFixture fixture) : ExtensionTestBase(fixture)
{
    // The loaded extension is the one built for the framework under test, and not one that an earlier run installed.
    // CI names the framework in EXPECTED_EXTENSION_FRAMEWORK, so that a step that builds this project without
    // -p:TestExtensionFramework fails; elsewhere it is the one that this project was built with.
    [Test]
    public async Task LoadedExtensionIsBuiltForTheTestedFramework()
    {
        var expected = Environment.GetEnvironmentVariable("EXPECTED_EXTENSION_FRAMEWORK") ?? typeof(ExtensionFrameworkTests).Assembly.GetCustomAttributes<AssemblyMetadataAttribute>()
            .Single(a => a.Key == "TestExtensionFramework").Value;

        var version = Version.Parse((string)Scalar("SELECT dotnet_version()")!);

        await Assert.That($"net{version.Major}.{version.Minor}").IsEqualTo(expected);
    }
}
