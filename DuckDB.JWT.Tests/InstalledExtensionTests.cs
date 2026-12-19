using DuckDB.NET.Data;
using System.Reflection;
using System.Runtime.InteropServices;

namespace DuckDB.JWT.Tests;

[ClassDataSource<DuckDBExtensionFixture>(Shared = SharedType.PerAssembly)]
public class InstalledExtensionTests(DuckDBExtensionFixture fixture) : IDisposable
{
    private readonly DuckDBConnection connection = fixture.CreateConnection();

    // The loaded extension is the one published for the framework under test, and not one that an earlier run
    // installed or the build for another framework. CI names the framework in EXPECTED_EXTENSION_FRAMEWORK, so that a
    // step that builds this project without -p:JwtFramework fails; elsewhere it is the one this project was built with.
    [Test]
    public async Task LoadedExtensionIsThePublishedOne()
    {
        var framework = Environment.GetEnvironmentVariable("EXPECTED_EXTENSION_FRAMEWORK") ?? Metadata("JwtFramework");
        var publishedPath = Path.Combine(Metadata("JwtReleaseDirectory"), framework, RuntimeId(), "publish", "jwt.duckdb_extension");

        using var command = connection.CreateCommand();
        command.CommandText = "SELECT install_path FROM duckdb_extensions() WHERE extension_name = 'jwt' AND loaded";

        var installed = await File.ReadAllBytesAsync((string)command.ExecuteScalar()!);
        var published = await File.ReadAllBytesAsync(publishedPath);

        await Assert.That(installed.AsSpan().SequenceEqual(published)).IsTrue().Because($"the loaded extension should be {publishedPath}");
    }

    private static string Metadata(string key) => typeof(InstalledExtensionTests).Assembly
        .GetCustomAttributes<AssemblyMetadataAttribute>().Single(a => a.Key == key).Value!;

    private static string RuntimeId()
    {
        var os = OperatingSystem.IsWindows() ? "win" : OperatingSystem.IsMacOS() ? "osx" : "linux";
        return $"{os}-{RuntimeInformation.ProcessArchitecture.ToString().ToLowerInvariant()}";
    }

    public void Dispose() => connection.Dispose();
}
