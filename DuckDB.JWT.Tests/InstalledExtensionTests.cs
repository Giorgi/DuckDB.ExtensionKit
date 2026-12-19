using DuckDB.NET.Data;

namespace DuckDB.JWT.Tests;

[ClassDataSource<DuckDBExtensionFixture>(Shared = SharedType.PerAssembly)]
public class InstalledExtensionTests(DuckDBExtensionFixture fixture) : IDisposable
{
    private readonly DuckDBConnection connection = fixture.CreateConnection();

    // The loaded extension is the one that was published for this run, and not one that an earlier run installed,
    // such as the build for another framework.
    [Test]
    public async Task LoadedExtensionIsThePublishedOne()
    {
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT install_path FROM duckdb_extensions() WHERE extension_name = 'jwt' AND loaded";

        var installed = await File.ReadAllBytesAsync((string)command.ExecuteScalar()!);
        var published = await File.ReadAllBytesAsync(Path.Combine(AppContext.BaseDirectory, "extensions", "jwt.duckdb_extension"));

        await Assert.That(installed.AsSpan().SequenceEqual(published)).IsTrue();
    }

    public void Dispose() => connection.Dispose();
}
