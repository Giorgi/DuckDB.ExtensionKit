# AGENTS.md

DuckDB.ExtensionKit builds native DuckDB extensions in C# with Native AOT. An extension is a standalone native binary
that does not need the .NET runtime. `README.md` is the user documentation; this file is for working on the repository.

## Read this first

- **Much of the code is not in this repository.** The vector readers and writers, the type mapping, the native value types
  and the registration of scalar and table functions are compiled from DuckDB.NET, the `external/DuckDB.NET` submodule.
  `DuckDB.ExtensionKit.csproj` lists the linked files. Fix a bug in them in DuckDB.NET, not here, then move the submodule.
- **Every extension is compiled with Native AOT and trimmed.** Code that works with the JIT can fail in an extension, so
  a passing build proves little. Publish the extension and run the tests against it.
- **Publish before you test.** The tests load the published `.duckdb_extension` file, not the project's build output.

## Projects

| Project | Purpose |
|---|---|
| `DuckDB.ExtensionKit` | The library, and the NuGet package: C API bindings, function registration, `build/` props and targets |
| `DuckDB.ExtensionKit.Generators` | Source generator for the native entry point. Ships inside the DuckDB.ExtensionKit package |
| `DuckDB.JWT` | Example extension with JWT functions |
| `DuckDB.JWT.Tests` | Tests of the JWT extension |
| `DuckDB.ExtensionKit.TestExtension` | Extension with a function for every supported type and kind of registration |
| `DuckDB.ExtensionKit.Tests` | Tests of ExtensionKit itself, through the test extension |

## Commands

Replace `win-x64` with your platform: `win-arm64`, `linux-x64`, `linux-arm64`, `osx-x64` or `osx-arm64`.

```bash
git submodule update --init --recursive

# The JWT extension and its tests
dotnet publish DuckDB.JWT/DuckDB.JWT.csproj -c Release -r win-x64
dotnet build DuckDB.JWT.Tests/DuckDB.JWT.Tests.csproj -c Debug
dotnet test --project DuckDB.JWT.Tests/DuckDB.JWT.Tests.csproj --no-build

# The test extension and the ExtensionKit tests
dotnet publish DuckDB.ExtensionKit.TestExtension/DuckDB.ExtensionKit.TestExtension.csproj -c Release -r win-x64
dotnet build DuckDB.ExtensionKit.Tests/DuckDB.ExtensionKit.Tests.csproj -c Debug
dotnet test --project DuckDB.ExtensionKit.Tests/DuckDB.ExtensionKit.Tests.csproj --no-build

# The same for .NET 11: pass the property to both publish and build
dotnet publish DuckDB.JWT/DuckDB.JWT.csproj -c Release -r win-x64 -p:JwtFramework=net11.0
dotnet build DuckDB.JWT.Tests/DuckDB.JWT.Tests.csproj -c Debug -p:JwtFramework=net11.0
dotnet publish DuckDB.ExtensionKit.TestExtension/DuckDB.ExtensionKit.TestExtension.csproj -c Release -r win-x64 -p:TestExtensionFramework=net11.0
dotnet build DuckDB.ExtensionKit.Tests/DuckDB.ExtensionKit.Tests.csproj -c Debug -p:TestExtensionFramework=net11.0

# One test: /assembly/namespace/class/test
dotnet test --project DuckDB.JWT.Tests/DuckDB.JWT.Tests.csproj --no-build --treenode-filter "/*/*/*/IsJwt_InvalidToken_ReturnsFalse"

# The NuGet package
dotnet pack DuckDB.ExtensionKit/DuckDB.ExtensionKit.csproj -c Release
```

Run both test projects for any change to ExtensionKit, the generator or the submodule. CI
(`.github/workflows/test.yml`) does so on Windows, Linux and macOS, for .NET 10 and .NET 11. The two have different Native AOT
compilers, so an extension can work with one and fail with the other.

## How an extension is built and loaded

1. The generator finds the class marked `[DuckDBExtension]` and emits the entry point `{ExtensionName}_init_c_api`.
2. `dotnet publish` compiles a native library. `DuckDB.ExtensionKit.targets` then copies it to
   `{ExtensionName}.duckdb_extension` and appends the metadata that DuckDB checks when it loads the file.
3. DuckDB calls the entry point, which receives the C API as a table of function pointers (`DuckDBExtApiV1`) and calls the
   extension's `RegisterFunctions(DuckDBConnection)`.

ExtensionKit cannot use P/Invoke, because DuckDB loads the extension and not the other way round. All native calls go
through `NativeMethods`, which uses that table.

The properties an extension project can set (`ExtensionName`, `ExtensionVersion`, `DuckDBVersion`, `AbiType`,
`UseUnstableApi`) are described in `README.md`. Their defaults and checks are in `DuckDB.ExtensionKit/build/`. The two
extensions in this repository import those files by path, so CI builds them the way package users do. Both set their own
`ExtensionName`, so test a change to the defaults with a project that uses the package.

## Registering functions

All of these are extension methods on `DuckDBConnection`, and only forward to the shared code:

| Kind | High level | Low level |
|---|---|---|
| Scalar | `RegisterScalarFunction<T, TResult>(name, func)`: called once per row | A callback that gets the readers, the writer and the row count, and loops over the rows |
| Table | `RegisterTableFunction(name, dataFunc, projection)`: the columns come from the projection expression | A callback that returns a `TableFunction`, and a mapper that writes each row |

- Give lambda parameters a type: `(string jwt) => ...`. Overload resolution fails or is ambiguous without it.
- Named parameters of a table function use `[Named]`, or `[Named("sql_name")]`. They must be nullable, as SQL can omit them.
- A scalar function without a nullable parameter is not called for a row with a NULL argument; the result is NULL.

## Working with the shared code

- Read `external/DuckDB.NET/DuckDB.NET.Data/Functions/AGENTS.md` before changing registration. It lists the rules that keep
  that code usable here, such as calling only functions of C API v1.2.0.
- `NativeMethods/` and `Native/` implement here what DuckDB.NET does with P/Invoke. A method that shared code calls needs the
  same signature as in DuckDB.NET.Bindings.
- `TableFunction`, `ColumnInfo`, `CardinalityHint`, `ProjectedColumn`, `ScalarFunctionOptions`, `NamedAttribute` and `UdfErrors`
  exist in both projects. A new member that shared code uses must be added here too.
- A new public registration overload in DuckDB.NET needs a one-line counterpart here. Nothing fails if it is missing.
- Dependabot moves the submodule to DuckDB.NET's `develop` branch; its pull request runs the AOT tests.

## Native AOT

- The static constructors of `ScalarFunctionHighLevelExtensions` and `TableFunctionHighLevelExtensions` look like dead code.
  **Do not remove them.** They make the compiler generate native code for `GetValue<T>` and `WriteValue<T>` of each value
  type, which the shared code reaches only through reflection. Without it an extension still builds and loads, and fails when
  the function is called.
- The table function one uses expression trees on purpose. Ordinary calls were enough for .NET 10, but not for .NET 11.
- A new supported value type belongs in those lists, and in `TestExtension.cs` with a test.

## Style and tests

- Four-space indentation and braces on new lines. Keep `Nullable` and `ImplicitUsings` on.
- SQL function names are lower case with underscores: `extract_claim_from_jwt`.
- Tests use TUnit: `[Test]`, `async Task`, `await Assert.That(...)`. Name them `Feature_Scenario_ExpectedResult`.
- Test classes share their fixture: `[ClassDataSource<DuckDBExtensionFixture>(Shared = SharedType.PerAssembly)]`, or
  `ExtensionFixture` in `DuckDB.ExtensionKit.Tests`.
- Start a bug fix with a test that fails. Cover NULL and invalid input as well as the normal case.

## Commits and pull requests

- Short, imperative commit subjects (`Add ...`, `Fix ...`), one logical change per commit.
- In a pull request, give the purpose, the platforms tested, and any change to `DuckDBVersion` or `AbiType`.
- Do not commit built binaries or secrets. The tests load unsigned extensions (`allow_unsigned_extensions=true`); keep that
  setting to development and tests.
