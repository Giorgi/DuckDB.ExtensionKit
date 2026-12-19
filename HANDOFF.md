# Handoff: NuGet packaging and the C API 1.5.6 question

Written 2026-12-19, at the end of the Claude Code session "Publishing to NuGet"
(https://claude.ai/code/session_01LUiK1qyYZbUuLdajEL339C).

**Status:** the NuGet packaging work is done and pushed. Moving to C API 1.5.6 is still being brainstormed: **do not change code
for it until the owner says so.**

## 1. Where things stand

| Item | State |
|---|---|
| Branch | `claude/sharp-clarke-pesmdy`, one commit `97f6d0e` ("Make DuckDB.ExtensionKit packable for NuGet") on top of `main` (`b626d82`) |
| Pull request | None yet |
| CI | Not run on the branch. `test.yml` runs only on pushes to `main` and PRs to `main` (or by hand), so Windows and macOS are untested |
| Published to nuget.org | No. The IDs `DuckDB.ExtensionKit` and `DuckDB.ExtensionKit.Generators` were free on 2026-12-18 |
| Publish workflow | Not added (it was offered: tag `v*` → `dotnet pack` → `dotnet nuget push` with a `NUGET_API_KEY` secret) |

### What commit 97f6d0e changed

- **`DuckDB.ExtensionKit.csproj`:** package metadata (`Version` 0.1.0, MIT, README, snupkg). The generator DLL is packed into
  `analyzers/dotnet/cs` from `..\DuckDB.ExtensionKit.Generators\bin\$(Configuration)\netstandard2.0\`, and the generator's
  `ProjectReference` has `PrivateAssets="all"`, so the package has no dependencies.
  - Before this, `dotnet pack` failed: the old `IncludeGeneratorFiles` target looked in
    `DuckDB.ExtensionKit/bin/Release/netstandard2.0`.
- **New `DuckDB.ExtensionKit/build/DuckDB.ExtensionKit.props` and `.targets`**, shipped in the package's `build/` folder:
  - **props:** `CompilerVisibleProperty` for `ExtensionName` and `DuckDBVersion`.
  - **targets, defaults:**
    - `ExtensionName`: the assembly name, in lower case;
    - `ExtensionVersion`: `v0.0.1`;
    - `DuckDBVersion`: `v1.2.0`;
    - `AbiType`: `C_STRUCT`.
  - **targets, `UseUnstableApi`:** sets `C_STRUCT_UNSTABLE`, suppresses `DUCKDBExtensionKit001`, and gives a build error if
    `DuckDBVersion` is missing.
  - **targets, `DuckDBPlatform`:** mapped from the RID.
  - **targets, after publish:** the `PackageDuckDBExtension` target uses an inline MSBuild task, `AppendDuckDBExtensionMetadata`,
    to write `<name>.duckdb_extension`.
- **The metadata task replaces `extension-ci-tools/scripts/append_extension_metadata.py`.** extension-ci-tools has no LICENSE
  file, so the script couldn't be shipped.
  - **Output:** the footer is byte-identical to the script's.
  - **Script versions:** the script is identical on the pinned commit (`00a4d1a`), `v2.0-cyanoptera` and `main`.
- **DuckDB.JWT and DuckDB.ExtensionKit.TestExtension** import those props/targets by path, so CI builds extensions the way
  package users will.
- **Removed:**
  - the `DuckDB.JWT/extension-ci-tools` submodule;
  - CI's "Install Python" step;
  - the extension-ci-tools mention in `dependabot.yml`.
- **`IsPackable=false`** on Generators, JWT and TestExtension.
- **README:**
  - install with `dotnet add package`, plus a table of the properties;
  - the `using` lines the example needs;
  - `UseUnstableApi` now also needs `DuckDBVersion`.
- **README example fix:** the first example didn't compile, because an untyped lambda such as
  `value => value?.Length ?? 0` is ambiguous between the `Func<T, TResult>` and `Func<T[], TResult>` (many arguments) overloads.
  It now types the parameter: `(string? value) => …`.

### How it was verified (Linux x64 only)

- **Repo tests:** `DuckDB.JWT.Tests` 61/61 and `DuckDB.ExtensionKit.Tests` 76/76 passed with extensions built by the new
  targets.
- **Pack check:** `dotnet pack` succeeded. The package holds `lib/net10.0`, the generator in `analyzers/dotnet/cs`, `build/` and
  `README.md`, and lists no dependencies.
- **Consumer test:** a fresh project outside the repo with only `<PackageReference Include="DuckDB.ExtensionKit" />` from a
  local feed.
  - The generator emitted `hello_init_c_api`.
  - Scalar, table-function and projection queries worked in DuckDB 2.0.1 (Python `duckdb` package).
- **`UseUnstableApi` without `DuckDBVersion`** gives the intended build error. With `v1.4.3` it loads in DuckDB 1.4.3 and is
  refused by 2.0.1.

The scratch consumer project, local feed and Python venvs were in the session's scratchpad. They are **not kept**, so rebuild
them with the commands in section 5.

## 2. Findings: C API versions (from DuckDB's `src/include/duckdb_extension.h`)

Headers were read from `raw.githubusercontent.com/duckdb/duckdb/<tag>/src/include/duckdb_extension.h`.

| DuckDB tag | Default extension API version | `#ifdef …UNSTABLE` guards |
|---|---|---|
| v1.2.0 | 1.2.0 | 3 (the struct has an unstable tail) |
| v1.4.3 / v1.4.4 | 1.2.0 | 14 |
| v1.5.0 | 1.2.0 | 21 |
| **v1.5.6** | **1.5.6** | 1 |
| v2.0.0 / v2.0.1 | 1.5.6 | 1 |

- **ExtensionKit's struct:** `DuckDBExtApiV1.cs` declares 408 entries in 1.2.0's order:
  - the 357 stable functions of 1.2.0;
  - then 51 unstable ones, each marked `[Experimental("DUCKDBExtensionKit001")]` (lines ~441–552).
- **ExtensionKit calls none of the 51 unstable functions.** That covers ExtensionKit, the generator and the linked DuckDB.NET
  code (`DataChunk/`, `Functions/`). `UseUnstableApi` only matters to an author who calls those struct fields directly.
- **In 2.0.1 all 51 are stable, and the slots line up with ExtensionKit's 408:**
  - 47 sit right after the 357 (slots 358–404, same order);
  - the 4 others, `duckdb_create_instance_cache`, `duckdb_get_or_create_from_cache`, `duckdb_destroy_instance_cache` and
    `duckdb_append_default_to_chunk`, open the `#if DUCKDB_API_VERSION_AT_LEAST(1, 5, 6)` block (v2.0.1 header lines
    552–730).
- **Two renames in the same slots:** `duckdb_create_varint` → `duckdb_create_bignum` and `duckdb_get_varint` →
  `duckdb_get_bignum`.
- **The 1.5.6 block has 144 stable functions** that ExtensionKit doesn't declare: COPY functions, config options, file system,
  catalog, error data, expressions, log storage, client-context accessors, table-function bind result columns, the instance cache,
  and more.
- **The one unstable guard left in 2.0.1** only changes the version string: an unstable extension reports one exact DuckDB build
  (a tag or commit hash) instead of a semantic API version.
- **Load tests** (`C_STRUCT`, built from the package):

  | Footer and requested API version | DuckDB 1.4.3 | DuckDB 2.0.1 |
  |---|---|---|
  | `v1.2.0` | loads | loads |
  | `v1.5.6` | refused: "built for DuckDB C API version 'v1.5.6', but we can only load extensions built for DuckDB C API 'v1.2.0' and lower" | loads and works |

## 3. Owner's direction so far (brainstorming, not decided)

- The owner said "DuckDB 1.2.0 is ancient for duckdb", which leans towards **C API 1.5.6 as the minimum and the default**.
- An earlier chat looked at the same question: functions that moved to stable, and whether the unstable API is needed at all.
  - It was not found among Claude Code sessions back to mid-August. It may have been a claude.ai chat.
  - It is **not** "DuckDB V2 C API migration": the owner said that is a different topic, DuckDB.NET's V2 API.

### Open questions for the owner

1. **Baseline:** 1.5.6 (the newest C API version; 2.0.x still reports 1.5.6), or keep 1.2.0?
2. **The unstable layer:** drop `UseUnstableApi`, the `[Experimental]` marks and the README's "Unstable API" section entirely?
   Keep `AbiType` as an escape hatch? If the first NuGet release already uses 1.5.6, nobody depends on the 1.2.0 behaviour.
3. **The 144 new functions:** add them to the struct now, or later? Which of them deserve high-level wrappers? COPY formats and
   config options look the most useful to extension authors.
4. **The shared code's "C API v1.2.0 only" rule:** the rule lives in `external/DuckDB.NET/DuckDB.NET.Data/Functions/AGENTS.md`
   and is quoted in the README. Relaxing it affects DuckDB.NET's `develop` branch too.
5. **Package version:** `0.1.0`, or start at a version that signals the 1.5.6 baseline?
6. **Order of work:** land the NuGet packaging (PR from this branch) first and do 1.5.6 separately, or fold 1.5.6 in before the
   first release?

## 4. If the owner says go: places that would change

- **`DuckDB.ExtensionKit.Generators/ExtensionEntryPointGenerator.cs:52`:** the fallback `"v1.2.0"`. This is the version the
  generated `Init` passes to `access->GetApi`.
- **`DuckDB.ExtensionKit/build/DuckDB.ExtensionKit.targets`:**
  - the `DuckDBVersion` default;
  - the `UseUnstableApi` block and the `_CheckDuckDBExtensionVersion` target.
- **`DuckDB.JWT/DuckDB.JWT.csproj` and `DuckDB.ExtensionKit.TestExtension/*.csproj`:** `DuckDBVersion` `v1.2.0`, and the
  `UseUnstableApi`/`v1.4.3`/`C_STRUCT_UNSTABLE` blocks.
- **`DuckDB.ExtensionKit/DuckDBExtApiV1.cs`:**
  - remove the 51 `[Experimental]` attributes and the "UNSTABLE" comments;
  - rename the varint fields to bignum; `DuckDBVarInt` is in `Native/NativeObjects.cs`;
  - optionally append the 144 functions of the 1.5.6 block, in header order after slot 408.
- **`DuckDB.ExtensionKit/DuckDBExtensionAttribute.cs:11`:** the doc comment mentions `"v1.2.0"`.
- **`DuckDB.ExtensionKit/NativeMethods/NativeMethods.Value.cs:57`:** a comment about C API v1.2.0.
- **Test projects:** `DuckDB.JWT.Tests` and `DuckDB.ExtensionKit.Tests` use `DuckDB.NET.Data.Full` **1.4.3**, which cannot load a
  1.5.6 extension. Bump them; nuget.org has 1.5.6, 1.5.6.1 and 2.0.1.
- **README:**
  - the properties table (`DuckDBVersion`, `AbiType`);
  - the "Unstable API" section;
  - the line quoting the v1.2.0 rule (~line 257).

## 5. How to rebuild the setup in a fresh cloud session

```bash
git submodule update --init --recursive
curl -sSL -o /tmp/dotnet-install.sh https://dot.net/v1/dotnet-install.sh
bash /tmp/dotnet-install.sh --channel 10.0 --install-dir $HOME/.dotnet
export PATH=$HOME/.dotnet:$PATH DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1

# Extensions and tests (Linux x64)
dotnet publish DuckDB.JWT/DuckDB.JWT.csproj -c Release -r linux-x64
dotnet publish DuckDB.ExtensionKit.TestExtension/DuckDB.ExtensionKit.TestExtension.csproj -c Release -r linux-x64
dotnet build DuckDB.JWT.Tests/DuckDB.JWT.Tests.csproj -c Debug && dotnet test --project DuckDB.JWT.Tests/DuckDB.JWT.Tests.csproj --no-build
dotnet build DuckDB.ExtensionKit.Tests/DuckDB.ExtensionKit.Tests.csproj -c Debug && dotnet test --project DuckDB.ExtensionKit.Tests/DuckDB.ExtensionKit.Tests.csproj --no-build

# Package into a local feed
dotnet pack DuckDB.ExtensionKit/DuckDB.ExtensionKit.csproj -c Release -o <feed-dir>
```

### Consumer test

1. **Project:** create a class library with:
   - `TargetFramework` `net10.0`;
   - `AllowUnsafeBlocks` and `PublishAot` set to true;
   - `ExtensionName` `hello`;
   - `<PackageReference Include="DuckDB.ExtensionKit" Version="0.1.0" />`.
2. **Package source:** add a `nuget.config` that lists the local feed and nuget.org.
3. **Package cache:** set `NUGET_PACKAGES` to a scratch folder, so a repacked 0.1.0 isn't served from the cache.
4. **Code:** add a `[DuckDBExtension] public static partial class` with `RegisterFunctions(DuckDBConnection)` and these `using`
   lines:
   - `DuckDB.ExtensionKit`
   - `DuckDB.ExtensionKit.Native`
   - `DuckDB.ExtensionKit.ScalarFunctions`
   - `DuckDB.ExtensionKit.TableFunctions`
5. **Publish:** run `dotnet publish -c Release -r linux-x64`.
6. **Load:** in a Python venv, `pip install duckdb` (or `duckdb==1.4.3`) and run:
   - `duckdb.connect(config={"allow_unsigned_extensions": "true"})`;
   - then `LOAD '<path>/hello.duckdb_extension'`.

## 6. Related context

- **"DuckDB Extension hosting" session** (Nov 24 and Dec 10): planned a curated, signed extension repository at duckdb.net, built
  on `duckdb/extension-repository-template` and hosted on Netlify.
- **How today's work affects that plan:**
  - The footer is unchanged, so signing (which writes into the last 256 zero bytes) should still work. Nothing was signed in this
    session, so this is untested.
  - That plan's open "version folder" issue remains: the template takes the folder from the footer's version field (`v1.2.0`, or
    `v1.5.6` after a change), but a 2.0.1 client requests `v2.0.1/`.
- **Owner preference:** don't invent facts. Say what is unverified, or look it up.
