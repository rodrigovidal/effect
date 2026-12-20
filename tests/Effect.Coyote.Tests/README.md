# Effect.Coyote.Tests

Concurrency tests run under [Coyote](https://github.com/microsoft/coyote), which takes over task
scheduling and explores a different interleaving on every iteration. Each test runs 1,000
interleavings (`COYOTE_ITERATIONS`). `ContractTests.fs` also runs the contract suite's random
programs under Coyote (`COYOTE_CONTRACT_CASES`, `COYOTE_CONTRACT_ITERATIONS`, `COYOTE_CONTRACT_SEED`).

```bash
dotnet test tests/Effect.Coyote.Tests
```

The project isn't in `Effect.sln`: CI runs it in a job of its own, in Debug. In Release, Coyote's
rewriter produces invalid IL for F# `task { }` code that the compiler inlined into a closure
(`InvalidProgramException` in `ContractTests.fs`), a Coyote issue not reported yet.

## The Coyote build it uses

Coyote 1.8.0 crashes or reports false deadlocks on this library. The fixes are proposed upstream
but not released yet:

| Issue | PR | What |
|---|---|---|
| microsoft/coyote#549 | #551 | F# `task { }` state machines crash the test run |
| microsoft/coyote#550 | #552 | A continuation pending when an iteration ends crashes the test run |
| microsoft/coyote#553 | #555 | Bounded channels with a concurrent writer reported as deadlocked |
| microsoft/coyote#554 | #556 | `ValueTask.AsTask()` on a channel wait reported as deadlocked |
| microsoft/coyote#557 | #558 | `Task.Delay` ignores its cancellation token |

Until they are, this project uses packages built from the branch `local/both-fixes` of
github.com/rodrigovidal/coyote (the five fixes merged on 1.8.0), versioned `1.8.0-effect.N`:
`coyote-packages/` holds them, and `nuget.config` (this project only) adds that folder as the
source of `Microsoft.Coyote.*`. The build restores the matching `coyote` tool from
`.config/dotnet-tools.json` and rewrites the assemblies after every build.

To rebuild the packages (from a Coyote checkout, with the .NET 10 SDK), bump N everywhere, since
NuGet caches a version once it has seen it:

```bash
for p in Source/Core/Core.csproj Source/Actors/Actors.csproj Source/Test/Test.csproj Tools/CLI/Coyote.CLI.csproj; do
  dotnet pack $p -c Release -p:TargetFrameworks=net10.0 -p:TargetFramework=net10.0 -p:VersionSuffix=effect.N
done
cp bin/nuget/*.nupkg <effect>/tests/Effect.Coyote.Tests/coyote-packages/
```

then set `CoyoteVersion` in the project file and the version in `.config/dotnet-tools.json`.
`-p:CoyoteBin=<checkout>/bin/net10.0` builds against a Coyote checkout instead of the packages.

Once a Coyote release includes the fixes: delete `coyote-packages/` and `nuget.config`, and set
both versions to that release.
