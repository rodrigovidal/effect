# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build & Test Commands

```bash
dotnet build                    # Build all projects
dotnet test                     # Run all tests across 5 test projects plus the examples/testing tests (under a minute)
dotnet test --filter "FullyQualifiedName~CoreTests"  # Run a single test file
dotnet pack --configuration Release --output ./nupkgs  # Create the NuGet package
```

Benchmarks (always Release, otherwise BenchmarkDotNet measures a Debug build):
```bash
dotnet run -c Release --project benchmarks/Effect.Benchmarks
```

Run examples:
```bash
dotnet run --project examples/url-shortener
dotnet run --project examples/todo-api
dotnet run --project examples/feed-aggregator
dotnet run --project examples/sensor-pipeline   # console tour of debounce, groupedWithin, flatMapPar, retry/repeat
dotnet run --project examples/job-queue        # supervised worker pool, Semaphore, Deferred, graceful shutdown
dotnet run --project examples/event-bus        # Hub, scoped subscriptions, Stream.partition/broadcast
dotnet run --project examples/link-checker     # Layers + Platform CLI, runs offline (--live for real HTTP)
dotnet test examples/testing/tests             # testing Effect code with fakes and TestClock
```

Coverage:
```bash
dotnet test --collect:"XPlat Code Coverage" --results-directory ./coverage
reportgenerator -reports:"coverage/**/coverage.cobertura.xml" -targetdir:coverage/report -reporttypes:TextSummary
```

## Architecture

One NuGet package, `Effect` (`src/Effect`), with no dependencies beyond FSharp.Core. Its sources are in folders by area:

```
src/Effect/              core type + CE + combinators + schedules + scopes + clock
src/Effect/Concurrency/  fibers/ref/deferred/semaphore/queue/hub/stream/testclock
src/Effect/DI/           composable dependency injection layers
src/Effect/Platform/     http/filesystem/console with typed errors (namespace Eff.Platform)
```

Until 0.2.0 these were four packages (Effect, Effect.Concurrency, Effect.DI, Effect.Platform); they were merged because none had dependencies of its own and the struct `Effect` already forced them to be released in lockstep. Split an area out again only if it gains an external dependency.

Everything is in the `Eff` namespace, except Platform in `Eff.Platform`. The core type is:

```fsharp
type Effect<'R, 'E, 'A> = Effect of ('R -> CancellationToken -> Task<Result<'A, 'E>>)
```

- `'R` = environment (interface-based DI)
- `'E` = typed error (discriminated union per domain)
- `'A` = success value

## Key Design Decisions

- **Task-based, not Async**: All async uses `Task<_>` for .NET interop.
- **CancellationToken flows everywhere**: Threaded through the Effect type, used by sleep/queue/deferred/fibers.
- **Three error channels**: expected failures are typed values (`Error 'E` in the `Result`); unexpected exceptions are defects and propagate as a faulted `Task`; cancellation and fiber interruption propagate as `OperationCanceledException`. `Effect.tryCatch` / `Effect.tryCatchTask` turn exceptions into typed errors. Don't catch exceptions into `'E` silently inside combinators. `try ... with` in `effect { }` does not catch cancellation of the effect's own token.
- **Stack-safe, allocation-light runtime** (`Runtime` module in Core.fs): every combinator runs inner effects through `Runtime.invoke`, which turns synchronous throws into faulted tasks and hops to a fresh thread-pool stack when `RuntimeHelpers.TryEnsureSufficientExecutionStack()` fails. `Runtime.bindTask` continues already-completed tasks without a `task { }` state machine. New combinators should use both instead of `task { match! f r ct ... }`.
- **`Effect` is a struct single-case union**, so wrapping a function costs no extra allocation (about 20% faster on bind chains, Ref and Queue). Code compiled against one version of the struct doesn't load against another, which is one reason the library is a single package.
- **Queue wraps Channel<T>**: `System.Threading.Channels` under the hood for performance.
- **Push-based Stream**: `Stream<'R,'E,'A>` uses an emit callback for natural backpressure. `emit` returns `Task<bool>` ("want more?"): early termination (`take`, `takeWhile`, `runHead`, an error in `mapEffect`) returns `false` instead of cancelling. The token means only real cancellation, and producers end with `OperationCanceledException`, never a partial `Ok`. Synchronous producer loops yield every 1024 items so an infinite stream can't block its caller.
- **Time goes through `Clock`** (Core.fs): `Effect.sleep`, schedule delays, `timeout` and `Stream.throttle` wait on `Clock.current()`, an `AsyncLocal` set by `Clock.withClock` (so it flows to forked fibers). Never call `Task.Delay` directly in a combinator; `TestClock` implements `IClock`.
- **`Effect.run` drops the caller's SynchronizationContext and TaskScheduler** while it starts the effect (under a custom scheduler it starts it on the thread pool), so the library's continuations run on the thread pool (as with `ConfigureAwait(false)`); awaiting the returned task still resumes the caller on its context. `Layer.build*` go through `Effect.run` for the same reason.
- **Concurrent stream operators never drop a defect**: when the consumer dies or a member fails with a defect, defects of the streams or items cancelled because of it (a cleanup that died) are reported with it in an `AggregateException` (`StreamRuntime.rethrowAll`).
- **Linked token sources go through `LinkedSource`** (Fiber.fs), not `CancellationTokenSource.CreateLinkedTokenSource`: disposing a linked source unlinks it from its parent, which would orphan the fibers forked on its token, so `LinkedSource` is only unlinked once its owner has ended and the sources of those fibers have been unlinked in turn (their whole subtree is over). `Fiber`'s `Dispose` does nothing for the same reason.
- **Opaque concurrent types**: `Ref`, `Deferred`, `Queue` are classes with private state to prevent bypassing thread-safety.

## File Compile Order (F# requires explicit ordering)

Core.fs -> Builder.fs -> Scope.fs -> Schedule.fs -> Concurrency/Fiber.fs -> Ref.fs -> Deferred.fs -> Semaphore.fs -> Queue.fs -> Hub.fs -> Stream.fs -> TestClock.fs -> DI/Layer.fs -> Platform/PlatformError.fs -> HttpClient.fs -> FileSystem.fs -> Console.fs

## Module Naming Conventions

- Effect module functions: `Effect.succeed`, `Effect.map`, `Effect.run`
- Schedule runner: `EffectSchedule.retry`, `EffectSchedule.repeat` (separate module to avoid F# partial module conflict)
- Concurrency: `EffectConcurrency.fork`, `EffectConcurrency.zipPar`, `EffectConcurrency.raceAll` (first success), `EffectConcurrency.raceFirst` (first result)
- Fiber operations: `Fiber.join`, `Fiber.interrupt`, `Fiber.await`
- Forked fibers are children: `fork`/`forkEffect` link the fiber's token to the parent's, so cancelling the parent interrupts them. `forkDaemon` is the detached variant.
- Data structures: `Ref.make`, `Queue.bounded`, `Deferred.await`, `Semaphore.withPermit`, `Hub.subscribe`, `Stream.fromList`
- Resources: `Effect.scoped (fun scope -> ...)` with `Scope.acquireRelease`. The `Scope` type is in Core.fs (so `Effect.scoped` can use `ensuring`), its operations in Scope.fs.
- Platform: `Http.fromHttpClient`, `FileSystem.live`, `Console.testConsole`
- Platform service interfaces (`IHttpClient`, `IFileSystem`, `IConsole`) have methods generic in `'R`, so they bind inside an `effect { }` with any environment. Cancellation of the caller's token always propagates; only a real `HttpClient` timeout becomes `HttpError.Timeout`.

## CI/CD

- **ci.yml**: Builds, tests, generates coverage, packs on push/PR to main
- **publish.yml**: Triggered by `v*` tags (or run by hand with a tag, to retry a failed publish). Packs with the tag version, pushes to NuGet with trusted publishing (OIDC through `NuGet/login`, in the `release` environment, whose `NUGET_USER` secret is the nuget.org profile name; no API key), and creates a GitHub release.

Tag to publish: `git tag v0.2.0 && git push origin v0.2.0`

## Target Framework

All projects target **net10.0**. Examples use [Firefly.Server](https://www.nuget.org/packages/Firefly.Server) (Fire) which requires .NET 10.

## Testing Patterns

Tests use xUnit with `task { }` CE. All test modules are in `Eff.Tests.*` namespace:

```fsharp
[<Fact>]
let ``description of behavior`` () =
    task {
        let! result = Effect.succeed 42 |> Effect.run ()
        Assert.Equal(Ok 42, result)
    }
```

`tests/Effect.Contract.Tests` checks the combinators against a model of their documented semantics instead of hand-picked cases. Probes (`Probes.fs`) succeed, fail, die or hang, synchronously, after a yield, after a delay or ignoring cancellation, and track how many are still running. `Programs.fs` compiles a `Prog` tree to an effect plus the set of outcomes it may end with, both normally and when cancelled before it starts. `Guarded` nodes share one semaphore per program, so waiters contend and get cancelled; `ForkInterrupt` and `Forked` fork fibers, and after a run with `Forked` nodes its token is cancelled and every forked fiber, however deep, must stop. The tests run an exhaustive matrix of every combinator over every pair of probes, random nested programs (FsCheck, `CONTRACT_MAX_TEST` sets the count, default 200), and random layer graphs (each resource released once, in reverse order). A violation is either a library bug or a wrong model: decide which from the docs before changing either. When a combinator's semantics change, update its model in `Programs.fs`.

Streams have no exact model (zip pairs and merge interleavings would make one unwieldy): `StreamPrograms.fs` builds random nested streams (buffer, zip, merge, mapEffectPar, flatMapPar, groupedWithin, debounce, retry, repeat, broadcast, partition, catchAll, ensuring, take, concat) with consumers that read everything, stop after k items or die on item k, and checks invariants instead: no defect is hidden (every probe that died, and a dying consumer, is in the final defect), nothing is still running after the run, a finalizer runs once if its stream started anything, the consumer is never called after it stopped or died, the run ends (on its own when a failure should stop a stream that hangs, or once the consumer stopped or died), a typed error comes from a probe that failed, a stream whose order is fixed (sources, buffer, take, concat, ensuring, zipped broadcast branches) delivers exactly the items its model predicts, and merged broadcast or partition branches deliver its items in some order. When adding a stream operator, add it to `SProg` and to the matrix in `StreamContractTests.fs`.

`tests/Effect.Coyote.Tests` (not in Effect.sln; a CI job of its own) runs concurrency tests and the contract suite's random programs under Coyote, which explores the thread interleavings. It uses a patched Coyote from `coyote-packages/` until Microsoft releases the fixes; see its README.md.

`tests/Effect.Tests/TypeInferenceTests.fs` holds unannotated `effect { }` shapes: if a builder change breaks inference, the build fails there.

Interfaces are mocked inline with F# object expressions. Platform services have built-in test doubles (`Console.testConsole()`, `Http.fromHttpClient` with mock handler).
