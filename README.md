# Effect

[![NuGet](https://img.shields.io/nuget/v/Effect.Concurrency.svg)](https://www.nuget.org/packages/Effect.Concurrency)
[![CI](https://github.com/rodrigovidal/effect/actions/workflows/ci.yml/badge.svg)](https://github.com/rodrigovidal/effect/actions/workflows/ci.yml)

Typed, composable effects for F# on .NET 10.

```fsharp
let getUser (id: int) : Effect<IAppEnv, AppError, User> =
    effect {
        let! env = Effect.env<IAppEnv, AppError>
        let! user = Effect.fromTaskResult (fun () -> env.Users.FindById id)
        return user
    }
```

New to it? The [guide](https://effect-fsharp.vercel.app/docs.html) goes from what an effect is to streams, layers and tests that control time. The [website](https://effect-fsharp.vercel.app) has an interactive demo and runnable examples.

## Install

```bash
dotnet add package Effect.Concurrency   # brings in Effect
dotnet add package Effect.DI            # optional: layers
dotnet add package Effect.Platform      # optional: HTTP, files, console with typed errors
```

Requires .NET 10. 0.1.0 is the first release: the API may still change before 1.0.

## What is it?

An `Effect<'R, 'E, 'A>` is a lazy description of a program that:

- **Requires** an environment `'R` (dependency injection)
- **Can fail** with a typed error `'E` (expected failures are values, not exceptions)
- **Produces** a value `'A`

Effects are composed with computation expressions, chained with combinators, and executed at the edge of your application.

## Why Effect?

Real services do more than return values. They retry flaky calls, give up after a deadline, run work in parallel, release connections, and need tests that don't sleep. With plain `Task`, every one of those is hand-written plumbing:

```fsharp
// Fetch an order (retry transient failures, with backoff), save it, all within 5 seconds
let syncOrder (id: int) (ct: CancellationToken) : Task<Result<unit, OrderError>> =
    task {
        use cts = CancellationTokenSource.CreateLinkedTokenSource ct
        cts.CancelAfter(TimeSpan.FromSeconds 5.0)   // on timeout this throws: not a Result
        let mutable result = Error (Transient "not tried")
        let mutable attempt = 0
        while attempt < 4 && (match result with Error (Transient _) -> true | _ -> false) do
            if attempt > 0 then do! Task.Delay(100 * pown 2 attempt, cts.Token)   // tests wait for real
            let! r = fetchOrder id cts.Token
            result <- r
            attempt <- attempt + 1
        match result with
        | Ok order -> return! saveOrder order cts.Token
        | Error e -> return Error e
    }
```

With Effect, each concern is a combinator, and the token, the environment and the clock are passed for you:

```fsharp
let syncOrder (id: int) =
    effect {
        let! order =
            fetchOrder id
            |> EffectSchedule.retry (
                Schedule.exponentialN (TimeSpan.FromMilliseconds 200.0) 3 |> Schedule.whileInput isTransient)
        do! saveOrder order
    }
    |> EffectConcurrency.timeout (TimeSpan.FromSeconds 5.0)   // Ok None when it took too long
```

What you get:

- **Errors you can see in the type.** `Effect<'R, 'E, 'A>` says what it fails with, and the compiler checks you handle it. Bugs (exceptions) and cancellation stay on separate channels, so a `catchAll` never swallows a `NullReferenceException`.
- **Effects are values.** Nothing runs until `Effect.run`, so the same effect can be retried, repeated, raced, timed out or run in parallel, which a started `Task` can't be.
- **Cancellation that just works.** The token flows everywhere. A timeout, a lost race or a cancelled parent stops the work underneath, and forked fibers are interrupted with their parent instead of leaking.
- **Resources that are always released.** `acquireRelease` and scopes release in reverse order, whether the effect succeeded, failed, died or was cancelled.
- **Dependencies without a container.** The `'R` environment and `Layer`s wire services at the edge, and the compiler checks every effect gets the services it needs.
- **Tests that control time.** Sleeps, schedules, timeouts and time-based stream operators run on `Clock.current()`. With `TestClock`, a test of a retry with a minute of backoff runs in milliseconds.
- **Concurrency building blocks:** fibers, `Ref`, `Deferred`, `Queue`, `Semaphore`, `Hub` and push-based `Stream`s with backpressure.
- **Checked against its documentation.** A contract suite runs every combinator over every mix of success, failure, exception and hang, and runs thousands of random programs. Microsoft's Coyote explores the thread interleavings of the concurrent operators.

It's built on `Task`, so it calls and is called by ordinary .NET code: `Effect.fromTask`, `Effect.fromTaskResult` and `Effect.tryCatchTask` wrap existing code, and `Effect.run` returns a `Task`.

How does it compare with FsToolkit.ErrorHandling, LanguageExt, Polly or Rx, and when should you use those instead? See [docs/comparison.md](docs/comparison.md).

## Packages

Install only what you need:

| Package | What it gives you |
|---|---|
| `Effect` | Core type, `effect { }` CE, combinators, schedules |
| `Effect.DI` | Layer system for composable dependency injection |
| `Effect.Concurrency` | Fibers, Ref, Deferred, Queue, Semaphore, Hub, Stream, TestClock |
| `Effect.Platform` | HttpClient, FileSystem, Console with typed errors |

## Quick start

### Core: typed errors + composition

```fsharp
open Eff

type AppError = NotFound | Unauthorized

// Succeed or fail
let ok = Effect.succeed 42
let err = Effect.fail NotFound

// Chain with the CE
let program =
    effect {
        let! x = Effect.succeed 10
        let! y = Effect.succeed 20
        return x + y
    }

// Run at the edge
let result = program |> Effect.run () |> fun t -> t.Result
// Ok 30
```

### Error handling

```fsharp
let safe =
    riskyOperation ()
    |> Effect.catchAll (fun err ->
        match err with
        | NotFound -> Effect.succeed "default"
        | other -> Effect.fail other)
```

#### Error model: typed errors, defects, cancellation

There are three ways an effect can end without a value, and each one has its own channel:

| What happened | How it surfaces | Handle with |
|---|---|---|
| An expected failure (`NotFound`, `Unauthorized`, ...) | `Error 'E` in the `Result` | `catchAll`, `mapError`, `orElse`, retries |
| An unexpected exception (a bug, a *defect*) | Faulted `Task`: the exception propagates out of `Effect.run` | `try ... with` inside `effect { }`, or at the edge |
| Cancellation, or an interrupted fiber | `OperationCanceledException` | `Fiber.await` (interruption as `None`), or at the edge |

Code you don't control throws. Turn its exceptions into typed errors where you call it:

```fsharp
let fetchProfile (url: string) : Effect<unit, AppError, string> =
    Effect.tryCatchTask
        (fun () -> httpClient.GetStringAsync url)
        (fun ex -> NetworkError ex.Message)

let parsePort (text: string) : Effect<unit, AppError, int> =
    Effect.tryCatch (fun () -> int text) (fun _ -> InvalidConfig "port")
```

`tryCatchTask` doesn't turn the cancellation of the effect's own token into an error: that still propagates. Neither does `try ... with` inside `effect { }`: use `try ... finally` (or `Effect.ensuring`) for cleanup on cancellation.

Loops over synchronous steps (`for` and `while` in `effect { }`, `Effect.forEach`, `retry`/`repeat`) check the token before each step and yield the thread every 1024 steps, so even an endless synchronous loop returns control to its caller and can be cancelled.

### Resources

```fsharp
let report =
    Effect.acquireUseRelease
        (openConnection connectionString)        // acquire
        (fun conn -> runQuery conn "select ...") // use
        (fun conn -> closeConnection conn)       // release: always runs, even on cancellation
```

`Effect.ensuring cleanup eff` runs `cleanup` after `eff` however it ends.

For several resources, open a scope: everything added to it is released, newest first, when the effect ends, however it ends.

```fsharp
let copy =
    Effect.scoped (fun scope -> effect {
        let! source = Scope.acquireDisposable (openRead "in.txt") scope
        let! target = Scope.acquireDisposable (openWrite "out.txt") scope
        do! Scope.addFinalizer (log "copy finished") scope
        return! copyAll source target
    })
// closes target, then source, then logs
```

Every finalizer runs even when one fails. A finalizer that throws makes the scope throw (an `AggregateException` when several do); otherwise the first typed error of a finalizer fails an effect that succeeded.

### Retry with schedules

```fsharp
let resilient =
    fetchFromApi ()
    |> EffectSchedule.retry (
        Schedule.exponentialN (TimeSpan.FromMilliseconds 100.0) 3)
```

Retry only the errors worth retrying with `Schedule.whileInput`:

```fsharp
let isTransient = function Timeout _ | ConnectionError _ -> true | _ -> false

fetchFromApi ()
|> EffectSchedule.retry (Schedule.exponentialN (TimeSpan.FromMilliseconds 100.0) 5 |> Schedule.whileInput isTransient)
```

### Environment / dependency injection

```fsharp
type IAppEnv =
    abstract Db: IDatabase
    abstract Logger: ILogger

let getUser id : Effect<IAppEnv, AppError, User> =
    effect {
        let! env = Effect.env<IAppEnv, AppError>
        let! user = Effect.fromTaskResult (fun () -> env.Db.FindById id)
        return user
    }

// Provide the environment at the edge
let result = getUser 1 |> Effect.run myEnv
```

### Layers (Effect.DI)

```fsharp
let dbLayer =
    Layer.scoped
        (Effect.succeed (connectToDb ()))
        (fun db -> task { db.Dispose() })

let appLayer =
    Layer.merge dbLayer cacheLayer
    |> Layer.map (fun (db, cache) ->
        { new IAppEnv with
            member _.Db = db
            member _.Cache = cache })

// Build, run, and clean up automatically
let result = Layer.buildAndRun appLayer (getUser 1)
```

Within one build, a layer used in several places is built once and shared, and released once, after everything that depends on it. Sharing is per layer value and input: the same layer composed onto two different inputs gives two instances, and a failed or released instance is never handed out again. Mark a layer with `Layer.fresh` to get a new instance of it, and of everything it is made of, at every use. If building or releasing throws, every layer already built is still released.

### Concurrency (Effect.Concurrency)

```fsharp
// Ref: thread-safe mutable state
let program =
    effect {
        let! counter = Ref.make 0
        let inc = effect { for _ in 1..1000 do do! Ref.update ((+) 1) counter }
        let! _ = EffectConcurrency.zipPar inc inc
        return! Ref.get counter
    }
// Ok 2000

// Deferred: one-shot promise
let program =
    effect {
        let! promise = Deferred.make<unit, AppError, string> ()
        let! fiber = EffectConcurrency.fork () (effect {
            do! Effect.sleep 100
            let! _ = Deferred.succeed "done" promise
            return ()
        })
        let! value = Deferred.await promise  // blocks until resolved
        return value
    }

// Queue: bounded async channel (backed by System.Threading.Channels)
let program =
    effect {
        let! q = Queue.bounded<unit, AppError, int> 5
        let producer = effect { for i in 1..10 do do! Queue.put i q }
        let consumer = effect { for _ in 1..10 do let! _ = Queue.take q in () }
        let! _ = EffectConcurrency.zipPar producer consumer
        return ()
    }

// Semaphore: at most 5 calls to the API at once, from anywhere in the program
let program =
    effect {
        let! limit = Semaphore.make 5
        let call id = fetchUser id |> Semaphore.withPermit limit
        return! EffectConcurrency.forEachPar 100 userIds call
    }

// Hub: every subscriber gets every message, in the same order
let program =
    effect {
        let! hub = Hub.bounded<unit, AppError, Event> 64
        return! Effect.scoped (fun scope -> effect {
            let! events = Hub.subscribe scope hub   // unsubscribed when the scope closes
            do! Hub.publish (UserCreated 1) hub
            return! Subscription.take events
        })
    }
// or, as a stream: Stream.fromHub hub

// Stream: lazy async sequences with backpressure
let program =
    Stream.range 1 100
    |> Stream.filter (fun x -> x % 2 = 0)
    |> Stream.map (fun x -> x * x)
    |> Stream.take 10
    |> Stream.runCollect
    |> Effect.run ()

// Up to 8 downloads at once, results in input order; downloads run up to 32 ahead of saving
let program =
    Stream.fromList urls
    |> Stream.mapEffectPar 8 download
    |> Stream.buffer 32
    |> Stream.runForEachEffect save

// Crawl up to 4 feeds at once, each feed's entries as a stream of its own
let entries =
    Stream.fromList feeds
    |> Stream.flatMapPar 4 (fun feed -> Stream.fromEffect (fetchFeed feed) |> Stream.flatMap Stream.fromList)

// Write events in batches of 100, or whatever came in the last second
let program =
    events
    |> Stream.groupedWithin 100 (TimeSpan.FromSeconds 1.0)
    |> Stream.runForEachEffect insertBatch

// Search only once the user stops typing for 300 ms
let suggestions =
    keystrokes
    |> Stream.debounce (TimeSpan.FromMilliseconds 300.0)
    |> Stream.mapEffect search

// Reconnect a dropped feed with backoff; the stream starts again from the beginning
let ticks =
    priceFeed
    |> Stream.retry (Schedule.exponentialN (TimeSpan.FromMilliseconds 100.0) 5)

// Fan out one stream to several consumers; each branch has its own buffer of 64 and
// the upstream goes at the pace of the slowest branch. Run every branch, at the same time.
let program =
    Effect.scoped (fun scope -> effect {
        let! valid, invalid = orders |> Stream.partition isValid 64 scope
        return!
            EffectConcurrency.zipPar
                (valid |> Stream.runForEachEffect fulfil)
                (invalid |> Stream.runForEachEffect reject)
    })

// Timeout
let withTimeout =
    slowOperation ()
    |> EffectConcurrency.timeout (TimeSpan.FromSeconds 5.0)
// Ok (Some result) or Ok None

// Race: the first success wins; the others are cancelled.
// Fails only if every server fails (with the last error).
let fastest =
    EffectConcurrency.raceAll [ server1; server2; server3 ]

// The first result, success or failure
let firstAnswer =
    EffectConcurrency.raceFirst [ server1; server2; server3 ]

// Fetch every URL, at most 10 at a time; results keep the input order.
// The first error cancels the requests still running.
let pages =
    EffectConcurrency.forEachPar 10 urls fetchPage
```

### Platform (Effect.Platform)

```fsharp
open Eff.Platform

// HttpClient with typed errors
let client = Http.fromHttpClient (new HttpClient())

let fetchUser =
    effect {
        use! response = client.Get "https://api.example.com/users/1" // yours to dispose
        let! body = Http.getText response
        return body
    }

// FileSystem with typed errors
let fs = FileSystem.live

let processFile =
    effect {
        let! content = FileSystem.readAllText "/data/input.txt" fs
        let processed = content.ToUpper()
        do! FileSystem.writeAllText "/data/output.txt" processed fs
    }

// Testable Console
let tc = Console.testConsole ()
tc.Input.Enqueue("Alice")

let greet =
    effect {
        do! Console.writeLine "Name?" tc.Console
        let! name = Console.readLine tc.Console
        do! Console.writeLine $"Hello, {name.Value}!" tc.Console
    }
// tc.Output = ["Name?"; "Hello, Alice!"]
```

## Cooperative cancellation

`CancellationToken` flows through the entire effect chain. When a fiber is interrupted or a timeout fires, inner operations (`Effect.sleep`, `Queue.take`, `Deferred.await`, etc.) stop immediately.

```fsharp
let cts = new CancellationTokenSource()
cts.CancelAfter(1000)
let! result = Effect.runWithCancellation myEnv cts.Token myEffect
```

## Time and testing with TestClock

`Effect.sleep`, the delays of schedules, `EffectConcurrency.timeout` and `Stream.throttle` all wait on the current clock (`IClock`), which is the system clock unless an effect runs under `Clock.withClock`. The clock flows to everything the effect runs, forked fibers included. `Clock.now` reads it, and `Clock.fromTimeProvider` adapts any .NET `TimeProvider`.

So code with real delays is tested without waiting, and without changing it:

```fsharp
let clock = TestClock()

// Retries with 1 s, 2 s, 4 s of backoff.
let resultTask =
    fetchFromApi ()
    |> EffectSchedule.retry (Schedule.exponentialN (TimeSpan.FromSeconds 1.0) 3)
    |> Clock.withClock clock
    |> Effect.run env

let! _ = clock.WaitForSleepers 1      // the first retry is waiting
clock.Advance(TimeSpan.FromSeconds 1.0) // runs it right away; Advance goes wake time by wake time, like real time
```

## API overview

### Effect module

| Function | Description |
|---|---|
| `succeed` / `fail` | Lift a value or error |
| `env` | Access the environment |
| `map` / `mapError` | Transform success or error |
| `flatMap` | Monadic bind |
| `catchAll` | Recover from errors |
| `fold` / `foldEffect` | Handle both a typed error and a value |
| `either` / `option` | Move the typed error into the value (`Result`, `Option`) |
| `fromResult` / `fromOption` | Lift a `Result` or an `Option` |
| `filterOrFail` | Fail when the value doesn't satisfy a predicate |
| `zipWith` / `flatten` / `tapEffect` | Combine, flatten, run an effect on the value and keep it |
| `onlyIf` / `unless` | Run a unit effect conditionally |
| `unit` | The effect that succeeds with `()` |
| `scoped` | Open a `Scope`, close it when the effect ends |
| `zip` | Combine two effects |
| `provide` | Eliminate environment |
| `orElse` | Fallback on error |
| `tap` / `tapError` | Side effects without changing value |
| `forEach` / `collectAll` | Traverse lists in order, stopping at the first error |
| `sleep` / `sleepTimeSpan` | Cancellation-aware delay on the current clock |
| `fromTask` / `fromTaskResult` | Wrap a function returning a Task; it is called again on every run |
| `tryCatch` / `tryCatchTask` | Turn exceptions from a function or Task into typed errors |
| `acquireUseRelease` / `ensuring` | Release a resource or run cleanup on success, error, defect and cancellation |
| `isCancelled` | Check cancellation status |
| `run` / `runWithCancellation` | Execute at the edge |

### Schedule module

`once`, `recurs`, `spaced`, `spacedN`, `exponential`, `exponentialN`, `maxRetries`, `maxDelay`, `jitter`, `whileInput`, `untilInput`

### Scope module

`acquireRelease`, `acquireDisposable`, `addFinalizer` (inside `Effect.scoped`)

### Clock module

`live`, `fromTimeProvider`, `current`, `withClock`, `now`, `sleep`

Delays are capped at `Schedule.longestDelay` (about 49 days, the most `Task.Delay` accepts), so an unbounded `exponential` never overflows. Use `maxDelay` for a smaller cap.

### Layer module

`fromEffect`, `scoped`, `scopedDisposable`, `compose`, `merge`, `map`, `mapError`, `fresh`, `build`, `buildWithCancellation`, `buildAndRun`, `buildAndRunWithCancellation`

### Concurrency

| Type | Operations |
|---|---|
| `Fiber` | `fork`, `forkEffect` (child: interrupted with its parent), `forkDaemon` (detached), `join`, `interrupt`, `await`, `status` (`Running`, `Completed`, `Failed`, `Interrupted`, `Died`) |
| `Ref` | `make`, `get`, `set`, `update`, `modify`, `getAndSet`, `updateAndGet` |
| `Deferred` | `make`, `succeed`, `fail`, `await`, `poll`, `state` |
| `Queue` | `bounded`, `unbounded`, `put`, `take`, `offer`, `poll`, `size`, `isEmpty`, `isFull` |
| `Semaphore` | `make`, `withPermit`, `withPermits`, `available` (waiters served in order) |
| `Hub` | `bounded`, `unbounded`, `publish`, `subscribe` (scoped), `subscriberCount`; `Subscription.take`, `Subscription.poll` |
| `Stream` | Sources: `empty`, `succeed`, `fail`, `fromList`, `fromSeq`, `fromEffect`, `range`, `unfold`, `repeatEffect`, `repeatEffectN`, `fromQueue`, `fromHub`, `acquireRelease`. Transforms: `map`, `mapEffect`, `filter`, `filterEffect`, `choose`, `tap`, `scan`, `flatMap`, `concat`, `take`, `drop`, `takeWhile`, `dropWhile`, `takeUntil`, `distinctUntilChanged`, `zipWithIndex`, `grouped`, `mapError`, `catchAll`, `ensuring`, `retry`, `repeat`. Concurrent and timed: `mapEffectPar`, `flatMapPar`, `merge`, `mergeAll`, `zip`, `zipWith`, `buffer`, `throttle`, `groupedWithin`, `debounce`. Fan-out (scoped): `broadcast`, `partition`. Running: `runCollect`, `runForEach`, `runForEachEffect`, `runFold`, `runDrain`, `runCount`, `runHead`, `runLast`, `toQueue` |
| `TestClock` | An `IClock` for `Clock.withClock`: `Advance`, `AdvanceByMillis`, `Set` (only forward; concurrent calls add up), `Now`, `PendingSleepCount`, `WaitForSleepers`, and `Sleep`/`SleepTimeSpan` to sleep on it directly |
| Combinators | `zipPar` (the first failure cancels the other), `forEachPar` / `collectAllPar` (bounded parallelism), `raceAll` (first success), `raceFirst` (first result), `timeout`, `supervised` (children are cancelled and awaited when the parent ends) |

### Platform

| Service | Interface | Operations |
|---|---|---|
| `Http` | `IHttpClient` | `get`, `post`, `put`, `delete`, `send` (takes a function that builds the request, so it can be retried), `getText`, `getBytes`, `getStream` |
| `FileSystem` | `IFileSystem` | `readAllText`, `readAllBytes`, `readLines`, `writeAllText`, `writeAllBytes`, `appendText`, `exists` (file or directory), `delete`, `copy`, `move`, `createDirectory`, `listFiles`, `listDirectories` |
| `Console` | `IConsole` | `readLine`, `writeLine`, `write`, `writeError`, `testConsole` |

## Running the examples

```bash
dotnet run --project examples/Example            # a tour of the core API
dotnet run --project examples/sensor-pipeline    # debounce, groupedWithin, flatMapPar, Stream.retry/repeat
dotnet run --project examples/job-queue          # worker pool: Queue, supervised fibers, Semaphore, clean shutdown
dotnet run --project examples/event-bus          # Hub pub/sub, scoped subscriptions, Stream.partition/broadcast
dotnet run --project examples/link-checker       # CLI wired with Layers: forEachPar, timeouts, retries, Effect.Platform
dotnet test examples/testing/tests               # how to test Effect code: fakes, TestClock, defects, cancellation
dotnet run --project examples/url-shortener      # web API (Firefly)
dotnet run --project examples/todo-api           # web API (Firefly)
dotnet run --project examples/feed-aggregator    # web API that fetches feeds concurrently (Firefly)
```

## Running tests

```bash
dotnet test
```

## License

MIT. See [LICENSE](LICENSE).
