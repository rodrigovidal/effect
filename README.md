# Effect

Typed, composable effects for F#. Inspired by [Effect-TS](https://effect.website) and [ZIO](https://zio.dev).

```fsharp
let getUser (id: int) : Effect<IAppEnv, AppError, User> =
    effect {
        let! repo = Service.userRepo
        let! user = repo.FindById id |> Effect.fromTaskResult
        return user
    }
```

## What is it?

An `Effect<'R, 'E, 'A>` is a lazy description of a program that:

- **Requires** an environment `'R` (dependency injection)
- **Can fail** with a typed error `'E` (no hidden exceptions)
- **Produces** a value `'A`

Effects are composed with computation expressions, chained with combinators, and executed at the edge of your application.

## Packages

Install only what you need:

| Package | What it gives you |
|---|---|
| `Effect` | Core type, `effect { }` CE, combinators, schedules |
| `Effect.DI` | Layer system for composable dependency injection |
| `Effect.Concurrency` | Fibers, Ref, Deferred, Queue, parallel/race/timeout |

## Quick start

### Core: typed errors + composition

```fsharp
open Effect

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

### Retry with schedules

```fsharp
let resilient =
    fetchFromApi ()
    |> EffectSchedule.retry (
        Schedule.exponentialN (TimeSpan.FromMilliseconds 100.0) 3)
```

### Environment / dependency injection

```fsharp
type IAppEnv =
    abstract Db: IDatabase
    abstract Logger: ILogger

let getUser id : Effect<IAppEnv, AppError, User> =
    effect {
        let! env = Effect.env<IAppEnv, AppError>
        let! user = env.Db.FindById id |> Effect.fromTaskResult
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

// Queue: bounded async channel
let program =
    effect {
        let! q = Queue.bounded<unit, AppError, int> 5
        let producer = effect { for i in 1..10 do do! Queue.put i q }
        let consumer = effect { for _ in 1..10 do let! _ = Queue.take q in () }
        let! _ = EffectConcurrency.zipPar producer consumer
        return ()
    }

// Timeout
let withTimeout =
    slowOperation ()
    |> EffectConcurrency.timeout (TimeSpan.FromSeconds 5.0)
// Ok (Some result) or Ok None

// Race
let fastest =
    EffectConcurrency.raceAll [ server1; server2; server3 ]
```

## Cooperative cancellation

`CancellationToken` flows through the entire effect chain. When a fiber is interrupted or a timeout fires, inner operations (`Effect.sleep`, `Queue.take`, `Deferred.await`, etc.) stop immediately.

```fsharp
// External cancellation
let cts = new CancellationTokenSource()
cts.CancelAfter(1000)
let! result = Effect.runWithCancellation myEnv cts.Token myEffect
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
| `zip` | Combine two effects |
| `provide` | Eliminate environment |
| `orElse` | Fallback on error |
| `tap` / `tapError` | Side effects without changing value |
| `forEach` / `collectAll` | Traverse lists |
| `sleep` | Cancellation-aware delay |
| `run` / `runWithCancellation` | Execute at the edge |

### Schedule module

`once`, `recurs`, `spaced`, `exponential`, `maxRetries`, `jitter`

### Layer module

`fromEffect`, `scoped`, `scopedDisposable`, `compose`, `merge`, `map`, `build`, `buildAndRun`

### Concurrency

| Type | Operations |
|---|---|
| `Fiber` | `fork`, `join`, `interrupt`, `await`, `status` |
| `Ref` | `make`, `get`, `set`, `update`, `modify`, `getAndSet` |
| `Deferred` | `make`, `succeed`, `fail`, `await`, `poll`, `state` |
| `Queue` | `bounded`, `unbounded`, `put`, `take`, `offer`, `poll`, `size` |
| Combinators | `zipPar`, `raceAll`, `timeout`, `supervised` |

## Running the example

```bash
dotnet run --project examples/Example
```

## Running tests

```bash
dotnet test
```

## License

MIT
