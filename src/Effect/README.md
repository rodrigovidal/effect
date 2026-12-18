# Effect

Typed, composable effects for F#.

An `Effect<'R, 'E, 'A>` is a lazy description of a program that requires an environment `'R`, can fail with a typed error `'E`, and produces a value `'A`.

## Install

```bash
dotnet add package Effect --prerelease
```

## Quick start

```fsharp
open Eff

type AppError = NotFound | Unauthorized

let program =
    effect {
        let! x = Effect.succeed 10
        let! y = Effect.succeed 20
        return x + y
    }

let result = program |> Effect.run () |> fun t -> t.Result
// Ok 30
```

## Error handling

```fsharp
let safe =
    riskyOperation ()
    |> Effect.catchAll (fun err ->
        match err with
        | NotFound -> Effect.succeed "default"
        | other -> Effect.fail other)
```

## Environment / dependency injection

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

let result = getUser 1 |> Effect.run myEnv
```

## Retry with schedules

```fsharp
let resilient =
    fetchFromApi ()
    |> EffectSchedule.retry (
        Schedule.exponentialN (TimeSpan.FromMilliseconds 100.0) 3)
```

## Cooperative cancellation

`CancellationToken` flows through the entire effect chain.

```fsharp
let cts = new CancellationTokenSource()
cts.CancelAfter(1000)
let! result = Effect.runWithCancellation myEnv cts.Token myEffect
```

## Related packages

- **Effect.DI** — composable dependency injection layers
- **Effect.Concurrency** — fibers, streams, concurrent data structures
- **Effect.Platform** — HTTP, file system, console with typed errors
