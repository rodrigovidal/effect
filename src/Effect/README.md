# Effect

Typed, composable effects for F# on .NET 10.

An `Effect<'R, 'E, 'A>` is a lazy description of a program that needs an environment `'R`, can fail with a typed error `'E`, and produces a value `'A`. Because nothing runs until you say so, you can retry it, time it out, run it in parallel and cancel it, and test all of that without waiting.

## Install

```bash
dotnet add package Effect
```

One package, no dependencies beyond FSharp.Core:

- **Core** (`open Eff`): the type, the `effect { }` builder, typed errors, resources and scopes, schedules for retry and repeat, the clock.
- **Concurrency**: `timeout`, `zipPar`, `forEachPar`, races, fibers, `Ref`, `Deferred`, `Queue`, `Semaphore`, `Hub`, push-based `Stream`s with backpressure, and `TestClock`.
- **Layers**: build an application's services from other services, and release them in reverse.
- **Platform** (`open Eff.Platform`): HttpClient, file system and console with typed errors and test doubles.

## Quick start

```fsharp
open Eff

type OrderError =
    | NotFound of id: int
    | Unavailable

let syncOrder (id: int) =
    effect {
        let! order =
            fetchOrder id
            |> EffectSchedule.retry (
                Schedule.exponentialN (TimeSpan.FromMilliseconds 200.0) 3
                |> Schedule.whileInput (fun e -> e = Unavailable))
        do! saveOrder order
    }
    |> EffectConcurrency.timeout (TimeSpan.FromSeconds 5.0)   // Ok None when it took too long

let! result = syncOrder 42 |> Effect.run env
```

## Learn more

- [The guide](https://effect-fsharp.vercel.app/docs.html), from what an effect is to streams, layers and tests that control time
- [Website](https://effect-fsharp.vercel.app), with an interactive demo and examples
- [Source and API overview](https://github.com/rodrigovidal/effect)
