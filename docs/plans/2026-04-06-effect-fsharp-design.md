# Effect-FS: Effect-TS Primitives for F#

## Core Type

```fsharp
type Effect<'R, 'E, 'A> = Effect of ('R -> Task<Result<'A, 'E>>)
```

Single-case DU wrapping `'R -> Task<Result<'A, 'E>>`.

## Effect Module

Basic constructors and combinators:

- `succeed`, `fail` — lift values/errors
- `fromTask`, `fromTaskResult` — interop with Task
- `env` — access the environment
- `run` — execute at the edge
- `map`, `mapError` — transform success/error channels
- `flatMap` — monadic bind
- `catchAll` — typed error recovery
- `zip` — combine two effects sequentially

## Computation Expression

`effect { }` builder supporting `let!`, `return`, `do!`, with short-circuit on error.

## Dependency Injection

Interface-based `'R`. Services accessed via `Effect.env |> Effect.map`.

## Decisions

- **Error channel**: Single DU per domain (option A), no auto-accumulation
- **Dependencies**: Interface-based (option A)
- **Async runtime**: Task-based (option B)
- **Testing**: xUnit only

## Project Structure

```
src/Effect/Core.fs        -- type + module
src/Effect/Builder.fs     -- computation expression
tests/Effect.Tests/       -- xUnit tests
```
