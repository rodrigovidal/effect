module Eff.Tests.SafetyTests

open System
open System.Diagnostics
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

type SafetyError =
    | Boom of string
    | Other

// ---------------------------------------------------------------------------
// forEach / collectAll must be linear in the size of the list
// ---------------------------------------------------------------------------

[<Fact>]
let ``forEach over a large list completes in linear time`` () =
    task {
        let items = List.init 200_000 id
        let sw = Stopwatch.StartNew()

        let! result =
            Effect.forEach items (fun x -> Effect.succeed (x * 2))
            |> Effect.run ()

        sw.Stop()

        match result with
        | Ok (values: int list) ->
            Assert.Equal(200_000, values.Length)
            Assert.Equal(0, values.Head)
            Assert.Equal(399_998, List.last values)
        | Error (e: SafetyError) -> failwithf "unexpected error %A" e

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds 5.0, $"forEach took {sw.Elapsed}")
    }

[<Fact>]
let ``forEach stops at the first error`` () =
    task {
        let mutable visited = 0

        let! result =
            Effect.forEach [ 1..10 ] (fun x ->
                visited <- visited + 1
                if x = 3 then Effect.fail (Boom "3") else Effect.succeed x)
            |> Effect.run ()

        Assert.Equal(Error(Boom "3"), result)
        Assert.Equal(3, visited)
    }

[<Fact>]
let ``forEach on empty list returns empty list`` () =
    task {
        let! result =
            Effect.forEach [] (fun (x: int) -> Effect.succeed x)
            |> Effect.run ()

        Assert.Equal((Ok []: Result<int list, SafetyError>), result)
    }

// ---------------------------------------------------------------------------
// Stack safety: deep recursion through synchronous effects must not overflow
// ---------------------------------------------------------------------------

let rec private countDownCE (n: int) : Effect<unit, SafetyError, int> =
    effect {
        if n = 0 then
            return 0
        else
            let! x = Effect.succeed 1
            let! rest = countDownCE (n - 1)
            return x + rest
    }

let rec private countDownTail (n: int) : Effect<unit, SafetyError, int> =
    effect {
        if n = 0 then return 42
        else
            do! Effect.succeed ()
            return! countDownTail (n - 1)
    }

let rec private countDownFlatMap (n: int) : Effect<unit, SafetyError, int> =
    if n = 0 then
        Effect.succeed 0
    else
        Effect.succeed 1
        |> Effect.flatMap (fun x -> countDownFlatMap (n - 1) |> Effect.map (fun r -> r + x))

[<Fact>]
let ``deep recursion in effect CE does not overflow the stack`` () =
    task {
        let! result = countDownCE 200_000 |> Effect.run ()
        Assert.Equal(Ok 200_000, result)
    }

[<Fact>]
let ``deep tail recursion with return! does not overflow the stack`` () =
    task {
        let! result = countDownTail 200_000 |> Effect.run ()
        Assert.Equal(Ok 42, result)
    }

[<Fact>]
let ``deep recursion through flatMap does not overflow the stack`` () =
    task {
        let! result = countDownFlatMap 200_000 |> Effect.run ()
        Assert.Equal(Ok 200_000, result)
    }

// ---------------------------------------------------------------------------
// Lazy task wrapping: re-running an effect re-runs the side effect
// ---------------------------------------------------------------------------

[<Fact>]
let ``fromTaskFn re-runs the task on every run`` () =
    task {
        let mutable calls = 0

        let eff: Effect<unit, SafetyError, int> =
            Effect.fromTaskFn (fun () ->
                calls <- calls + 1
                Task.FromResult calls)

        let! first = Effect.run () eff
        let! second = Effect.run () eff

        Assert.Equal(Ok 1, first)
        Assert.Equal(Ok 2, second)
    }

// ---------------------------------------------------------------------------
// Converting exceptions into typed errors
// ---------------------------------------------------------------------------

[<Fact>]
let ``tryCatch turns a thrown exception into a typed error`` () =
    task {
        let! result =
            Effect.tryCatch (fun () -> failwith "kaboom") (fun ex -> Boom ex.Message)
            |> Effect.run ()

        Assert.Equal((Error(Boom "kaboom"): Result<int, SafetyError>), result)
    }

[<Fact>]
let ``tryCatch returns the value when nothing throws`` () =
    task {
        let! result =
            Effect.tryCatch (fun () -> 21 * 2) (fun ex -> Boom ex.Message)
            |> Effect.run ()

        Assert.Equal(Ok 42, result)
    }

[<Fact>]
let ``tryCatch is lazy and re-runs on every run`` () =
    task {
        let mutable calls = 0
        let eff = Effect.tryCatch (fun () -> calls <- calls + 1; calls) (fun _ -> Other)

        let! _ = Effect.run () eff
        let! second = Effect.run () eff

        Assert.Equal(Ok 2, second)
    }

[<Fact>]
let ``tryCatchTask turns a faulted task into a typed error`` () =
    task {
        let! result =
            Effect.tryCatchTask
                (fun () -> task {
                    do! Task.Yield()
                    return invalidOp "async kaboom"
                })
                (fun ex -> Boom ex.Message)
            |> Effect.run ()

        Assert.Equal((Error(Boom "async kaboom"): Result<int, SafetyError>), result)
    }

[<Fact>]
let ``tryCatchTask turns a synchronous throw into a typed error`` () =
    task {
        let! result =
            Effect.tryCatchTask (fun () -> raise (InvalidOperationException "sync")) (fun ex -> Boom ex.Message)
            |> Effect.run ()

        Assert.Equal((Error(Boom "sync"): Result<int, SafetyError>), result)
    }

[<Fact>]
let ``tryCatchTask returns the value on success`` () =
    task {
        let! result =
            Effect.tryCatchTask (fun () -> Task.FromResult 7) (fun ex -> Boom ex.Message)
            |> Effect.run ()

        Assert.Equal(Ok 7, result)
    }

[<Fact>]
let ``tryCatchTask does not swallow cancellation`` () =
    task {
        use cts = new CancellationTokenSource()
        cts.Cancel()

        let eff: Effect<unit, SafetyError, unit> =
            Effect.tryCatchTask (fun () -> task { do! Task.Delay(1000, cts.Token) }) (fun ex -> Boom ex.Message)

        let! ex =
            Assert.ThrowsAnyAsync<OperationCanceledException>(fun () ->
                Effect.runWithCancellation () cts.Token eff :> Task)

        Assert.NotNull ex
    }

[<Fact>]
let ``defects (unexpected exceptions) propagate out of run`` () =
    task {
        let eff: Effect<unit, SafetyError, int> =
            effect {
                let! x = Effect.succeed 1
                return x + failwith "defect"
            }

        let! ex = Assert.ThrowsAsync<Exception>(fun () -> Effect.run () eff :> Task)
        Assert.Equal("defect", ex.Message)
    }

// ---------------------------------------------------------------------------
// Combinators never throw synchronously: a defect is always a faulted Task,
// so callers that start several effects can still clean up.
// ---------------------------------------------------------------------------

let private assertFaultedNotThrown (eff: Effect<unit, SafetyError, 'A>) =
    let (Effect f) = eff
    let t = f () CancellationToken.None
    Assert.True(t.IsFaulted, "expected a faulted Task")

[<Fact>]
let ``map with a throwing function returns a faulted Task instead of throwing`` () =
    Effect.succeed 1 |> Effect.map (fun (_: int) -> failwith "bug") |> assertFaultedNotThrown

[<Fact>]
let ``flatMap with a throwing continuation returns a faulted Task instead of throwing`` () =
    Effect.succeed 1
    |> Effect.flatMap (fun (_: int) -> (failwith "bug": Effect<unit, SafetyError, int>))
    |> assertFaultedNotThrown

[<Fact>]
let ``catchAll with a throwing handler returns a faulted Task instead of throwing`` () =
    Effect.fail Other
    |> Effect.catchAll (fun (_: SafetyError) -> (failwith "bug": Effect<unit, SafetyError, int>))
    |> assertFaultedNotThrown

[<Fact>]
let ``tapError with a throwing function returns a faulted Task instead of throwing`` () =
    (Effect.fail Other: Effect<unit, SafetyError, int>)
    |> Effect.tapError (fun _ -> failwith "bug")
    |> assertFaultedNotThrown

[<Fact>]
let ``effect CE bind with a throwing continuation returns a faulted Task instead of throwing`` () =
    let (Effect f) = Effect.succeed 1
    // Bind without Delay around it, as the builder emits it inside a body.
    effect.Bind(Effect f, fun (_: int) -> (failwith "bug": Effect<unit, SafetyError, int>))
    |> assertFaultedNotThrown
