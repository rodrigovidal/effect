module Eff.Tests.CoreTests

// fromTask is obsolete; its test is kept to cover the eager behaviour until it is removed.
#nowarn "44"

open System.Threading.Tasks
open Xunit
open Eff

type TestError =
    | NotFound
    | Unauthorized

type TestEnv = { Name: string }

[<Fact>]
let ``succeed returns Ok with value`` () =
    task {
        let! result = Effect.succeed 42 |> Effect.run ()
        Assert.Equal(Ok 42, result)
    }

[<Fact>]
let ``fail returns Error with value`` () =
    task {
        let! result = Effect.fail NotFound |> Effect.run ()
        Assert.Equal(Error NotFound, result)
    }

[<Fact>]
let ``env returns the environment`` () =
    task {
        let env = { Name = "test" }
        let! result = Effect.env<TestEnv, TestError> |> Effect.run env
        Assert.Equal(Ok env, result)
    }

[<Fact>]
let ``map transforms success value`` () =
    task {
        let! result =
            Effect.succeed 10
            |> Effect.map (fun x -> x * 2)
            |> Effect.run ()

        Assert.Equal(Ok 20, result)
    }

[<Fact>]
let ``map does not affect error`` () =
    task {
        let! result =
            Effect.fail NotFound
            |> Effect.map (fun (x: int) -> x * 2)
            |> Effect.run ()

        Assert.Equal(Error NotFound, result)
    }

[<Fact>]
let ``mapError transforms error value`` () =
    task {
        let! result =
            Effect.fail NotFound
            |> Effect.mapError (fun _ -> "not found")
            |> Effect.run ()

        Assert.Equal(Error "not found", result)
    }

[<Fact>]
let ``mapError does not affect success`` () =
    task {
        let! result =
            Effect.succeed 42
            |> Effect.mapError (fun (_: TestError) -> "oops")
            |> Effect.run ()

        Assert.Equal(Ok 42, result)
    }

[<Fact>]
let ``flatMap chains successful effects`` () =
    task {
        let! result =
            Effect.succeed 5
            |> Effect.flatMap (fun x -> Effect.succeed (x + 10))
            |> Effect.run ()

        Assert.Equal(Ok 15, result)
    }

[<Fact>]
let ``flatMap short-circuits on error`` () =
    task {
        let mutable called = false

        let! result =
            Effect.fail NotFound
            |> Effect.flatMap (fun (_: int) ->
                called <- true
                Effect.succeed 99)
            |> Effect.run ()

        Assert.Equal(Error NotFound, result)
        Assert.False(called)
    }

[<Fact>]
let ``catchAll recovers from error`` () =
    task {
        let! result =
            Effect.fail NotFound
            |> Effect.catchAll (fun _ -> Effect.succeed "recovered")
            |> Effect.run ()

        Assert.Equal(Ok "recovered", result)
    }

[<Fact>]
let ``catchAll does not affect success`` () =
    task {
        let! result =
            Effect.succeed "original"
            |> Effect.catchAll (fun (_: TestError) -> Effect.succeed "recovered")
            |> Effect.run ()

        Assert.Equal(Ok "original", result)
    }

[<Fact>]
let ``zip combines two successful effects`` () =
    task {
        let! result =
            Effect.zip (Effect.succeed 1) (Effect.succeed "hello")
            |> Effect.run ()

        Assert.Equal(Ok(1, "hello"), result)
    }

[<Fact>]
let ``zip short-circuits on first error`` () =
    task {
        let mutable secondRan = false

        let second =
            Effect(fun _ _ ->
                task {
                    secondRan <- true
                    return Ok "hello"
                })

        let! result =
            Effect.zip (Effect.fail NotFound) second
            |> Effect.run ()

        Assert.Equal(Error NotFound, result)
        Assert.False(secondRan)
    }

[<Fact>]
let ``zip short-circuits on second error`` () =
    task {
        let! result =
            Effect.zip (Effect.succeed 1) (Effect.fail Unauthorized)
            |> Effect.run ()

        Assert.Equal(Error Unauthorized, result)
    }

[<Fact>]
let ``fromTask wraps a Task value (obsolete)`` () =
    task {
        let! result =
            Effect.fromTask (Task.FromResult 42)
            |> Effect.run ()

        Assert.Equal(Ok 42, result)
    }

[<Fact>]
let ``fromTaskResult wraps a Task<Result>`` () =
    task {
        let! result =
            Effect.fromTaskResult (Task.FromResult(Error NotFound))
            |> Effect.run ()

        Assert.Equal(Error NotFound, result)
    }

[<Fact>]
let ``fromTaskFn defers task creation`` () =
    task {
        let mutable callCount = 0

        let eff =
            Effect.fromTaskFn (fun () ->
                callCount <- callCount + 1
                Task.FromResult 42)

        Assert.Equal(0, callCount)
        let! result1 = Effect.run () eff
        Assert.Equal(Ok 42, result1)
        Assert.Equal(1, callCount)
        let! result2 = Effect.run () eff
        Assert.Equal(Ok 42, result2)
        Assert.Equal(2, callCount)
    }

[<Fact>]
let ``fromTaskResultFn defers task creation`` () =
    task {
        let mutable callCount = 0

        let eff =
            Effect.fromTaskResultFn (fun () ->
                callCount <- callCount + 1
                Task.FromResult(Ok "hello": Result<string, TestError>))

        Assert.Equal(0, callCount)
        let! result = Effect.run () eff
        Assert.Equal(Ok "hello", result)
        Assert.Equal(1, callCount)
    }

[<Fact>]
let ``isCancelled returns false when not cancelled`` () =
    task {
        let! result =
            Effect.isCancelled<unit, TestError>
            |> Effect.run ()

        Assert.Equal(Ok false, result)
    }

[<Fact>]
let ``cancellationToken returns the current token`` () =
    task {
        let cts = new System.Threading.CancellationTokenSource()
        let! result =
            Effect.cancellationToken<unit, TestError>
            |> Effect.runWithCancellation () cts.Token

        match result with
        | Ok ct -> Assert.False(ct.IsCancellationRequested)
        | Error _ -> failwith "Expected Ok"
    }

[<Fact>]
let ``sleepTimeSpan delays execution`` () =
    task {
        let sw = System.Diagnostics.Stopwatch.StartNew()

        let! result =
            Effect.sleepTimeSpan (System.TimeSpan.FromMilliseconds 50.0)
            |> Effect.run ()

        Assert.Equal(Ok(), result)
        Assert.True(sw.ElapsedMilliseconds >= 30L)
    }
