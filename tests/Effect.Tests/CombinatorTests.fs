module EffectFs.Tests.CombinatorTests

open System.Threading.Tasks
open Xunit
open EffectFs

type TestError =
    | Oops
    | Fallback

[<Fact>]
let ``provide eliminates the environment`` () =
    task {
        let eff =
            Effect.env<string, TestError>
            |> Effect.map (fun s -> s.ToUpper())

        let provided = eff |> Effect.provide "hello"
        let! result = Effect.run () provided
        Assert.Equal(Ok "HELLO", result)
    }

[<Fact>]
let ``orElse uses fallback on error`` () =
    task {
        let! result =
            Effect.fail Oops
            |> Effect.orElse (Effect.succeed "fallback")
            |> Effect.run ()

        Assert.Equal(Ok "fallback", result)
    }

[<Fact>]
let ``orElse keeps success`` () =
    task {
        let! result =
            Effect.succeed "original"
            |> Effect.orElse (Effect.succeed "fallback")
            |> Effect.run ()

        Assert.Equal(Ok "original", result)
    }

[<Fact>]
let ``tap executes side effect without changing value`` () =
    task {
        let mutable tapped = ""

        let! result =
            Effect.succeed "hello"
            |> Effect.tap (fun s -> tapped <- s)
            |> Effect.run ()

        Assert.Equal(Ok "hello", result)
        Assert.Equal("hello", tapped)
    }

[<Fact>]
let ``tapError executes side effect on error`` () =
    task {
        let mutable tapped = None

        let! result =
            Effect.fail Oops
            |> Effect.tapError (fun e -> tapped <- Some e)
            |> Effect.run ()

        Assert.Equal(Error Oops, result)
        Assert.Equal(Some Oops, tapped)
    }

[<Fact>]
let ``tapError does nothing on success`` () =
    task {
        let mutable tapped = false

        let! result =
            Effect.succeed 42
            |> Effect.tapError (fun (_: TestError) -> tapped <- true)
            |> Effect.run ()

        Assert.Equal(Ok 42, result)
        Assert.False(tapped)
    }

[<Fact>]
let ``ignore discards the value`` () =
    task {
        let! result =
            Effect.succeed 42
            |> Effect.ignore
            |> Effect.run ()

        Assert.Equal(Ok(), result)
    }

[<Fact>]
let ``forEach maps over a list`` () =
    task {
        let! result =
            Effect.forEach [ 1; 2; 3 ] (fun x ->
                Effect.succeed (x * 10))
            |> Effect.run ()

        Assert.Equal(Ok [ 10; 20; 30 ], result)
    }

[<Fact>]
let ``forEach short-circuits on error`` () =
    task {
        let mutable count = 0

        let! result =
            Effect.forEach [ 1; 2; 3 ] (fun x ->
                count <- count + 1
                if x = 2 then Effect.fail Oops
                else Effect.succeed x)
            |> Effect.run ()

        Assert.Equal(Error Oops, result)
        Assert.Equal(2, count)
    }

[<Fact>]
let ``collectAll gathers results`` () =
    task {
        let effects = [
            Effect.succeed 1
            Effect.succeed 2
            Effect.succeed 3
        ]

        let! result = Effect.collectAll effects |> Effect.run ()
        Assert.Equal(Ok [ 1; 2; 3 ], result)
    }

[<Fact>]
let ``collectAll short-circuits on first error`` () =
    task {
        let effects: Effect<unit, TestError, int> list = [
            Effect.succeed 1
            Effect.fail Oops
            Effect.succeed 3
        ]

        let! result = Effect.collectAll effects |> Effect.run ()
        Assert.Equal(Error Oops, result)
    }
