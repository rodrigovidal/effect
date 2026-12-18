module Eff.Tests.CoreAdditionsTests

open System
open Xunit
open Eff

type private Err =
    | Boom
    | TooSmall of int

let private run (eff: Effect<unit, 'E, 'A>) = Effect.run () eff

[<Fact>]
let ``fromResult and fromOption`` () =
    task {
        let! a = Effect.fromResult (Ok 1: Result<int, Err>) |> run
        Assert.Equal(Ok 1, a)
        let! b = Effect.fromResult (Error Boom: Result<int, Err>) |> run
        Assert.Equal(Error Boom, b)
        let! c = Effect.fromOption Boom (Some 2) |> run
        Assert.Equal(Ok 2, c)
        let! d = Effect.fromOption Boom (None: int option) |> run
        Assert.Equal(Error Boom, d)
    }

[<Fact>]
let ``fold and foldEffect handle both outcomes`` () =
    task {
        let describe eff = eff |> Effect.fold (fun e -> $"error {e}") (fun v -> $"value {v}")
        let! a = describe (Effect.succeed 1: Effect<unit, Err, int>) |> run
        Assert.Equal((Ok "value 1": Result<string, unit>), a)
        let! b = describe (Effect.fail Boom: Effect<unit, Err, int>) |> run
        Assert.Equal((Ok "error Boom": Result<string, unit>), b)

        let! c =
            (Effect.fail Boom: Effect<unit, Err, int>)
            |> Effect.foldEffect (fun _ -> Effect.fail "mapped") (fun v -> Effect.succeed (v + 1))
            |> run

        Assert.Equal((Error "mapped": Result<int, string>), c)
    }

[<Fact>]
let ``fold lets defects through`` () =
    task {
        let dies: Effect<unit, Err, int> = Effect.fromTask (fun () -> failwith "defect")
        let! ex = Assert.ThrowsAsync<Exception>(fun () -> dies |> Effect.fold (fun _ -> 0) id |> Effect.run () :> Threading.Tasks.Task)
        Assert.Equal("defect", ex.Message)
    }

[<Fact>]
let ``either and option move the error into the value`` () =
    task {
        let! a = (Effect.fail Boom: Effect<unit, Err, int>) |> Effect.either |> run
        Assert.Equal((Ok(Error Boom): Result<Result<int, Err>, unit>), a)
        let! b = (Effect.succeed 3: Effect<unit, Err, int>) |> Effect.either |> run
        Assert.Equal((Ok(Ok 3): Result<Result<int, Err>, unit>), b)
        let! c = (Effect.fail Boom: Effect<unit, Err, int>) |> Effect.option |> run
        Assert.Equal((Ok None: Result<int option, unit>), c)
        let! d = (Effect.succeed 3: Effect<unit, Err, int>) |> Effect.option |> run
        Assert.Equal((Ok(Some 3): Result<int option, unit>), d)
    }

[<Fact>]
let ``filterOrFail, zipWith, flatten`` () =
    task {
        let atLeast10 eff = eff |> Effect.filterOrFail (fun v -> v >= 10) TooSmall
        let! a = atLeast10 (Effect.succeed 5) |> run
        Assert.Equal(Error(TooSmall 5), a)
        let! b = atLeast10 (Effect.succeed 15) |> run
        Assert.Equal((Ok 15: Result<int, Err>), b)

        let! c = Effect.zipWith (+) (Effect.succeed 2) (Effect.succeed 3) |> run
        Assert.Equal((Ok 5: Result<int, Err>), c)

        let! d = Effect.succeed (Effect.succeed 4) |> Effect.flatten |> run
        Assert.Equal((Ok 4: Result<int, Err>), d)
    }

[<Fact>]
let ``onlyIf, unless and tapEffect`` () =
    task {
        let mutable runs = 0
        let count: Effect<unit, Err, unit> = effect { runs <- runs + 1 }

        let! _ = Effect.onlyIf true count |> run
        let! _ = Effect.onlyIf false count |> run
        let! _ = Effect.unless true count |> run
        let! _ = Effect.unless false count |> run
        Assert.Equal(2, runs)

        let! e = Effect.succeed 1 |> Effect.tapEffect (fun _ -> Effect.fail Boom) |> run
        Assert.Equal((Error Boom: Result<int, Err>), e)
        let! f = Effect.succeed 1 |> Effect.tapEffect (fun v -> Effect.succeed (string v)) |> run
        Assert.Equal((Ok 1: Result<int, Err>), f)
    }

[<Fact>]
let ``retry with whileInput stops at an error it should not retry`` () =
    task {
        let mutable attempts = 0
        let errors = [ TooSmall 1; TooSmall 2; Boom; TooSmall 3 ]

        let failing: Effect<unit, Err, int> =
            effect {
                attempts <- attempts + 1
                return! Effect.fail errors.[attempts - 1]
            }

        let transient = function TooSmall _ -> true | Boom -> false

        let! result = failing |> EffectSchedule.retry (Schedule.recurs 10 |> Schedule.whileInput transient) |> run
        Assert.Equal(Error Boom, result)
        Assert.Equal(3, attempts)

        attempts <- 0
        let! untilBoom = failing |> EffectSchedule.retry (Schedule.recurs 10 |> Schedule.untilInput ((=) Boom)) |> run
        Assert.Equal(Error Boom, untilBoom)
        Assert.Equal(3, attempts)
    }
