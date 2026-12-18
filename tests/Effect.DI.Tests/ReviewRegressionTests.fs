module Eff.Tests.ReviewRegressionTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

// 1. A shared layer used with two different inputs in one build is built only once,
//    with the first input; the second consumer silently gets the wrong service.
[<Fact>]
let ``shared layer composed onto two different inputs sees each input`` () =
    task {
        let mutable builds = 0
        let describe : Layer<int, string, string> =
            Layer.fromEffect (Effect.Effect(fun (n: int) _ ->
                Interlocked.Increment(&builds) |> ignore
                Task.FromResult(Ok $"port {n}")))

        let a = Layer.fromEffect (Effect.succeed 1)
        let b = Layer.fromEffect (Effect.succeed 2)
        let graph = Layer.merge (Layer.compose describe a) (Layer.compose describe b)

        match! Layer.build graph with
        | Ok((x, y), release) ->
            do! release ()
            Assert.Equal("port 1", x)
            Assert.Equal("port 2", y)
        | Error e -> failwith e
    }

// 2. A custom layer whose Build throws synchronously makes Layer.build throw instead of
//    returning a faulted Task (defects should be faulted Tasks).
[<Fact>]
let ``Layer.build returns a faulted task for a synchronous throw`` () =
    let layer : Layer<unit, string, int> = Layer.fresh { Build = fun _ _ -> failwith "boom" }
    let mutable t : Task<Result<int * (unit -> Task<unit>), string>> = null
    let ex = Record.Exception(fun () -> t <- Layer.build layer)
    Assert.Null(ex)
    Assert.True(t.IsFaulted)

