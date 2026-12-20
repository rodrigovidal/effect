module Eff.Tests.Coyote.SmokeTests

open System
open System.Threading.Tasks
open Microsoft.Coyote
open Microsoft.Coyote.Specifications
open Xunit
open Xunit.Abstractions
open Eff
open Eff.Tests.Coyote.Harness

type Tests(output: ITestOutputHelper) =

    /// A seeded race: two tasks do a read-modify-write on a plain field. Coyote must find the
    /// interleaving that loses an update, or it isn't in control of F# task code.
    [<Fact>]
    member _.``finds a seeded lost update in F# task code``() =
        let racy () : Task =
            task {
                let mutable counter = 0

                let incr () =
                    task {
                        let v = counter
                        do! Task.Yield()
                        counter <- v + 1
                    }

                let a = Task.Run(Func<Task>(fun () -> incr () :> Task))
                let b = Task.Run(Func<Task>(fun () -> incr () :> Task))
                do! Task.WhenAll(a, b)
                Specification.Assert((counter = 2), $"lost update: counter = {counter}")
            }

        let ex = Assert.ThrowsAny<exn>(fun () -> explore false racy |> ignore)
        output.WriteLine ex.Message
        Assert.Contains("lost update", ex.Message)

    /// Ref.update from two fibers never loses an update.
    [<Fact>]
    member _.``Ref update from two fibers never loses one``() =
        let test () : Task =
            task {
                let program =
                    effect {
                        let! r = Ref.make 0
                        let! f1 = Ref.update (fun x -> x + 1) r |> EffectConcurrency.forkEffect
                        let! f2 = Ref.update (fun x -> x + 1) r |> EffectConcurrency.forkEffect
                        do! Fiber.join f1
                        do! Fiber.join f2
                        return! Ref.get r
                    }

                let! result = runEffect program
                Specification.Assert((result = Ok 2), $"got {result}")
            }

        let report = explore true test
        output.WriteLine(describe report)

    /// get followed by set is not atomic, unlike update: two fibers can both read 0. Coyote must
    /// find that interleaving inside library code and report it.
    [<Fact>]
    member _.``finds the lost update of get then set from two fibers``() =
        let test () : Task =
            task {
                let incr r =
                    effect {
                        let! v = Ref.get r
                        do! Ref.set (v + 1) r
                    }

                let program =
                    effect {
                        let! r = Ref.make 0
                        let! f1 = incr r |> EffectConcurrency.forkEffect
                        let! f2 = incr r |> EffectConcurrency.forkEffect
                        do! Fiber.join f1
                        do! Fiber.join f2
                        return! Ref.get r
                    }

                let! result = runEffect program
                Specification.Assert((result = Ok 2), sprintf "lost update: %A" result)
            }

        let ex = Assert.ThrowsAny<exn>(fun () -> explore false test |> ignore)
        output.WriteLine ex.Message
        Assert.Contains("lost update: Ok 1", ex.Message)

