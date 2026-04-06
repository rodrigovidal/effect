module EffectFs.Tests.DeferredTests

open System.Threading.Tasks
open Xunit
open EffectFs

type DeferredError = Failed of string

[<Fact>]
let ``succeed resolves deferred with value`` () =
    task {
        let program =
            effect {
                let! d = Deferred.make<unit, DeferredError, int> ()
                let! completed = Deferred.succeed 42 d
                let! value = Deferred.await d
                return (completed, value)
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(true, 42), result)
    }

[<Fact>]
let ``fail resolves deferred with error`` () =
    task {
        let program =
            effect {
                let! d = Deferred.make<unit, DeferredError, int> ()
                let! _ = Deferred.fail (Failed "boom") d
                let! value = Deferred.await d
                return value
            }

        let! result = Effect.run () program
        Assert.Equal(Error(Failed "boom"), result)
    }

[<Fact>]
let ``second succeed returns false`` () =
    task {
        let program =
            effect {
                let! d = Deferred.make<unit, DeferredError, int> ()
                let! first = Deferred.succeed 1 d
                let! second = Deferred.succeed 2 d
                let! value = Deferred.await d
                return (first, second, value)
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(true, false, 1), result)
    }

[<Fact>]
let ``poll returns None when pending`` () =
    task {
        let program =
            effect {
                let! d = Deferred.make<unit, DeferredError, int> ()
                let! value = Deferred.poll d
                return value
            }

        let! result = Effect.run () program
        Assert.Equal(Ok None, result)
    }

[<Fact>]
let ``poll returns Some when resolved`` () =
    task {
        let program =
            effect {
                let! d = Deferred.make<unit, DeferredError, int> ()
                let! _ = Deferred.succeed 42 d
                let! value = Deferred.poll d
                return value
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(Some 42), result)
    }

[<Fact>]
let ``state returns Pending before completion`` () =
    task {
        let program =
            effect {
                let! d = Deferred.make<unit, DeferredError, int> ()
                let! s = Deferred.state d
                return s
            }

        let! result = Effect.run () program

        match result with
        | Ok Pending -> ()
        | other -> failwith $"Expected Pending, got {other}"
    }

[<Fact>]
let ``state returns Resolved after completion`` () =
    task {
        let program =
            effect {
                let! d = Deferred.make<unit, DeferredError, int> ()
                let! _ = Deferred.succeed 42 d
                let! s = Deferred.state d
                return s
            }

        let! result = Effect.run () program

        match result with
        | Ok(Resolved(Ok 42)) -> ()
        | other -> failwith $"Expected Resolved(Ok 42), got {other}"
    }

[<Fact>]
let ``await blocks until resolved from another fiber`` () =
    task {
        let program: Effect<unit, DeferredError, int> =
            effect {
                let! d = Deferred.make<unit, DeferredError, int> ()

                let producer =
                    effect {
                        do! Effect.sleep 50
                        let! _ = Deferred.succeed 99 d
                        return ()
                    }

                let! fiber = EffectConcurrency.fork () producer
                let! value = Deferred.await d
                let! _ = Fiber.join fiber
                return value
            }

        let! result = Effect.run () program
        Assert.Equal(Ok 99, result)
    }
