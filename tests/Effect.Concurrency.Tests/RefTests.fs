module Eff.Tests.RefTests

open System.Threading.Tasks
open Xunit
open Eff

type RefError = Oops

[<Fact>]
let ``make and get returns initial value`` () =
    task {
        let program =
            effect {
                let! ref = Ref.make 42
                let! value = Ref.get ref
                return value
            }

        let! result = Effect.run () program
        Assert.Equal(Ok 42, result)
    }

[<Fact>]
let ``set changes the value`` () =
    task {
        let program =
            effect {
                let! ref = Ref.make "hello"
                do! Ref.set "world" ref
                let! value = Ref.get ref
                return value
            }

        let! result = Effect.run () program
        Assert.Equal(Ok "world", result)
    }

[<Fact>]
let ``update applies function to value`` () =
    task {
        let program =
            effect {
                let! ref = Ref.make 10
                do! Ref.update (fun x -> x + 5) ref
                let! value = Ref.get ref
                return value
            }

        let! result = Effect.run () program
        Assert.Equal(Ok 15, result)
    }

[<Fact>]
let ``modify returns extracted value and updates`` () =
    task {
        let program =
            effect {
                let! ref = Ref.make [ 1; 2; 3 ]

                let! head =
                    ref
                    |> Ref.modify (fun lst ->
                        match lst with
                        | h :: t -> (t, Some h)
                        | [] -> ([], None))

                let! remaining = Ref.get ref
                return (head, remaining)
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(Some 1, [ 2; 3 ]), result)
    }

[<Fact>]
let ``getAndSet returns old value`` () =
    task {
        let program =
            effect {
                let! ref = Ref.make "old"
                let! previous = Ref.getAndSet "new" ref
                let! current = Ref.get ref
                return (previous, current)
            }

        let! result = Effect.run () program
        Assert.Equal(Ok("old", "new"), result)
    }

[<Fact>]
let ``updateAndGet returns new value`` () =
    task {
        let program =
            effect {
                let! ref = Ref.make 10
                let! newVal = Ref.updateAndGet (fun x -> x * 2) ref
                return newVal
            }

        let! result = Effect.run () program
        Assert.Equal(Ok 20, result)
    }

[<Fact>]
let ``concurrent updates are safe`` () =
    task {
        let program: Effect<unit, RefError, int> =
            effect {
                let! ref = Ref.make 0

                let increment =
                    effect {
                        for _ in 1..100 do
                            do! Ref.update (fun x -> x + 1) ref
                    }

                let! _ = EffectConcurrency.zipPar increment increment
                let! value = Ref.get ref
                return value
            }

        let! result = Effect.run () program
        Assert.Equal(Ok 200, result)
    }

[<Fact>]
let ``ref implements IDisposable`` () =
    task {
        let program =
            effect {
                let! ref = Ref.make 42
                (ref :> System.IDisposable).Dispose()
                return true
            }

        let! result = Effect.run () program
        Assert.Equal(Ok true, result)
    }

[<Fact>]
let ``updates from many fibers on the thread pool are atomic`` () =
    task {
        let fibers = 8
        let perFiber = 10_000

        let program: Effect<unit, RefError, int> =
            effect {
                let! ref = Ref.make 0

                let increment =
                    effect {
                        for _ in 1..perFiber do
                            do! Ref.update (fun x -> x + 1) ref
                    }

                let! running = Effect.collectAll [ for _ in 1..fibers -> EffectConcurrency.forkEffect increment ]
                let! _ = Effect.forEach running Fiber.join
                return! Ref.get ref
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(fibers * perFiber), result)
    }

[<Fact>]
let ``an update function that touches the same Ref fails instead of losing the nested write`` () =
    task {
        let! made = Ref.make 0 |> Effect.run ()
        let r = match made with Ok r -> r | Error (e: RefError) -> failwithf "%A" e

        let reentrant =
            Ref.update (fun x ->
                (Ref.set 99 r |> Effect.run ()).Result |> ignore
                x + 1) r

        // The nested access is the one rejected; the outer update then fails with it.
        let! ex = Assert.ThrowsAnyAsync<exn>(fun () -> Effect.run () reentrant :> Task)
        Assert.Contains("same Ref", ex.ToString())

        let! value = Ref.get r |> Effect.run ()
        Assert.Equal((Ok 0: Result<int, RefError>), value)
    }
