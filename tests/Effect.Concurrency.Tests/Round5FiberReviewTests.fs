module Eff.Tests.Round5FiberReviewTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private finishesIn10s (t: Task) =
    task {
        let! finished = Task.WhenAny(t, Task.Delay(TimeSpan.FromSeconds 10.0))
        return obj.ReferenceEquals(finished, t)
    }

// ── LinkedSource: depth 3 ───────────────────────────────────────

[<Fact>]
let ``R5 a great-grandchild is interrupted by the root after its parent and grandparent fibers ended`` () =
    task {
        use outer = new CancellationTokenSource()

        // root -> p -> f -> g ; p and f end, g runs forever.
        let g: Effect<unit, string, unit> = Effect.sleep -1
        let f: Effect<unit, string, Fiber<string, unit>> = EffectConcurrency.forkEffect g

        let p: Effect<unit, string, Fiber<string, unit>> =
            effect {
                let! fFiber = EffectConcurrency.forkEffect f
                return! Fiber.join fFiber
            }

        let root: Effect<unit, string, Fiber<string, unit>> =
            effect {
                let! pFiber = EffectConcurrency.forkEffect p
                return! Fiber.join pFiber
            }

        let! result = root |> Effect.runWithCancellation () outer.Token
        let gFiber = match result with Ok f -> f | Error e -> failwith e
        Assert.False(gFiber.Task.IsCompleted)

        outer.Cancel()
        let! stopped = finishesIn10s gFiber.Task
        Assert.True(stopped, "great-grandchild orphaned: its parent's source was unlinked when its grandparent's source was disposed")
    }

[<Fact>]
let ``R5 a grandchild forked by a fiber forked inside zipPar is interrupted after both ended`` () =
    task {
        use outer = new CancellationTokenSource()

        // zipPar -> f (fiber, ends) -> g (runs forever)
        let f: Effect<unit, string, Fiber<string, unit>> = EffectConcurrency.forkEffect (Effect.sleep -1)

        let forkAndJoin: Effect<unit, string, Fiber<string, unit>> =
            effect {
                let! fFiber = EffectConcurrency.forkEffect f
                return! Fiber.join fFiber
            }

        let! result =
            EffectConcurrency.zipPar forkAndJoin (Effect.succeed ())
            |> Effect.runWithCancellation () outer.Token

        let gFiber = match result with Ok(f, _) -> f | Error e -> failwith e
        Assert.False(gFiber.Task.IsCompleted)

        outer.Cancel()
        let! stopped = finishesIn10s gFiber.Task
        Assert.True(stopped, "grandchild orphaned after zipPar and its fiber ended")
    }

// ── Fiber.interrupt on a fiber that died ────────────────────────

[<Fact>]
let ``R5 interrupt of a fiber that already died is a no-op`` () =
    task {
        let dies: Effect<unit, string, int> = Effect.fromTask (fun () -> task { return failwith "boom" })

        let program: Effect<unit, string, unit> =
            effect {
                let! fiber = EffectConcurrency.forkEffect dies
                // Wait for it to die without join (which would rethrow).
                do! Effect.fromTask (fun () -> task { try do! (fiber.Task :> Task) with _ -> () })
                // Documented: "Does nothing if it already finished."
                do! Fiber.interrupt fiber
            }

        let! r = Effect.run () program |> fun t -> t.WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Ok(), r)
    }

// ── Fiber IDisposable ───────────────────────────────────────────

[<Fact>]
let ``R5 disposing a running fiber does not detach it from its parent`` () =
    task {
        use outer = new CancellationTokenSource()

        let program: Effect<unit, string, Fiber<string, unit>> =
            effect {
                let! fiber = EffectConcurrency.forkEffect (Effect.sleep -1: Effect<unit, string, unit>)
                (fiber :> IDisposable).Dispose()
                return fiber
            }

        let! result = program |> Effect.runWithCancellation () outer.Token
        let fiber = match result with Ok f -> f | Error e -> failwith e
        outer.Cancel()
        let! stopped = finishesIn10s fiber.Task
        Assert.True(stopped, "a child fiber disposed while running is no longer interrupted by its parent")
    }

[<Fact>]
let ``R5 interrupt of a disposed running fiber stops it`` () =
    task {
        let program: Effect<unit, string, Fiber<string, unit>> =
            effect {
                let! fiber = EffectConcurrency.forkEffect (Effect.sleep -1: Effect<unit, string, unit>)
                (fiber :> IDisposable).Dispose()
                return fiber
            }

        let! result = program |> Effect.run ()
        let fiber = match result with Ok f -> f | Error e -> failwith e
        let interrupting = Fiber.interrupt fiber |> Effect.run () :> Task
        let! stopped = finishesIn10s interrupting
        Assert.True(stopped, "Fiber.interrupt hangs on a fiber whose IDisposable.Dispose was called")
    }

// ── Hub stress (control: expected to pass) ──────────────────────

[<Fact>]
let ``R5 hub stress: ordered, no duplicates, publish never stuck after unsubscribe`` () =
    task {
        for round in 1..20 do
            let rnd = Random(round)
            let! hub = Hub.bounded<unit, string, int * int> (rnd.Next(1, 4)) |> Effect.run ()
            let hub = match hub with Ok h -> h | Error e -> failwith e
            let subscribed = CountdownEvent(4)

            let subscriber (takeCount: int) =
                Effect.scoped (fun scope ->
                    effect {
                        let! sub = Hub.subscribe scope hub
                        subscribed.Signal() |> ignore
                        return! Effect.forEach [ 1..takeCount ] (fun _ -> Subscription.take sub)
                    })
                |> Effect.run ()

            let subs = [ for _ in 1..4 -> subscriber (rnd.Next(0, 300)) ]
            subscribed.Wait(TimeSpan.FromSeconds 10.0) |> ignore

            let publishers =
                [ for p in 1..3 ->
                      Effect.forEach [ 1..100 ] (fun i -> Hub.publish (p, i) hub) |> Effect.run () :> Task ]

            let! _ = (Task.WhenAll(publishers)).WaitAsync(TimeSpan.FromSeconds 10.0) |> fun t -> task { try do! t with _ -> () }
            for t in publishers do Assert.True(t.IsCompletedSuccessfully, "publish stuck or failed")

            let! results = Task.WhenAll(subs).WaitAsync(TimeSpan.FromSeconds 10.0)
            let lists = results |> Array.map (function Ok l -> l | Error e -> failwith e)

            for l in lists do
                Assert.Equal(l.Length, (List.distinct l).Length)
                for p in 1..3 do
                    let mine = l |> List.filter (fun (q, _) -> q = p) |> List.map snd
                    Assert.Equal<int list>(List.sort mine, mine)

            // Same relative order across subscribers.
            for a in lists do
                for b in lists do
                    let common = a |> List.filter (fun x -> List.contains x b)
                    let commonB = b |> List.filter (fun x -> List.contains x a)
                    Assert.Equal<(int * int) list>(common, commonB)
    }
