module Eff.Tests.ParallelTests

open System
open System.Diagnostics
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

type ParError =
    | Bad of int

/// An effect that waits ms (honouring cancellation) and then returns value.
let private delayed (ms: int) (value: 'A) : Effect<unit, ParError, 'A> =
    Effect(fun () ct ->
        task {
            do! Task.Delay(ms, ct)
            return Ok value
        })

[<Fact>]
let ``forEachPar returns results in input order`` () =
    task {
        // Later items finish first, so completion order is the reverse of input order.
        let! result =
            EffectConcurrency.forEachPar 4 [ 1..8 ] (fun i -> delayed ((9 - i) * 10) (i * 10))
            |> Effect.run ()

        Assert.Equal(Ok [ 10; 20; 30; 40; 50; 60; 70; 80 ], result)
    }

[<Fact>]
let ``forEachPar never runs more than maxParallel effects at once`` () =
    task {
        let mutable running = 0
        let mutable peak = 0

        let tracked (i: int) : Effect<unit, ParError, int> =
            Effect(fun () ct ->
                task {
                    let now = Interlocked.Increment(&running)
                    let mutable seen = Volatile.Read(&peak)

                    while now > seen && Interlocked.CompareExchange(&peak, now, seen) <> seen do
                        seen <- Volatile.Read(&peak)

                    do! Task.Delay(20, ct)
                    Interlocked.Decrement(&running) |> ignore
                    return Ok i
                })

        let! result = EffectConcurrency.forEachPar 3 [ 1..20 ] tracked |> Effect.run ()

        Assert.Equal(Ok [ 1..20 ], result)
        Assert.Equal(3, peak)
    }

[<Fact>]
let ``forEachPar runs effects in parallel`` () =
    task {
        let sw = Stopwatch.StartNew()
        let! result = EffectConcurrency.forEachPar 10 [ 1..10 ] (fun i -> delayed 200 i) |> Effect.run ()
        sw.Stop()

        Assert.Equal(Ok [ 1..10 ], result)
        // Sequentially this takes 2s; in parallel about 200ms.
        Assert.True(sw.ElapsedMilliseconds < 1000, $"took {sw.ElapsedMilliseconds}ms")
    }

[<Fact>]
let ``forEachPar runs synchronous effects in parallel too`` () =
    task {
        let threads = Collections.Concurrent.ConcurrentDictionary<int, bool>()
        use barrier = new Barrier(2)

        // Each effect blocks until another one reaches the barrier: only possible in parallel.
        let blocking (i: int) : Effect<unit, ParError, int> =
            Effect(fun () _ ->
                threads.[Environment.CurrentManagedThreadId] <- true
                let met = barrier.SignalAndWait(TimeSpan.FromSeconds 5.0)
                Task.FromResult(if met then Ok i else Error(Bad i)))

        let! result = EffectConcurrency.forEachPar 2 [ 1; 2 ] blocking |> Effect.run ()

        Assert.Equal(Ok [ 1; 2 ], result)
        Assert.Equal(2, threads.Count)
    }

[<Fact>]
let ``forEachPar fails with the first error and cancels the other effects`` () =
    task {
        let mutable cancelled = 0

        let item (i: int) : Effect<unit, ParError, int> =
            Effect(fun () ct ->
                task {
                    if i = 3 then
                        do! Task.Delay(20)
                        return Error(Bad 3)
                    else
                        try
                            do! Task.Delay(5000, ct)
                            return Ok i
                        with :? OperationCanceledException ->
                            Interlocked.Increment(&cancelled) |> ignore
                            return Ok -1
                })

        let sw = Stopwatch.StartNew()
        let! result = EffectConcurrency.forEachPar 5 [ 1..10 ] item |> Effect.run ()
        sw.Stop()

        Assert.Equal((Error(Bad 3): Result<int list, ParError>), result)
        // The four other running effects were cancelled; the five not started never ran.
        Assert.Equal(4, cancelled)
        Assert.True(sw.ElapsedMilliseconds < 2000, $"took {sw.ElapsedMilliseconds}ms")
    }

[<Fact>]
let ``forEachPar propagates a defect and cancels the other effects`` () =
    task {
        let mutable cancelled = 0

        let item (i: int) : Effect<unit, ParError, int> =
            Effect(fun () ct ->
                task {
                    if i = 1 then
                        do! Task.Delay(20)
                        return failwith "defect in item 1"
                    else
                        try
                            do! Task.Delay(5000, ct)
                            return Ok i
                        with :? OperationCanceledException ->
                            Interlocked.Increment(&cancelled) |> ignore
                            return Ok -1
                })

        let! ex =
            Assert.ThrowsAsync<exn>(fun () -> EffectConcurrency.forEachPar 3 [ 1..3 ] item |> Effect.run () :> Task)

        Assert.Equal("defect in item 1", ex.Message)
        Assert.Equal(2, cancelled)
    }

[<Fact>]
let ``forEachPar is cancelled with its parent`` () =
    task {
        use cts = new CancellationTokenSource()
        let running = EffectConcurrency.forEachPar 4 [ 1..4 ] (fun i -> delayed 5000 i) |> Effect.runWithCancellation () cts.Token

        do! Task.Delay 50
        cts.Cancel()

        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> running :> Task)
        ()
    }

[<Fact>]
let ``forEachPar on an empty list returns an empty list`` () =
    task {
        let! result = EffectConcurrency.forEachPar 4 [] (fun (i: int) -> delayed 1 i) |> Effect.run ()
        Assert.Equal((Ok []: Result<int list, ParError>), result)
    }

[<Fact>]
let ``forEachPar rejects maxParallel below 1`` () =
    task {
        let! _ =
            Assert.ThrowsAsync<ArgumentOutOfRangeException>(fun () ->
                EffectConcurrency.forEachPar 0 [ 1 ] (fun i -> delayed 1 i) |> Effect.run () :> Task)

        ()
    }

[<Fact>]
let ``collectAllPar runs a list of effects with bounded parallelism`` () =
    task {
        let! result =
            EffectConcurrency.collectAllPar 2 [ delayed 30 "a"; delayed 10 "b"; delayed 20 "c" ]
            |> Effect.run ()

        Assert.Equal(Ok [ "a"; "b"; "c" ], result)
    }
