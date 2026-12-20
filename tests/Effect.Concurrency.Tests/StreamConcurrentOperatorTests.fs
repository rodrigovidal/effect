module Eff.Tests.StreamConcurrentOperatorTests

open System
open System.Collections.Concurrent
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

type OpError = Failed of string

let private run (eff: Effect<unit, OpError, 'A>) = Effect.run () eff

/// Waits (up to 5 s) until condition holds.
let private eventually (condition: unit -> bool) =
    task {
        let mutable waited = 0

        while not (condition ()) && waited < 5000 do
            do! Task.Delay 1
            waited <- waited + 1

        Assert.True(condition (), "the condition never held")
    }

/// A stream that never ends until cancelled, counting how many are running.
let private hanging (running: int ref) : Stream<unit, OpError, int> =
    Stream.fromEffect (
        Effect(fun _ ct ->
            task {
                Interlocked.Increment(&running.contents) |> ignore

                try
                    do! Task.Delay(Timeout.Infinite, ct)
                    return Ok 0
                finally
                    Interlocked.Decrement(&running.contents) |> ignore
            })
    )

// ── flatMapPar ──────────────────────────────────────────────────

[<Fact>]
let ``flatMapPar emits every item of every inner stream`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.flatMapPar 2 (fun i -> Stream.fromList [ i * 10; i * 10 + 1 ])
            |> Stream.runCollect
            |> run

        match result with
        | Ok items -> Assert.Equal<int list>([ 10; 11; 20; 21; 30; 31 ], List.sort items)
        | Error e -> failwith $"{e}"
    }

[<Fact>]
let ``flatMapPar keeps the order within each inner stream`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3; 4 ]
            |> Stream.flatMapPar 4 (fun i -> Stream.fromList [ for k in 0..20 -> i * 100 + k ] |> Stream.mapEffect (fun x -> Effect.sleep 1 |> Effect.map (fun () -> x)))
            |> Stream.runCollect
            |> run

        match result with
        | Ok items ->
            for i in 1..4 do
                let mine = items |> List.filter (fun x -> x / 100 = i)
                Assert.Equal<int list>([ for k in 0..20 -> i * 100 + k ], mine)
        | Error e -> failwith $"{e}"
    }

[<Fact>]
let ``flatMapPar runs at most maxParallel inner streams at once`` () =
    task {
        let running = ref 0
        let peak = ref 0

        let inner (i: int) =
            Stream.fromEffect (
                Effect(fun _ _ ->
                    task {
                        let now = Interlocked.Increment(&running.contents)
                        lock peak (fun () -> peak.Value <- max peak.Value now)
                        do! Task.Delay 5
                        Interlocked.Decrement(&running.contents) |> ignore
                        return Ok i
                    })
            )

        let! result = Stream.range 0 12 |> Stream.flatMapPar 3 inner |> Stream.runCount |> run

        Assert.Equal(Ok 12, result)
        Assert.True(peak.Value <= 3, $"peak {peak.Value}")
        Assert.True(peak.Value >= 2, $"peak {peak.Value}: the streams never overlapped")
    }

[<Fact>]
let ``flatMapPar: a failing inner stream cancels the others and ends with its error`` () =
    task {
        let running = ref 0

        let! result =
            Stream.fromList [ 0; 1; 2 ]
            |> Stream.flatMapPar 3 (fun i ->
                if i = 2 then
                    Stream.fromEffect (Effect.sleep 5)
                    |> Stream.flatMap (fun () -> Stream.fail (Failed "inner"))
                else
                    hanging running)
            |> Stream.runDrain
            |> run

        Assert.Equal(Error(Failed "inner"), result)
        Assert.Equal(0, running.Value)
    }

[<Fact>]
let ``flatMapPar: an upstream failure cancels the inner streams`` () =
    task {
        let running = ref 0

        let! result =
            Stream.concat (Stream.fromList [ 1; 2 ]) (Stream.fromEffect (Effect.sleep 5) |> Stream.flatMap (fun () -> Stream.fail (Failed "upstream")))
            |> Stream.flatMapPar 4 (fun _ -> hanging running)
            |> Stream.runDrain
            |> run

        Assert.Equal(Error(Failed "upstream"), result)
        Assert.Equal(0, running.Value)
    }

[<Fact>]
let ``flatMapPar: when the consumer stops, every inner stream is cancelled`` () =
    task {
        let running = ref 0

        let! result =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.flatMapPar 3 (fun i -> if i = 3 then Stream.succeed 42 else hanging running)
            |> Stream.runHead
            |> run

        Assert.Equal(Ok(Some 42), result)
        Assert.Equal(0, running.Value)
    }

[<Fact>]
let ``flatMapPar: an inner defect wins over a typed error and nothing outlives the stream`` () =
    task {
        let running = ref 0

        let! result =
            Stream.fromList [ 1; 2 ]
            |> Stream.flatMapPar 2 (fun i ->
                if i = 1 then
                    Stream.fromEffect (Effect(fun _ _ -> task { return raise (InvalidOperationException "boom") }))
                else
                    hanging running)
            |> Stream.runDrain
            |> run
            |> fun t ->
                task {
                    try
                        let! r = t
                        return Choice1Of2 r
                    with ex ->
                        return Choice2Of2 ex
                }

        match result with
        | Choice2Of2(:? InvalidOperationException) -> ()
        | other -> failwith $"expected the defect, got {other}"

        Assert.Equal(0, running.Value)
    }

[<Fact>]
let ``flatMapPar rejects maxParallel below 1`` () =
    task {
        let! ex =
            Assert.ThrowsAnyAsync<ArgumentOutOfRangeException>(fun () ->
                Stream.fromList [ 1 ] |> Stream.flatMapPar 0 Stream.succeed |> Stream.runDrain |> run :> Task)

        Assert.Equal("maxParallel", ex.ParamName)
    }

// ── groupedWithin ───────────────────────────────────────────────

[<Fact>]
let ``groupedWithin groups by size when the items come quickly`` () =
    task {
        let! result =
            Stream.fromList [ 1..5 ]
            |> Stream.groupedWithin 2 (TimeSpan.FromSeconds 10.0)
            |> Stream.runCollect
            |> run

        Assert.Equal(Ok [ [ 1; 2 ]; [ 3; 4 ]; [ 5 ] ], result)
    }

[<Fact>]
let ``groupedWithin emits a partial group once the time is up`` () =
    task {
        let clock = TestClock()
        let groups = ConcurrentQueue<int list>()

        let upstream: Stream<unit, OpError, int> =
            Stream.concat (Stream.succeed 1) (Stream.fromEffect (clock.Sleep 1000) |> Stream.map (fun () -> 2))

        let running =
            upstream
            |> Stream.groupedWithin 10 (TimeSpan.FromMilliseconds 100.0)
            |> Stream.runForEach groups.Enqueue
            |> Clock.withClock clock
            |> run

        // The group's timer and the upstream's sleep.
        let! sleeping = clock.WaitForSleepers(2)
        Assert.True(sleeping)
        clock.AdvanceByMillis 100
        do! eventually (fun () -> groups.Count = 1)

        clock.AdvanceByMillis 900
        let! result = running

        Assert.Equal(Ok(), result)
        Assert.Equal<int list list>([ [ 1 ]; [ 2 ] ], List.ofSeq groups)
    }

[<Fact>]
let ``groupedWithin emits the partial group before the failure`` () =
    task {
        let groups = ConcurrentQueue<int list>()

        let! result =
            Stream.concat (Stream.fromList [ 1; 2; 3 ]) (Stream.fail (Failed "late"))
            |> Stream.groupedWithin 10 (TimeSpan.FromSeconds 10.0)
            |> Stream.runForEach groups.Enqueue
            |> run

        Assert.Equal(Error(Failed "late"), result)
        Assert.Equal<int list list>([ [ 1; 2; 3 ] ], List.ofSeq groups)
    }

[<Fact>]
let ``groupedWithin: when the consumer stops, the upstream is cancelled`` () =
    task {
        let! result =
            Stream.repeatEffect (Effect.succeed 1)
            |> Stream.groupedWithin 3 (TimeSpan.FromSeconds 10.0)
            |> Stream.runHead
            |> run

        Assert.Equal(Ok(Some [ 1; 1; 1 ]), result)
    }

[<Fact>]
let ``groupedWithin rejects a size below 1 and a duration that isn't positive`` () =
    task {
        let! bySize =
            Assert.ThrowsAnyAsync<ArgumentOutOfRangeException>(fun () ->
                Stream.fromList [ 1 ] |> Stream.groupedWithin 0 (TimeSpan.FromSeconds 1.0) |> Stream.runDrain |> run :> Task)

        let! byTime =
            Assert.ThrowsAnyAsync<ArgumentOutOfRangeException>(fun () ->
                Stream.fromList [ 1 ] |> Stream.groupedWithin 2 TimeSpan.Zero |> Stream.runDrain |> run :> Task)

        Assert.Equal("size", bySize.ParamName)
        Assert.Equal("within", byTime.ParamName)
    }

// ── debounce ────────────────────────────────────────────────────

[<Fact>]
let ``debounce keeps the last item of a burst`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.debounce (TimeSpan.FromSeconds 10.0)
            |> Stream.runCollect
            |> run

        Assert.Equal(Ok [ 3 ], result)
    }

[<Fact>]
let ``debounce emits an item once the upstream is quiet long enough`` () =
    task {
        let clock = TestClock()
        let items = ConcurrentQueue<int>()

        let upstream: Stream<unit, OpError, int> =
            Stream.concat (Stream.fromList [ 1; 2 ]) (Stream.fromEffect (clock.Sleep 1000) |> Stream.map (fun () -> 3))

        let running =
            upstream
            |> Stream.debounce (TimeSpan.FromMilliseconds 100.0)
            |> Stream.runForEach items.Enqueue
            |> Clock.withClock clock
            |> run

        let! sleeping = clock.WaitForSleepers(2)
        Assert.True(sleeping)
        clock.AdvanceByMillis 100
        do! eventually (fun () -> items.Count = 1)

        clock.AdvanceByMillis 900
        let! result = running

        Assert.Equal(Ok(), result)
        Assert.Equal<int list>([ 2; 3 ], List.ofSeq items)
    }

[<Fact>]
let ``debounce emits the pending item before the failure`` () =
    task {
        let items = ConcurrentQueue<int>()

        let! result =
            Stream.concat (Stream.fromList [ 1; 2 ]) (Stream.fail (Failed "late"))
            |> Stream.debounce (TimeSpan.FromSeconds 10.0)
            |> Stream.runForEach items.Enqueue
            |> run

        Assert.Equal(Error(Failed "late"), result)
        Assert.Equal<int list>([ 2 ], List.ofSeq items)
    }

// ── retry and repeat ────────────────────────────────────────────

/// A stream that emits 1, then fails with a typed error on its first failures runs, then emits 2.
let private flaky (failures: int) (runs: int ref) : Stream<unit, OpError, int> =
    Stream.concat
        (Stream.succeed 1)
        (Stream.fromEffect (
            Effect(fun _ _ ->
                let n = Interlocked.Increment(&runs.contents)
                Task.FromResult(if n <= failures then Error(Failed $"run {n}") else Ok 2))
        ))

[<Fact>]
let ``retry runs the stream again from the start after a typed error`` () =
    task {
        let runs = ref 0
        let! result = flaky 2 runs |> Stream.retry (Schedule.recurs 3) |> Stream.runCollect |> run

        Assert.Equal(Ok [ 1; 1; 1; 2 ], result)
        Assert.Equal(3, runs.Value)
    }

[<Fact>]
let ``retry gives up with the last error when the schedule is done`` () =
    task {
        let runs = ref 0
        let! result = flaky 5 runs |> Stream.retry (Schedule.recurs 2) |> Stream.runDrain |> run

        Assert.Equal(Error(Failed "run 3"), result)
        Assert.Equal(3, runs.Value)
    }

[<Fact>]
let ``retry doesn't run again once the consumer has stopped`` () =
    task {
        let runs = ref 0
        let! result = flaky 5 runs |> Stream.take 1 |> Stream.retry (Schedule.recurs 3) |> Stream.runCollect |> run

        Assert.Equal(Ok [ 1 ], result)
        Assert.Equal(0, runs.Value)
    }

[<Fact>]
let ``retry waits the schedule's delay on the clock`` () =
    task {
        let clock = TestClock()
        let runs = ref 0

        let running =
            flaky 1 runs
            |> Stream.retry (Schedule.spaced (TimeSpan.FromSeconds 5.0))
            |> Stream.runCollect
            |> Clock.withClock clock
            |> run

        let! sleeping = clock.WaitForSleepers(1)
        Assert.True(sleeping)
        Assert.Equal(1, runs.Value)
        clock.AdvanceByMillis 5000

        let! result = running
        Assert.Equal(Ok [ 1; 1; 2 ], result)
    }

[<Fact>]
let ``retry doesn't retry a defect`` () =
    task {
        let runs = ref 0

        let dying: Stream<unit, OpError, int> =
            Stream.fromEffect (
                Effect(fun _ _ ->
                    Interlocked.Increment(&runs.contents) |> ignore
                    raise (InvalidOperationException "boom"))
            )

        let! _ = Assert.ThrowsAsync<InvalidOperationException>(fun () -> dying |> Stream.retry (Schedule.recurs 3) |> Stream.runDrain |> run :> Task)
        Assert.Equal(1, runs.Value)
    }

[<Fact>]
let ``repeat runs the stream again after it ends, as long as the schedule continues`` () =
    task {
        let! result = Stream.fromList [ 1; 2 ] |> Stream.repeat (Schedule.recurs 2) |> Stream.runCollect |> run
        Assert.Equal(Ok [ 1; 2; 1; 2; 1; 2 ], result)
    }

[<Fact>]
let ``repeat stops at the first error`` () =
    task {
        let runs = ref 0
        let! result = flaky 2 runs |> Stream.repeat (Schedule.recurs 5) |> Stream.runCollect |> run

        Assert.Equal(Error(Failed "run 1"), result)
        Assert.Equal(1, runs.Value)
    }

[<Fact>]
let ``repeat stops once the consumer has stopped`` () =
    task {
        let! result = Stream.fromList [ 1; 2 ] |> Stream.repeat (Schedule.spaced TimeSpan.Zero) |> Stream.take 5 |> Stream.runCollect |> run
        Assert.Equal(Ok [ 1; 2; 1; 2; 1 ], result)
    }
