module Eff.Tests.TestClockTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

type ClockError = TimedOut

// ── TestClock ───────────────────────────────────────────────────

[<Fact>]
let ``sleep resolves when clock is advanced`` () =
    task {
        let clock = TestClock()

        let program: Effect<unit, ClockError, string> =
            effect {
                do! clock.Sleep 1000
                return "done"
            }

        let resultTask = Effect.run () program

        let! hasSleepers = clock.WaitForSleepers(1)
        Assert.True(hasSleepers)

        clock.AdvanceByMillis 1000

        let! result = resultTask
        Assert.Equal(Ok "done", result)
    }

[<Fact>]
let ``sleep does not resolve before time`` () =
    task {
        let clock = TestClock()

        let mutable completed = false

        let program: Effect<unit, ClockError, unit> =
            effect {
                do! clock.Sleep 1000
                completed <- true
            }

        let resultTask = Effect.run () program

        let! hasSleepers = clock.WaitForSleepers(1)
        Assert.True(hasSleepers)

        clock.AdvanceByMillis 500
        do! Task.Delay(10) // let things settle
        Assert.False(completed)

        clock.AdvanceByMillis 500
        let! _ = resultTask
        Assert.True(completed)
    }

[<Fact>]
let ``multiple sleeps resolve in order`` () =
    task {
        let clock = TestClock()
        let mutable order = []

        let eff1: Effect<unit, ClockError, unit> =
            effect {
                do! clock.Sleep 100
                order <- order @ [ "100ms" ]
            }

        let eff2: Effect<unit, ClockError, unit> =
            effect {
                do! clock.Sleep 200
                order <- order @ [ "200ms" ]
            }

        let program: Effect<unit, ClockError, unit> =
            effect {
                let! _ = EffectConcurrency.zipPar eff1 eff2
                return ()
            }

        let resultTask = Effect.run () program

        let! hasSleepers = clock.WaitForSleepers(2)
        Assert.True(hasSleepers)

        clock.AdvanceByMillis 100
        do! Task.Delay(10)
        Assert.Equal<string list>([ "100ms" ], order)

        clock.AdvanceByMillis 100
        let! _ = resultTask
        Assert.Equal<string list>([ "100ms"; "200ms" ], order)
    }

[<Fact>]
let ``Now tracks current virtual time`` () =
    let clock = TestClock()
    let start = clock.Now

    clock.AdvanceByMillis 5000
    let after = clock.Now

    Assert.Equal(TimeSpan.FromMilliseconds 5000.0, after - start)

[<Fact>]
let ``Set jumps to specific time`` () =
    let clock = TestClock()
    let target = DateTimeOffset(2025, 6, 15, 12, 0, 0, TimeSpan.Zero)

    clock.Set target
    Assert.Equal(target, clock.Now)

[<Fact>]
let ``PendingSleepCount tracks waiters`` () =
    task {
        let clock = TestClock()

        let program: Effect<unit, ClockError, unit> =
            effect {
                let! _ =
                    EffectConcurrency.zipPar
                        (clock.Sleep 100)
                        (clock.Sleep 200)
                return ()
            }

        let resultTask = Effect.run () program

        let! hasSleepers = clock.WaitForSleepers(2)
        Assert.True(hasSleepers)
        Assert.Equal(2, clock.PendingSleepCount)

        clock.AdvanceByMillis 100
        do! Task.Delay(10)
        Assert.Equal(1, clock.PendingSleepCount)

        clock.AdvanceByMillis 100
        let! _ = resultTask
        Assert.Equal(0, clock.PendingSleepCount)
    }

[<Fact>]
let ``an infinite sleep is pending until it is cancelled`` () =
    task {
        let clock = TestClock()
        use cts = new CancellationTokenSource()

        let resultTask: Task<Result<unit, unit>> =
            clock.SleepTimeSpan Timeout.InfiniteTimeSpan
            |> Effect.runWithCancellation () cts.Token

        let! hasSleeper = clock.WaitForSleepers(1)
        Assert.True(hasSleeper)
        Assert.Equal(1, clock.PendingSleepCount)

        // No amount of virtual time wakes it.
        clock.Advance(TimeSpan.FromDays 365.0)
        Assert.Equal(1, clock.PendingSleepCount)
        Assert.False(resultTask.IsCompleted)

        cts.Cancel()
        let! ex = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> resultTask :> Task)
        Assert.NotNull(ex)
        Assert.Equal(0, clock.PendingSleepCount)
    }

[<Fact>]
let ``TestClock works with retry schedule`` () =
    task {
        let clock = TestClock()
        let mutable attempts = 0

        let eff: Effect<unit, ClockError, int> =
            Effect(fun () _ ->
                task {
                    attempts <- attempts + 1
                    if attempts < 3 then
                        return Error TimedOut
                    else
                        return Ok 42
                })

        // Use clock.Sleep for delays between retries
        let schedule: Schedule<ClockError> =
            { Step = fun _ n ->
                if n < 5 then Continue(TimeSpan.FromMilliseconds 100.0)
                else Done }

        // Retry with real schedule but TestClock sleeps
        let program: Effect<unit, ClockError, int> =
            Effect(fun r ct ->
                task {
                    let mutable attempt = 0
                    let mutable result = Unchecked.defaultof<Result<int, ClockError>>
                    let mutable keepGoing = true

                    while keepGoing do
                        let (Effect f) = eff
                        let! res = f r ct
                        result <- res

                        match res with
                        | Ok _ -> keepGoing <- false
                        | Error e ->
                            match schedule.Step e attempt with
                            | Continue delay ->
                                let (Effect sleepF) = clock.SleepTimeSpan delay
                                let! _ = sleepF r ct
                                attempt <- attempt + 1
                            | Done -> keepGoing <- false

                    return result
                })

        let resultTask = Effect.run () program

        // First attempt fails, sleeper registered
        let! has1 = clock.WaitForSleepers(1)
        Assert.True(has1)
        Assert.Equal(1, attempts)

        // Advance past first retry delay
        clock.AdvanceByMillis 100

        // Second attempt fails, sleeper registered
        let! has2 = clock.WaitForSleepers(1)
        Assert.True(has2)
        Assert.Equal(2, attempts)

        // Advance past second retry delay
        clock.AdvanceByMillis 100

        // Third attempt succeeds
        let! result = resultTask
        Assert.Equal(Ok 42, result)
        Assert.Equal(3, attempts)
    }

// ── Stream.merge ────────────────────────────────────────────────

[<Fact>]
let ``merge interleaves two streams`` () =
    task {
        let s1 = Stream.fromList [ 1; 2; 3 ]
        let s2 = Stream.fromList [ 10; 20; 30 ]

        let! result =
            Stream.merge s1 s2
            |> Stream.runCollect
            |> Effect.run ()

        match result with
        | Ok items ->
            // Both streams' items should be present (order may vary due to concurrency)
            let sorted = items |> List.sort
            Assert.Equal<int list>([ 1; 2; 3; 10; 20; 30 ], sorted)
        | Error e -> failwith $"Expected Ok, got Error: {e}"
    }

[<Fact>]
let ``merge propagates error from first stream`` () =
    task {
        let s1: Stream<unit, ClockError, int> = Stream.fail TimedOut
        let s2 = Stream.fromList [ 1; 2; 3 ]

        let! result =
            Stream.merge s1 s2
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error TimedOut, result)
    }

[<Fact>]
let ``merge propagates error from second stream`` () =
    task {
        let s1 = Stream.fromList [ 1; 2; 3 ]
        let s2: Stream<unit, ClockError, int> = Stream.fail TimedOut

        let! result =
            Stream.merge s1 s2
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error TimedOut, result)
    }

[<Fact>]
let ``mergeAll merges multiple streams`` () =
    task {
        let s1 = Stream.fromList [ 1; 2 ]
        let s2 = Stream.fromList [ 10; 20 ]
        let s3 = Stream.fromList [ 100; 200 ]

        let! result =
            Stream.mergeAll [ s1; s2; s3 ]
            |> Stream.runCollect
            |> Effect.run ()

        match result with
        | Ok items ->
            let sorted = items |> List.sort
            Assert.Equal<int list>([ 1; 2; 10; 20; 100; 200 ], sorted)
        | Error e -> failwith $"Expected Ok, got Error: {e}"
    }

[<Fact>]
let ``mergeAll with empty list produces empty stream`` () =
    task {
        let! result =
            Stream.mergeAll []
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [], result)
    }

[<Fact>]
let ``merge with delayed streams interleaves correctly`` () =
    task {
        // Virtual time: advancing wakes the sleepers in time order, each resuming before the
        // clock moves on, so the interleaving doesn't depend on how loaded the machine is.
        let clock = TestClock()
        let sleep (ms: float) ct = (clock :> IClock).Sleep(TimeSpan.FromMilliseconds ms, ct)

        let s1: Stream<unit, ClockError, string> =
            Stream(fun _ ct emit ->
                task {
                    let! _ = emit "a1"
                    do! sleep 50.0 ct
                    let! _ = emit "a2"
                    return (Ok(): Result<unit, ClockError>)
                })

        let s2: Stream<unit, ClockError, string> =
            Stream(fun _ ct emit ->
                task {
                    do! sleep 25.0 ct
                    let! _ = emit "b1"
                    do! sleep 50.0 ct
                    let! _ = emit "b2"
                    return (Ok(): Result<unit, ClockError>)
                })

        let running =
            Stream.merge s1 s2
            |> Stream.runCollect
            |> Effect.run ()

        let! sleeping = clock.WaitForSleepers(2)
        Assert.True(sleeping)
        clock.AdvanceByMillis 100
        let! result = running

        match result with
        | Ok items ->
            // a1 first, then b1 (25ms), then a2 (50ms), then b2 (75ms)
            Assert.Equal<string list>([ "a1"; "b1"; "a2"; "b2" ], items)
        | Error e -> failwith $"Expected Ok, got Error: {e}"
    }

[<Fact>]
let ``duplicate sleep times are handled correctly`` () =
    task {
        let clock = TestClock()
        let mutable count = 0

        let eff1: Effect<unit, ClockError, unit> =
            effect {
                do! clock.Sleep 100
                count <- count + 1
            }

        let eff2: Effect<unit, ClockError, unit> =
            effect {
                do! clock.Sleep 100
                count <- count + 1
            }

        let program =
            effect {
                let! _ = EffectConcurrency.zipPar eff1 eff2
                return ()
            }

        let resultTask = Effect.run () program

        let! hasSleepers = clock.WaitForSleepers(2)
        Assert.True(hasSleepers)

        clock.AdvanceByMillis 100
        let! _ = resultTask
        Assert.Equal(2, count)
    }

[<Fact>]
let ``Advance with TimeSpan works`` () =
    task {
        let clock = TestClock()

        let program: Effect<unit, ClockError, string> =
            effect {
                do! clock.Sleep 500
                return "done"
            }

        let resultTask = Effect.run () program

        let! hasSleepers = clock.WaitForSleepers(1)
        Assert.True(hasSleepers)

        clock.Advance(System.TimeSpan.FromMilliseconds 500.0)

        let! result = resultTask
        Assert.Equal(Ok "done", result)
    }
