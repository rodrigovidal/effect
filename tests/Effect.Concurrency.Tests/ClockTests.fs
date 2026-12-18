module Eff.Tests.ClockTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private ms (n: float) = TimeSpan.FromMilliseconds n

[<Fact>]
let ``retry with backoff waits on the test clock, not on real time`` () =
    task {
        let clock = TestClock()
        let mutable attempts = 0

        let flaky: Effect<unit, string, int> =
            effect {
                attempts <- attempts + 1
                if attempts < 4 then return! Effect.fail "down" else return attempts
            }

        // 1 s, 2 s, 4 s of backoff: about two hours of real time would fail the test.
        let run =
            flaky
            |> EffectSchedule.retry (Schedule.exponential (TimeSpan.FromSeconds 1.0))
            |> Clock.withClock clock
            |> Effect.run ()

        for delay in [ 1.0; 2.0; 4.0 ] do
            let! sleeping = clock.WaitForSleepers(1)
            Assert.True(sleeping)
            Assert.False(run.IsCompleted)
            clock.Advance(TimeSpan.FromSeconds delay)

        let! result = run
        Assert.Equal(Ok 4, result)
    }

[<Fact>]
let ``timeout measures its limit on the test clock`` () =
    task {
        let clock = TestClock()

        let run =
            Effect.sleep 60_000
            |> EffectConcurrency.timeout (TimeSpan.FromSeconds 1.0)
            |> Clock.withClock clock
            |> Effect.run ()

        // The timer and the work both sleep on the clock.
        let! sleeping = clock.WaitForSleepers(2)
        Assert.True(sleeping)
        clock.Advance(TimeSpan.FromSeconds 1.0)

        let! result = run
        Assert.Equal((Ok None: Result<unit option, string>), result)
        Assert.Equal(0, clock.PendingSleepCount)
    }

[<Fact>]
let ``forked fibers inherit the clock`` () =
    task {
        let clock = TestClock()

        let program: Effect<unit, string, int> =
            effect {
                let! fiber = EffectConcurrency.forkEffect (effect {
                    do! Effect.sleep 5_000
                    return 7
                })

                return! Fiber.join fiber
            }

        let run = program |> Clock.withClock clock |> Effect.run ()
        let! sleeping = clock.WaitForSleepers(1)
        Assert.True(sleeping)
        clock.AdvanceByMillis 5_000

        let! result = run
        Assert.Equal(Ok 7, result)
    }

[<Fact>]
let ``throttle waits on the test clock`` () =
    task {
        let clock = TestClock()

        let run =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.throttle (TimeSpan.FromHours 1.0)
            |> Stream.runCollect
            |> Clock.withClock clock
            |> Effect.run ()

        for _ in 1..3 do
            let! sleeping = clock.WaitForSleepers(1)
            Assert.True(sleeping)
            clock.Advance(TimeSpan.FromHours 1.0)

        let! result = run
        Assert.Equal((Ok [ 1; 2; 3 ]: Result<int list, string>), result)
    }

[<Fact>]
let ``Clock.now reads the current clock`` () =
    task {
        let clock = TestClock()
        clock.Set(DateTimeOffset(2030, 1, 2, 3, 4, 5, TimeSpan.Zero))

        let! virtualNow = Clock.now<unit, string> |> Clock.withClock clock |> Effect.run ()
        Assert.Equal(Ok(DateTimeOffset(2030, 1, 2, 3, 4, 5, TimeSpan.Zero)), virtualNow)

        let before = DateTimeOffset.UtcNow
        let! liveNow = Clock.now<unit, string> |> Effect.run ()
        let after = DateTimeOffset.UtcNow

        match liveNow with
        | Ok now -> Assert.True(before <= now && now <= after)
        | Error e -> failwith e
    }

[<Fact>]
let ``withClock does not leak outside the effect it wraps`` () =
    task {
        let clock = TestClock()
        let! inside = Effect.fromTask (fun () -> Task.FromResult(Clock.current ())) |> Clock.withClock clock |> Effect.run ()
        Assert.Equal<Result<IClock, string>>(Ok(clock :> IClock), inside)
        Assert.Same(Clock.live, Clock.current ())

        // An effect that suspends keeps the clock after resuming, and still doesn't leak.
        let! afterAwait =
            effect {
                do! Effect.fromTask (fun () -> task { do! Task.Delay 1 })
                return Clock.current ()
            }
            |> Clock.withClock clock
            |> Effect.run ()

        Assert.Equal<Result<IClock, string>>(Ok(clock :> IClock), afterAwait)
        Assert.Same(Clock.live, Clock.current ())
    }

[<Fact>]
let ``an infinite sleep on the test clock ends only when cancelled`` () =
    task {
        let clock = TestClock()
        use cts = new CancellationTokenSource()
        let run = Effect.sleep -1 |> Clock.withClock clock |> Effect.runWithCancellation () cts.Token

        clock.Advance(TimeSpan.FromDays 10_000.0)
        do! Task.Delay 20
        Assert.False(run.IsCompleted)

        cts.Cancel()
        let! ex = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> run :> Task)
        Assert.NotNull(ex)
    }

[<Fact>]
let ``fromTimeProvider reads the provider`` () =
    task {
        let clock = Clock.fromTimeProvider TimeProvider.System
        let before = DateTimeOffset.UtcNow
        let! now = Clock.now<unit, string> |> Clock.withClock clock |> Effect.run ()

        match now with
        | Ok now -> Assert.True(now >= before)
        | Error e -> failwith e

        let! slept = Effect.sleepTimeSpan (ms 1.0) |> Clock.withClock clock |> Effect.run ()
        Assert.Equal((Ok(): Result<unit, string>), slept)
    }

[<Fact>]
let ``the test clock rejects the durations Task.Delay rejects`` () =
    task {
        let clock = TestClock()
        let negative: Effect<unit, string, unit> = Effect.sleepTimeSpan (TimeSpan.FromSeconds -1.0) |> Clock.withClock clock
        let! _ = Assert.ThrowsAsync<ArgumentOutOfRangeException>(fun () -> Effect.run () negative :> Task)

        // timeout fails the same way on both clocks, before its work starts.
        let mutable started = false
        let work: Effect<unit, string, unit> = effect { started <- true }

        for clockUsed in [ Clock.live; clock :> IClock ] do
            let limited = work |> EffectConcurrency.timeout (TimeSpan.FromSeconds -1.0) |> Clock.withClock clockUsed
            let! _ = Assert.ThrowsAsync<ArgumentOutOfRangeException>(fun () -> Effect.run () limited :> Task)
            ()

        Assert.False(started)
    }

[<Fact>]
let ``timeout reports a clock whose timer fails, instead of timing out`` () =
    task {
        let broken =
            { new IClock with
                member _.Now = DateTimeOffset.UtcNow
                member _.Sleep(_, _) = Task.FromException(InvalidOperationException "broken timer") }

        let limited: Effect<unit, string, unit option> =
            // The work waits without the clock, so only the timer can fail.
            Effect(fun _ ct -> task {
                do! Task.Delay(-1, ct)
                return Ok()
            })
            |> EffectConcurrency.timeout (TimeSpan.FromSeconds 1.0)
            |> Clock.withClock broken

        let! ex = Assert.ThrowsAsync<InvalidOperationException>(fun () -> Effect.run () limited :> Task)
        Assert.Equal("broken timer", ex.Message)
    }
