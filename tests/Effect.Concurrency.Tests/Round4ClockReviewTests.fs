/// Round 4 review: Clock, Scope, TestClock.
module Eff.Tests.Round4ClockReviewTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

/// A SynchronizationContext that posts every continuation to the thread pool, like the
/// contexts of UI frameworks or some test runners.
type PostingContext() =
    inherit SynchronizationContext()
    override this.Post(d, state) =
        ThreadPool.QueueUserWorkItem(fun _ ->
            SynchronizationContext.SetSynchronizationContext this
            d.Invoke state) |> ignore
    override this.CreateCopy() = this :> SynchronizationContext

[<Fact>]
let ``R4 Advance never moves the clock backwards when a woken sleeper advances it further`` () =
    task {
        let clock = TestClock()
        let t0 = clock.Now
        let run =
            effect {
                do! Effect.sleep 1000
                // A woken sleeper (resumed synchronously by Advance) drives the clock further.
                clock.Advance(TimeSpan.FromSeconds 20.0)
                return ()
            }
            |> Clock.withClock clock
            |> Effect.run ()
        let! _ = clock.WaitForSleepers 1
        clock.Advance(TimeSpan.FromSeconds 10.0)
        let! (_: Result<unit, string>) = run.WaitAsync(TimeSpan.FromSeconds 10.0)
        // Time was at t0+21s inside the sleeper; the outer Advance(10s) must not take it back to t0+10s.
        Assert.True(clock.Now >= t0.AddSeconds 21.0, sprintf "Now = %O, expected >= %O" clock.Now (t0.AddSeconds 21.0))
    }

[<Fact>]
let ``R4 concurrent Advance calls add up`` () =
    task {
        let clock = TestClock()
        let t0 = clock.Now
        let n = 20000
        let go = new ManualResetEventSlim(false)
        let worker () =
            Task.Run(fun () ->
                go.Wait()
                for _ in 1..n do clock.Advance(TimeSpan.FromMilliseconds 1.0))
        let a = worker ()
        let b = worker ()
        go.Set()
        do! Task.WhenAll(a, b).WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(t0.AddMilliseconds(float (2 * n)), clock.Now)
    }

[<Fact>]
let ``R4 Advance past chained sleeps runs them all under a SynchronizationContext`` () =
    task {
        let clock = TestClock()
        let mutable ticks = 0
        let program: Effect<unit, string, int> =
            effect {
                for _ in 1..3 do
                    do! Effect.sleep 1000
                    ticks <- ticks + 1
                return ticks
            }
        let previous = SynchronizationContext.Current
        let run =
            try
                SynchronizationContext.SetSynchronizationContext(PostingContext())
                program |> Clock.withClock clock |> Effect.run ()
            finally
                SynchronizationContext.SetSynchronizationContext previous
        let! _ = clock.WaitForSleepers 1
        clock.Advance(TimeSpan.FromSeconds 3.0)
        // Advance(3s) covers all three sleeps; with the real clock 3s are enough for all three.
        let! r = run.WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Ok 3, r)
    }

[<Fact>]
let ``R4 a slightly negative duration behaves the same on both clocks`` () =
    task {
        // e.g. deadline - now computed a fraction of a millisecond too late
        let d = TimeSpan.FromTicks -5000L
        let! live = ((Effect.sleepTimeSpan d : Effect<unit, string, unit>) |> Effect.run ()).WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Ok(), live)
        let clock = TestClock()
        let! virt = ((Effect.sleepTimeSpan d : Effect<unit, string, unit>) |> Clock.withClock clock |> Effect.run ()).WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Ok(), virt)
    }

[<Fact>]
let ``R4 withClock does not leak into a waiter it resumes`` () =
    task {
        let clock = TestClock()
        let tcs = TaskCompletionSource<unit>()
        let waiter =
            task {
                do! tcs.Task
                return Clock.current ()
            }
        let! (_: Result<unit, string>) =
            Effect.tryCatch (fun () -> tcs.SetResult()) (fun _ -> "x")
            |> Clock.withClock clock
            |> Effect.run ()
        let! seen = waiter.WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Same(Clock.live, seen)
    }

[<Fact>]
let ``R4 schedule whileInput stops as soon as the predicate fails`` () =
    task {
        let mutable runs = 0
        let! r =
            Effect.tryCatch (fun () -> runs <- runs + 1; runs) (fun _ -> 0)
            |> Effect.flatMap (fun n -> Effect.fail n : Effect<unit, int, unit>)
            |> EffectSchedule.retry (Schedule.recurs 10 |> Schedule.whileInput (fun n -> n < 3))
            |> Effect.run ()
        Assert.Equal(Error 3, r)
        Assert.Equal(3, runs)
    }
