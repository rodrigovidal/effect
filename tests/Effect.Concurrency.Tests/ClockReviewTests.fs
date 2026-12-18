/// Regression tests for bugs found by the independent review of Clock, Scope and TestClock.
module Eff.Tests.ClockReviewTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

[<Fact>]
let ``P1 one Advance past several sleeps runs them all, like real time`` () =
    task {
        let clock = TestClock()
        let mutable ticks = 0
        let program: Effect<unit, string, int> =
            effect {
                for _ in 1..5 do
                    do! Effect.sleep 1000
                    ticks <- ticks + 1
                return ticks
            }
        let run = program |> Clock.withClock clock |> Effect.run ()
        let! _ = clock.WaitForSleepers 1
        clock.Advance(TimeSpan.FromSeconds 5.0)
        // Sleepers wake synchronously: everything due has run when Advance returns.
        Assert.Equal(5, ticks)
        Assert.True(run.IsCompleted)
    }

[<Fact>]
let ``P1b repeat spaced 1s with Advance 3s runs 3 times`` () =
    task {
        let clock = TestClock()
        let mutable n = 0
        let run =
            Effect.tryCatch (fun () -> n <- n + 1) (fun _ -> "x")
            |> EffectSchedule.repeat (Schedule.spacedN (TimeSpan.FromSeconds 1.0) 3)
            |> Clock.withClock clock
            |> Effect.run ()
        let! _ = clock.WaitForSleepers 1
        clock.Advance(TimeSpan.FromSeconds 3.0)
        // Sleepers wake synchronously: everything due has run when Advance returns.
        Assert.Equal(4, n)
        Assert.True(run.IsCompleted)
    }

[<Fact>]
let ``P2 a woken sleeper sees its wake time`` () =
    task {
        let clock = TestClock()
        let t0 = clock.Now
        let run =
            effect {
                do! Effect.sleep 1000
                return! Clock.now
            }
            |> Clock.withClock clock
            |> Effect.run ()
        let! _ = clock.WaitForSleepers 1
        clock.Advance(TimeSpan.FromSeconds 10.0)
        let! r = run
        Assert.Equal((Ok(t0.AddSeconds 1.0): Result<DateTimeOffset, string>), r)
    }

[<Fact>]
let ``P3 sub-millisecond sleep behaves the same on both clocks`` () =
    task {
        let d = TimeSpan.FromTicks 5000L
        let! live = ((Effect.sleepTimeSpan d : Effect<unit,string,unit>) |> Effect.run ()).WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Ok(), live)
        let clock = TestClock()
        let virt = (Effect.sleepTimeSpan d : Effect<unit,string,unit>) |> Clock.withClock clock |> Effect.run ()
        Assert.True(virt.IsCompleted, "test clock")
    }

[<Fact>]
let ``P4 clock survives stack hops`` () =
    task {
        let clock = TestClock()
        let rec loop n : Effect<unit, string, IClock> =
            if n = 0 then Effect.fromTask (fun () -> Task.FromResult(Clock.current ()))
            else Effect.succeed () |> Effect.flatMap (fun () -> loop (n - 1))
        let! r = loop 200_000 |> Clock.withClock clock |> Effect.run ()
        Assert.Equal<Result<IClock, string>>(Ok(clock :> IClock), r)
        Assert.Same(Clock.live, Clock.current ())
    }

[<Fact>]
let ``P5 no leak into the advancing thread`` () =
    task {
        let clock = TestClock()
        let run = (Effect.sleep 1000 : Effect<unit,string,unit>) |> Clock.withClock clock |> Effect.run ()
        let! _ = clock.WaitForSleepers 1
        clock.Advance(TimeSpan.FromSeconds 1.0)
        Assert.Same(Clock.live, Clock.current ())
        let! _ = run
        Assert.Same(Clock.live, Clock.current ())
    }

[<Fact>]
let ``P6 finalizers racing close run exactly once`` () =
    task {
        for _ in 1..200 do
            let mutable attempts = 0
            let mutable runs = 0
            let mutable scopeRef = Unchecked.defaultof<Scope<unit, string>>
            let! _ =
                Effect.scoped (fun (scope: Scope<unit, string>) ->
                    scopeRef <- scope
                    Effect.unit)
                |> Effect.run ()
            ()
        // concurrent: register from another thread while the scope closes
        for _ in 1..200 do
            let runs = ref 0
            let attempts = ref 0
            let started = TaskCompletionSource()
            let mutable bg = Task.CompletedTask
            let! _ =
                Effect.scoped (fun (scope: Scope<unit, string>) ->
                    bg <- Task.Run(fun () ->
                        task {
                            started.SetResult()
                            for _ in 1..200 do
                                Interlocked.Increment(attempts) |> ignore
                                try
                                    let! _ =
                                        Scope.addFinalizer (Effect.fromTask (fun () -> task { Interlocked.Increment(runs) |> ignore })) scope
                                        |> Effect.run ()
                                    ()
                                with :? ObjectDisposedException -> ()
                        } :> Task)
                    Effect.fromTask (fun () -> task { do! started.Task }))
                |> Effect.run ()
            do! bg
            Assert.Equal(attempts.Value, runs.Value)
    }

[<Fact>]
let ``P7 acquireDisposable with a null resource`` () =
    task {
        let! r =
            Effect.scoped (fun scope ->
                Scope.acquireDisposable (Effect.succeed (null: IDisposable)) scope |> Effect.map ignore)
            |> Effect.run ()
        Assert.Equal((Ok(): Result<unit, string>), r)
    }

[<Fact>]
let ``P8 work of 3s finishes within a 5s timeout after Advance 5s`` () =
    task {
        let clock = TestClock()
        let work: Effect<unit, string, int> =
            effect {
                do! Effect.sleep 1000
                do! Effect.sleep 1000
                do! Effect.sleep 1000
                return 42
            }
        let run = work |> EffectConcurrency.timeout (TimeSpan.FromSeconds 5.0) |> Clock.withClock clock |> Effect.run ()
        let! _ = clock.WaitForSleepers 2
        clock.Advance(TimeSpan.FromSeconds 5.0)
        let! r = run
        Assert.Equal("Ok (Some 42)", sprintf "%A" r)
    }
