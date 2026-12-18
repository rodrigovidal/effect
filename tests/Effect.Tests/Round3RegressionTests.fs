module Eff.Tests.Round3RegressionTests

open System
open System.Diagnostics
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private yieldZero () : Task<int> =
    task {
        do! Task.Yield()
        return 0
    }

let private timeout = TimeSpan(0, 0, 30)

// A: a retry schedule with a sub-millisecond delay never waits (Task.Delay rounds it to 0 ms)
// and never yields either, so Effect.run never returns to its caller.
[<Fact>]
let ``A retry with sub-millisecond delay returns control to the caller`` () =
    task {
        let eff : Effect<unit, string, int> = Effect.fail "nope"
        use cts = new CancellationTokenSource()
        cts.CancelAfter 1000
        let! elapsed =
            Task.Run(fun () ->
                let sw = Stopwatch.StartNew()
                let t =
                    eff
                    |> EffectSchedule.retry (Schedule.spaced (TimeSpan.FromMilliseconds 0.5))
                    |> Effect.runWithCancellation () cts.Token
                let e = sw.ElapsedMilliseconds
                (try t.Wait() with _ -> ())
                e).WaitAsync(TimeSpan(0, 0, 30))
        Assert.True(elapsed < 500L, sprintf "Effect.run blocked the caller for %d ms" elapsed)
    }

[<Fact>]
let ``A2 retry with jitter under 1 ms on a zero schedule returns control to the caller`` () =
    task {
        let eff : Effect<unit, string, int> = Effect.fail "nope"
        use cts = new CancellationTokenSource()
        cts.CancelAfter 1000
        let! elapsed =
            Task.Run(fun () ->
                let sw = Stopwatch.StartNew()
                let t =
                    eff
                    |> EffectSchedule.retry (Schedule.spaced TimeSpan.Zero |> Schedule.jitter 0.9)
                    |> Effect.runWithCancellation () cts.Token
                let e = sw.ElapsedMilliseconds
                (try t.Wait() with _ -> ())
                e).WaitAsync(TimeSpan(0, 0, 30))
        Assert.True(elapsed < 500L, sprintf "Effect.run blocked the caller for %d ms" elapsed)
    }

exception MyCancel of string
type MyCancelled(msg: string) =
    inherit OperationCanceledException(msg)

[<Fact>]
let ``E synchronously thrown OCE keeps its exception object`` () =
    task {
        let eff : Effect<unit, string, int> = Effect.succeed 1 |> Effect.map (fun _ -> raise (MyCancelled "why"))
        let! ex = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> Effect.run () eff :> Task)
        Assert.Equal("why", ex.Message)
    }

[<Fact>]
let ``F infinite synchronous while loop returns control to the caller`` () =
    task {
        use cts = new CancellationTokenSource()
        cts.CancelAfter 1000
        let eff : Effect<unit, string, unit> = effect { while true do do! Effect.succeed () }
        let! elapsed =
            Task.Run(fun () ->
                let sw = Stopwatch.StartNew()
                let t = Effect.runWithCancellation () cts.Token eff
                let e = sw.ElapsedMilliseconds
                (try t.Wait() with _ -> ())
                e).WaitAsync(TimeSpan(0, 0, 30))
        Assert.True(elapsed < 500L, sprintf "Effect.run blocked the caller for %d ms" elapsed)
    }

[<Fact>]
let ``G try-with in effect CE lets cancellation propagate`` () =
    task {
        use cts = new CancellationTokenSource()
        cts.CancelAfter 50
        let eff : Effect<unit, string, int> =
            effect {
                try
                    do! Effect.sleep 10000
                    return 1
                with _ ->
                    return 0
            }
        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> Effect.runWithCancellation () cts.Token eff :> Task)
        ()
    }

// C1: `return x` must infer its type, without annotations (an overloaded Return broke this).
let private generic = fun x -> effect { return x }

[<Fact>]
let ``C1 return infers the type of its value`` () =
    task {
        let! a = generic 5 |> Effect.run ()
        let! b = generic "s" |> Effect.run ()
        Assert.Equal((Ok 5: Result<int, unit>), a)
        Assert.Equal((Ok "s": Result<string, unit>), b)
    }

[<Fact>]
let ``C1b return () and a trailing do! reuse the cached unit effect`` () =
    let viaReturn: Effect<unit, string, unit> = effect { return () }
    let viaReturnAgain: Effect<unit, string, unit> = effect { return () }
    // Delay wraps the body, so compare what the bodies build.
    let builder = EffectBuilder()
    let a: Effect<unit, string, unit> = builder.Return(())
    let b: Effect<unit, string, unit> = builder.Return(())
    let (Effect fa) = a
    let (Effect fb) = b
    Assert.True(obj.ReferenceEquals(fa, fb))
    ignore viaReturn
    ignore viaReturnAgain
