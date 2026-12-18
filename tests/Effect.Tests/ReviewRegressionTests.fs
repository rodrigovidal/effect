module Eff.Tests.ReviewRegressionTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private withTimeout (ms: int) (t: Task<'T>) : Task<'T> =
    task {
        let! winner = Task.WhenAny(t :> Task, Task.Delay ms)
        if not (obj.ReferenceEquals(winner, t)) then failwith "timed out"
        return! t
    }

let private yieldZero () : Task<int> =
    task {
        do! Task.Yield()
        return 0
    }

[<Fact>]
let ``R1 retry with zero-delay schedule honors a cancelled token`` () =
    task {
        let mutable runs = 0
        let eff : Effect<unit, string, int> =
            Effect.fromTaskResult (fun () ->
                runs <- runs + 1
                Task.FromResult(if runs >= 100000 then Ok runs else Error "nope"))
        use cts = new CancellationTokenSource()
        cts.Cancel()
        let! ex =
            Assert.ThrowsAnyAsync<OperationCanceledException>(fun () ->
                eff |> EffectSchedule.retry (Schedule.spaced TimeSpan.Zero)
                |> Effect.runWithCancellation () cts.Token :> Task)
        Assert.NotNull ex
        Assert.True(runs <= 1, sprintf "ran %d times after cancellation" runs)
    }

[<Fact>]
let ``R2 repeat with zero-delay schedule honors a cancelled token`` () =
    task {
        let mutable runs = 0
        let eff : Effect<unit, string, int> =
            Effect.fromTaskResult (fun () ->
                runs <- runs + 1
                Task.FromResult(if runs >= 100000 then Error "stop" else Ok runs))
        use cts = new CancellationTokenSource()
        cts.Cancel()
        let! ex =
            Assert.ThrowsAnyAsync<OperationCanceledException>(fun () ->
                eff |> EffectSchedule.repeat (Schedule.spaced TimeSpan.Zero)
                |> Effect.runWithCancellation () cts.Token :> Task)
        Assert.NotNull ex
        Assert.True(runs <= 1, sprintf "ran %d times after cancellation" runs)
    }

[<Fact>]
let ``R3 use disposes when the rest of the block throws synchronously`` () =
    task {
        let mutable disposed = false
        let d = { new IDisposable with member _.Dispose() = disposed <- true }
        let eff : Effect<unit, string, int> =
            effect {
                use _r = d
                let x : int = failwith "boom"
                return x
            }
        let! _ = Assert.ThrowsAsync<Exception>(fun () -> Effect.run () eff :> Task)
        Assert.True(disposed, "resource was not disposed")
    }

[<Fact>]
let ``R4 acquireUseRelease does not call release before use`` () =
    task {
        let log = ResizeArray<string>()
        let eff : Effect<unit, string, int> =
            Effect.acquireUseRelease
                (Effect.succeed 1)
                (fun _ -> effect { log.Add "use"; return 1 })
                (fun _ -> log.Add "release"; Effect.succeed ())
        let! _ = Effect.run () eff
        Assert.Equal<string list>([ "use"; "release" ], List.ofSeq log)
    }

[<Fact>]
let ``R5 deep non-tail recursion with an async base does not crash`` () =
    task {
        let rec loop n : Effect<unit, string, int> =
            if n = 0 then Effect.fromTask yieldZero
            else effect { let! x = loop (n - 1) in return x + 1 }
        let! r = Effect.run () (loop 200000) |> withTimeout 30000
        Assert.Equal(Ok 200000, r)
    }

[<Fact>]
let ``R6 left-nested flatMap chain with async base does not crash`` () =
    task {
        let mutable e : Effect<unit, string, int> = Effect.fromTask yieldZero
        for _ in 1..200000 do e <- e |> Effect.flatMap (fun x -> Effect.succeed (x + 1))
        let! r = Effect.run () e |> withTimeout 30000
        Assert.Equal(Ok 200000, r)
    }

[<Fact>]
let ``R7 exponential with zero base stays zero after many attempts`` () =
    let s : Schedule<unit> = Schedule.exponential TimeSpan.Zero
    Assert.Equal(Continue TimeSpan.Zero, s.Step () 1100)

[<Fact>]
let ``R8 jitter on a very long delay does not throw`` () =
    let s : Schedule<unit> = Schedule.spaced TimeSpan.MaxValue |> Schedule.jitter 10.0
    match s.Step () 0 with
    | Continue _ -> ()
    | Done -> failwith "unexpected"

[<Fact>]
let ``R9 ensuring reports a throwing finalizer after a typed error, as documented`` () =
    task {
        let eff : Effect<unit, string, int> =
            Effect.fail "use" |> Effect.ensuring (Effect.fromTask (fun () -> task { return failwith "fin" }))
        let! ex = Assert.ThrowsAnyAsync<Exception>(fun () -> Effect.run () eff :> Task)
        Assert.Equal("fin", ex.Message)
    }

[<Fact>]
let ``R10 cancellation plus throwing finalizer keeps both, as documented`` () =
    task {
        use cts = new CancellationTokenSource()
        let eff : Effect<unit, string, unit> =
            Effect.sleep 10000 |> Effect.ensuring (Effect.fromTask (fun () -> task { return failwith "fin" }))
        cts.CancelAfter 50
        let! ex = Assert.ThrowsAsync<AggregateException>(fun () -> Effect.runWithCancellation () cts.Token eff :> Task)
        Assert.Contains(ex.InnerExceptions, fun e -> e :? OperationCanceledException)
        Assert.Contains(ex.InnerExceptions, fun e -> e.Message = "fin")
    }

[<Fact>]
let ``R11b effect for-loop honors cancellation between synchronous items`` () =
    task {
        use cts = new CancellationTokenSource()
        cts.Cancel()
        let mutable runs = 0
        let eff : Effect<unit, string, unit> =
            effect {
                for _ in 1..1000 do
                    runs <- runs + 1
            }
        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> Effect.runWithCancellation () cts.Token eff :> Task)
        Assert.Equal(0, runs)
    }

[<Fact>]
let ``R11 forEach honors cancellation between synchronous items`` () =
    task {
        use cts = new CancellationTokenSource()
        cts.Cancel()
        let mutable runs = 0
        let eff : Effect<unit, string, unit list> =
            Effect.forEach [ 1..1000 ] (fun _ -> runs <- runs + 1; Effect.succeed ())
        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> Effect.runWithCancellation () cts.Token eff :> Task)
        ()
    }
