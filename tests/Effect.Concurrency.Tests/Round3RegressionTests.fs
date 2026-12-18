module Eff.Tests.Round3RegressionTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

type E3 = Bad

let private guard (seconds: float) (body: unit -> Task<unit>) : Task =
    Task.Run<unit>(fun () -> body ()).WaitAsync(TimeSpan.FromSeconds seconds)

let private waitForever () : Effect<unit, E3, int> =
    Effect(fun _ ct -> task {
        do! Task.Delay(Timeout.Infinite, ct)
        return Ok 0 })

/// Fiber.join ignores the caller's token: cancelling the joiner of a daemon fiber hangs.
[<Fact>]
let ``F1 Fiber.join observes the caller's cancellation`` () =
    guard 10.0 (fun () ->
      task {
        let! fr = EffectConcurrency.forkDaemon (waitForever ()) |> Effect.run ()
        let fiber = match fr with Ok f -> f | Error _ -> failwith "fork"
        use cts = new CancellationTokenSource()
        let joined = Fiber.join fiber |> Effect.runWithCancellation () cts.Token
        cts.Cancel()
        let! winner = Task.WhenAny(joined :> Task, Task.Delay 2000)
        Assert.True(obj.ReferenceEquals(winner, joined), "join still waiting 2s after its caller was cancelled")
        Assert.True(joined.IsCanceled || joined.IsFaulted)
      })

/// Same root cause through timeout: timeout cannot stop a join, so it overruns its deadline.
[<Fact>]
let ``F2 timeout over Fiber.join of a daemon returns at the deadline`` () =
    guard 10.0 (fun () ->
      task {
        let! fr = EffectConcurrency.forkDaemon (waitForever ()) |> Effect.run ()
        let fiber = match fr with Ok f -> f | Error _ -> failwith "fork"
        let t = EffectConcurrency.timeout (TimeSpan.FromMilliseconds 50.0) (Fiber.join fiber) |> Effect.run ()
        let! winner = Task.WhenAny(t :> Task, Task.Delay 2000)
        Assert.True(obj.ReferenceEquals(winner, t), "timeout 50ms still running after 2s")
      })

/// Fiber.await ignores the caller's token too.
[<Fact>]
let ``F3 Fiber.await observes the caller's cancellation`` () =
    guard 10.0 (fun () ->
      task {
        let! fr = EffectConcurrency.forkDaemon (waitForever ()) |> Effect.run ()
        let fiber = match fr with Ok f -> f | Error _ -> failwith "fork"
        use cts = new CancellationTokenSource()
        let awaited = Fiber.await fiber |> Effect.runWithCancellation () cts.Token
        cts.Cancel()
        let! winner = Task.WhenAny(awaited :> Task, Task.Delay 2000)
        Assert.True(obj.ReferenceEquals(winner, awaited), "await still waiting 2s after its caller was cancelled")
      })

/// timeout: parent cancelled, work slow to notice; the timer (not linked to the parent) fires and
/// timeout returns Ok None instead of OperationCanceledException.
[<Fact>]
let ``F4 timeout with a cancelled parent ends with cancellation, not Ok None`` () =
    guard 10.0 (fun () ->
      task {
        let release = TaskCompletionSource<unit>(TaskCreationOptions.RunContinuationsAsynchronously)
        let work: Effect<unit, E3, int> =
            Effect(fun _ _ -> task {
                do! release.Task
                return Ok 1 })
        use cts = new CancellationTokenSource()
        cts.Cancel()
        let t = EffectConcurrency.timeout (TimeSpan.FromMilliseconds 20.0) work |> Effect.runWithCancellation () cts.Token
        do! Task.Delay 200
        release.SetResult(())
        let! outcome = Task.WhenAny(t :> Task)
        ignore outcome
        Assert.True(t.IsCanceled || (t.IsFaulted && (t.Exception.InnerException :? OperationCanceledException)),
                    $"timeout under a cancelled parent completed with {(if t.IsCompletedSuccessfully then string t.Result else string t.Status)}")
      })

/// TestClock.Sleep 0 under a cancelled token returns Ok; Effect.sleep 0 ends with OCE.
[<Fact>]
let ``F5 TestClock Sleep 0 with a cancelled token is cancelled like Effect.sleep 0`` () =
    guard 10.0 (fun () ->
      task {
        let clock = TestClock()
        use cts = new CancellationTokenSource()
        cts.Cancel()
        let! real = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () ->
            (Effect.sleep 0: Effect<unit, E3, unit>) |> Effect.runWithCancellation () cts.Token :> Task)
        ignore real
        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () ->
            (clock.Sleep 0: Effect<unit, E3, unit>) |> Effect.runWithCancellation () cts.Token :> Task)
        ()
      })

/// supervised: a child that throws an OperationCanceledException nobody asked for (a defect,
/// e.g. an HttpClient timeout) is silently swallowed; mergeAll/forEachPar treat it as a defect.
[<Fact>]
let ``F6 supervised propagates a child's OperationCanceledException defect`` () =
    guard 10.0 (fun () ->
      task {
        let childDone = TaskCompletionSource<unit>(TaskCreationOptions.RunContinuationsAsynchronously)
        let child: Effect<unit, E3, int> =
            Effect(fun _ _ -> task {
                try
                    return raise (TaskCanceledException "HttpClient timeout")
                finally
                    childDone.TrySetResult(()) |> ignore })
        let parent: Effect<unit, E3, int> =
            Effect(fun _ _ -> task {
                do! childDone.Task
                do! Task.Delay 20
                return Ok 1 })
        let t = EffectConcurrency.supervised [ child ] parent |> Effect.run ()
        let! _ = Task.WhenAny(t :> Task)
        Assert.False(t.IsCompletedSuccessfully, "supervised returned Ok and dropped the child defect")
      })

/// forEachPar for comparison: the same OCE defect propagates (sanity check, should pass).
[<Fact>]
let ``F6b forEachPar propagates an OperationCanceledException defect`` () =
    guard 10.0 (fun () ->
      task {
        let eff: Effect<unit, E3, int> = Effect(fun _ _ -> task { return raise (TaskCanceledException "x") })
        let t = EffectConcurrency.forEachPar 2 [ 1; 2 ] (fun _ -> eff) |> Effect.run ()
        let! _ = Task.WhenAny(t :> Task)
        Assert.False(t.IsCompletedSuccessfully)
      })

/// TestClock doc: "when Advance returns, sleepers have already resumed up to their next await".
[<Fact>]
let ``F7 TestClock Advance resumes the sleeper before returning`` () =
    guard 10.0 (fun () ->
      task {
        let clock = TestClock()
        let resumed = ref false
        let prog: Effect<unit, E3, unit> = effect {
            do! clock.Sleep 100
            resumed.Value <- true }
        let t = prog |> Effect.run ()
        let! ok = clock.WaitForSleepers(1)
        Assert.True ok
        clock.AdvanceByMillis 100
        Assert.True(resumed.Value, "sleeper had not resumed when Advance returned")
        do! t :> Task
      })
