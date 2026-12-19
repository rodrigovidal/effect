module Eff.Tests.StreamRound5Tests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private guard (seconds: float) (body: unit -> Task<unit>) : Task =
    Task.Run<unit>(fun () -> body ()).WaitAsync(TimeSpan.FromSeconds seconds)

let private messagesOf (ex: exn) =
    match ex with
    | :? AggregateException as agg -> agg.Flatten().InnerExceptions |> Seq.map (fun e -> e.Message) |> List.ofSeq
    | e -> [ e.Message ]

/// A stream that signals when it starts, then waits for cancellation.
let private hanging (started: TaskCompletionSource) : Stream<unit, string, int> =
    Stream(fun _ ct _ ->
        task {
            started.TrySetResult() |> ignore
            do! Task.Delay(Timeout.Infinite, ct)
            return Ok()
        })

/// A stream that never emits nor ends until cancelled.
let private never<'A> : Stream<unit, string, 'A> =
    Stream(fun _ ct _ ->
        task {
            do! Task.Delay(Timeout.Infinite, ct)
            return Ok()
        })

/// Runs the stream with a cancellable token; cancels it once started, and returns the exception.
let private cancelAfterStart (started: TaskCompletionSource) (stream: Stream<unit, string, int>) : Task<exn> =
    task {
        use cts = new CancellationTokenSource()
        let running = stream |> Stream.runDrain |> Effect.runWithCancellation () cts.Token
        do! started.Task
        cts.Cancel()
        let! ex = Assert.ThrowsAnyAsync<Exception>(fun () -> running :> Task)
        return ex
    }

let private failingCleanup () : Effect<unit, string, unit> =
    Effect(fun _ _ -> raise (InvalidOperationException "cleanup failed"))

// ── A failed cleanup is a defect and is never hidden, even behind cancellation ──

/// Control: without a concurrent operator, the failed cleanup surfaces (AggregateException).
[<Fact>]
let ``R5 control: a failed cleanup surfaces when a plain stream is cancelled`` () =
    guard 10.0 (fun () ->
      task {
        let started = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let s = hanging started |> Stream.ensuring (failingCleanup ()) |> Stream.map id
        let! ex = cancelAfterStart started s
        Assert.Contains("cleanup failed", messagesOf ex)
      })

[<Fact>]
let ``R5 buffer does not hide a failed cleanup of its upstream behind cancellation`` () =
    guard 10.0 (fun () ->
      task {
        let started = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let s = hanging started |> Stream.ensuring (failingCleanup ()) |> Stream.buffer 1
        let! ex = cancelAfterStart started s
        Assert.Contains("cleanup failed", messagesOf ex)
      })

[<Fact>]
let ``R5 merge does not hide a failed cleanup of a stream behind cancellation`` () =
    guard 10.0 (fun () ->
      task {
        let started = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let s = Stream.merge (hanging started |> Stream.ensuring (failingCleanup ())) never
        let! ex = cancelAfterStart started s
        Assert.Contains("cleanup failed", messagesOf ex)
      })

[<Fact>]
let ``R5 zip does not hide a failed cleanup of a stream behind cancellation`` () =
    guard 10.0 (fun () ->
      task {
        let started = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let s = Stream.zipWith (fun a (_: int) -> a) (hanging started |> Stream.ensuring (failingCleanup ())) never
        let! ex = cancelAfterStart started s
        Assert.Contains("cleanup failed", messagesOf ex)
      })

/// Control: mapEffectPar already reports it.
[<Fact>]
let ``R5 control: mapEffectPar reports a failed cleanup of its upstream on cancellation`` () =
    guard 10.0 (fun () ->
      task {
        let started = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let s = hanging started |> Stream.ensuring (failingCleanup ()) |> Stream.mapEffectPar 2 Effect.succeed
        let! ex = cancelAfterStart started s
        Assert.Contains("cleanup failed", messagesOf ex)
      })

// ── zip: a side that ended with a failure while holding an unpaired item ──

[<Fact>]
let ``R5 mapEffectPar then take ignores the upstream's typed error, as mapEffect and buffer do`` () =
    guard 10.0 (fun () ->
      task {
        let upstream: Stream<unit, string, int> = Stream.concat (Stream.fromList [ 1 ]) (Stream.fail "up")
        let collect s = s |> Stream.take 1 |> Stream.runCollect |> Effect.run ()
        let! sequential = upstream |> Stream.mapEffect Effect.succeed |> collect
        let! buffered = upstream |> Stream.buffer 4 |> collect
        let! parallel = upstream |> Stream.mapEffectPar 4 Effect.succeed |> collect
        Assert.Equal(Ok [ 1 ], sequential)
        Assert.Equal(Ok [ 1 ], buffered)
        Assert.Equal(Ok [ 1 ], parallel)
      })

// ── mapEffectPar: no item starts after another failed ──

/// Item 1 fails; the upstream (which read item 2 as mapEffectPar cancelled it) emits item 2.
/// mapEffectPar still starts item 2 and runs its effect, after the failure.
[<Fact>]
let ``R5 mapEffectPar does not start an item after another item failed`` () =
    guard 10.0 (fun () ->
      task {
        let mutable ranAfterFailure = false

        let upstream: Stream<unit, string, int> =
            Stream(fun _ ct emit ->
                task {
                    let! _ = emit 1
                    // Wait until mapEffectPar cancels us because item 1 failed.
                    let cancelled = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
                    use _ = ct.Register(fun () -> cancelled.TrySetResult() |> ignore)
                    do! cancelled.Task
                    let! _ = emit 2
                    return Ok()
                })

        let f x : Effect<unit, string, int> =
            if x = 1 then
                Effect.fail "item 1 failed"
            else
                Effect(fun _ _ ->
                    ranAfterFailure <- true
                    Task.FromResult(Ok x))

        let! result = upstream |> Stream.mapEffectPar 4 f |> Stream.runCollect |> Effect.run ()
        Assert.Equal(Error "item 1 failed", result)
        Assert.False(ranAfterFailure, "item 2 ran after item 1 had failed")
      })
