module Eff.Tests.StreamRound6Tests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private guard (seconds: float) (body: unit -> Task<unit>) : Task =
    Task.Run<unit>(fun () -> body ()).WaitAsync(TimeSpan.FromSeconds seconds)

let rec private messagesOf (ex: exn) : string list =
    match ex with
    | :? AggregateException as agg -> agg.Flatten().InnerExceptions |> Seq.collect messagesOf |> List.ofSeq
    | e -> [ e.Message ]

let private failingCleanup () : Effect<unit, string, unit> =
    Effect(fun _ _ -> raise (InvalidOperationException "cleanup failed"))

/// Emits 1, signals, then waits for cancellation; its cleanup fails.
let private emitsOneThenHangs (emitted: TaskCompletionSource) : Stream<unit, string, int> =
    Stream(fun _ ct emit ->
        task {
            let! _ = emit 1
            emitted.TrySetResult() |> ignore
            do! Task.Delay(Timeout.Infinite, ct)
            return Ok()
        })
    |> Stream.ensuring (failingCleanup ())

let private consumerFails (_: 'A) : unit = raise (InvalidOperationException "consumer failed")

let private runExpectingDefect (stream: Stream<unit, string, 'A>) : Task<string list> =
    task {
        let! ex =
            Assert.ThrowsAnyAsync<Exception>(fun () ->
                stream |> Stream.runForEach consumerFails |> Effect.run () :> Task)

        return messagesOf ex
    }

// ── Control: a plain stream reports both the consumer's defect and the failed cleanup ──

[<Fact>]
let ``R6 control: a plain stream reports both a consumer defect and its failed cleanup`` () =
    guard 10.0 (fun () ->
      task {
        let tcs = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let! messages = runExpectingDefect (emitsOneThenHangs tcs)
        Assert.Contains("consumer failed", messages)
        Assert.Contains("cleanup failed", messages)
      })

// ── zip: "A failure of either stream is never hidden" ──

[<Fact>]
let ``R6 zip does not hide a stream's failed cleanup behind a consumer defect`` () =
    guard 10.0 (fun () ->
      task {
        let tcs = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let s = Stream.zip (emitsOneThenHangs tcs) (Stream.fromList [ 1; 2; 3 ])
        let! messages = runExpectingDefect s
        Assert.Contains("consumer failed", messages)
        Assert.Contains("cleanup failed", messages)
      })

// ── buffer ──

[<Fact>]
let ``R6 buffer does not hide its upstream's failed cleanup behind a consumer defect`` () =
    guard 10.0 (fun () ->
      task {
        let tcs = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let s = emitsOneThenHangs tcs |> Stream.buffer 4
        let! messages = runExpectingDefect s
        Assert.Contains("consumer failed", messages)
        Assert.Contains("cleanup failed", messages)
      })

// ── merge ──

[<Fact>]
let ``R6 merge does not hide a stream's failed cleanup behind a consumer defect`` () =
    guard 10.0 (fun () ->
      task {
        let started = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)

        let hangsWithCleanup: Stream<unit, string, int> =
            Stream(fun _ ct _ ->
                task {
                    started.TrySetResult() |> ignore
                    do! Task.Delay(Timeout.Infinite, ct)
                    return Ok()
                })
            |> Stream.ensuring (failingCleanup ())

        let emitsAfterStart: Stream<unit, string, int> =
            Stream(fun _ _ emit ->
                task {
                    do! started.Task
                    let! _ = emit 2
                    return Ok()
                })

        let! messages = runExpectingDefect (Stream.merge hangsWithCleanup emitsAfterStart)
        Assert.Contains("consumer failed", messages)
        Assert.Contains("cleanup failed", messages)
      })

// ── mapEffectPar: the consumer's defect is replaced by the defect it caused ──

[<Fact>]
let ``R6 mapEffectPar does not hide a consumer defect behind an in-flight item's failed cleanup`` () =
    guard 10.0 (fun () ->
      task {
        let f x : Effect<unit, string, int> =
            if x = 1 then
                Effect.succeed 1
            else
                Effect(fun _ ct ->
                    task {
                        do! Task.Delay(Timeout.Infinite, ct)
                        return Ok x
                    })
                |> Effect.ensuring (failingCleanup ())

        let s = Stream.fromList [ 1; 2 ] |> Stream.mapEffectPar 2 f
        let! messages = runExpectingDefect s
        Assert.Contains("consumer failed", messages)
      })

// ── grouped: a size below 1 ──

/// buffer and mapEffectPar reject a size below 1; grouped 0 silently emits chunks of one item.
[<Fact>]
let ``R6 grouped rejects a size below 1 instead of emitting chunks of one item`` () =
    guard 10.0 (fun () ->
      task {
        let run () =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.grouped 0
            |> Stream.runCollect
            |> Effect.run ()
            :> Task

        let! _ = Assert.ThrowsAsync<ArgumentOutOfRangeException>(fun () -> run ())
        ()
      })

// ── scan: emits its seed without looking at the token ──

[<Fact>]
let ``R6 scan emits nothing when cancelled before it starts`` () =
    guard 10.0 (fun () ->
      task {
        use cts = new CancellationTokenSource()
        cts.Cancel()
        let seen = Collections.Generic.List<int>()

        let run () =
            Stream.fromList [ 1; 2 ]
            |> Stream.scan 0 (+)
            |> Stream.runForEach seen.Add
            |> Effect.runWithCancellation () cts.Token
            :> Task

        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> run ())
        Assert.Empty(seen)
      })
