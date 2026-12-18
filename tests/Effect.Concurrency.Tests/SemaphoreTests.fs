module Eff.Tests.SemaphoreTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private make permits =
    task {
        match! Semaphore.make<unit, string> permits |> Effect.run () with
        | Ok s -> return s
        | Error e -> return failwith e
    }

[<Fact>]
let ``no more than the permits run at once`` () =
    task {
        let! semaphore = make 2
        let mutable running = 0
        let mutable most = 0

        let item _ =
            effect {
                let now = Interlocked.Increment(&running)
                lock semaphore (fun () -> most <- max most now)
                do! Effect.fromTask (fun () -> task { do! Task.Delay 2 })
                Interlocked.Decrement(&running) |> ignore
            }
            |> Semaphore.withPermit semaphore

        let! result = EffectConcurrency.forEachPar 10 [ 1..20 ] item |> Effect.run ()
        Assert.True(Result.isOk result)
        Assert.InRange(most, 1, 2)
        Assert.Equal(2, semaphore.Available)
    }

[<Fact>]
let ``permits come back after an error, a defect and cancellation`` () =
    task {
        let! semaphore = make 3
        let! failed = Effect.fail "no" |> Semaphore.withPermits 2 semaphore |> Effect.run ()
        Assert.Equal((Error "no": Result<unit, string>), failed)

        let dies: Effect<unit, string, unit> = Effect.fromTask (fun () -> failwith "defect") |> Semaphore.withPermits 3 semaphore
        let! _ = Assert.ThrowsAsync<Exception>(fun () -> Effect.run () dies :> Task)

        use cts = new CancellationTokenSource()

        let waits: Effect<unit, string, unit> =
            effect {
                cts.Cancel()
                do! Effect.sleep -1
            }
            |> Semaphore.withPermit semaphore

        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> Effect.runWithCancellation () cts.Token waits :> Task)
        Assert.Equal(3, semaphore.Available)
    }

[<Fact>]
let ``a cancelled waiter leaves the line and lets the next one in`` () =
    task {
        let! semaphore = make 1
        let release = TaskCompletionSource<unit>()
        let holder = Effect.fromTask (fun () -> release.Task) |> Semaphore.withPermit semaphore |> Effect.run ()

        // Two waiters: the first is cancelled, the second must still get the permit.
        use cts = new CancellationTokenSource()
        let first: Task<Result<unit, string>> = Effect.unit |> Semaphore.withPermit semaphore |> Effect.runWithCancellation () cts.Token
        let second: Task<Result<int, string>> = Effect.succeed 2 |> Semaphore.withPermit semaphore |> Effect.run ()
        Assert.False(first.IsCompleted)
        Assert.False(second.IsCompleted)

        cts.Cancel()
        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> first :> Task)
        Assert.False(second.IsCompleted)

        release.SetResult(())
        let! _ = holder
        let! result = second
        Assert.Equal(Ok 2, result)
        Assert.Equal(1, semaphore.Available)
    }

[<Fact>]
let ``waiters are served in order, so a big request is not starved`` () =
    task {
        let! semaphore = make 2
        let order = Collections.Concurrent.ConcurrentQueue<string>()
        let release = TaskCompletionSource<unit>()
        let holder = Effect.fromTask (fun () -> release.Task) |> Semaphore.withPermit semaphore |> Effect.run ()

        let record name = effect { order.Enqueue name } |> Effect.map ignore

        let big: Task<Result<unit, string>> = record "big" |> Semaphore.withPermits 2 semaphore |> Effect.run ()
        // One permit is free, but the big request is first in line.
        let small: Task<Result<unit, string>> = record "small" |> Semaphore.withPermit semaphore |> Effect.run ()
        Assert.False(small.IsCompleted)

        release.SetResult(())
        let! _ = holder
        let! _ = big
        let! _ = small
        Assert.Equal<string list>([ "big"; "small" ], List.ofSeq order)
    }

[<Fact>]
let ``invalid permit counts are defects`` () =
    task {
        let! _ = Assert.ThrowsAsync<ArgumentOutOfRangeException>(fun () -> Semaphore.make<unit, string> 0 |> Effect.run () :> Task)
        let! semaphore = make 2
        let tooMany: Effect<unit, string, unit> = Effect.unit |> Semaphore.withPermits 3 semaphore
        let! _ = Assert.ThrowsAsync<ArgumentOutOfRangeException>(fun () -> Effect.run () tooMany :> Task)
        Assert.Equal(2, semaphore.Available)
    }

[<Fact>]
let ``permits are never lost when waiters are cancelled while permits are released`` () =
    task {
        let! semaphore = make 3
        let random = Random(42)

        let runs =
            [ for i in 1..400 ->
                  task {
                      use cts = new CancellationTokenSource()

                      if i % 3 = 0 then
                          cts.CancelAfter(random.Next(0, 3))

                      let work: Effect<unit, string, unit> =
                          Effect.fromTask (fun () -> task { do! Task.Yield() })
                          |> Semaphore.withPermits (1 + i % 3) semaphore

                      try
                          let! _ = Effect.runWithCancellation () cts.Token work
                          ()
                      with :? OperationCanceledException ->
                          ()
                  } ]

        let! _ = Task.WhenAll(runs)
        Assert.Equal(3, semaphore.Available)
    }
