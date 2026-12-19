module Eff.Tests.FiberTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

type FiberError =
    | Boom
    | Timeout

[<Fact>]
let ``fork and join returns the result`` () =
    task {
        let eff: Effect<unit, FiberError, int> = Effect.succeed 42

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () eff
                let! result = Fiber.join fiber
                return result
            }

        let! result = Effect.run () program
        Assert.Equal(Ok 42, result)
    }

[<Fact>]
let ``fork runs effect concurrently`` () =
    task {
        let order = System.Collections.Concurrent.ConcurrentQueue<string>()

        let slow: Effect<unit, FiberError, string> =
            Effect(fun () _ ->
                task {
                    do! Task.Delay(80)
                    order.Enqueue("slow")
                    return (Ok "slow-result": Result<string, FiberError>)
                })

        let fast: Effect<unit, FiberError, unit> =
            Effect(fun () _ ->
                task {
                    order.Enqueue("fast")
                    return (Ok(): Result<unit, FiberError>)
                })

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () slow
                do! fast
                let! result = Fiber.join fiber
                return result
            }

        let! result = Effect.run () program
        Assert.Equal(Ok "slow-result", result)
        let items = order.ToArray()
        Assert.Equal<string list>([ "fast"; "slow" ], items |> Array.toList)
    }

[<Fact>]
let ``interrupt signals cancellation to fiber`` () =
    task {
        let longRunning: Effect<unit, FiberError, int> =
            Effect(fun () ct ->
                task {
                    do! Task.Delay(5000, ct)
                    return (Ok 99: Result<int, FiberError>)
                })

        let program: Effect<unit, FiberError, bool> =
            effect {
                let! fiber = EffectConcurrency.fork () longRunning
                do! Effect.sleep 50
                do! Fiber.interrupt fiber
                return fiber.CancellationSource.IsCancellationRequested
            }

        let! result = Effect.run () program
        Assert.Equal(Ok true, result)
    }

[<Fact>]
let ``fiber status reflects completion`` () =
    task {
        let eff: Effect<unit, FiberError, int> = Effect.succeed 42

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () eff
                let! _ = Fiber.join fiber
                return Fiber.status fiber
            }

        let! result = Effect.run () program

        match result with
        | Ok(Completed 42) -> ()
        | other -> failwith $"Expected Completed 42, got {other}"
    }

[<Fact>]
let ``fiber status is Interrupted after interrupt`` () =
    task {
        let longRunning: Effect<unit, FiberError, int> =
            Effect(fun () ct ->
                task {
                    do! Task.Delay(5000, ct)
                    return (Ok 99: Result<int, FiberError>)
                })

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () longRunning
                do! Effect.sleep 50
                do! Fiber.interrupt fiber
                return Fiber.status fiber
            }

        let! result = Effect.run () program

        match result with
        | Ok Interrupted -> ()
        | other -> failwith $"Expected Interrupted, got {other}"
    }

[<Fact>]
let ``zipPar runs effects in parallel`` () =
    task {
        // Each effect waits for the other one to have started: run one after the other, the first
        // would wait in vain. No timing involved, so a busy CI machine can't make it flaky.
        let started1 = TaskCompletionSource()
        let started2 = TaskCompletionSource()

        let eff1: Effect<unit, FiberError, string> =
            Effect(fun () _ ->
                task {
                    started1.TrySetResult() |> ignore
                    do! started2.Task.WaitAsync(TimeSpan.FromSeconds 10.0)
                    return (Ok "a": Result<string, FiberError>)
                })

        let eff2: Effect<unit, FiberError, int> =
            Effect(fun () _ ->
                task {
                    started2.TrySetResult() |> ignore
                    do! started1.Task.WaitAsync(TimeSpan.FromSeconds 10.0)
                    return (Ok 1: Result<int, FiberError>)
                })

        let! result = EffectConcurrency.zipPar eff1 eff2 |> Effect.run ()

        Assert.Equal(Ok("a", 1), result)
    }

[<Fact>]
let ``zipPar returns first error`` () =
    task {
        let eff1: Effect<unit, FiberError, string> =
            Effect(fun () _ ->
                task {
                    do! Task.Delay(10)
                    return (Error Boom: Result<string, FiberError>)
                })

        let eff2: Effect<unit, FiberError, int> =
            Effect(fun () _ ->
                task {
                    do! Task.Delay(50)
                    return (Ok 1: Result<int, FiberError>)
                })

        let! result =
            EffectConcurrency.zipPar eff1 eff2
            |> Effect.run ()

        Assert.Equal(Error Boom, result)
    }

[<Fact>]
let ``raceAll returns fastest result`` () =
    task {
        let slow: Effect<unit, FiberError, string> =
            Effect(fun () _ ->
                task {
                    do! Task.Delay(200)
                    return (Ok "slow": Result<string, FiberError>)
                })

        let fast: Effect<unit, FiberError, string> =
            Effect(fun () _ ->
                task {
                    do! Task.Delay(10)
                    return (Ok "fast": Result<string, FiberError>)
                })

        let! result =
            EffectConcurrency.raceAll [ slow; fast ]
            |> Effect.run ()

        Assert.Equal(Ok "fast", result)
    }

[<Fact>]
let ``timeout returns Some when effect completes in time`` () =
    task {
        let fast: Effect<unit, FiberError, int> =
            Effect(fun () _ ->
                task {
                    do! Task.Delay(10)
                    return (Ok 42: Result<int, FiberError>)
                })

        let! result =
            fast
            |> EffectConcurrency.timeout (TimeSpan.FromMilliseconds 500.0)
            |> Effect.run ()

        Assert.Equal(Ok(Some 42), result)
    }

[<Fact>]
let ``timeout returns None when effect exceeds duration`` () =
    task {
        let slow: Effect<unit, FiberError, int> =
            Effect(fun () ct ->
                task {
                    do! Task.Delay(5000, ct)
                    return (Ok 42: Result<int, FiberError>)
                })

        let sw = Diagnostics.Stopwatch.StartNew()

        let! result =
            slow
            |> EffectConcurrency.timeout (TimeSpan.FromMilliseconds 50.0)
            |> Effect.run ()

        Assert.Equal(Ok None, result)
        Assert.True(sw.ElapsedMilliseconds < 2000, $"timeout took {sw.ElapsedMilliseconds}ms")
    }

[<Fact>]
let ``supervised completes parent and signals cancellation to children`` () =
    task {
        let mutable childCancelled = false

        let child: Effect<unit, FiberError, int> =
            Effect(fun () ct ->
                task {
                    try
                        do! Task.Delay(5000, ct)
                        return (Ok 1: Result<int, FiberError>)
                    with :? OperationCanceledException ->
                        childCancelled <- true
                        return raise (OperationCanceledException ct)
                })

        let parent: Effect<unit, FiberError, string> =
            Effect(fun () _ ->
                task {
                    do! Task.Delay(50)
                    return (Ok "done": Result<string, FiberError>)
                })

        let! result =
            parent
            |> EffectConcurrency.supervised [ child ]
            |> Effect.run ()

        Assert.Equal(Ok "done", result)
        Assert.True(childCancelled, "the child was not cancelled when the parent completed")
    }

[<Fact>]
let ``supervised returns error when parent fails`` () =
    task {
        let child: Effect<unit, FiberError, int> =
            Effect(fun () ct ->
                task {
                    do! Task.Delay(5000, ct)
                    return (Ok 1: Result<int, FiberError>)
                })

        let parent: Effect<unit, FiberError, string> =
            Effect(fun () _ ->
                task {
                    do! Task.Delay(50)
                    return (Error Boom: Result<string, FiberError>)
                })

        let! result =
            parent
            |> EffectConcurrency.supervised [ child ]
            |> Effect.run ()

        Assert.Equal(Error Boom, result)
    }

[<Fact>]
let ``forkEffect uses current environment`` () =
    task {
        let eff: Effect<string, FiberError, string> =
            effect {
                let! env = Effect.env<string, FiberError>
                return env + "-processed"
            }

        let program =
            effect {
                let! fiber = EffectConcurrency.forkEffect eff
                let! result = Fiber.join fiber
                return result
            }

        let! result = Effect.run "input" program
        Assert.Equal(Ok "input-processed", result)
    }

[<Fact>]
let ``cooperative cancellation stops Effect.sleep`` () =
    task {
        let mutable completed = false

        let longRunning: Effect<unit, FiberError, int> =
            effect {
                do! Effect.sleep 5000
                completed <- true
                return 99
            }

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () longRunning
                do! Effect.sleep 50
                do! Fiber.interrupt fiber
                do! Effect.sleep 100
                return completed
            }

        let! result = Effect.run () program
        Assert.Equal(Ok false, result)
    }

[<Fact>]
let ``timeout cancels inner sleep cooperatively`` () =
    task {
        let mutable completed = false

        let slow: Effect<unit, FiberError, int> =
            effect {
                do! Effect.sleep 5000
                completed <- true
                return 42
            }

        let sw = System.Diagnostics.Stopwatch.StartNew()

        let! result =
            slow
            |> EffectConcurrency.timeout (TimeSpan.FromMilliseconds 50.0)
            |> Effect.run ()

        Assert.Equal(Ok None, result)
        Assert.False(completed)
        Assert.True(sw.ElapsedMilliseconds < 1000L, $"Timeout took {sw.ElapsedMilliseconds}ms, expected <1000ms")
    }

[<Fact>]
let ``supervised cancels children cooperatively`` () =
    task {
        let mutable childCompleted = false

        let child: Effect<unit, FiberError, int> =
            effect {
                do! Effect.sleep 5000
                childCompleted <- true
                return 1
            }

        let parent: Effect<unit, FiberError, string> =
            effect {
                do! Effect.sleep 50
                return "done"
            }

        let! result =
            parent
            |> EffectConcurrency.supervised [ child ]
            |> Effect.run ()

        Assert.Equal(Ok "done", result)
        do! Task.Delay(100)
        Assert.False(childCompleted)
    }

[<Fact>]
let ``runWithCancellation respects external cancellation`` () =
    task {
        let mutable completed = false

        let eff: Effect<unit, FiberError, int> =
            effect {
                do! Effect.sleep 5000
                completed <- true
                return 42
            }

        let cts = new CancellationTokenSource()
        cts.CancelAfter(50)

        let mutable threw = false
        try
            let! _ = Effect.runWithCancellation () cts.Token eff
            ()
        with
        | :? TaskCanceledException -> threw <- true
        | :? OperationCanceledException -> threw <- true

        Assert.True(threw)
        Assert.False(completed)
    }

[<Fact>]
let ``status works after interrupt without ObjectDisposedException`` () =
    task {
        let longRunning: Effect<unit, FiberError, int> =
            effect {
                do! Effect.sleep 5000
                return 99
            }

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () longRunning
                do! Effect.sleep 50
                do! Fiber.interrupt fiber
                let s = Fiber.status fiber
                return s
            }

        let! result = Effect.run () program

        match result with
        | Ok Interrupted -> ()
        | other -> failwith $"Expected Interrupted, got {other}"
    }

[<Fact>]
let ``fiber await returns value on success`` () =
    task {
        let eff: Effect<unit, FiberError, int> = Effect.succeed 42

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () eff
                let! result = Fiber.await fiber
                return result
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(Some 42), result)
    }

[<Fact>]
let ``fiber await returns error on failure`` () =
    task {
        let eff: Effect<unit, FiberError, int> = Effect.fail Boom

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () eff
                do! Effect.sleep 50
                let! result = Fiber.await fiber
                return result
            }

        let! result = Effect.run () program
        Assert.Equal(Error Boom, result)
    }

[<Fact>]
let ``fiber status shows Failed on error`` () =
    task {
        let eff: Effect<unit, FiberError, int> = Effect.fail Boom

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () eff
                // Wait for the fiber to end, however it ends, then read its status.
                do! Effect.fromTask (fun () -> task { try do! (fiber.Task :> Task) with _ -> () })
                return Fiber.status fiber
            }

        let! result = Effect.run () program

        match result with
        | Ok(Failed Boom) -> ()
        | other -> failwith $"Expected Failed Boom, got {other}"
    }

[<Fact>]
let ``fiber implements IDisposable`` () =
    task {
        let eff: Effect<unit, FiberError, int> = Effect.succeed 42

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () eff
                let! _ = Fiber.join fiber
                (fiber :> System.IDisposable).Dispose()
                return true
            }

        let! result = Effect.run () program
        Assert.Equal(Ok true, result)
    }

[<Fact>]
let ``fiber status shows Running for in-progress fiber`` () =
    task {
        let slow: Effect<unit, FiberError, int> =
            effect {
                do! Effect.sleep 5000
                return 1
            }

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () slow
                let s = Fiber.status fiber
                do! Fiber.interrupt fiber
                return s
            }

        let! result = Effect.run () program

        match result with
        | Ok Running -> ()
        | other -> failwith $"Expected Running, got {other}"
    }

[<Fact>]
let ``join propagates typed error from fiber`` () =
    task {
        let failing: Effect<unit, FiberError, int> = Effect.fail Boom

        let program: Effect<unit, FiberError, int> =
            effect {
                let! fiber = EffectConcurrency.fork () failing
                do! Effect.sleep 50
                let! result = Fiber.join fiber
                return result
            }

        let! result = Effect.run () program
        Assert.Equal(Error Boom, result)
    }

[<Fact>]
let ``fiber status shows Died with the exception when the fiber hits a defect`` () =
    task {
        let faulting: Effect<unit, FiberError, int> =
            Effect(fun () _ ->
                task {
                    return failwith "kaboom"
                })

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () faulting
                // Wait for the fiber to end, however it ends, then read its status.
                do! Effect.fromTask (fun () -> task { try do! (fiber.Task :> Task) with _ -> () })
                return Fiber.status fiber
            }

        let! result = Effect.run () program

        match result with
        | Ok(Died ex) -> Assert.Equal("kaboom", ex.Message)
        | other -> failwith $"Expected Died, got {other}"
    }

[<Fact>]
let ``fiber status shows Interrupted when the fiber's work is cancelled`` () =
    task {
        let cancelled: Effect<unit, FiberError, int> =
            Effect(fun () _ -> Task.FromCanceled<Result<int, FiberError>>(CancellationToken(true)))

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () cancelled
                // Wait for the fiber to end, however it ends, then read its status.
                do! Effect.fromTask (fun () -> task { try do! (fiber.Task :> Task) with _ -> () })
                return Fiber.status fiber
            }

        let! result = Effect.run () program

        match result with
        | Ok Interrupted -> ()
        | other -> failwith $"Expected Interrupted, got {other}"
    }

[<Fact>]
let ``fiber await returns None when cancelled via interrupt`` () =
    task {
        let longRunning: Effect<unit, FiberError, int> =
            effect {
                do! Effect.sleep 5000
                return 99
            }

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () longRunning
                do! Effect.sleep 50
                do! Fiber.interrupt fiber
                do! Effect.sleep 50
                let! result = Fiber.await fiber
                return result
            }

        let! result = Effect.run () program
        Assert.Equal(Ok None, result)
    }

[<Fact>]
let ``zipPar returns second error when first succeeds`` () =
    task {
        let eff1: Effect<unit, FiberError, int> = Effect.succeed 1

        let eff2: Effect<unit, FiberError, int> =
            effect {
                do! Effect.sleep 10
                return! Effect.fail Boom
            }

        let! result =
            EffectConcurrency.zipPar eff1 eff2
            |> Effect.run ()

        Assert.Equal(Error Boom, result)
    }

[<Fact>]
let ``timeout propagates error from effect`` () =
    task {
        let failing: Effect<unit, FiberError, int> =
            effect {
                do! Effect.sleep 10
                return! Effect.fail Boom
            }

        let! result =
            failing
            |> EffectConcurrency.timeout (System.TimeSpan.FromSeconds 5.0)
            |> Effect.run ()

        Assert.Equal(Error Boom, result)
    }

[<Fact>]
let ``supervised propagates exception from parent`` () =
    task {
        let child: Effect<unit, FiberError, int> =
            effect {
                do! Effect.sleep 5000
                return 1
            }

        let parent: Effect<unit, FiberError, string> =
            Effect(fun () _ ->
                task {
                    return failwith "parent-crash"
                })

        let mutable threw = false
        try
            let! _ =
                parent
                |> EffectConcurrency.supervised [ child ]
                |> Effect.run ()
            ()
        with _ ->
            threw <- true

        Assert.True(threw)
    }

[<Fact>]
let ``zipPar does not leave the first effect running when the second fails with a defect`` () =
    task {
        let mutable firstFinished = false

        // The first effect is cancelled by the failure of the second; it must have ended either way.
        let first: Effect<unit, FiberError, int> =
            Effect(fun _ ct ->
                task {
                    try
                        do! Task.Delay(200, ct)
                        return Ok 1
                    finally
                        firstFinished <- true
                })

        let second: Effect<unit, FiberError, int> =
            Effect.succeed 2 |> Effect.map (fun _ -> failwith "defect in second")

        let! ex =
            Assert.ThrowsAsync<exn>(fun () -> EffectConcurrency.zipPar first second |> Effect.run () :> Task)

        Assert.Equal("defect in second", ex.Message)
        // zipPar must not return while the first effect is still running in the background.
        Assert.True(firstFinished, "first effect was still running after zipPar returned")
    }

// ---------------------------------------------------------------------------
// raceAll: first success wins; raceFirst: first to finish wins
// ---------------------------------------------------------------------------

let private after (ms: int) (result: Result<string, FiberError>) : Effect<unit, FiberError, string> =
    Effect(fun () ct ->
        task {
            do! Task.Delay(ms, ct)
            return result
        })

[<Fact>]
let ``raceAll returns the first success even when a faster effect fails`` () =
    task {
        let! result =
            EffectConcurrency.raceAll [ after 10 (Error Boom); after 100 (Ok "slow success") ]
            |> Effect.run ()

        Assert.Equal(Ok "slow success", result)
    }

[<Fact>]
let ``raceAll fails with the last error when every effect fails`` () =
    task {
        let! result =
            EffectConcurrency.raceAll [ after 10 (Error Boom); after 80 (Error Timeout) ]
            |> Effect.run ()

        Assert.Equal((Error Timeout: Result<string, FiberError>), result)
    }

[<Fact>]
let ``raceAll cancels the losers once a winner succeeds`` () =
    task {
        let mutable loserCancelled = false

        let loser: Effect<unit, FiberError, string> =
            Effect(fun () ct ->
                task {
                    try
                        do! Task.Delay(5000, ct)
                        return Ok "loser"
                    with :? OperationCanceledException ->
                        loserCancelled <- true
                        return Ok "cancelled"
                })

        let! result =
            EffectConcurrency.raceAll [ loser; after 10 (Ok "winner") ]
            |> Effect.run ()

        Assert.Equal(Ok "winner", result)
        // raceAll awaits the losers before returning, so the flag is already set.
        Assert.True(loserCancelled)
    }

[<Fact>]
let ``raceAll propagates a defect instead of waiting for a success`` () =
    task {
        let defect: Effect<unit, FiberError, string> =
            Effect(fun () _ ->
                task {
                    do! Task.Delay(10)
                    return failwith "racer defect"
                })

        let! ex =
            Assert.ThrowsAsync<exn>(fun () ->
                EffectConcurrency.raceAll [ defect; after 5000 (Ok "slow") ] |> Effect.run () :> Task)

        Assert.Equal("racer defect", ex.Message)
    }

[<Fact>]
let ``raceAll of an empty list fails with ArgumentException`` () =
    task {
        let! _ =
            Assert.ThrowsAsync<ArgumentException>(fun () ->
                (EffectConcurrency.raceAll ([]: Effect<unit, FiberError, string> list)) |> Effect.run () :> Task)

        ()
    }

[<Fact>]
let ``raceFirst returns the first effect to finish, even a failure`` () =
    task {
        let! result =
            EffectConcurrency.raceFirst [ after 10 (Error Boom); after 100 (Ok "slow success") ]
            |> Effect.run ()

        Assert.Equal((Error Boom: Result<string, FiberError>), result)
    }

// ---------------------------------------------------------------------------
// Structured concurrency: a forked fiber is interrupted with its parent
// ---------------------------------------------------------------------------

/// Runs forever until cancelled, then records that it was cancelled.
let private untilCancelled (cancelled: TaskCompletionSource<bool>) : Effect<unit, FiberError, int> =
    Effect(fun () ct ->
        task {
            try
                do! Task.Delay(Timeout.Infinite, ct)
                return Ok 0
            with :? OperationCanceledException ->
                cancelled.TrySetResult true |> ignore
                return raise (OperationCanceledException ct)
        })

let private parentThatForks (forkWith: Effect<unit, FiberError, int> -> Effect<unit, FiberError, Fiber<FiberError, int>>) child =
    effect {
        let! _ = forkWith child
        do! Effect.sleep Timeout.Infinite
        return 0
    }

let private cancelParentAndWatchChild forkWith =
    task {
        let childCancelled = TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously)
        use parentCts = new CancellationTokenSource()

        let parent =
            Effect.runWithCancellation () parentCts.Token (parentThatForks forkWith (untilCancelled childCancelled))

        do! Task.Delay 50
        parentCts.Cancel()
        try
            let! _ = parent
            ()
        with :? OperationCanceledException -> ()

        let! winner = Task.WhenAny(childCancelled.Task, Task.Delay 300)
        return winner = (childCancelled.Task :> Task)
    }

[<Fact>]
let ``forkEffect child is interrupted when the parent is cancelled`` () =
    task {
        let! childWasCancelled = cancelParentAndWatchChild EffectConcurrency.forkEffect
        Assert.True(childWasCancelled, "child kept running after its parent was cancelled")
    }

[<Fact>]
let ``fork child is interrupted when the parent is cancelled`` () =
    task {
        let! childWasCancelled = cancelParentAndWatchChild (EffectConcurrency.fork ())
        Assert.True(childWasCancelled, "child kept running after its parent was cancelled")
    }

[<Fact>]
let ``forkDaemon child keeps running when the parent is cancelled`` () =
    task {
        let! childWasCancelled = cancelParentAndWatchChild EffectConcurrency.forkDaemon
        Assert.False(childWasCancelled, "daemon fiber was cancelled with its parent")
    }

[<Fact>]
let ``interrupt after the fiber completed is a no-op`` () =
    task {
        let program =
            effect {
                let! fiber = EffectConcurrency.forkEffect (Effect.succeed 7: Effect<unit, FiberError, int>)
                let! value = Fiber.join fiber
                do! Fiber.interrupt fiber
                return value, Fiber.status fiber
            }

        let! result = Effect.run () program

        match result with
        | Ok(7, Completed 7) -> ()
        | other -> failwith $"Expected Ok (7, Completed 7), got {other}"
    }

[<Fact>]
let ``a fiber that ignores interruption and finishes reports its result`` () =
    task {
        let ignoresToken: Effect<unit, FiberError, int> =
            Effect(fun () _ ->
                task {
                    do! Task.Delay(100)
                    return (Ok 99: Result<int, FiberError>)
                })

        let program =
            effect {
                let! fiber = EffectConcurrency.fork () ignoresToken
                do! Effect.sleep 20
                do! Fiber.interrupt fiber
                return Fiber.status fiber
            }

        let! result = Effect.run () program

        match result with
        | Ok(Completed 99) -> ()
        | other -> failwith $"Expected Completed 99, got {other}"
    }
