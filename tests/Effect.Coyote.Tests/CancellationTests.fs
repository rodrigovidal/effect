/// Cancellation arriving in the middle of an operation, checked under every interleaving Coyote
/// explores (Coyote fires Task.Delay timers at arbitrary points, so the live clock races too).
module Eff.Tests.Coyote.CancellationTests

open System
open System.Threading
open System.Threading.Tasks
open Microsoft.Coyote.Specifications
open Xunit
open Eff
open Eff.Tests.Coyote.Harness

/// Runs eff on token, catching how it ended.
let private runOn (ct: CancellationToken) (Effect f: Effect<unit, string, 'A>) : Task<Choice<Result<'A, string>, exn>> =
    task {
        try
            let! r = f () ct
            return Choice1Of2 r
        with ex ->
            return Choice2Of2 ex
    }

/// Waits for t.
let private waitFor (t: Task) : Effect<unit, string, unit> =
    Effect(fun () _ ->
        task {
            do! t
            return Ok()
        })

/// Counts itself as running for a few yields. Ignores cancellation.
let private busy (running: int ref) (yields: int) : Effect<unit, string, int> =
    Effect(fun () _ ->
        task {
            Interlocked.Increment(&running.contents) |> ignore

            for _ in 1..yields do
                do! Task.Yield()

            Interlocked.Decrement(&running.contents) |> ignore
            return Ok 42
        })

[<Fact>]
let ``a Semaphore waiter cancelled while the permit is released never loses the permit`` () =
    check "semaphore/cancel-vs-release" (fun () ->
        task {
            let sem = Semaphore.Create 1
            let inside = ref 0
            let worst = ref 0

            let body: Effect<unit, string, int> =
                Effect(fun () _ ->
                    task {
                        let n = Interlocked.Increment(&inside.contents)
                        if n > worst.Value then worst.Value <- n
                        do! Task.Yield()
                        Interlocked.Decrement(&inside.contents) |> ignore
                        return Ok 1
                    })

            use cts = new CancellationTokenSource()
            let holder = runOn CancellationToken.None (Semaphore.withPermit sem body)
            let waiter = runOn cts.Token (Semaphore.withPermit sem body)
            let third = runOn CancellationToken.None (Semaphore.withPermit sem body)
            do! Task.Yield()
            cts.Cancel()
            let! _ = holder
            let! _ = waiter
            let! t = third
            Specification.Assert((t = Choice1Of2(Ok 1)), sprintf "the third waiter ended with %A" t)
            Specification.Assert((worst.Value = 1), sprintf "%d fibers held the permit at once" worst.Value)
            Specification.Assert((sem.Available = 1), sprintf "%d permit(s) free at the end instead of 1" sem.Available)
        })

[<Fact>]
let ``cancelling a waiter for more permits lets a smaller waiter behind it through`` () =
    check "semaphore/cancel-head-waiter" (fun () ->
        task {
            let sem = Semaphore.Create 2
            let smallIn = TaskCompletionSource()

            // Holds one permit until the small waiter got the other.
            let holder = runOn CancellationToken.None (Semaphore.withPermit sem (waitFor smallIn.Task))
            do! Task.Yield()
            use cts = new CancellationTokenSource()
            // Needs both permits, so it waits at the head of the line.
            let big = runOn cts.Token (Semaphore.withPermits 2 sem (Effect.succeed ()))
            // Needs one, which is free, but waits behind the big one.
            let small =
                runOn CancellationToken.None (Semaphore.withPermit sem (waitFor Task.CompletedTask |> Effect.map (fun () -> smallIn.TrySetResult() |> ignore)))

            cts.Cancel()
            // Never completes (a deadlock, for Coyote) if the small waiter stays stuck.
            let! _ = small
            let! _ = big
            let! _ = holder
            Specification.Assert((sem.Available = 2), sprintf "%d permit(s) free at the end instead of 2" sem.Available)
        })

[<Fact>]
let ``interrupting a fiber as it finishes leaves it ended and nothing running`` () =
    check "fiber/interrupt-vs-finish" (fun () ->
        task {
            let running = ref 0

            let program: Effect<unit, string, int option> =
                effect {
                    let! fiber = EffectConcurrency.forkEffect (busy running 1)
                    do! Fiber.interrupt fiber
                    return! Fiber.await fiber
                }

            let! r = runOn CancellationToken.None program
            Specification.Assert((running.Value = 0), sprintf "%d effect(s) still running after interrupt returned" running.Value)

            match r with
            | Choice1Of2(Ok(Some 42))
            | Choice1Of2(Ok None) -> ()
            | other -> Specification.Assert(false, sprintf "unexpected outcome %A" other)
        })

[<Fact>]
let ``an interrupted fiber runs its finalizer exactly once before interrupt returns`` () =
    check "fiber/interrupt-runs-finalizer" (fun () ->
        task {
            let finalized = ref 0
            let started = TaskCompletionSource()

            let work: Effect<unit, string, unit> =
                Effect(fun () ct ->
                    task {
                        started.TrySetResult() |> ignore
                        do! Task.Delay(Timeout.Infinite, ct)
                        return Ok()
                    })

            let finalizer: Effect<unit, string, unit> =
                Effect(fun () _ ->
                    task {
                        do! Task.Yield()
                        Interlocked.Increment(&finalized.contents) |> ignore
                        return Ok()
                    })

            let program: Effect<unit, string, int> =
                effect {
                    let! fiber = EffectConcurrency.forkEffect (Effect.ensuring finalizer work)
                    do! waitFor started.Task
                    do! Fiber.interrupt fiber
                    return finalized.Value
                }

            let! r = runOn CancellationToken.None program
            Specification.Assert((r = Choice1Of2(Ok 1)), sprintf "finalizer runs seen when interrupt returned: %A" r)
            Specification.Assert((finalized.Value = 1), sprintf "the finalizer ran %d time(s)" finalized.Value)
        })

[<Fact>]
let ``timeout racing the work returns its result or None, never with work still running`` () =
    check "timeout/race-with-completion" (fun () ->
        task {
            let running = ref 0
            let! r = runOn CancellationToken.None (EffectConcurrency.timeout (TimeSpan.FromMilliseconds 1.0) (busy running 2))
            Specification.Assert((running.Value = 0), sprintf "%d effect(s) still running after timeout returned" running.Value)

            match r with
            | Choice1Of2(Ok(Some 42))
            | Choice1Of2(Ok None) -> ()
            | other -> Specification.Assert(false, sprintf "unexpected outcome %A" other)
        })

[<Fact>]
let ``timeout ends with cancellation when the parent is cancelled after the timer fired`` () =
    check "timeout/parent-cancelled-after-timer" (fun () ->
        task {
            use parent = new CancellationTokenSource()

            // Runs until the timeout cancels it, and then cancels the parent too, before ending:
            // the parent is always cancelled before timeout returns.
            let work: Effect<unit, string, int> =
                Effect(fun () ct ->
                    task {
                        let tcs = TaskCompletionSource()
                        use _ = ct.Register(fun () -> tcs.TrySetResult() |> ignore)
                        do! tcs.Task
                        parent.Cancel()
                        ct.ThrowIfCancellationRequested()
                        return Ok 1
                    })

            let! r = runOn parent.Token (EffectConcurrency.timeout (TimeSpan.FromMilliseconds 1.0) work)

            match r with
            | Choice2Of2(:? OperationCanceledException) -> ()
            | other -> Specification.Assert(false, sprintf "the parent was cancelled, but timeout ended with %A" other)
        })

[<Fact>]
let ``a bounded Queue delivers every item once, in order, to a concurrent taker`` () =
    check "queue/bounded-order" (fun () ->
        task {
            let program: Effect<unit, string, int list> =
                effect {
                    let! q = Queue.bounded<unit, string, int> 1
                    let! producer =
                        EffectConcurrency.forkEffect (
                            effect {
                                do! Queue.put 1 q
                                do! Queue.put 2 q
                                do! Queue.put 3 q
                            }
                        )
                    let! a = Queue.take q
                    let! b = Queue.take q
                    let! c = Queue.take q
                    do! Fiber.join producer
                    return [ a; b; c ]
                }

            let! r = runOn CancellationToken.None program
            Specification.Assert((r = Choice1Of2(Ok [ 1; 2; 3 ])), sprintf "unexpected outcome %A" r)
        })

[<Fact>]
let ``a Hub subscriber gets every item published after it subscribed, in order`` () =
    check "hub/subscriber-order" (fun () ->
        task {
            let program: Effect<unit, string, int list> =
                Effect.scoped (fun scope ->
                    effect {
                        let! hub = Hub.bounded<unit, string, int> 1
                        let! sub = Hub.subscribe scope hub
                        let! publisher =
                            EffectConcurrency.forkEffect (
                                effect {
                                    do! Hub.publish 1 hub
                                    do! Hub.publish 2 hub
                                    do! Hub.publish 3 hub
                                }
                            )
                        let! a = Subscription.take sub
                        let! b = Subscription.take sub
                        let! c = Subscription.take sub
                        do! Fiber.join publisher
                        return [ a; b; c ]
                    })

            let! r = runOn CancellationToken.None program
            Specification.Assert((r = Choice1Of2(Ok [ 1; 2; 3 ])), sprintf "unexpected outcome %A" r)
        })
