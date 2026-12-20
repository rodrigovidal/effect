/// Invariants of the concurrent operators, checked under every interleaving Coyote explores.
/// Each test is the Coyote version of a bug that a review or the contract suite found before.
module Eff.Tests.Coyote.ConcurrencyTests

open System
open System.Threading
open System.Threading.Tasks
open Microsoft.Coyote.Specifications
open Xunit
open Eff
open Eff.Tests.Coyote.Harness

exception Boom of string

/// A stream that yields to the scheduler before each item.
let private yielding (items: int list) : Stream<unit, string, int> =
    Stream(fun () ct emit ->
        task {
            let mutable go = true
            let mutable rest = items

            while go && not rest.IsEmpty do
                do! Task.Yield()
                ct.ThrowIfCancellationRequested()
                let! more = emit rest.Head
                rest <- rest.Tail
                go <- more

            return Ok()
        })

/// Waits until ct is cancelled, then ends with OperationCanceledException.
let private untilCancelled (ct: CancellationToken) : Task =
    task {
        let tcs = TaskCompletionSource()
        use _ = ct.Register(fun () -> tcs.TrySetResult() |> ignore)
        do! tcs.Task
        ct.ThrowIfCancellationRequested()
    }

/// A stream that emits nothing and only ends when cancelled.
let private hanging: Stream<unit, string, int> =
    Stream(fun () ct _ ->
        task {
            do! untilCancelled ct
            return Ok()
        })

/// A stream that fails with a typed error after a yield.
let private failing: Stream<unit, string, int> =
    Stream(fun () _ _ ->
        task {
            do! Task.Yield()
            return Error "e"
        })

/// Runs the stream with emit as its consumer: its result, or the exception it ended with.
let private run (stream: Stream<unit, string, int>) (emit: int -> Task<bool>) : Task<Choice<Result<unit, string>, exn>> =
    let (Stream f) = stream

    task {
        try
            let! r = f () CancellationToken.None emit
            return Choice1Of2 r
        with ex ->
            return Choice2Of2 ex
    }

[<Fact>]
let ``merge never calls the consumer again after it died`` () =
    check "merge/consumer-died" (fun () ->
        task {
            let died = ref false
            let after = ref 0

            let emit (_: int) : Task<bool> =
                if died.Value then
                    after.Value <- after.Value + 1
                    Task.FromResult true
                else
                    died.Value <- true
                    raise (Boom "consumer")

            let! _ = run (Stream.merge (yielding [ 1; 2 ]) (yielding [ 3; 4 ])) emit
            Specification.Assert((after.Value = 0), sprintf "the consumer was called %d more time(s) after it died" after.Value)
        })

[<Fact>]
let ``a failure in one merged stream stops one that hangs`` () =
    check "merge/failure-stops-hanging" (fun () ->
        task {
            let! r = run (Stream.merge failing hanging) (fun _ -> Task.FromResult true)

            match r with
            | Choice1Of2(Error "e") -> ()
            | other -> Specification.Assert(false, sprintf "expected Error e, got %A" other)
        })

[<Fact>]
let ``merge never hides the defect of a finalizer behind a typed error`` () =
    check "merge/typed-error-hides-defect" (fun () ->
        task {
            let finalizerDied = ref false

            let dies: Effect<unit, string, unit> =
                Effect(fun () _ ->
                    finalizerDied.Value <- true
                    Task.FromException<Result<unit, string>>(Boom "finalizer"))

            let! r = run (Stream.merge failing (hanging |> Stream.ensuring dies)) (fun _ -> Task.FromResult true)

            match r with
            | Choice2Of2 _ -> ()
            | other when not finalizerDied.Value -> ignore other
            | other -> Specification.Assert(false, sprintf "the finalizer died, but the merge ended with %A" other)
        })

[<Fact>]
let ``mapEffectPar leaves no item running after the consumer stopped`` () =
    check "mapEffectPar/items-in-flight" (fun () ->
        task {
            let running = ref 0

            // Ignores cancellation, like careless code.
            let item (i: int) : Effect<unit, string, int> =
                Effect(fun () _ ->
                    task {
                        Interlocked.Increment(&running.contents) |> ignore
                        do! Task.Yield()
                        do! Task.Yield()
                        Interlocked.Decrement(&running.contents) |> ignore
                        return Ok i
                    })

            let! _ = run (yielding [ 1; 2; 3 ] |> Stream.mapEffectPar 2 item) (fun _ -> Task.FromResult false)
            Specification.Assert((running.Value = 0), sprintf "%d item(s) still running after the stream ended" running.Value)
        })

[<Fact>]
let ``mapEffectPar never drops the defect of an item after the consumer stopped`` () =
    check "mapEffectPar/defect-after-stop" (fun () ->
        task {
            let died = ref false

            let item (i: int) : Effect<unit, string, int> =
                Effect(fun () _ ->
                    task {
                        do! Task.Yield()

                        if i = 2 then
                            do! Task.Yield()
                            died.Value <- true
                            raise (Boom "item")

                        return Ok i
                    })

            let! r = run (yielding [ 1; 2 ] |> Stream.mapEffectPar 2 item) (fun _ -> Task.FromResult false)

            match r with
            | Choice2Of2 _ -> ()
            | other when not died.Value -> ignore other
            | other -> Specification.Assert(false, sprintf "an item died, but the stream ended with %A" other)
        })

[<Fact>]
let ``cancelling the root interrupts a fiber forked three levels down`` () =
    check "fiber/orphan-three-levels" (fun () ->
        task {
            use cts = new CancellationTokenSource()
            let started = TaskCompletionSource()
            let ended = TaskCompletionSource()

            let leaf: Effect<unit, string, unit> =
                Effect(fun () ct ->
                    task {
                        started.TrySetResult() |> ignore

                        try
                            do! untilCancelled ct
                        finally
                            ended.TrySetResult() |> ignore

                        return Ok()
                    })

            // Each level forks the next and ends at once.
            let level2: Effect<unit, string, unit> = EffectConcurrency.forkEffect leaf |> Effect.map ignore
            let level1: Effect<unit, string, unit> = EffectConcurrency.forkEffect level2 |> Effect.map ignore
            let (Effect root) = level1

            let! _ = root () cts.Token
            do! started.Task
            cts.Cancel()
            // Never completes (a deadlock, for Coyote) if the leaf was orphaned.
            do! ended.Task
        })

/// yielding, counting itself in running from its start until it ends, however it ends.
let private tracked (running: int ref) (items: int list) : Stream<unit, string, int> =
    let (Stream f) = yielding items

    Stream(fun () ct emit ->
        task {
            Interlocked.Increment(&running.contents) |> ignore

            try
                return! f () ct emit
            finally
                Interlocked.Decrement(&running.contents) |> ignore
        })

/// Collects what the consumer got.
let private collector () =
    let got = ResizeArray<int>()
    got, (fun (i: int) -> lock got (fun () -> got.Add i); Task.FromResult true)

[<Fact>]
let ``buffer delivers every item once, in order`` () =
    check "buffer/order" (fun () ->
        task {
            let got, emit = collector ()
            let! r = run (yielding [ 1; 2; 3; 4 ] |> Stream.buffer 1) emit
            Specification.Assert((r = Choice1Of2(Ok())), sprintf "buffer ended with %A" r)
            Specification.Assert((List.ofSeq got = [ 1; 2; 3; 4 ]), sprintf "the consumer got %A" (List.ofSeq got))
        })

[<Fact>]
let ``buffer delivers the items before a failure, then the failure`` () =
    check "buffer/items-then-failure" (fun () ->
        task {
            let got, emit = collector ()
            let! r = run (Stream.concat (yielding [ 1; 2 ]) failing |> Stream.buffer 1) emit
            Specification.Assert((r = Choice1Of2(Error "e")), sprintf "buffer ended with %A" r)
            Specification.Assert((List.ofSeq got = [ 1; 2 ]), sprintf "the consumer got %A" (List.ofSeq got))
        })

[<Fact>]
let ``buffer leaves its upstream stopped once the consumer stopped`` () =
    check "buffer/consumer-stops" (fun () ->
        task {
            let running = ref 0
            let calls = ref 0

            let emit (_: int) =
                calls.Value <- calls.Value + 1
                Task.FromResult(calls.Value < 2)

            let! r = run (tracked running [ 1; 2; 3; 4; 5 ] |> Stream.buffer 2) emit
            Specification.Assert((r = Choice1Of2(Ok())), sprintf "buffer ended with %A" r)
            Specification.Assert((calls.Value = 2), sprintf "the consumer was called %d times after asking to stop at 2" calls.Value)
            Specification.Assert((running.Value = 0), "the upstream still runs after buffer ended")
        })

[<Fact>]
let ``zip pairs items in order and stops with the shorter side`` () =
    check "zip/pairs" (fun () ->
        task {
            let got = ResizeArray<int * int>()
            let running = ref 0
            let (Stream f) = Stream.zip (tracked running [ 1; 2; 3 ]) (tracked running [ 10; 20 ])
            let! r = f () CancellationToken.None (fun p -> got.Add p; Task.FromResult true)
            Specification.Assert((r = Ok()), sprintf "zip ended with %A" r)
            Specification.Assert((List.ofSeq got = [ (1, 10); (2, 20) ]), sprintf "the consumer got %A" (List.ofSeq got))
            Specification.Assert((running.Value = 0), "a side still runs after zip ended")
        })

[<Fact>]
let ``a failure on one side of zip stops the other, which hangs`` () =
    check "zip/failure-stops-hanging" (fun () ->
        task {
            let (Stream f) = Stream.zip failing hanging

            let! r =
                task {
                    try
                        let! r = f () CancellationToken.None (fun _ -> Task.FromResult true)
                        return Choice1Of2 r
                    with ex ->
                        return Choice2Of2 ex
                }

            match r with
            | Choice1Of2(Error "e") -> ()
            | other -> Specification.Assert(false, sprintf "expected Error e, got %A" other)
        })

[<Fact>]
let ``zip leaves both sides stopped once the consumer stopped`` () =
    check "zip/consumer-stops" (fun () ->
        task {
            let running = ref 0
            let calls = ref 0
            let (Stream f) = Stream.zip (tracked running [ 1; 2; 3 ]) (tracked running [ 10; 20; 30 ])
            let! r = f () CancellationToken.None (fun _ -> calls.Value <- calls.Value + 1; Task.FromResult false)
            Specification.Assert((r = Ok()), sprintf "zip ended with %A" r)
            Specification.Assert((calls.Value = 1), sprintf "the consumer was called %d times after asking to stop" calls.Value)
            Specification.Assert((running.Value = 0), sprintf "%d side(s) still running after zip ended" running.Value)
        })
