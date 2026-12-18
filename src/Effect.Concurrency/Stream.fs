namespace Eff

open System
open System.Runtime.ExceptionServices
open System.Threading
open System.Threading.Tasks

/// A lazy, push-based async sequence with typed errors, environment, and cancellation.
///
/// The producer calls emit for each item and awaits it, which gives natural backpressure.
/// emit answers whether the consumer wants more items: when it returns false, the producer
/// stops and completes with Ok. This is how take, takeWhile and runHead end a stream early.
///
/// The CancellationToken only means real cancellation: producers check it between items and
/// end with an OperationCanceledException, never with a partial Ok.
type Stream<'R, 'E, 'A> =
    Stream of ('R -> CancellationToken -> ('A -> Task<bool>) -> Task<Result<unit, 'E>>)

/// Shared pieces of the stream implementation.
module internal StreamRuntime =

    let more: Task<bool> = Task.FromResult true
    let stop: Task<bool> = Task.FromResult false

    /// A producer looping over synchronous items yields the thread this often, so an infinite
    /// synchronous stream returns control to its caller and can still be cancelled.
    [<Literal>]
    let YieldEvery = 1024

    /// Runs f, capturing a synchronous or asynchronous exception as a value.
    let attempt (t: unit -> Task<'T>) : Task<Choice<'T, exn>> =
        task {
            try
                let! value = t ()
                return Choice1Of2 value
            with ex ->
                return Choice2Of2 ex
        }

    let rethrow (ex: exn) : 'T =
        ExceptionDispatchInfo.Capture(ex).Throw()
        Unchecked.defaultof<'T>

module Stream =

    open StreamRuntime

    let private ok<'E> : Task<Result<unit, 'E>> = Task.FromResult(Ok())

    // ── Constructors ────────────────────────────────────────────

    let empty<'R, 'E, 'A> : Stream<'R, 'E, 'A> =
        Stream(fun _ _ _ -> Task.FromResult(Ok(): Result<unit, 'E>))

    let succeed (a: 'A) : Stream<'R, 'E, 'A> =
        Stream(fun _ ct emit ->
            task {
                ct.ThrowIfCancellationRequested()
                let! _ = emit a
                return (Ok(): Result<unit, 'E>)
            })

    let fail (e: 'E) : Stream<'R, 'E, 'A> =
        Stream(fun _ _ _ -> Task.FromResult(Error e: Result<unit, 'E>))

    let fromList (items: 'A list) : Stream<'R, 'E, 'A> =
        Stream(fun _ ct emit ->
            task {
                let mutable remaining = items
                let mutable go = true
                let mutable steps = 0

                while go && not remaining.IsEmpty do
                    ct.ThrowIfCancellationRequested()
                    let! wantsMore = emit remaining.Head
                    remaining <- remaining.Tail
                    go <- wantsMore
                    steps <- steps + 1

                    if steps % YieldEvery = 0 then
                        do! Task.Yield()

                return (Ok(): Result<unit, 'E>)
            })

    let fromSeq (items: 'A seq) : Stream<'R, 'E, 'A> =
        Stream(fun _ ct emit ->
            task {
                use enumerator = items.GetEnumerator()
                let mutable go = true
                let mutable steps = 0

                while go && enumerator.MoveNext() do
                    ct.ThrowIfCancellationRequested()
                    let! wantsMore = emit enumerator.Current
                    go <- wantsMore
                    steps <- steps + 1

                    if steps % YieldEvery = 0 then
                        do! Task.Yield()

                return (Ok(): Result<unit, 'E>)
            })

    let fromEffect (eff: Effect<'R, 'E, 'A>) : Stream<'R, 'E, 'A> =
        let (Effect f) = eff

        Stream(fun r ct emit ->
            task {
                match! f r ct with
                | Ok a ->
                    let! _ = emit a
                    return Ok()
                | Error e -> return Error e
            })

    let range (start: int) (count: int) : Stream<'R, 'E, int> =
        Stream(fun _ ct emit ->
            task {
                let mutable i = 0
                let mutable go = true

                while go && i < count do
                    ct.ThrowIfCancellationRequested()
                    let! wantsMore = emit (start + i)
                    go <- wantsMore
                    i <- i + 1

                    if i % YieldEvery = 0 then
                        do! Task.Yield()

                return (Ok(): Result<unit, 'E>)
            })

    let unfold (seed: 'S) (f: 'S -> ('A * 'S) option) : Stream<'R, 'E, 'A> =
        Stream(fun _ ct emit ->
            task {
                let mutable state = seed
                let mutable go = true
                let mutable steps = 0

                while go do
                    ct.ThrowIfCancellationRequested()

                    match f state with
                    | Some(a, nextState) ->
                        let! wantsMore = emit a
                        state <- nextState
                        go <- wantsMore
                        steps <- steps + 1

                        if steps % YieldEvery = 0 then
                            do! Task.Yield()
                    | None -> go <- false

                return (Ok(): Result<unit, 'E>)
            })

    let private repeatUpTo (limit: int option) (eff: Effect<'R, 'E, 'A>) : Stream<'R, 'E, 'A> =
        let (Effect f) = eff

        Stream(fun r ct emit ->
            task {
                let mutable error = None
                let mutable go = true
                let mutable i = 0

                while go && error.IsNone && (limit.IsNone || i < limit.Value) do
                    ct.ThrowIfCancellationRequested()

                    match! f r ct with
                    | Ok a ->
                        let! wantsMore = emit a
                        go <- wantsMore
                        i <- i + 1

                        if i % YieldEvery = 0 then
                            do! Task.Yield()
                    | Error e -> error <- Some e

                match error with
                | Some e -> return Error e
                | None -> return Ok()
            })

    /// Runs eff again and again, emitting each result, until it fails or the consumer stops.
    let repeatEffect (eff: Effect<'R, 'E, 'A>) : Stream<'R, 'E, 'A> = repeatUpTo None eff

    let repeatEffectN (n: int) (eff: Effect<'R, 'E, 'A>) : Stream<'R, 'E, 'A> = repeatUpTo (Some n) eff

    // ── Transforms ──────────────────────────────────────────────

    let map (f: 'A -> 'B) (Stream run) : Stream<'R, 'E, 'B> =
        Stream(fun r ct emit -> run r ct (fun a -> emit (f a)))

    /// Runs f on each item. The first typed error stops the stream and becomes its result.
    let mapEffect (f: 'A -> Effect<'R, 'E, 'B>) (Stream run) : Stream<'R, 'E, 'B> =
        Stream(fun r ct emit ->
            task {
                let error = ref None

                let! result =
                    run r ct (fun a ->
                        task {
                            let (Effect g) = f a

                            match! g r ct with
                            | Ok b -> return! emit b
                            | Error e ->
                                error.Value <- Some e
                                return false
                        })

                match error.Value with
                | Some e -> return Error e
                | None -> return result
            })

    let filter (predicate: 'A -> bool) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit -> run r ct (fun a -> if predicate a then emit a else more))

    let filterEffect (predicate: 'A -> Effect<'R, 'E, bool>) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            task {
                let error = ref None

                let! result =
                    run r ct (fun a ->
                        task {
                            let (Effect g) = predicate a

                            match! g r ct with
                            | Ok true -> return! emit a
                            | Ok false -> return true
                            | Error e ->
                                error.Value <- Some e
                                return false
                        })

                match error.Value with
                | Some e -> return Error e
                | None -> return result
            })

    /// The first n items. The upstream stops as soon as the n-th item is emitted; with n <= 0
    /// it doesn't run at all.
    let take (n: int) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            if n <= 0 then
                ok
            else
                let count = ref 0

                run r ct (fun a ->
                    task {
                        count.Value <- count.Value + 1
                        let! wantsMore = emit a
                        return wantsMore && count.Value < n
                    }))

    let drop (n: int) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            let count = ref 0

            run r ct (fun a ->
                count.Value <- count.Value + 1
                if count.Value > n then emit a else more))

    let takeWhile (predicate: 'A -> bool) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit -> run r ct (fun a -> if predicate a then emit a else stop))

    let scan (seed: 'S) (f: 'S -> 'A -> 'S) (Stream run) : Stream<'R, 'E, 'S> =
        Stream(fun r ct emit ->
            task {
                let state = ref seed
                let! wantsMore = emit seed

                if not wantsMore then
                    return Ok()
                else
                    return!
                        run r ct (fun a ->
                            state.Value <- f state.Value a
                            emit state.Value)
            })

    let concat (Stream run1) (Stream run2) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            task {
                let stopped = ref false

                let tracked a =
                    task {
                        let! wantsMore = emit a
                        if not wantsMore then stopped.Value <- true
                        return wantsMore
                    }

                match! run1 r ct tracked with
                | Ok() when stopped.Value -> return Ok()
                | Ok() -> return! run2 r ct emit
                | Error e -> return Error e
            })

    let flatMap (f: 'A -> Stream<'R, 'E, 'B>) (Stream run) : Stream<'R, 'E, 'B> =
        Stream(fun r ct emit ->
            task {
                let error = ref None
                let stopped = ref false

                let inner b =
                    task {
                        let! wantsMore = emit b
                        if not wantsMore then stopped.Value <- true
                        return wantsMore
                    }

                let! result =
                    run r ct (fun a ->
                        task {
                            let (Stream innerRun) = f a

                            match! innerRun r ct inner with
                            | Ok() -> return not stopped.Value
                            | Error e ->
                                error.Value <- Some e
                                return false
                        })

                match error.Value with
                | Some e -> return Error e
                | None -> return result
            })

    let mapError (f: 'E1 -> 'E2) (Stream run) : Stream<'R, 'E2, 'A> =
        Stream(fun r ct emit ->
            task {
                match! run r ct emit with
                | Ok() -> return Ok()
                | Error e -> return Error(f e)
            })

    let tap (f: 'A -> unit) (stream: Stream<'R, 'E, 'A>) : Stream<'R, 'E, 'A> =
        stream
        |> map (fun a ->
            f a
            a)

    /// Chunks of size items; the last chunk may be smaller. Nothing is emitted for a partial
    /// chunk when the upstream fails.
    let grouped (size: int) (Stream run) : Stream<'R, 'E, 'A list> =
        Stream(fun r ct emit ->
            task {
                let buffer = System.Collections.Generic.List<'A>(size)
                let stopped = ref false

                let! result =
                    run r ct (fun a ->
                        task {
                            buffer.Add(a)

                            if buffer.Count >= size then
                                let chunk = List.ofSeq buffer
                                buffer.Clear()
                                let! wantsMore = emit chunk
                                if not wantsMore then stopped.Value <- true
                                return wantsMore
                            else
                                return true
                        })

                match result with
                | Ok() ->
                    if buffer.Count > 0 && not stopped.Value then
                        let! _ = emit (List.ofSeq buffer)
                        ()

                    return Ok()
                | Error e -> return Error e
            })

    /// Waits delay on the current clock (see Clock) after each item the consumer still wants.
    let throttle (delay: TimeSpan) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            run r ct (fun a ->
                task {
                    let! wantsMore = emit a

                    if wantsMore then
                        do! Clock.current().Sleep(delay, ct)

                    return wantsMore
                }))

    // ── Consumers (run the stream) ──────────────────────────────

    let runCollect (Stream run) : Effect<'R, 'E, 'A list> =
        Effect(fun r ct ->
            task {
                let results = System.Collections.Generic.List<'A>()

                let! result =
                    run r ct (fun a ->
                        results.Add(a)
                        more)

                match result with
                | Ok() -> return Ok(List.ofSeq results)
                | Error e -> return Error e
            })

    let runForEach (f: 'A -> unit) (Stream run) : Effect<'R, 'E, unit> =
        Effect(fun r ct ->
            run r ct (fun a ->
                f a
                more))

    /// Runs f on each item. The first typed error stops the stream and becomes the result.
    let runForEachEffect (f: 'A -> Effect<'R, 'E, unit>) (Stream run) : Effect<'R, 'E, unit> =
        Effect(fun r ct ->
            task {
                let error = ref None

                let! result =
                    run r ct (fun a ->
                        task {
                            let (Effect g) = f a

                            match! g r ct with
                            | Ok() -> return true
                            | Error e ->
                                error.Value <- Some e
                                return false
                        })

                match error.Value with
                | Some e -> return Error e
                | None -> return result
            })

    let runFold (seed: 'S) (f: 'S -> 'A -> 'S) (Stream run) : Effect<'R, 'E, 'S> =
        Effect(fun r ct ->
            task {
                let state = ref seed

                let! result =
                    run r ct (fun a ->
                        state.Value <- f state.Value a
                        more)

                match result with
                | Ok() -> return Ok state.Value
                | Error e -> return Error e
            })

    let runDrain (Stream run) : Effect<'R, 'E, unit> =
        Effect(fun r ct -> run r ct (fun _ -> more))

    let runCount (Stream run) : Effect<'R, 'E, int> =
        Effect(fun r ct ->
            task {
                let count = ref 0

                let! result =
                    run r ct (fun _ ->
                        count.Value <- count.Value + 1
                        more)

                match result with
                | Ok() -> return Ok count.Value
                | Error e -> return Error e
            })

    /// The first item, stopping the stream right after it.
    let runHead (Stream run) : Effect<'R, 'E, 'A option> =
        Effect(fun r ct ->
            task {
                let head = ref None

                let! result =
                    run r ct (fun a ->
                        head.Value <- Some a
                        stop)

                match result with
                | Ok() -> return Ok head.Value
                | Error e -> return Error e
            })

    let runLast (Stream run) : Effect<'R, 'E, 'A option> =
        Effect(fun r ct ->
            task {
                let last = ref None

                let! result =
                    run r ct (fun a ->
                        last.Value <- Some a
                        more)

                match result with
                | Ok() -> return Ok last.Value
                | Error e -> return Error e
            })

    // ── Queue integration ───────────────────────────────────────

    /// The items of the queue, as they arrive. Ends when the consumer stops; runs until
    /// cancelled otherwise, and then ends with an OperationCanceledException.
    let fromQueue (queue: Queue<'A>) : Stream<'R, 'E, 'A> =
        Stream(fun _ ct emit ->
            task {
                let reader = queue.Channel.Reader
                let mutable go = true
                let mutable steps = 0

                while go do
                    let! item = reader.ReadAsync(ct)
                    let! wantsMore = emit item
                    go <- wantsMore
                    steps <- steps + 1

                    if steps % YieldEvery = 0 then
                        do! Task.Yield()

                return (Ok(): Result<unit, 'E>)
            })

    let toQueue (queue: Queue<'A>) (Stream run) : Effect<'R, 'E, unit> =
        Effect(fun r ct ->
            run r ct (fun a ->
                task {
                    do! queue.Channel.Writer.WriteAsync(a, ct)
                    return true
                }))

    // ── Merge ───────────────────────────────────────────────────

    /// Runs every stream at the same time, emitting their items as they come, one at a time.
    /// The first stream to fail (typed error or defect) cancels the others; when the consumer
    /// stops, all of them are cancelled. Every stream has ended before mergeAll returns.
    /// Items are handed to the consumer one at a time, so a consumer that waits, while handling an
    /// item, for something another merged stream only produces after emitting, deadlocks.
    let mergeAll (streams: Stream<'R, 'E, 'A> list) : Stream<'R, 'E, 'A> =
        match streams with
        | [] -> empty
        | [ s ] -> s
        | _ ->
            Stream(fun r ct emit ->
                task {
                    use gate = new SemaphoreSlim(1, 1)
                    use cts = CancellationTokenSource.CreateLinkedTokenSource(ct)
                    let stopped = ref false
                    let failureLock = obj ()
                    let failure: Choice<Result<unit, 'E>, exn> voption ref = ref ValueNone

                    let safeEmit a =
                        task {
                            do! gate.WaitAsync(cts.Token)

                            try
                                if Volatile.Read(&stopped.contents) then
                                    return false
                                else
                                    let! wantsMore = emit a

                                    if not wantsMore then
                                        // The consumer is done: stop every stream.
                                        Volatile.Write(&stopped.contents, true)
                                        cts.Cancel()

                                    return wantsMore
                            finally
                                gate.Release() |> ignore
                        }

                    // Runs one stream and records it if it is the first to fail.
                    let runOne (Stream run) : Task<unit> =
                        task {
                            let! outcome = attempt (fun () -> Task.Run<Result<unit, 'E>>(fun () -> run r cts.Token safeEmit))

                            let isFailure =
                                match outcome with
                                | Choice1Of2(Ok()) -> false
                                | Choice1Of2(Error _) -> true
                                // A stream we cancelled ourselves ends with OperationCanceledException: not a failure.
                                | Choice2Of2 ex -> not (ex :? OperationCanceledException && cts.IsCancellationRequested)

                            if isFailure then
                                let first =
                                    lock failureLock (fun () ->
                                        if failure.Value.IsNone then
                                            failure.Value <- ValueSome outcome
                                            true
                                        else
                                            false)

                                if first then
                                    Volatile.Write(&stopped.contents, true)
                                    cts.Cancel()
                        }

                    let! _ = Task.WhenAll(streams |> List.map runOne)

                    ct.ThrowIfCancellationRequested()

                    match failure.Value with
                    | ValueSome(Choice2Of2 ex) -> return rethrow ex
                    | ValueSome(Choice1Of2 result) -> return result
                    | ValueNone -> return Ok()
                })

    /// Runs both streams at the same time; see mergeAll.
    let merge (s1: Stream<'R, 'E, 'A>) (s2: Stream<'R, 'E, 'A>) : Stream<'R, 'E, 'A> = mergeAll [ s1; s2 ]

