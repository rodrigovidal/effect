namespace Eff

open System
open System.Runtime.ExceptionServices
open System.Threading
open System.Threading.Channels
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

    /// Rethrows primary, or, when others failed too (a cleanup that died while being cancelled
    /// because of primary, say), an AggregateException of all of them, as Effect.ensuring does:
    /// a defect is never hidden.
    let rethrowAll (primary: exn) (others: exn list) : 'T =
        match others with
        | [] -> rethrow primary
        | _ -> raise (AggregateException(primary :: others))

    /// A defect: any exception but a plain cancellation.
    let isDefect (ex: exn) = not (ex :? OperationCanceledException)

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
                ct.ThrowIfCancellationRequested()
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

    /// The items f maps to Some, mapped.
    let choose (f: 'A -> 'B option) (Stream run) : Stream<'R, 'E, 'B> =
        Stream(fun r ct emit ->
            run r ct (fun a ->
                match f a with
                | Some b -> emit b
                | None -> more))

    /// Skips items while predicate holds, then emits the rest, the first non-matching one included.
    let dropWhile (predicate: 'A -> bool) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            let dropping = ref true

            run r ct (fun a ->
                if dropping.Value && predicate a then
                    more
                else
                    dropping.Value <- false
                    emit a))

    /// Emits items up to and including the first one that satisfies predicate, then stops.
    let takeUntil (predicate: 'A -> bool) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            run r ct (fun a ->
                task {
                    let! wantsMore = emit a
                    return wantsMore && not (predicate a)
                }))

    /// Drops items equal to the one just before them.
    let distinctUntilChanged (Stream run) : Stream<'R, 'E, 'A> when 'A: equality =
        Stream(fun r ct emit ->
            let last = ref ValueNone

            run r ct (fun a ->
                match last.Value with
                | ValueSome previous when previous = a -> more
                | _ ->
                    last.Value <- ValueSome a
                    emit a))

    /// Pairs each item with its position, from 0.
    let zipWithIndex (Stream run) : Stream<'R, 'E, 'A * int64> =
        Stream(fun r ct emit ->
            let index = ref -1L

            run r ct (fun a ->
                index.Value <- index.Value + 1L
                emit (a, index.Value)))

    /// After a typed error, continues with the stream handler builds from it. The items emitted
    /// before the error stay emitted. Defects and cancellation propagate.
    /// When the consumer had already stopped, the handler doesn't run: the stream ends with Ok.
    let catchAll (handler: 'E1 -> Stream<'R, 'E2, 'A>) (Stream run) : Stream<'R, 'E2, 'A> =
        Stream(fun r ct emit ->
            task {
                let stopped = ref false

                let tracked a =
                    task {
                        let! wantsMore = emit a
                        if not wantsMore then stopped.Value <- true
                        return wantsMore
                    }

                match! run r ct tracked with
                | Ok() -> return Ok()
                | Error _ when stopped.Value -> return Ok()
                | Error e ->
                    let (Stream recover) = handler e
                    return! recover r ct emit
            })

    /// Runs finalizer when the stream ends, however it ends: completed, stopped early by its
    /// consumer, failed, threw or cancelled. Follows the rules of Effect.ensuring.
    let ensuring (finalizer: Effect<'R, 'E, unit>) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            let (Effect g) = Effect.ensuring finalizer (Effect(fun r ct -> run r ct emit))
            g r ct)

    /// Acquires a resource, emits the items of the stream use builds from it, and releases the
    /// resource when that stream ends, however it ends. If acquire fails, the stream fails with
    /// its error and nothing is released. Follows the rules of Effect.acquireUseRelease.
    let acquireRelease
        (acquire: Effect<'R, 'E, 'A>)
        (release: 'A -> Effect<'R, 'E, unit>)
        (useResource: 'A -> Stream<'R, 'E, 'B>)
        : Stream<'R, 'E, 'B> =
        Stream(fun r ct emit ->
            let using resource =
                Effect(fun r ct ->
                    let (Stream run) = useResource resource
                    run r ct emit)

            let (Effect g) = Effect.acquireUseRelease acquire using release
            g r ct)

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
                if size < 1 then
                    raise (ArgumentOutOfRangeException(nameof size, size, "A group needs a size of at least 1."))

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

    // ── Schedules ───────────────────────────────────────────────

    /// Runs the stream again as long as decide gives an input the schedule continues for,
    /// waiting for the schedule's delay first. Never again once the consumer has stopped.
    let private rerun (schedule: Schedule<'X>) (decide: Result<unit, 'E> -> 'X voption) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            task {
                let stopped = ref false

                let watched a =
                    task {
                        let! wantsMore = emit a
                        if not wantsMore then stopped.Value <- true
                        return wantsMore
                    }

                let mutable attempt = 0
                let mutable result = Ok()
                let mutable go = true

                while go do
                    let! res = run r ct watched
                    result <- res

                    match decide res with
                    | ValueSome x when not stopped.Value ->
                        match schedule.Step x attempt with
                        | Done -> go <- false
                        | Continue delay ->
                            ct.ThrowIfCancellationRequested()

                            // Task.Delay rounds a delay under 1 ms down to no delay at all.
                            if delay >= TimeSpan.FromMilliseconds 1.0 then
                                do! Clock.current().Sleep(min delay Schedule.longestDelay, ct)
                            elif attempt % YieldEvery = YieldEvery - 1 then
                                do! Task.Yield()

                            attempt <- attempt + 1
                    | _ -> go <- false

                return result
            })

    /// Runs the stream again from the start after each typed error, as long as the schedule
    /// continues: the items emitted before the error are emitted again. A defect, the caller's
    /// cancellation or a consumer that stopped ends it for good.
    let retry (schedule: Schedule<'E>) (stream: Stream<'R, 'E, 'A>) : Stream<'R, 'E, 'A> =
        rerun schedule (function Error e -> ValueSome e | Ok() -> ValueNone) stream

    /// Runs the stream again from the start each time it ends successfully, as long as the
    /// schedule continues (it is asked after every run). Stops at the first error, and once the
    /// consumer has stopped.
    let repeat (schedule: Schedule<unit>) (stream: Stream<'R, 'E, 'A>) : Stream<'R, 'E, 'A> =
        rerun schedule (function Ok() -> ValueSome() | Error _ -> ValueNone) stream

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

    /// The items published to the hub while the stream runs: it subscribes when it starts and
    /// unsubscribes when it ends. Ends when the consumer stops; runs until cancelled otherwise.
    let fromHub (hub: Hub<'A>) : Stream<'R, 'E, 'A> =
        Stream(fun _ ct emit ->
            task {
                let subscription = hub.Subscribe()

                try
                    let reader = subscription.Reader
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
                finally
                    subscription.Unsubscribe()
            })

    let toQueue (queue: Queue<'A>) (Stream run) : Effect<'R, 'E, unit> =
        Effect(fun r ct ->
            run r ct (fun a ->
                task {
                    do! queue.Channel.Writer.WriteAsync(a, ct)
                    return true
                }))

    // ── Merge ───────────────────────────────────────────────────

    /// How many items the streams of flatMapPar may produce ahead of the consumer, together.
    [<Literal>]
    let private FlatMapParAhead = 16

    /// Runs f for each item of the upstream and the streams it returns at the same time, up to
    /// maxParallel of them at once (the upstream waits for a free slot), emitting their items as
    /// they come, one at a time; the streams may run ahead of the consumer by a few items
    /// together. The first failure (typed error or defect), of the upstream, of f, of a stream or
    /// of the consumer, cancels everything else and ends flatMapPar with it. A defect is never
    /// hidden: the defects of streams that end after it (a cleanup that died, say) come with it,
    /// in an AggregateException, and win over a typed error that came first. When the consumer
    /// stops, everything is cancelled, and a typed error that comes after that is ignored (as
    /// with take), though a defect never is. The upstream and every stream started have ended
    /// before flatMapPar returns. A consumer that waits, while handling an item, for something
    /// the streams only produce after several more items, deadlocks.
    let flatMapPar (maxParallel: int) (f: 'A -> Stream<'R, 'E, 'B>) (Stream upstream) : Stream<'R, 'E, 'B> =
        Stream(fun r ct emit ->
            task {
                if maxParallel < 1 then
                    raise (ArgumentOutOfRangeException(nameof maxParallel, maxParallel, "At least one stream must run at a time."))

                // Already cancelled: start nothing.
                ct.ThrowIfCancellationRequested()
                use slots = new SemaphoreSlim(maxParallel, maxParallel)
                use cts = LinkedSource.Create ct

                // The streams write their items here; only this task reads them and calls the
                // consumer, so it is never called twice at once, nor after it stopped or died.
                let channel =
                    Channel.CreateBounded<'B>(
                        BoundedChannelOptions(FlatMapParAhead, FullMode = BoundedChannelFullMode.Wait, SingleReader = true)
                    )

                // Set when nothing more is to be emitted: a failure, or the consumer is done.
                let stopped = ref false
                // Set when the consumer wants no more items.
                let consumerStopped = ref false
                let failureLock = obj ()
                let failure: Choice<Result<unit, 'E>, exn> voption ref = ref ValueNone
                // Defects after the first failure: cleanups that died while being cancelled
                // because of it, say. Never hidden.
                let laterDefects = ResizeArray<exn>()

                // Records an outcome if it is the first failure.
                let record (outcome: Choice<Result<unit, 'E>, exn>) =
                    let isFailure =
                        match outcome with
                        | Choice1Of2(Ok()) -> false
                        | Choice1Of2(Error _) -> not (Volatile.Read(&consumerStopped.contents))
                        // Ended with the cancellation we asked for (or the caller's): not a failure.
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
                        else
                            match outcome with
                            | Choice2Of2 ex -> lock failureLock (fun () -> laterDefects.Add ex)
                            | _ -> ()

                // What the streams call for each item.
                let produce (b: 'B) : Task<bool> =
                    if Volatile.Read(&stopped.contents) then stop
                    elif channel.Writer.TryWrite b then more
                    else
                        task {
                            do! channel.Writer.WriteAsync(b, cts.Token)
                            return not (Volatile.Read(&stopped.contents))
                        }

                // Runs the upstream, starting a stream per item, then waits for all of them and
                // closes the channel. Never throws.
                let producers =
                    Task.Run<unit>(fun () ->
                        task {
                            // Only the upstream adds to it, one item at a time; read once it has ended.
                            let running = ResizeArray<Task>()

                            let! upstreamOutcome =
                                attempt (fun () ->
                                    upstream r cts.Token (fun a ->
                                        task {
                                            if Volatile.Read(&stopped.contents) then
                                                return false
                                            else
                                                do! slots.WaitAsync(cts.Token)

                                                running.Add(
                                                    task {
                                                        try
                                                            let! outcome =
                                                                attempt (fun () ->
                                                                    Task.Run<Result<unit, 'E>>(fun () ->
                                                                        let (Stream run) = f a
                                                                        run r cts.Token produce))

                                                            record outcome
                                                        finally
                                                            slots.Release() |> ignore
                                                    }
                                                )

                                                return not (Volatile.Read(&stopped.contents))
                                        }))

                            record upstreamOutcome
                            let! _ = Task.WhenAll(running)
                            channel.Writer.TryComplete() |> ignore
                        })

                let! consumed =
                    attempt (fun () ->
                        task {
                            let mutable go = true
                            let mutable steps = 0

                            while go do
                                let! available = channel.Reader.WaitToReadAsync(ct)

                                if not available then
                                    go <- false
                                else
                                    let mutable reading = true

                                    while go && reading do
                                        // After a failure, nothing more is emitted.
                                        if Volatile.Read(&stopped.contents) then
                                            go <- false
                                        else
                                            match channel.Reader.TryRead() with
                                            | true, b ->
                                                let! wantsMore = emit b

                                                if not wantsMore then
                                                    // The consumer is done: stop everything.
                                                    Volatile.Write(&consumerStopped.contents, true)
                                                    Volatile.Write(&stopped.contents, true)
                                                    cts.Cancel()
                                                    go <- false

                                                steps <- steps + 1

                                                if steps % YieldEvery = 0 then
                                                    do! Task.Yield()
                                            | false, _ -> reading <- false
                        })

                match consumed with
                | Choice2Of2 ex ->
                    // The consumer died (a failure, never hidden), or the caller cancelled.
                    Volatile.Write(&stopped.contents, true)
                    record (Choice2Of2 ex)
                    cts.Cancel()
                | Choice1Of2() -> ()

                // Whatever happened, nothing may outlive the stream.
                do! producers

                // A defect is never hidden, not even by a typed error that came first or by the
                // caller's cancellation.
                let later = List.ofSeq laterDefects

                match failure.Value with
                | ValueSome(Choice2Of2 ex) -> return rethrowAll ex later
                | _ when not later.IsEmpty -> return rethrowAll later.Head later.Tail
                | other ->
                    ct.ThrowIfCancellationRequested()

                    match other with
                    | ValueSome(Choice1Of2 result) -> return result
                    | _ -> return Ok()
            })

    /// Runs every stream at the same time, emitting their items as they come, one at a time:
    /// flatMapPar over the streams, all at once. The first stream to fail (typed error or
    /// defect) cancels the others and ends the merge with its failure. A defect is never hidden:
    /// the defects of streams that end after it (a cleanup that died, say) come with it, in an
    /// AggregateException, and win over a typed error that came first. When the consumer stops,
    /// all of them are cancelled, and a typed error that comes after that is ignored (as with
    /// take), though a defect never is. Every stream has ended before mergeAll returns. Items are
    /// handed to the consumer one at a time, and the streams may run a few items ahead of it: a
    /// consumer that waits, while handling an item, for something the streams only produce after
    /// several more items, deadlocks.
    let mergeAll (streams: Stream<'R, 'E, 'A> list) : Stream<'R, 'E, 'A> =
        match streams with
        | [] -> empty
        | [ s ] -> s
        | _ -> fromList streams |> flatMapPar streams.Length id

    /// Runs both streams at the same time; see mergeAll.
    let merge (s1: Stream<'R, 'E, 'A>) (s2: Stream<'R, 'E, 'A>) : Stream<'R, 'E, 'A> = mergeAll [ s1; s2 ]


    // ── Concurrent transforms ───────────────────────────────────

    /// Runs a stream on the thread pool, writing its items to a channel of capacity items.
    /// The returned task never throws: it gives the stream's outcome, and the channel is
    /// completed when the stream ends.
    let private startProducer
        (Stream run: Stream<'R, 'E, 'A>)
        (r: 'R)
        (token: CancellationToken)
        (capacity: int)
        : ChannelReader<'A> * Task<Choice<Result<unit, 'E>, exn>> =
        let channel =
            Channel.CreateBounded<'A>(
                BoundedChannelOptions(capacity, FullMode = BoundedChannelFullMode.Wait, SingleReader = true, SingleWriter = true)
            )

        let producer =
            Task.Run<Choice<Result<unit, 'E>, exn>>(fun () ->
                task {
                    let! outcome =
                        attempt (fun () ->
                            run r token (fun a ->
                                task {
                                    do! channel.Writer.WriteAsync(a, token)
                                    return true
                                }))

                    channel.Writer.TryComplete() |> ignore
                    return outcome
                })

        channel.Reader, producer

    /// The outcome of a producer, as the outcome of the stream reading it.
    let private outcomeOf (outcome: Choice<Result<unit, 'E>, exn>) : Result<unit, 'E> =
        match outcome with
        | Choice1Of2 result -> result
        | Choice2Of2 ex -> rethrow ex

    /// How a stream reading a producer ends, once its own loop is over: consumed is how that
    /// loop ended (the consumer died, or the caller cancelled), stoppedEarly whether the consumer
    /// stopped, outcome the producer's. The producer must have been cancelled first when
    /// stoppedEarly or consumed failed.
    let private endOfReader (stoppedEarly: bool) (consumed: Choice<unit, exn>) (outcome: Choice<Result<unit, 'E>, exn>) : Result<unit, 'E> =
        match consumed, outcome with
        // The consumer died, or the caller cancelled, while the upstream died too (its
        // cleanup, say): that defect is never hidden.
        | Choice2Of2 ex, Choice2Of2 upstreamEx when isDefect upstreamEx ->
            if isDefect ex then rethrowAll ex [ upstreamEx ] else rethrow upstreamEx
        | Choice2Of2 ex, _ -> rethrow ex
        // After an early stop, the upstream's typed error doesn't matter (as with take), but a
        // defect is never hidden; the cancellation we asked for is not one.
        | Choice1Of2(), Choice2Of2 ex when stoppedEarly && not (ex :? OperationCanceledException) -> rethrow ex
        | Choice1Of2(), _ when stoppedEarly -> Ok()
        | Choice1Of2(), _ -> outcomeOf outcome

    /// Lets the upstream run ahead of the consumer by up to capacity items, on the thread pool:
    /// a slow consumer no longer slows the producer down until the buffer is full. The items
    /// emitted before a failure are all delivered before it. When the consumer stops, the
    /// upstream is cancelled and awaited.
    let buffer (capacity: int) (stream: Stream<'R, 'E, 'A>) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            task {
                if capacity < 1 then
                    raise (ArgumentOutOfRangeException(nameof capacity, capacity, "A buffer needs a capacity of at least 1."))

                ct.ThrowIfCancellationRequested()

                use cts = LinkedSource.Create ct
                let reader, producer = startProducer stream r cts.Token capacity
                let mutable stoppedEarly = false

                let! consumed =
                    attempt (fun () ->
                        task {
                            let mutable go = true
                            let mutable steps = 0

                            while go do
                                let! available = reader.WaitToReadAsync(ct)

                                if not available then
                                    go <- false
                                else
                                    match reader.TryRead() with
                                    | true, item ->
                                        let! wantsMore = emit item

                                        if not wantsMore then
                                            stoppedEarly <- true
                                            go <- false

                                        steps <- steps + 1

                                        if steps % YieldEvery = 0 then
                                            do! Task.Yield()
                                    | false, _ -> ()

                            return ()
                        })

                if stoppedEarly || consumed.IsChoice2Of2 then
                    cts.Cancel()

                let! outcome = producer
                return endOfReader stoppedEarly consumed outcome
            })

    /// Runs the upstream once, at once, on the thread pool, handing each item to the branch
    /// route picks (-1: to every branch) through a buffer of capacity items per branch. See
    /// broadcast and partition.
    let private fanOut
        (n: int)
        (capacity: int)
        (route: 'A -> int)
        (scope: Scope<'R, 'E>)
        (Stream upstream: Stream<'R, 'E, 'A>)
        : Effect<'R, 'E, Stream<'R, 'E, 'A> list> =
        Effect(fun r ct ->
            task {
                if capacity < 1 then
                    raise (ArgumentOutOfRangeException(nameof capacity, capacity, "A branch needs a buffer of at least 1 item."))

                ct.ThrowIfCancellationRequested()

                let cts = LinkedSource.Create ct

                let channels =
                    Array.init n (fun _ ->
                        Channel.CreateBounded<'A>(
                            BoundedChannelOptions(capacity, FullMode = BoundedChannelFullMode.Wait, SingleReader = true)
                        ))

                // The branches still reading: the upstream stops once none is left.
                let live = ref n
                // Set once a branch has reported the upstream's defect, so the scope doesn't again.
                let defectReported = ref false
                let producer: Task<Choice<Result<unit, 'E>, exn>> ref = ref null

                let finalizer =
                    Effect(fun _ _ ->
                        task {
                            cts.Cancel()

                            if not (isNull producer.Value) then
                                let! outcome = producer.Value
                                cts.Dispose()

                                match outcome with
                                | Choice2Of2 ex when isDefect ex && not (Volatile.Read(&defectReported.contents)) -> return rethrow ex
                                | _ -> return Ok()
                            else
                                cts.Dispose()
                                return Ok()
                        })

                let (Effect register) = Scope.addFinalizer finalizer scope

                match! register r ct with
                | Error e -> return Error e
                | Ok() ->
                    // Waits for room in branch i, unless it has stopped reading.
                    let write (i: int) (a: 'A) : Task =
                        task {
                            try
                                do! channels.[i].Writer.WriteAsync(a, cts.Token)
                            with :? ChannelClosedException ->
                                ()
                        }

                    let wantsMore () = if Volatile.Read(&live.contents) > 0 then more else stop

                    let emit (a: 'A) : Task<bool> =
                        if Volatile.Read(&live.contents) = 0 then
                            stop
                        else
                            match route a with
                            | -1 ->
                                // Every branch: the slow path only from the first that is full.
                                let mutable i = 0

                                while i < n && channels.[i].Writer.TryWrite a do
                                    i <- i + 1

                                if i = n then
                                    wantsMore ()
                                else
                                    task {
                                        for j in i .. n - 1 do
                                            if j = i || not (channels.[j].Writer.TryWrite a) then
                                                do! write j a

                                        return Volatile.Read(&live.contents) > 0
                                    }
                            | i when channels.[i].Writer.TryWrite a -> wantsMore ()
                            | i ->
                                task {
                                    do! write i a
                                    return Volatile.Read(&live.contents) > 0
                                }

                    producer.Value <-
                        Task.Run<Choice<Result<unit, 'E>, exn>>(fun () ->
                            task {
                                let! outcome = attempt (fun () -> upstream r cts.Token emit)

                                for channel in channels do
                                    channel.Writer.TryComplete() |> ignore

                                return outcome
                            })

                    let branch (i: int) : Stream<'R, 'E, 'A> =
                        let started = ref 0

                        Stream(fun _ ct emit ->
                            task {
                                if Interlocked.Exchange(&started.contents, 1) = 1 then
                                    raise (InvalidOperationException("A branch of broadcast or partition can only be run once."))

                                let reader = channels.[i].Reader
                                let mutable stoppedEarly = false

                                let! consumed =
                                    attempt (fun () ->
                                        task {
                                            ct.ThrowIfCancellationRequested()
                                            let mutable go = true
                                            let mutable steps = 0

                                            while go do
                                                let! available = reader.WaitToReadAsync(ct)

                                                if not available then
                                                    go <- false
                                                else
                                                    match reader.TryRead() with
                                                    | true, item ->
                                                        let! wantsMore = emit item

                                                        if not wantsMore then
                                                            stoppedEarly <- true
                                                            go <- false

                                                        steps <- steps + 1

                                                        if steps % YieldEvery = 0 then
                                                            do! Task.Yield()
                                                    | false, _ -> ()
                                        })

                                // This branch reads no more: the upstream no longer waits for it.
                                channels.[i].Writer.TryComplete() |> ignore
                                let last = Interlocked.Decrement(&live.contents) = 0

                                let report (outcome: Choice<Result<unit, 'E>, exn>) =
                                    match outcome with
                                    | Choice2Of2 ex when isDefect ex -> Volatile.Write(&defectReported.contents, true)
                                    | _ -> ()

                                if consumed.IsChoice1Of2 && not stoppedEarly then
                                    // The upstream is over: its outcome is this branch's.
                                    let! outcome = producer.Value
                                    report outcome
                                    return outcomeOf outcome
                                elif last then
                                    // No branch wants more: the upstream is cancelled and awaited.
                                    cts.Cancel()
                                    let! outcome = producer.Value
                                    report outcome
                                    return endOfReader stoppedEarly consumed outcome
                                else
                                    match consumed with
                                    | Choice2Of2 ex -> return rethrow ex
                                    | Choice1Of2() -> return Ok()
                            })

                    return Ok(List.init n branch)
            })

    /// Runs the stream once and hands every item to each of n streams (the branches): each gets
    /// all the items, in order, through a buffer of capacity items of its own. The upstream
    /// starts at once, on the thread pool, and waits while any branch still reading has a full
    /// buffer, so it goes at the pace of the slowest: run the branches at the same time (merge,
    /// zip, forked fibers), and run every one of them, or the upstream waits forever for the
    /// one that isn't (until the scope closes). A branch can be run once; one that ends early
    /// (its consumer stopped or died, or it was cancelled) gets no more items and holds nobody
    /// back, and once every branch has ended that way, the upstream is cancelled and the last
    /// of them awaits it. A branch that reads to the end ends as the upstream did: every branch
    /// gets its typed error, or its defect. Closing the scope cancels the upstream and waits
    /// for it, and reports its defect if no branch did; a typed error no branch read is
    /// dropped. The branches run their consumers on their own token, and the upstream on the
    /// token of the effect that started it.
    let broadcast (n: int) (capacity: int) (scope: Scope<'R, 'E>) (stream: Stream<'R, 'E, 'A>) : Effect<'R, 'E, Stream<'R, 'E, 'A> list> =
        if n < 1 then
            raise (ArgumentOutOfRangeException(nameof n, n, "Broadcast needs at least one branch."))

        fanOut n capacity (fun _ -> -1) scope stream

    /// Splits the stream in two: the items predicate holds for, and the others, in order, each
    /// through a buffer of capacity items. The upstream runs once, as with broadcast, whose rules
    /// apply: run both streams at the same time, since the upstream waits while the one an item
    /// goes to has a full buffer. Once one of them has ended early, its items are dropped.
    let partition
        (predicate: 'A -> bool)
        (capacity: int)
        (scope: Scope<'R, 'E>)
        (stream: Stream<'R, 'E, 'A>)
        : Effect<'R, 'E, Stream<'R, 'E, 'A> * Stream<'R, 'E, 'A>> =
        fanOut 2 capacity (fun a -> if predicate a then 0 else 1) scope stream
        |> Effect.map (function
            | [ matching; rest ] -> matching, rest
            | _ -> invalidOp "partition makes two streams")

    /// A timer on the current clock (see Clock) that can be dropped before it fires.
    type private Timer(delay: TimeSpan) =
        let cts = new CancellationTokenSource()
        let fired = Clock.current().Sleep(delay, cts.Token)
        member _.Fired: Task = fired
        member _.HasFired = fired.IsCompletedSuccessfully

        interface IDisposable with
            member _.Dispose() =
                cts.Cancel()
                cts.Dispose()

    /// Reads the producer's items as they come, with a timer the handler may start: calls
    /// onItems with every item available at once, and onTimer when the timer fires first. Both
    /// return false to stop (the consumer wants no more). Returns whether it stopped early;
    /// onEnd runs when the upstream is over, whatever its outcome, and returns false too when
    /// the consumer stopped then.
    let private readWithTimer
        (reader: ChannelReader<'A>)
        (ct: CancellationToken)
        (timer: unit -> Timer option)
        (onItems: 'A list -> Task<bool>)
        (onTimer: unit -> Task<bool>)
        (onEnd: unit -> Task<bool>)
        : Task<bool> =
        task {
            let mutable go = true
            let mutable stoppedEarly = false
            let mutable waiting: Task<bool> = null

            while go do
                if isNull waiting then
                    waiting <- reader.WaitToReadAsync(ct).AsTask()

                match timer () with
                | Some t when not waiting.IsCompleted ->
                    let! _ = Task.WhenAny(waiting, t.Fired)
                    ()
                | _ -> ()

                match timer () with
                | Some t when t.HasFired && not waiting.IsCompleted ->
                    let! wantsMore = onTimer ()

                    if not wantsMore then
                        stoppedEarly <- true
                        go <- false
                | _ ->
                    let! available = waiting
                    waiting <- null

                    if not available then
                        let! wantsMore = onEnd ()
                        stoppedEarly <- not wantsMore
                        go <- false
                    else
                        let items = ResizeArray<'A>()
                        let mutable reading = true

                        while reading do
                            match reader.TryRead() with
                            | true, item -> items.Add item
                            | false, _ -> reading <- false

                        if items.Count > 0 then
                            let! wantsMore = onItems (List.ofSeq items)

                            if not wantsMore then
                                stoppedEarly <- true
                                go <- false

            return stoppedEarly
        }

    /// Runs a producer of the stream and reads it with readWithTimer, then ends as buffer does.
    let private withTimer
        (stream: Stream<'R, 'E, 'A>)
        (capacity: int)
        (body: ChannelReader<'A> -> CancellationToken -> Task<bool>)
        : Stream<'R, 'E, 'B> =
        Stream(fun r ct _ ->
            task {
                ct.ThrowIfCancellationRequested()
                use cts = LinkedSource.Create ct
                let reader, producer = startProducer stream r cts.Token capacity
                let mutable stoppedEarly = false

                let! consumed =
                    attempt (fun () ->
                        task {
                            let! stopped = body reader ct
                            stoppedEarly <- stopped
                        })

                if stoppedEarly || consumed.IsChoice2Of2 then
                    cts.Cancel()

                let! outcome = producer
                return endOfReader stoppedEarly consumed outcome
            })

    let private checkWait (name: string) (wait: TimeSpan) =
        if wait <= TimeSpan.Zero && wait <> Timeout.InfiniteTimeSpan || wait > Schedule.longestDelay then
            raise (ArgumentOutOfRangeException(name, wait, "Expected a positive duration (at most Schedule.longestDelay), or Timeout.InfiniteTimeSpan."))

    /// Groups the items into lists of size items, emitting a list early once within has passed
    /// (on the current clock, see Clock) since its first item: a slow upstream still sees its
    /// items go out in time. The upstream runs ahead on the thread pool, by up to size items.
    /// The last, partial list is emitted when the upstream ends, before its failure if it failed.
    /// When the consumer stops, the upstream is cancelled and awaited. Timeout.InfiniteTimeSpan
    /// as within groups by size only, as grouped does, except for the list before a failure.
    let groupedWithin (size: int) (within: TimeSpan) (stream: Stream<'R, 'E, 'A>) : Stream<'R, 'E, 'A list> =
        Stream(fun r ct emit ->
            if size < 1 then
                raise (ArgumentOutOfRangeException(nameof size, size, "A group needs a size of at least 1."))

            checkWait (nameof within) within

            let (Stream run) =
                withTimer stream size (fun reader ct ->
                    task {
                        let chunk = ResizeArray<'A>(size)
                        let mutable timer: Timer option = None

                        let dropTimer () =
                            timer |> Option.iter (fun t -> (t :> IDisposable).Dispose())
                            timer <- None

                        let flush () =
                            task {
                                dropTimer ()

                                if chunk.Count = 0 then
                                    return true
                                else
                                    let items = List.ofSeq chunk
                                    chunk.Clear()
                                    return! emit items
                            }

                        try
                            return!
                                readWithTimer
                                    reader
                                    ct
                                    (fun () -> timer)
                                    (fun items ->
                                        task {
                                            let mutable wantsMore = true

                                            for item in items do
                                                if wantsMore then
                                                    chunk.Add item

                                                    if chunk.Count = 1 && within <> Timeout.InfiniteTimeSpan then
                                                        timer <- Some(new Timer(within))

                                                    if chunk.Count = size then
                                                        let! more = flush ()
                                                        wantsMore <- more

                                            return wantsMore
                                        })
                                    flush
                                    flush
                        finally
                            dropTimer ()
                    })

            run r ct emit)

    /// Emits an item only once quiet has passed (on the current clock, see Clock) with no newer
    /// item; a burst of items gives its last one. The pending item is emitted at once when the
    /// upstream ends, before its failure if it failed. The upstream runs ahead on the thread
    /// pool. When the consumer stops, the upstream is cancelled and awaited.
    let debounce (quiet: TimeSpan) (stream: Stream<'R, 'E, 'A>) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            checkWait (nameof quiet) quiet

            let (Stream run) =
                withTimer stream 1 (fun reader ct ->
                    task {
                        let mutable pending: 'A voption = ValueNone
                        let mutable timer: Timer option = None

                        let dropTimer () =
                            timer |> Option.iter (fun t -> (t :> IDisposable).Dispose())
                            timer <- None

                        let emitPending () =
                            task {
                                dropTimer ()

                                match pending with
                                | ValueSome a ->
                                    pending <- ValueNone
                                    return! emit a
                                | ValueNone -> return true
                            }

                        try
                            return!
                                readWithTimer
                                    reader
                                    ct
                                    (fun () -> timer)
                                    (fun items ->
                                        dropTimer ()
                                        pending <- ValueSome(List.last items)

                                        if quiet <> Timeout.InfiniteTimeSpan then
                                            timer <- Some(new Timer(quiet))

                                        more)
                                    emitPending
                                    emitPending
                        finally
                            dropTimer ()
                    })

            run r ct emit)

    /// Pairs the items of two streams, run at the same time, and combines each pair with f.
    /// Ends as soon as either stream ends; the other is cancelled and awaited, and its unpaired
    /// items are dropped. Items are paired in order, as if read one after the other: a stream
    /// that ends (or fails) right after an item is seen ending only once that item is paired, so
    /// if the other stream never produces again, zip waits, as a sequential zip would. A failure of either stream is never hidden: a defect wins over a typed
    /// error, and the stream that ended the zip wins between two of a kind. A stream ending
    /// with the cancellation zip asked for is not a failure. When the consumer stops, a typed
    /// error that comes after that is ignored (as with take), though a defect never is.
    let zipWith (f: 'A -> 'B -> 'C) (left: Stream<'R, 'E, 'A>) (right: Stream<'R, 'E, 'B>) : Stream<'R, 'E, 'C> =
        Stream(fun r ct emit ->
            task {
                ct.ThrowIfCancellationRequested()
                use cts = LinkedSource.Create ct
                let leftReader, leftProducer = startProducer left r cts.Token 1
                let rightReader, rightProducer = startProducer right r cts.Token 1
                // Which stream ended the zip: None when the consumer stopped it.
                let mutable endedLeft = None

                let! consumed =
                    attempt (fun () ->
                        task {
                            let mutable go = true

                            while go do
                                // Waits on both sides at once, so a side that ends is seen at once,
                                // even while the other has nothing to give.
                                let waitLeft = leftReader.WaitToReadAsync(ct).AsTask()
                                let waitRight = rightReader.WaitToReadAsync(ct).AsTask()
                                let! first = Task.WhenAny(waitLeft, waitRight)
                                let firstIsLeft = obj.ReferenceEquals(first, waitLeft)
                                let! firstHasItem = first

                                if not firstHasItem then
                                    endedLeft <- Some firstIsLeft
                                    go <- false
                                else
                                    let! otherHasItem = if firstIsLeft then waitRight else waitLeft

                                    if not otherHasItem then
                                        endedLeft <- Some(not firstIsLeft)
                                        go <- false
                                    else
                                        let _, a = leftReader.TryRead()
                                        let _, b = rightReader.TryRead()
                                        let! wantsMore = emit (f a b)
                                        go <- wantsMore

                            return ()
                        })

                cts.Cancel()
                let! leftOutcome = leftProducer
                let! rightOutcome = rightProducer

                // The outcomes in priority order: the stream that ended the zip first.
                let outcomes =
                    match endedLeft with
                    | Some false -> [ rightOutcome; leftOutcome ]
                    | _ -> [ leftOutcome; rightOutcome ]

                let isOurCancellation (ex: exn) =
                    ex :? OperationCanceledException && cts.IsCancellationRequested && not ct.IsCancellationRequested

                let defects =
                    outcomes
                    |> List.choose (function
                        | Choice2Of2 ex when not (isOurCancellation ex) && not (ex :? OperationCanceledException && ct.IsCancellationRequested) -> Some ex
                        | _ -> None)

                let defect = List.tryHead defects

                let error = outcomes |> List.tryPick (function Choice1Of2(Error e) -> Some e | _ -> None)

                match consumed, defect, error with
                // The consumer died, or the caller cancelled, while a stream died too: no
                // defect is hidden.
                | Choice2Of2 ex, Some _, _ ->
                    if isDefect ex then return rethrowAll ex defects else return rethrowAll defects.Head defects.Tail
                | Choice2Of2 ex, _, _ -> return rethrow ex
                | Choice1Of2(), Some _, _ -> return rethrowAll defects.Head defects.Tail
                | Choice1Of2(), None, Some e when endedLeft.IsSome -> return Error e
                | Choice1Of2(), None, _ ->
                    ct.ThrowIfCancellationRequested()
                    return Ok()
            })

    /// Pairs the items of two streams; see zipWith.
    let zip (left: Stream<'R, 'E, 'A>) (right: Stream<'R, 'E, 'B>) : Stream<'R, 'E, 'A * 'B> =
        zipWith (fun a b -> a, b) left right

    /// Like mapEffect, with up to maxParallel items processed at once, on the thread pool.
    /// Results are emitted in the order of the items. The first item to fail (typed error or
    /// defect), whatever its position, cancels the others and ends the stream with its failure;
    /// a defect of the upstream, the consumer or another item wins over a typed error, and the
    /// defects of items that end after the first defect (a cleanup that died, say) come with
    /// it, in an AggregateException. When the consumer stops, the items in flight are cancelled too, and a
    /// typed error of theirs is ignored (as with take), though a defect never is. Every item started has ended before the stream does.
    let mapEffectPar (maxParallel: int) (f: 'A -> Effect<'R, 'E, 'B>) (Stream run) : Stream<'R, 'E, 'B> =
        Stream(fun r ct emit ->
            task {
                if maxParallel < 1 then
                    raise (ArgumentOutOfRangeException(nameof maxParallel, maxParallel, "At least one item must run at a time."))

                ct.ThrowIfCancellationRequested()

                use cts = LinkedSource.Create ct
                let inFlight = Collections.Generic.Queue<Task<'B voption>>()
                let failureLock = obj ()
                let failure: Choice<'E, exn> voption ref = ref ValueNone
                // Set once the stream is over and the items left are being cancelled: a defect
                // then (a cleanup that died) is a consequence, reported with the cause.
                let cleaningUp = ref false
                let laterDefects = ResizeArray<exn>()

                let fail (why: Choice<'E, exn>) =
                    lock failureLock (fun () ->
                        if failure.Value.IsNone && not cleaningUp.Value then
                            failure.Value <- ValueSome why
                        else
                            // After the first failure, or once the stream is over: a defect
                            // is still never hidden.
                            match why with
                            | Choice2Of2 ex -> laterDefects.Add ex
                            | Choice1Of2 _ -> ())

                    cts.Cancel()

                /// Runs one item; ValueNone when it failed or was cancelled.
                let start (Effect g) : Task<'B voption> =
                    Task.Run<'B voption>(fun () ->
                        task {
                            match! attempt (fun () -> g r cts.Token) with
                            | Choice1Of2(Ok b) -> return ValueSome b
                            | Choice1Of2(Error e) ->
                                fail (Choice1Of2 e)
                                return ValueNone
                            // Cancelled by us (another item failed, the consumer stopped) or by
                            // the caller: not a failure of its own.
                            | Choice2Of2(:? OperationCanceledException) when cts.IsCancellationRequested -> return ValueNone
                            | Choice2Of2 ex ->
                                fail (Choice2Of2 ex)
                                return ValueNone
                        })

                // Set when nothing more is to be emitted.
                let stopped = ref false
                // Set when the consumer says it wants no more items.
                let consumerStopped = ref false

                /// Waits for the oldest item and emits its result: false to stop.
                let emitOldest () =
                    task {
                        match! inFlight.Dequeue() with
                        | ValueSome b ->
                            let! wantsMore = emit b

                            if not wantsMore then
                                stopped.Value <- true
                                consumerStopped.Value <- true

                            return wantsMore
                        | ValueNone ->
                            // It failed (or was cancelled): nothing after it is emitted.
                            stopped.Value <- true
                            return false
                    }

                let! outcome =
                    attempt (fun () ->
                        task {
                            let! upstream =
                                run r cts.Token (fun a ->
                                    task {
                                        // After a failure, nothing more is started.
                                        if failure.Value.IsSome then
                                            return false
                                        else
                                            inFlight.Enqueue(start (f a))

                                            if inFlight.Count < maxParallel then
                                                return failure.Value.IsNone
                                            else
                                                return! emitOldest ()
                                    })

                            // The upstream may have ended because the consumer stopped: then the
                            // items still in flight are cancelled below, not emitted.
                            let mutable go = not stopped.Value

                            while go && inFlight.Count > 0 do
                                let! wantsMore = emitOldest ()
                                go <- wantsMore

                            return upstream
                        })

                // Whatever happened, nothing may outlive the stream. start never throws.
                lock failureLock (fun () -> cleaningUp.Value <- true)
                cts.Cancel()

                for t in inFlight do
                    let! _ = t
                    ()

                // Ending with the cancellation of cts: ours, or the caller's.
                let isCancellation (ex: exn) =
                    ex :? OperationCanceledException && cts.IsCancellationRequested

                let later = List.ofSeq laterDefects

                match failure.Value, outcome with
                | ValueSome(Choice2Of2 ex), Choice2Of2 outcomeEx when not (isCancellation outcomeEx) ->
                    return rethrowAll ex (outcomeEx :: later)
                | ValueSome(Choice2Of2 ex), _ -> return rethrowAll ex later
                | _, Choice2Of2 ex when not (isCancellation ex) -> return rethrowAll ex later
                // A defect wins over a typed error, and is reported even after the consumer stopped.
                | _ when not later.IsEmpty -> return rethrowAll later.Head later.Tail
                | ValueSome(Choice1Of2 e), _ when not consumerStopped.Value -> return Error e
                | _, Choice1Of2 upstream ->
                    ct.ThrowIfCancellationRequested()
                    // After the consumer stopped, the upstream's typed error doesn't matter (as with take).
                    if consumerStopped.Value then return Ok() else return upstream
                | _, Choice2Of2 ex ->
                    ct.ThrowIfCancellationRequested()
                    // Our cancellation after an item failed: that failure is reported above
                    // unless the consumer had stopped, and then there is nothing to report.
                    if consumerStopped.Value then return Ok() else return rethrow ex
            })
