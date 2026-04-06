namespace EffectFs

open System
open System.Threading
open System.Threading.Tasks

/// A lazy, push-based async sequence with typed errors, environment, and cancellation.
/// The emit callback provides natural backpressure — it returns Task<unit> so the
/// producer waits for the consumer before emitting the next item.
type Stream<'R, 'E, 'A> =
    Stream of ('R -> CancellationToken -> ('A -> Task<unit>) -> Task<Result<unit, 'E>>)

module Stream =

    // ── Constructors ────────────────────────────────────────────

    let empty<'R, 'E, 'A> : Stream<'R, 'E, 'A> =
        Stream(fun _ _ _ -> Task.FromResult(Ok(): Result<unit, 'E>))

    let succeed (a: 'A) : Stream<'R, 'E, 'A> =
        Stream(fun _ _ emit ->
            task {
                do! emit a
                return (Ok(): Result<unit, 'E>)
            })

    let fail (e: 'E) : Stream<'R, 'E, 'A> =
        Stream(fun _ _ _ -> Task.FromResult(Error e: Result<unit, 'E>))

    let fromList (items: 'A list) : Stream<'R, 'E, 'A> =
        Stream(fun _ ct emit ->
            task {
                let mutable i = 0

                while i < items.Length && not ct.IsCancellationRequested do
                    do! emit items.[i]
                    i <- i + 1

                return (Ok(): Result<unit, 'E>)
            })

    let fromSeq (items: 'A seq) : Stream<'R, 'E, 'A> =
        Stream(fun _ ct emit ->
            task {
                use enumerator = items.GetEnumerator()

                while enumerator.MoveNext() && not ct.IsCancellationRequested do
                    do! emit enumerator.Current

                return (Ok(): Result<unit, 'E>)
            })

    let fromEffect (eff: Effect<'R, 'E, 'A>) : Stream<'R, 'E, 'A> =
        let (Effect f) = eff

        Stream(fun r ct emit ->
            task {
                match! f r ct with
                | Ok a ->
                    do! emit a
                    return Ok()
                | Error e -> return Error e
            })

    let range (start: int) (count: int) : Stream<'R, 'E, int> =
        Stream(fun _ ct emit ->
            task {
                let mutable i = 0

                while i < count && not ct.IsCancellationRequested do
                    do! emit (start + i)
                    i <- i + 1

                return (Ok(): Result<unit, 'E>)
            })

    let unfold (seed: 'S) (f: 'S -> ('A * 'S) option) : Stream<'R, 'E, 'A> =
        Stream(fun _ ct emit ->
            task {
                let mutable state = seed
                let mutable keepGoing = true

                while keepGoing && not ct.IsCancellationRequested do
                    match f state with
                    | Some(a, nextState) ->
                        do! emit a
                        state <- nextState
                    | None -> keepGoing <- false

                return (Ok(): Result<unit, 'E>)
            })

    let repeatEffect (eff: Effect<'R, 'E, 'A>) : Stream<'R, 'E, 'A> =
        let (Effect f) = eff

        Stream(fun r ct emit ->
            task {
                let mutable error = None

                while error.IsNone && not ct.IsCancellationRequested do
                    match! f r ct with
                    | Ok a -> do! emit a
                    | Error e -> error <- Some e

                match error with
                | Some e -> return Error e
                | None -> return Ok()
            })

    let repeatEffectN (n: int) (eff: Effect<'R, 'E, 'A>) : Stream<'R, 'E, 'A> =
        let (Effect f) = eff

        Stream(fun r ct emit ->
            task {
                let mutable error = None
                let mutable i = 0

                while i < n && error.IsNone && not ct.IsCancellationRequested do
                    match! f r ct with
                    | Ok a ->
                        do! emit a
                        i <- i + 1
                    | Error e -> error <- Some e

                match error with
                | Some e -> return Error e
                | None -> return Ok()
            })

    // ── Transforms ──────────────────────────────────────────────

    let map (f: 'A -> 'B) (Stream run) : Stream<'R, 'E, 'B> =
        Stream(fun r ct emit -> run r ct (fun a -> emit (f a)))

    let mapEffect (f: 'A -> Effect<'R, 'E, 'B>) (Stream run) : Stream<'R, 'E, 'B> =
        Stream(fun r ct emit ->
            task {
                use cts = CancellationTokenSource.CreateLinkedTokenSource(ct)
                let mutable error = None

                let wrappedEmit a =
                    task {
                        if error.IsNone then
                            let (Effect eff) = f a

                            match! eff r cts.Token with
                            | Ok b -> do! emit b
                            | Error e ->
                                error <- Some e
                                cts.Cancel()
                    }

                try
                    let! result = run r cts.Token wrappedEmit

                    match error with
                    | Some e -> return Error e
                    | None -> return result
                with :? OperationCanceledException when error.IsSome ->
                    return Error error.Value
            })

    let filter (predicate: 'A -> bool) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            run r ct (fun a ->
                if predicate a then emit a
                else task { () }))

    let filterEffect (predicate: 'A -> Effect<'R, 'E, bool>) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            task {
                use cts = CancellationTokenSource.CreateLinkedTokenSource(ct)
                let mutable error = None

                let wrappedEmit a =
                    task {
                        if error.IsNone then
                            let (Effect eff) = predicate a

                            match! eff r cts.Token with
                            | Ok true -> do! emit a
                            | Ok false -> ()
                            | Error e ->
                                error <- Some e
                                cts.Cancel()
                    }

                try
                    let! result = run r cts.Token wrappedEmit

                    match error with
                    | Some e -> return Error e
                    | None -> return result
                with :? OperationCanceledException when error.IsSome ->
                    return Error error.Value
            })

    let take (n: int) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            task {
                let mutable count = 0
                use cts = CancellationTokenSource.CreateLinkedTokenSource(ct)

                let wrappedEmit a =
                    task {
                        if count < n then
                            do! emit a
                            count <- count + 1

                            if count >= n then
                                cts.Cancel()
                    }

                try
                    let! result = run r cts.Token wrappedEmit

                    match result with
                    | Ok () -> return Ok()
                    | Error e -> return Error e
                with :? OperationCanceledException when count >= n ->
                    return Ok()
            })

    let drop (n: int) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            let mutable count = 0

            run r ct (fun a ->
                count <- count + 1

                if count > n then emit a
                else task { () }))

    let takeWhile (predicate: 'A -> bool) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            task {
                use cts = CancellationTokenSource.CreateLinkedTokenSource(ct)
                let mutable stopped = false

                let wrappedEmit a =
                    task {
                        if predicate a then
                            do! emit a
                        else
                            stopped <- true
                            cts.Cancel()
                    }

                try
                    let! result = run r cts.Token wrappedEmit

                    match result with
                    | Ok () -> return Ok()
                    | Error e -> return Error e
                with :? OperationCanceledException when stopped ->
                    return Ok()
            })

    let scan (seed: 'S) (f: 'S -> 'A -> 'S) (Stream run) : Stream<'R, 'E, 'S> =
        Stream(fun r ct emit ->
            let mutable state = seed

            task {
                do! emit state

                return!
                    run r ct (fun a ->
                        state <- f state a
                        emit state)
            })

    let concat (Stream run1) (Stream run2) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            task {
                match! run1 r ct emit with
                | Ok () -> return! run2 r ct emit
                | Error e -> return Error e
            })

    let flatMap (f: 'A -> Stream<'R, 'E, 'B>) (Stream run) : Stream<'R, 'E, 'B> =
        Stream(fun r ct emit ->
            task {
                use cts = CancellationTokenSource.CreateLinkedTokenSource(ct)
                let mutable error = None

                let wrappedEmit a =
                    task {
                        if error.IsNone then
                            let (Stream innerRun) = f a

                            match! innerRun r cts.Token emit with
                            | Ok () -> ()
                            | Error e ->
                                error <- Some e
                                cts.Cancel()
                    }

                try
                    let! result = run r cts.Token wrappedEmit

                    match error with
                    | Some e -> return Error e
                    | None -> return result
                with :? OperationCanceledException when error.IsSome ->
                    return Error error.Value
            })

    let mapError (f: 'E1 -> 'E2) (Stream run) : Stream<'R, 'E2, 'A> =
        Stream(fun r ct emit ->
            task {
                match! run r ct emit with
                | Ok () -> return Ok()
                | Error e -> return Error(f e)
            })

    let tap (f: 'A -> unit) (stream: Stream<'R, 'E, 'A>) : Stream<'R, 'E, 'A> =
        stream
        |> map (fun a ->
            f a
            a)

    let grouped (size: int) (Stream run) : Stream<'R, 'E, 'A list> =
        Stream(fun r ct emit ->
            let buffer = System.Collections.Generic.List<'A>(size)

            task {
                let! result =
                    run r ct (fun a ->
                        task {
                            buffer.Add(a)

                            if buffer.Count >= size then
                                let chunk = buffer |> Seq.toList
                                buffer.Clear()
                                do! emit chunk
                        })

                match result with
                | Ok () ->
                    if buffer.Count > 0 then
                        do! emit (buffer |> Seq.toList)
                    return Ok()
                | Error e -> return Error e
            })

    let throttle (delay: TimeSpan) (Stream run) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            run r ct (fun a ->
                task {
                    do! emit a
                    do! Task.Delay(delay, ct)
                }))

    // ── Consumers (run the stream) ──────────────────────────────

    let runCollect (Stream run) : Effect<'R, 'E, 'A list> =
        Effect(fun r ct ->
            task {
                let results = System.Collections.Generic.List<'A>()

                let! result = run r ct (fun a -> task { results.Add(a) })

                match result with
                | Ok () -> return Ok(results |> Seq.toList)
                | Error e -> return Error e
            })

    let runForEach (f: 'A -> unit) (Stream run) : Effect<'R, 'E, unit> =
        Effect(fun r ct ->
            task {
                return! run r ct (fun a -> task { f a })
            })

    let runForEachEffect (f: 'A -> Effect<'R, 'E, unit>) (Stream run) : Effect<'R, 'E, unit> =
        Effect(fun r ct ->
            task {
                use cts = CancellationTokenSource.CreateLinkedTokenSource(ct)
                let mutable error = None

                try
                    let! result =
                        run r cts.Token (fun a ->
                            task {
                                if error.IsNone then
                                    let (Effect eff) = f a

                                    match! eff r cts.Token with
                                    | Ok () -> ()
                                    | Error e ->
                                        error <- Some e
                                        cts.Cancel()
                            })

                    match error with
                    | Some e -> return Error e
                    | None -> return result
                with :? OperationCanceledException when error.IsSome ->
                    return Error error.Value
            })

    let runFold (seed: 'S) (f: 'S -> 'A -> 'S) (Stream run) : Effect<'R, 'E, 'S> =
        Effect(fun r ct ->
            task {
                let mutable state = seed

                let! result =
                    run r ct (fun a ->
                        task { state <- f state a })

                match result with
                | Ok () -> return Ok state
                | Error e -> return Error e
            })

    let runDrain (Stream run) : Effect<'R, 'E, unit> =
        Effect(fun r ct ->
            task {
                return! run r ct (fun _ -> task { () })
            })

    let runCount (Stream run) : Effect<'R, 'E, int> =
        Effect(fun r ct ->
            task {
                let mutable count = 0

                let! result =
                    run r ct (fun _ ->
                        task { count <- count + 1 })

                match result with
                | Ok () -> return Ok count
                | Error e -> return Error e
            })

    let runHead (Stream run) : Effect<'R, 'E, 'A option> =
        Effect(fun r ct ->
            task {
                let mutable result: 'A option = None
                use cts = CancellationTokenSource.CreateLinkedTokenSource(ct)

                try
                    let! runResult =
                        run r cts.Token (fun a ->
                            task {
                                result <- Some a
                                cts.Cancel()
                            })

                    match runResult with
                    | Ok () -> return Ok result
                    | Error e -> return Error e
                with :? OperationCanceledException when result.IsSome ->
                    return Ok result
            })

    let runLast (Stream run) : Effect<'R, 'E, 'A option> =
        Effect(fun r ct ->
            task {
                let mutable last: 'A option = None

                let! result =
                    run r ct (fun a ->
                        task { last <- Some a })

                match result with
                | Ok () -> return Ok last
                | Error e -> return Error e
            })

    // ── Queue integration ───────────────────────────────────────

    let fromQueue (queue: Queue<'A>) : Stream<'R, 'E, 'A> =
        Stream(fun _ ct emit ->
            task {
                while not ct.IsCancellationRequested do
                    try
                        do! queue.ItemAvailable.WaitAsync(ct)

                        try
                            do! queue.Lock.WaitAsync(ct)
                        with ex ->
                            queue.ItemAvailable.Release() |> ignore
                            raise ex

                        let item =
                            try
                                queue.Buffer.Dequeue()
                            finally
                                queue.Lock.Release() |> ignore

                        queue.SpaceAvailable.Release() |> ignore
                        do! emit item
                    with :? OperationCanceledException ->
                        ()

                return (Ok(): Result<unit, 'E>)
            })

    let toQueue (queue: Queue<'A>) (Stream run) : Effect<'R, 'E, unit> =
        Effect(fun r ct ->
            task {
                return!
                    run r ct (fun a ->
                        task {
                            do! queue.SpaceAvailable.WaitAsync(ct)

                            try
                                do! queue.Lock.WaitAsync(ct)
                            with ex ->
                                queue.SpaceAvailable.Release() |> ignore
                                raise ex

                            try
                                queue.Buffer.Enqueue(a)
                            finally
                                queue.Lock.Release() |> ignore

                            queue.ItemAvailable.Release() |> ignore
                        })
            })

    // ── Merge ───────────────────────────────────────────────────

    let merge (Stream run1) (Stream run2) : Stream<'R, 'E, 'A> =
        Stream(fun r ct emit ->
            task {
                use emitLock = new SemaphoreSlim(1, 1)
                use cts = CancellationTokenSource.CreateLinkedTokenSource(ct)
                let linkedCt = cts.Token

                let safeEmit a =
                    task {
                        do! emitLock.WaitAsync(linkedCt)
                        try
                            do! emit a
                        finally
                            emitLock.Release() |> ignore
                    }

                let t1 = TaskHelper.runAsync (fun () -> run1 r linkedCt safeEmit) linkedCt
                let t2 = TaskHelper.runAsync (fun () -> run2 r linkedCt safeEmit) linkedCt

                let waitTask (t: Task<Result<unit, 'E>>) =
                    task {
                        try
                            let! res = t
                            return Some res
                        with
                        | :? OperationCanceledException -> return None
                        | :? AggregateException -> return None
                    }

                let! completed = Task.WhenAny(t1, t2)
                let! firstResult = completed

                match firstResult with
                | Error e ->
                    cts.Cancel()
                    let! _ = waitTask (if completed = t1 then t2 else t1)
                    return Error e
                | Ok () ->
                    let other = if completed = t1 then t2 else t1
                    let! otherResult = waitTask other
                    match otherResult with
                    | Some(Error e) -> return Error e
                    | _ -> return Ok()
            })

    let mergeAll (streams: Stream<'R, 'E, 'A> list) : Stream<'R, 'E, 'A> =
        match streams with
        | [] -> empty
        | [ s ] -> s
        | first :: rest -> rest |> List.fold (fun acc s -> merge acc s) first
