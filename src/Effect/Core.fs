namespace Eff

open System
open System.Runtime.CompilerServices
open System.Threading
open System.Threading.Tasks

/// An effect that needs an environment 'R, can fail with a typed error 'E, and succeeds with 'A.
///
/// Error model:
///   * Expected failures are values of type 'E, returned as Error in the Result.
///   * Unexpected exceptions (defects) are not caught: they propagate out of Effect.run as a
///     faulted Task. Use Effect.tryCatch / Effect.tryCatchTask to turn exceptions into typed errors.
///   * Cancellation and fiber interruption propagate as OperationCanceledException, as is
///     customary in .NET.
[<Struct>]
type Effect<'R, 'E, 'A> = Effect of ('R -> CancellationToken -> Task<Result<'A, 'E>>)

/// Internal machinery shared by the combinators and the computation expression.
module internal Runtime =

    /// Builds a completed Task from an exception, keeping cancellation as a cancelled Task.
    let fromException<'T> (ex: exn) : Task<'T> =
        match ex with
        | :? OperationCanceledException as oce ->
            let tcs = TaskCompletionSource<'T>()
            tcs.SetCanceled(oce.CancellationToken)
            tcs.Task
        | _ -> Task.FromException<'T>(ex)

    /// Runs an effect function. Synchronous throws become a faulted Task, and when the current
    /// stack is nearly exhausted the run is moved to a fresh thread-pool stack, so deep recursion
    /// through synchronously completing effects cannot overflow the stack.
    let invoke (f: 'R -> CancellationToken -> Task<Result<'A, 'E>>) (r: 'R) (ct: CancellationToken) : Task<Result<'A, 'E>> =
        if RuntimeHelpers.TryEnsureSufficientExecutionStack() then
            try
                f r ct
            with ex ->
                fromException ex
        else
            Task.Run<Result<'A, 'E>>(fun () -> f r ct)

    /// Builds the effect with f, then runs it, with the same guarantees as invoke.
    let invokeDelayed (f: unit -> Effect<'R, 'E, 'A>) (r: 'R) (ct: CancellationToken) : Task<Result<'A, 'E>> =
        if RuntimeHelpers.TryEnsureSufficientExecutionStack() then
            try
                let (Effect g) = f ()
                g r ct
            with ex ->
                fromException ex
        else
            Task.Run<Result<'A, 'E>>(fun () ->
                let (Effect g) = f ()
                g r ct)

    let slowBind
        (t: Task<Result<'A, 'E>>)
        (onOk: 'A -> Task<Result<'B, 'E2>>)
        (onError: 'E -> Task<Result<'B, 'E2>>)
        : Task<Result<'B, 'E2>> =
        task {
            match! t with
            | Ok a -> return! onOk a
            | Error e -> return! onError e
        }

    /// Continues a Task<Result>, without allocating a state machine when it has already completed.
    /// Never throws: an exception from onOk or onError becomes a faulted Task, as it would inside
    /// task { }. Callers that start several effects (zipPar, streams) rely on this to clean up.
    let inline bindTask
        (t: Task<Result<'A, 'E>>)
        ([<InlineIfLambda>] onOk: 'A -> Task<Result<'B, 'E2>>)
        ([<InlineIfLambda>] onError: 'E -> Task<Result<'B, 'E2>>)
        : Task<Result<'B, 'E2>> =
        if t.IsCompletedSuccessfully then
            try
                match t.Result with
                | Ok a -> onOk a
                | Error e -> onError e
            with ex ->
                fromException ex
        else
            slowBind t (fun a -> onOk a) (fun e -> onError e)

    let inline ok (a: 'A) : Task<Result<'A, 'E>> = Task.FromResult(Ok a)

    let inline error (e: 'E) : Task<Result<'A, 'E>> = Task.FromResult(Error e)

module Effect =

    let succeed (a: 'A) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ -> Task.FromResult(Ok a))

    let fail (e: 'E) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ -> Task.FromResult(Error e))

    /// Wraps a Task that is already running. The effect cannot re-run it: every run awaits the
    /// same Task, so side effects happen once, even before the effect runs.
    [<Obsolete("fromTask wraps a Task that has already started, so running the effect again does not re-run it. Use Effect.fromTaskFn (fun () -> ...) for a lazy, re-runnable effect, or Effect.tryCatchTask to also turn exceptions into typed errors.")>]
    let fromTask (t: Task<'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ ->
            task {
                let! a = t
                return (Ok a: Result<'A, 'E>)
            })

    /// Wraps a Task<Result>. Like any Task, it is already running when passed in: call it inside
    /// an effect { } block, or use fromTaskResultFn, so each run of the effect starts it again.
    let fromTaskResult (t: Task<Result<'A, 'E>>) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ -> t)

    /// Lazily starts a Task on every run of the effect. Exceptions are defects: they propagate.
    let fromTaskFn (f: unit -> Task<'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ ->
            task {
                let! a = f ()
                return (Ok a: Result<'A, 'E>)
            })

    let fromTaskResultFn (f: unit -> Task<Result<'A, 'E>>) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ -> f ())

    /// Runs a synchronous function on every run of the effect, turning any exception it throws
    /// into a typed error with onError.
    let tryCatch (f: unit -> 'A) (onError: exn -> 'E) : Effect<'R, 'E, 'A> =
        Effect(fun _ ct ->
            try
                Task.FromResult(Ok(f ()))
            with
            | :? OperationCanceledException as ex when ct.IsCancellationRequested -> Runtime.fromException ex
            | ex -> Task.FromResult(Error(onError ex)))

    /// Starts a Task on every run of the effect, turning any exception it throws (synchronously
    /// or when awaited) into a typed error with onError. Cancellation of the effect's own token
    /// is not converted: it propagates as OperationCanceledException.
    let tryCatchTask (f: unit -> Task<'A>) (onError: exn -> 'E) : Effect<'R, 'E, 'A> =
        Effect(fun _ ct ->
            task {
                let! outcome =
                    task {
                        try
                            let! a = f ()
                            return Choice1Of2 a
                        with ex ->
                            return Choice2Of2 ex
                    }

                match outcome with
                | Choice1Of2 a -> return Ok a
                | Choice2Of2(:? OperationCanceledException as ex) when ct.IsCancellationRequested ->
                    return! Runtime.fromException<Result<'A, 'E>> ex
                | Choice2Of2 ex -> return Error(onError ex)
            })

    let env<'R, 'E> : Effect<'R, 'E, 'R> =
        Effect(fun r _ -> Task.FromResult(Ok r: Result<'R, 'E>))

    let cancellationToken<'R, 'E> : Effect<'R, 'E, CancellationToken> =
        Effect(fun _ ct -> Task.FromResult(Ok ct: Result<CancellationToken, 'E>))

    let isCancelled<'R, 'E> : Effect<'R, 'E, bool> =
        Effect(fun _ ct -> Task.FromResult(Ok ct.IsCancellationRequested: Result<bool, 'E>))

    let run (env: 'R) (Effect f) : Task<Result<'A, 'E>> =
        Runtime.invoke f env CancellationToken.None

    let runWithCancellation (env: 'R) (ct: CancellationToken) (Effect f) : Task<Result<'A, 'E>> =
        Runtime.invoke f env ct

    let map (f: 'A -> 'B) (Effect g) : Effect<'R, 'E, 'B> =
        Effect(fun r ct -> Runtime.bindTask (Runtime.invoke g r ct) (fun a -> Runtime.ok (f a)) Runtime.error)

    let mapError (f: 'E1 -> 'E2) (Effect g) : Effect<'R, 'E2, 'A> =
        Effect(fun r ct -> Runtime.bindTask (Runtime.invoke g r ct) Runtime.ok (fun e -> Runtime.error (f e)))

    let flatMap (f: 'A -> Effect<'R, 'E, 'B>) (Effect g) : Effect<'R, 'E, 'B> =
        Effect(fun r ct ->
            Runtime.bindTask
                (Runtime.invoke g r ct)
                (fun a ->
                    let (Effect h) = f a
                    Runtime.invoke h r ct)
                Runtime.error)

    let catchAll (handler: 'E1 -> Effect<'R, 'E2, 'A>) (Effect g) : Effect<'R, 'E2, 'A> =
        Effect(fun r ct ->
            Runtime.bindTask
                (Runtime.invoke g r ct)
                Runtime.ok
                (fun e ->
                    let (Effect h) = handler e
                    Runtime.invoke h r ct))

    let zip (Effect f) (Effect g) : Effect<'R, 'E, 'A * 'B> =
        Effect(fun r ct ->
            Runtime.bindTask
                (Runtime.invoke f r ct)
                (fun a -> Runtime.bindTask (Runtime.invoke g r ct) (fun b -> Runtime.ok (a, b)) Runtime.error)
                Runtime.error)

    let provide (env: 'R) (Effect f) : Effect<unit, 'E, 'A> =
        Effect(fun () ct -> Runtime.invoke f env ct)

    let orElse (fallback: Effect<'R, 'E2, 'A>) (Effect f) : Effect<'R, 'E2, 'A> =
        Effect(fun r ct ->
            Runtime.bindTask
                (Runtime.invoke f r ct)
                Runtime.ok
                (fun _ ->
                    let (Effect g) = fallback
                    Runtime.invoke g r ct))

    let tap (f: 'A -> unit) (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        eff
        |> map (fun a ->
            f a
            a)

    let tapError (f: 'E -> unit) (Effect g) : Effect<'R, 'E, 'A> =
        Effect(fun r ct ->
            Runtime.bindTask
                (Runtime.invoke g r ct)
                Runtime.ok
                (fun e ->
                    f e
                    Runtime.error e))

    let ignore (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, unit> =
        eff |> map (fun _ -> ())

    /// Runs f on each item in order, stopping at the first error. Linear in the length of the list.
    let forEach (items: 'A list) (f: 'A -> Effect<'R, 'E, 'B>) : Effect<'R, 'E, 'B list> =
        Effect(fun r ct ->
            task {
                let results = ResizeArray<'B>()
                let mutable remaining = items
                let mutable error = ValueNone

                while error.IsNone && not remaining.IsEmpty do
                    let (Effect g) = f remaining.Head
                    remaining <- remaining.Tail

                    match! Runtime.invoke g r ct with
                    | Ok b -> results.Add(b)
                    | Error e -> error <- ValueSome e

                match error with
                | ValueSome e -> return Error e
                | ValueNone -> return Ok(List.ofSeq results)
            })

    let collectAll (effects: Effect<'R, 'E, 'A> list) : Effect<'R, 'E, 'A list> =
        forEach effects id

    let sleep (ms: int) : Effect<'R, 'E, unit> =
        Effect(fun _ ct ->
            task {
                do! Task.Delay(ms, ct)
                return (Ok(): Result<unit, 'E>)
            })

    let sleepTimeSpan (duration: System.TimeSpan) : Effect<'R, 'E, unit> =
        Effect(fun _ ct ->
            task {
                do! Task.Delay(duration, ct)
                return (Ok(): Result<unit, 'E>)
            })
