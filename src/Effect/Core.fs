namespace Eff

open System
open System.Runtime.CompilerServices
open System.Runtime.ExceptionServices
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

/// Allocation-free unit results, cached per environment and error type.
type internal Cached<'R, 'E> private () =
    static let unitTask: Task<Result<unit, 'E>> = Task.FromResult(Ok())
    static let unitEffect: Effect<'R, 'E, unit> = Effect(fun _ _ -> unitTask)
    static member UnitTask = unitTask
    static member Unit = unitEffect

/// Internal machinery shared by the combinators and the computation expression.
module internal Runtime =

    /// Builds a completed Task from an exception, as an async method would: cancellation becomes
    /// a cancelled Task that still holds the original exception (its type, message and token).
    let fromException<'T> (ex: exn) : Task<'T> =
        match ex with
        | :? OperationCanceledException ->
            let mutable builder = AsyncTaskMethodBuilder<'T>.Create()
            builder.SetException(ex)
            builder.Task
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

    /// Loops over synchronous steps (forEach, for, while, retry) yield the thread this often, so
    /// a long or endless synchronous loop returns control to its caller and can be cancelled.
    [<Literal>]
    let YieldEvery = 1024

    let inline ok (a: 'A) : Task<Result<'A, 'E>> = Task.FromResult(Ok a)

    let inline error (e: 'E) : Task<Result<'A, 'E>> = Task.FromResult(Error e)

module Effect =

    let succeed (a: 'A) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ -> Task.FromResult(Ok a))

    let fail (e: 'E) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ -> Task.FromResult(Error e))

    /// Starts a Task on every run of the effect. Exceptions are defects: they propagate.
    /// Use tryCatchTask to turn them into typed errors instead.
    let fromTask (f: unit -> Task<'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ ->
            task {
                let! a = f ()
                return (Ok a: Result<'A, 'E>)
            })

    /// Starts a Task<Result> on every run of the effect.
    let fromTaskResult (f: unit -> Task<Result<'A, 'E>>) : Effect<'R, 'E, 'A> =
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

    /// Runs eff, then always runs finalizer: after a success, a typed error, a defect or
    /// cancellation. The finalizer gets a token that is not cancelled, so cleanup runs to the end.
    ///
    /// Outcomes, eff first:
    ///   * success + finalizer Ok    -> the success
    ///   * success + finalizer Error -> the finalizer's error
    ///   * Error + finalizer Ok or Error -> eff's error
    ///   * any outcome + finalizer throws -> the finalizer's exception (a failed cleanup is a
    ///     defect and is never hidden), or, when eff threw or was cancelled too, an
    ///     AggregateException holding both exceptions
    let ensuring (finalizer: Effect<'R, 'E, unit>) (Effect f) : Effect<'R, 'E, 'A> =
        let (Effect fin) = finalizer

        Effect(fun r ct ->
            task {
                let! outcome =
                    task {
                        try
                            let! result = Runtime.invoke f r ct
                            return Choice1Of2 result
                        with ex ->
                            return Choice2Of2 ex
                    }

                let! finalized =
                    task {
                        try
                            let! result = Runtime.invoke fin r CancellationToken.None
                            return Choice1Of2 result
                        with ex ->
                            return Choice2Of2 ex
                    }

                match outcome, finalized with
                | Choice1Of2(Ok a), Choice1Of2(Ok()) -> return Ok a
                | Choice1Of2(Ok _), Choice1Of2(Error e) -> return Error e
                | Choice1Of2(Error e), Choice1Of2 _ -> return Error e
                | Choice2Of2 ex, Choice1Of2 _
                | Choice1Of2 _, Choice2Of2 ex ->
                    ExceptionDispatchInfo.Capture(ex).Throw()
                    return Unchecked.defaultof<_>
                | Choice2Of2 ex, Choice2Of2 finEx -> return raise (AggregateException(ex, finEx))
            })

    /// Acquires a resource, uses it, and always releases it, even when the use fails, throws or is
    /// cancelled. If acquire fails, nothing is used or released. Release follows the rules of ensuring.
    let acquireUseRelease
        (acquire: Effect<'R, 'E, 'A>)
        (useResource: 'A -> Effect<'R, 'E, 'B>)
        (release: 'A -> Effect<'R, 'E, unit>)
        : Effect<'R, 'E, 'B> =
        acquire
        |> flatMap (fun resource ->
            let usage = Effect(fun r ct -> let (Effect u) = useResource resource in u r ct)
            // release is called only when the use is over, so code in it outside its effect runs last.
            let releasing = Effect(fun r ct -> let (Effect rel) = release resource in rel r ct)
            usage |> ensuring releasing)

    let ignore (Effect g: Effect<'R, 'E, 'A>) : Effect<'R, 'E, unit> =
        Effect(fun r ct -> Runtime.bindTask (Runtime.invoke g r ct) (fun _ -> Cached<'R, 'E>.UnitTask) Runtime.error)

    /// Runs f on each item in order, stopping at the first error. Linear in the length of the list.
    /// Cancellation is checked before each item, and the thread is yielded every 1024 items.
    let forEach (items: 'A list) (f: 'A -> Effect<'R, 'E, 'B>) : Effect<'R, 'E, 'B list> =
        Effect(fun r ct ->
            task {
                let results = ResizeArray<'B>()
                let mutable remaining = items
                let mutable error = ValueNone

                let mutable count = 0

                while error.IsNone && not remaining.IsEmpty do
                    ct.ThrowIfCancellationRequested()
                    count <- count + 1

                    if count % Runtime.YieldEvery = 0 then
                        do! Task.Yield()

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
