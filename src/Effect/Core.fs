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

    /// invoke, without the caller's SynchronizationContext or TaskScheduler: the entry point of
    /// Effect.run. Under a custom TaskScheduler (an exclusive scheduler, a UI one), the effect
    /// is started on the thread pool, since its awaits would otherwise queue every continuation
    /// back to that scheduler.
    let start (f: 'R -> CancellationToken -> Task<Result<'A, 'E>>) (r: 'R) (ct: CancellationToken) : Task<Result<'A, 'E>> =
        if not (obj.ReferenceEquals(TaskScheduler.Current, TaskScheduler.Default)) then
            Task.Factory
                .StartNew(
                    (fun () -> invoke f r ct),
                    CancellationToken.None,
                    TaskCreationOptions.DenyChildAttach,
                    TaskScheduler.Default
                )
                .Unwrap()
        else
            let context = SynchronizationContext.Current

            if isNull context then
                invoke f r ct
            else
                SynchronizationContext.SetSynchronizationContext null

                try
                    invoke f r ct
                finally
                    SynchronizationContext.SetSynchronizationContext context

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

/// A place to register finalizers that run when the scope closes, in the reverse order of
/// registration. Effect.scoped opens one around an effect and closes it when the effect ends,
/// however it ends. Add resources to it with the Scope module (Scope.acquireRelease).
///
/// Closing runs every finalizer, even when earlier ones fail, with a token that is not cancelled.
/// If any finalizer throws, closing throws: that exception alone, or an AggregateException of
/// all of them. Otherwise the first typed error of a finalizer, in the order they ran, is the
/// result.
[<Sealed>]
type Scope<'R, 'E> internal () =
    let gate = obj ()
    let finalizers = Collections.Generic.Stack<unit -> Task<Result<unit, 'E>>>()
    let mutable closed = false

    /// Registers a finalizer; false if the scope is already closed.
    member internal _.TryAdd(finalizer: unit -> Task<Result<unit, 'E>>) : bool =
        lock gate (fun () ->
            if closed then
                false
            else
                finalizers.Push finalizer
                true)

    /// Whether the scope has been closed.
    member _.IsClosed = lock gate (fun () -> closed)

    /// Runs the finalizers, newest first. Closing again does nothing.
    member internal _.Close() : Task<Result<unit, 'E>> =
        let toRun =
            lock gate (fun () ->
                if closed then
                    [||]
                else
                    closed <- true
                    let all = finalizers.ToArray() // newest first
                    finalizers.Clear()
                    all)

        if toRun.Length = 0 then
            Task.FromResult(Ok())
        else
            task {
                let mutable firstError = None
                let exceptions = ResizeArray<exn>()

                for finalizer in toRun do
                    try
                        match! finalizer () with
                        | Ok() -> ()
                        | Error e -> if firstError.IsNone then firstError <- Some e
                    with ex ->
                        exceptions.Add ex

                if exceptions.Count = 1 then
                    ExceptionDispatchInfo.Capture(exceptions.[0]).Throw()

                if exceptions.Count > 1 then
                    raise (AggregateException(exceptions))

                match firstError with
                | Some e -> return Error e
                | None -> return Ok()
            }

/// The source of time for sleep, schedules, timeouts and throttling. Tests swap in a virtual
/// clock (TestClock in Effect.Concurrency) with Clock.withClock, so time-based code runs
/// instantly and deterministically.
type IClock =
    /// The current time.
    abstract Now: DateTimeOffset
    /// A Task that completes after duration, with the arguments and exceptions of Task.Delay:
    /// Timeout.InfiniteTimeSpan never completes, and ct cancels the wait.
    abstract Sleep: duration: TimeSpan * ct: CancellationToken -> Task

module Clock =

    /// The system clock: DateTimeOffset.UtcNow and Task.Delay.
    let live: IClock =
        { new IClock with
            member _.Now = DateTimeOffset.UtcNow
            member _.Sleep(duration, ct) = Task.Delay(duration, ct) }

    /// A clock reading a TimeProvider, such as FakeTimeProvider from
    /// Microsoft.Extensions.TimeProvider.Testing.
    let fromTimeProvider (provider: TimeProvider) : IClock =
        { new IClock with
            member _.Now = provider.GetUtcNow()
            member _.Sleep(duration, ct) = Task.Delay(duration, provider, ct) }

    let private ambient = AsyncLocal<IClock>()

    /// The clock of the code running now: the one set by the closest enclosing withClock, or live.
    let current () : IClock =
        let clock = ambient.Value
        if isNull (box clock) then live else clock

    /// Runs eff with clock as the clock of everything it runs, including the fibers it forks.
    /// The clock flows with the .NET ExecutionContext, like any AsyncLocal.
    let withClock (clock: IClock) (Effect f: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        Effect(fun r ct ->
            let previous = ambient.Value
            ambient.Value <- clock

            try
                Runtime.invoke f r ct
            finally
                ambient.Value <- previous)

    /// The current time of the current clock.
    let now<'R, 'E> : Effect<'R, 'E, DateTimeOffset> =
        Effect(fun _ _ -> Task.FromResult(Ok(current().Now): Result<DateTimeOffset, 'E>))

    /// Waits for duration on the current clock.
    let sleep (duration: TimeSpan) : Effect<'R, 'E, unit> =
        Effect(fun _ ct ->
            let delay = current().Sleep(duration, ct)

            if delay.IsCompletedSuccessfully then
                Cached<'R, 'E>.UnitTask
            else
                task {
                    do! delay
                    return (Ok(): Result<unit, 'E>)
                })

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

    /// Runs the effect. It starts without the caller's SynchronizationContext or TaskScheduler, so its own
    /// continuations run on the thread pool (as with ConfigureAwait(false)) and never need the
    /// caller's thread; awaiting the returned Task still resumes the caller on its context.
    let run (env: 'R) (Effect f) : Task<Result<'A, 'E>> =
        Runtime.start f env CancellationToken.None

    /// run, with a token that cancels the effect.
    let runWithCancellation (env: 'R) (ct: CancellationToken) (Effect f) : Task<Result<'A, 'E>> =
        Runtime.start f env ct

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

    /// The effect that succeeds with (), allocating nothing.
    let unit<'R, 'E> : Effect<'R, 'E, unit> = Cached<'R, 'E>.Unit

    /// Succeeds with the value of Ok, fails with the error of Error.
    let fromResult (result: Result<'A, 'E>) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ -> Task.FromResult result)

    /// Succeeds with the value of Some, fails with ifNone for None.
    let fromOption (ifNone: 'E) (option: 'A option) : Effect<'R, 'E, 'A> =
        match option with
        | Some a -> succeed a
        | None -> fail ifNone

    /// Runs eff, then the effect it succeeds with.
    let flatten (eff: Effect<'R, 'E, Effect<'R, 'E, 'A>>) : Effect<'R, 'E, 'A> = flatMap id eff

    /// Combines the values of two effects, run one after the other, with f.
    let zipWith (f: 'A -> 'B -> 'C) (first: Effect<'R, 'E, 'A>) (second: Effect<'R, 'E, 'B>) : Effect<'R, 'E, 'C> =
        zip first second |> map (fun (a, b) -> f a b)

    /// Handles both outcomes: onError for a typed error, onSuccess for a value. Defects and
    /// cancellation are not outcomes: they propagate.
    let fold (onError: 'E -> 'B) (onSuccess: 'A -> 'B) (Effect g: Effect<'R, 'E, 'A>) : Effect<'R, 'E2, 'B> =
        Effect(fun r ct ->
            Runtime.bindTask
                (Runtime.invoke g r ct)
                (fun a -> Runtime.ok (onSuccess a))
                (fun e -> Runtime.ok (onError e)))

    /// Like fold, continuing with an effect for each outcome.
    let foldEffect
        (onError: 'E -> Effect<'R, 'E2, 'B>)
        (onSuccess: 'A -> Effect<'R, 'E2, 'B>)
        (Effect g: Effect<'R, 'E, 'A>)
        : Effect<'R, 'E2, 'B> =
        Effect(fun r ct ->
            Runtime.bindTask
                (Runtime.invoke g r ct)
                (fun a ->
                    let (Effect h) = onSuccess a
                    Runtime.invoke h r ct)
                (fun e ->
                    let (Effect h) = onError e
                    Runtime.invoke h r ct))

    /// Moves the typed error into the value: never fails with a typed error.
    let either (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E2, Result<'A, 'E>> = fold Error Ok eff

    /// Some value on success, None on a typed error, which is discarded.
    let option (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E2, 'A option> = fold (fun _ -> None) Some eff

    /// Fails with onFalse of the value when it doesn't satisfy predicate.
    let filterOrFail (predicate: 'A -> bool) (onFalse: 'A -> 'E) (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        eff |> flatMap (fun a -> if predicate a then succeed a else fail (onFalse a))

    /// Runs eff only when condition is true. eff is built before the check: pass an effect, not
    /// work done while building it.
    let onlyIf (condition: bool) (eff: Effect<'R, 'E, unit>) : Effect<'R, 'E, unit> =
        if condition then eff else unit

    /// Runs eff only when condition is false.
    let unless (condition: bool) (eff: Effect<'R, 'E, unit>) : Effect<'R, 'E, unit> = onlyIf (not condition) eff

    /// Runs the effect f builds from the value, keeping the value. An error from that effect is
    /// the error of the whole.
    let tapEffect (f: 'A -> Effect<'R, 'E, 'B>) (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        eff |> flatMap (fun a -> f a |> map (fun _ -> a))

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

    /// Opens a scope, runs the effect use builds from it, then closes the scope: every resource
    /// added to it is released, newest first, however the effect ends (success, typed error,
    /// defect, cancellation). Closing follows the rules of ensuring, with the scope's finalizers
    /// as the finalizer (see Scope).
    let scoped (useScope: Scope<'R, 'E> -> Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        Effect(fun r ct ->
            let scope = Scope<'R, 'E>()
            let body = Effect(fun r ct -> Runtime.invokeDelayed (fun () -> useScope scope) r ct)
            let (Effect run) = ensuring (Effect(fun _ _ -> scope.Close())) body
            run r ct)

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

    /// Waits ms milliseconds on the current clock (see Clock). -1 waits forever.
    let sleep (ms: int) : Effect<'R, 'E, unit> =
        Clock.sleep (TimeSpan.FromMilliseconds(float ms))

    /// Waits for duration on the current clock (see Clock).
    let sleepTimeSpan (duration: TimeSpan) : Effect<'R, 'E, unit> = Clock.sleep duration
