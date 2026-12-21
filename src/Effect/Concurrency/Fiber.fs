namespace Eff

open System
open System.Collections.Concurrent
open System.Runtime.ExceptionServices
open System.Threading
open System.Threading.Tasks

type FiberStatus<'E, 'A> =
    | Running
    /// The fiber succeeded.
    | Completed of 'A
    /// The fiber failed with a typed error.
    | Failed of 'E
    /// The fiber was interrupted or its work was cancelled.
    | Interrupted
    /// The fiber hit a defect: an unexpected exception.
    | Died of exn

/// A token source linked to a parent token, for a combinator or fiber that runs effects on its
/// token. Fibers forked on that token are its children, and they must stay children of the
/// parent token after the owner ends: disposing a linked source unlinks it from the parent. So
/// Dispose only marks the owner as done, and the source is disposed (unlinked) once the owner is
/// done and the sources of every fiber forked on its token have been disposed in turn, which
/// means their whole subtree has ended. A long-lived parent token still sheds the registration
/// of every combinator and fiber that is over.
[<Sealed>]
type internal LinkedSource private (cts: CancellationTokenSource) =
    static let live = ConcurrentDictionary<CancellationToken, LinkedSource>()
    let token = cts.Token
    let gate = obj ()
    let mutable children = 0
    // The source of the token this one's owner was started on, if it is one: told when this one
    // is over, so it stays linked until then.
    let mutable parent: LinkedSource = Unchecked.defaultof<LinkedSource>
    let mutable ownerDone = false
    let mutable disposed = false

    member _.Source = cts
    member _.Token = token
    member _.IsCancellationRequested = cts.IsCancellationRequested
    member _.Cancel() = cts.Cancel()

    /// Under the lock: disposes the source if it is over, and says whether it did.
    member private _.DisposeIfOver() =
        if ownerDone && children = 0 && not disposed then
            disposed <- true
            live.TryRemove(token) |> ignore
            cts.Dispose()
            true
        else
            false

    member private this.TryAddChild() =
        lock gate (fun () ->
            if disposed then
                false
            else
                children <- children + 1
                true)

    /// Called once the source is over (disposed): its owner and all its descendants have ended.
    member private _.Over() =
        if not (isNull (box parent)) then
            parent.RemoveChild()

    member private this.RemoveChild() =
        if lock gate (fun () ->
            children <- children - 1
            this.DisposeIfOver()) then
            this.Over()

    /// The owner is done with the source.
    member this.Dispose() =
        if lock gate (fun () ->
            ownerDone <- true
            this.DisposeIfOver()) then
            this.Over()

    interface IDisposable with
        member this.Dispose() = this.Dispose()

    /// How many sources are not yet disposed (for tests).
    static member LiveCount = live.Count

    static member Create(parent: CancellationToken) : LinkedSource =
        let source = new LinkedSource(CancellationTokenSource.CreateLinkedTokenSource(parent))
        live.[source.Token] <- source
        source

    /// Records child, the source of a fiber about to start on parent, so the source of parent (if
    /// it is one) stays linked until child is over. Before the fiber starts: the child may be
    /// over as soon as it has.
    static member TrackChild(parent: CancellationToken, child: LinkedSource) =
        match live.TryGetValue(parent) with
        | true, source when source.TryAddChild() -> child.SetParent source
        | _ -> ()

    member private _.SetParent(source: LinkedSource) = parent <- source

type Fiber<'E, 'A> =
    { Task: Task<Result<'A, 'E>>
      CancellationSource: CancellationTokenSource }
    /// Does nothing: the fiber's token source is released on its own once the fiber, and the
    /// fibers it forked, have ended. Disposing it earlier would detach the fiber from its parent.
    interface System.IDisposable with
        member this.Dispose() = ()

module private TaskHelper =
    let runAsync (f: unit -> Task<'T>) (ct: CancellationToken) : Task<'T> =
        let outerTask =
            Task.Factory.StartNew(
                (fun () -> f ()),
                ct,
                TaskCreationOptions.DenyChildAttach,
                TaskScheduler.Default)
        outerTask.Unwrap()

module Fiber =

    let status (fiber: Fiber<'E, 'A>) : FiberStatus<'E, 'A> =
        let t = fiber.Task

        if not t.IsCompleted then
            if fiber.CancellationSource.IsCancellationRequested then Interrupted else Running
        elif t.IsCanceled then
            Interrupted
        elif t.IsFaulted then
            let inner = t.Exception.InnerExceptions

            if inner |> Seq.forall (fun e -> e :? OperationCanceledException) then
                Interrupted
            elif inner.Count = 1 then
                Died inner.[0]
            else
                Died t.Exception
        else
            match t.Result with
            | Ok a -> Completed a
            | Error e -> Failed e

    /// Waits for the fiber and returns its result. A typed failure of the fiber becomes this
    /// effect's typed error. If the fiber was interrupted, join propagates the cancellation as an
    /// OperationCanceledException, as cancellation does everywhere else in the library; use
    /// Fiber.await to get interruption as a value (None) instead.
    ///
    /// Cancelling the joining effect stops the wait (the fiber itself keeps running unless it is
    /// a child of the joiner) and propagates as OperationCanceledException.
    let join (fiber: Fiber<'E, 'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ ct ->
            task {
                try
                    return! fiber.Task.WaitAsync(ct)
                with
                | :? OperationCanceledException as oce when ct.IsCancellationRequested ->
                    ExceptionDispatchInfo.Capture(oce).Throw()
                    return Unchecked.defaultof<_>
                | :? OperationCanceledException ->
                    return!
                        Task.FromException<Result<'A, 'E>>(
                            OperationCanceledException("Fiber was interrupted"))
                | :? System.AggregateException as ae
                    when ae.InnerExceptions |> Seq.forall (fun e -> e :? OperationCanceledException) ->
                    return!
                        Task.FromException<Result<'A, 'E>>(
                            OperationCanceledException("Fiber was interrupted"))
            })

    /// Interrupts the fiber and waits for it to stop. Does nothing if it already finished.
    /// Cancelling the interrupting effect stops the wait.
    let interrupt (fiber: Fiber<'E, 'A>) : Effect<'R, 'E2, unit> =
        Effect(fun _ ct ->
            task {
                if not fiber.Task.IsCompleted then
                    // The fiber may finish (and release its token source) concurrently.
                    try fiber.CancellationSource.Cancel() with :? ObjectDisposedException -> ()

                try
                    let! _ = fiber.Task.WaitAsync(ct)
                    ()
                with
                // How the fiber ended (interrupted, or with a defect) is not the interrupter's
                // business; only the cancellation of the wait itself propagates.
                | ex when not (ex :? OperationCanceledException && ct.IsCancellationRequested) -> ()

                return (Ok(): Result<unit, 'E2>)
            })

    /// Waits for the fiber without throwing on interruption: Some value when it completed,
    /// None when it was interrupted, and the fiber's typed error when it failed. Cancelling the
    /// awaiting effect stops the wait and propagates as OperationCanceledException.
    let await (fiber: Fiber<'E, 'A>) : Effect<'R, 'E, 'A option> =
        Effect(fun _ ct ->
            task {
                try
                    let! result = fiber.Task.WaitAsync(ct)

                    match result with
                    | Ok a -> return Ok(Some a)
                    | Error e -> return Error e
                with
                | :? OperationCanceledException as oce when ct.IsCancellationRequested ->
                    ExceptionDispatchInfo.Capture(oce).Throw()
                    return Unchecked.defaultof<_>
                | :? OperationCanceledException ->
                    return Ok None
                | :? AggregateException as ae
                    when ae.InnerExceptions |> Seq.forall (fun e -> e :? OperationCanceledException) ->
                    return Ok None
            })

module EffectConcurrency =

    /// Starts f on the thread pool. The fiber's token source is linked to parentCt, so cancelling
    /// the parent interrupts the fiber; it is released as soon as the fiber finishes.
    let private start (f: 'R -> CancellationToken -> Task<Result<'A, 'E>>) (r: 'R) (parentCt: CancellationToken) : Fiber<'E, 'A> =
        let source = LinkedSource.Create parentCt
        // The fiber stays a child of parentCt's owner even after that owner ends, and its own
        // source is unlinked from parentCt (so a long-lived parent doesn't accumulate
        // registrations) once the fiber and the fibers it forked have ended.
        LinkedSource.TrackChild(parentCt, source)

        // The fiber releases its source as it ends, however it ends; no continuation, so a tool
        // that controls task scheduling (Coyote) sees it too.
        let fiberTask =
            TaskHelper.runAsync
                (fun () ->
                    if source.IsCancellationRequested then
                        // Interrupted before it started: it never runs.
                        source.Dispose()
                        Task.FromCanceled<Result<'A, 'E>>(source.Token)
                    else
                        task {
                            try
                                return! f r source.Token
                            finally
                                source.Dispose()
                        })
                CancellationToken.None

        { Task = fiberTask
          CancellationSource = source.Source }

    /// Forks eff with the given environment. The fiber is a child of the current effect: it is
    /// interrupted when the current effect is cancelled. Use forkDaemon for a fiber that outlives it.
    let fork (env: 'R) (eff: Effect<'R, 'E, 'A>) : Effect<'R2, 'E2, Fiber<'E, 'A>> =
        let (Effect f) = eff
        Effect(fun _ ct -> Task.FromResult(Ok(start f env ct)))

    /// Forks eff with the current environment, as a child of the current effect: it is interrupted
    /// when the current effect is cancelled.
    let forkEffect (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E2, Fiber<'E, 'A>> =
        let (Effect f) = eff
        Effect(fun r ct -> Task.FromResult(Ok(start f r ct)))

    /// Forks eff with the current environment as a detached fiber: cancelling the current effect
    /// does not interrupt it. Only Fiber.interrupt stops it.
    let forkDaemon (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E2, Fiber<'E, 'A>> =
        let (Effect f) = eff
        Effect(fun r _ -> Task.FromResult(Ok(start f r CancellationToken.None)))

    /// Runs both effects at the same time, on the thread pool, and returns both results. The first
    /// one to fail (typed error or defect) cancels the other, which is awaited before zipPar returns,
    /// and becomes the result.
    let zipPar (eff1: Effect<'R, 'E, 'A>) (eff2: Effect<'R, 'E, 'B>) : Effect<'R, 'E, 'A * 'B> =
        let (Effect f1) = eff1
        let (Effect f2) = eff2

        Effect(fun r ct ->
            task {
                use cts = LinkedSource.Create ct
                // The second effect goes to the thread pool first; the first then runs here, so two
                // blocking effects still run in parallel, with one hop instead of two.
                let task2 = TaskHelper.runAsync (fun () -> f2 r cts.Token) CancellationToken.None

                let task1 =
                    try
                        f1 r cts.Token
                    with ex ->
                        Task.FromException<Result<'A, 'E>> ex

                let failed (t: Task<Result<'T, 'E>>) =
                    not t.IsCompletedSuccessfully || Result.isError t.Result

                let! firstIs1 =
                    if task1.IsCompleted then
                        Task.FromResult true
                    else
                        task {
                            let! first = Task.WhenAny(task1 :> Task, task2 :> Task)
                            return obj.ReferenceEquals(first, task1)
                        }

                if (firstIs1 && failed task1) || (not firstIs1 && failed task2) then
                    // Stop the other one and wait for it, whatever its outcome, then report the failure.
                    cts.Cancel()

                    try
                        do! Task.WhenAll(task1 :> Task, task2 :> Task)
                    with _ ->
                        ()

                    if firstIs1 then
                        match! task1 with
                        | Error e -> return Error e
                        | Ok _ -> return invalidOp "unreachable"
                    else
                        match! task2 with
                        | Error e -> return Error e
                        | Ok _ -> return invalidOp "unreachable"
                else
                    let! result1 = task1
                    let! result2 = task2

                    match result1, result2 with
                    | Ok a, Ok b -> return Ok(a, b)
                    | Error e, _
                    | _, Error e -> return Error e
            })

    /// Starts every effect and returns the result of the first one to finish, success or
    /// failure, then cancels and awaits the others.
    let raceFirst (effects: Effect<'R, 'E, 'A> list) : Effect<'R, 'E, 'A> =
        Effect(fun r ct ->
            task {
                if effects.IsEmpty then
                    invalidArg (nameof effects) "raceFirst needs at least one effect"

                let ctsList =
                    effects |> List.map (fun _ -> LinkedSource.Create ct)

                try
                    let tasks =
                        effects
                        |> List.mapi (fun i (Effect f) ->
                            TaskHelper.runAsync (fun () -> f r ctsList.[i].Token) ctsList.[i].Token)

                    let! completedTask = Task.WhenAny(tasks)

                    for i in 0 .. ctsList.Length - 1 do
                        if tasks.[i] <> completedTask then
                            ctsList.[i].Cancel()

                    // Wait for cancelled tasks to finish
                    for i in 0 .. tasks.Length - 1 do
                        if tasks.[i] <> completedTask then
                            try let! _ = tasks.[i] in () with _ -> ()

                    return! completedTask
                finally
                    for cts in ctsList do
                        cts.Dispose()
            })

    /// Starts every effect and returns the first success, then cancels and awaits the others.
    /// Typed failures are skipped while another effect may still succeed; if every effect fails,
    /// the result is the error of the last one to fail. A defect (exception) in any effect ends
    /// the race and propagates. Use raceFirst for the first result, success or failure.
    let raceAll (effects: Effect<'R, 'E, 'A> list) : Effect<'R, 'E, 'A> =
        Effect(fun r ct ->
            task {
                if effects.IsEmpty then
                    invalidArg (nameof effects) "raceAll needs at least one effect"

                // One source per racer, so only the losers are cancelled: fibers forked by the
                // winner stay alive, as children of the caller.
                let sources = effects |> List.map (fun _ -> LinkedSource.Create ct) |> List.toArray

                try
                    let all =
                        effects
                        |> List.mapi (fun i (Effect f) -> TaskHelper.runAsync (fun () -> f r sources.[i].Token) sources.[i].Token)
                        |> List.toArray

                    let pending = ResizeArray all
                    let mutable outcome: Task<Result<'A, 'E>> voption = ValueNone
                    let mutable lastError = ValueNone

                    while outcome.IsNone && pending.Count > 0 do
                        let! finished = Task.WhenAny(pending)
                        pending.Remove(finished) |> ignore

                        if not finished.IsCompletedSuccessfully then
                            // Defect or cancellation: it ends the race.
                            outcome <- ValueSome finished
                        else
                            match finished.Result with
                            | Ok _ -> outcome <- ValueSome finished
                            | Error e -> lastError <- ValueSome e

                    // Cancel the losers and wait for them, so none keeps running after the race.
                    for i in 0 .. all.Length - 1 do
                        if pending.Contains all.[i] then
                            sources.[i].Cancel()

                    for t in pending do
                        try let! _ = t in () with _ -> ()

                    match outcome, lastError with
                    | ValueSome winner, _ -> return! winner
                    | ValueNone, ValueSome e -> return Error e
                    | ValueNone, ValueNone -> return invalidOp "raceAll finished without a result"
                finally
                    for source in sources do
                        source.Dispose()
            })

    /// Runs f on every item with at most maxParallel effects running at once, on the thread
    /// pool, and returns the results in input order. The first typed error cancels the effects
    /// still running and becomes the result; items not started yet are skipped. A defect cancels
    /// the others and propagates. Cancelling the parent cancels every running effect.
    let forEachPar (maxParallel: int) (items: 'A list) (f: 'A -> Effect<'R, 'E, 'B>) : Effect<'R, 'E, 'B list> =
        Effect(fun r ct ->
            if maxParallel < 1 then
                Task.FromException<Result<'B list, 'E>>(
                    ArgumentOutOfRangeException(nameof maxParallel, maxParallel, "forEachPar needs maxParallel >= 1"))
            elif items.IsEmpty then
                Task.FromResult(Ok [])
            else
                task {
                    let inputs = List.toArray items
                    let results = Array.zeroCreate<'B> inputs.Length
                    use cts = LinkedSource.Create ct

                    let next = ref -1
                    let stopped = ref 0
                    // Written once, by the worker that flips stopped from 0 to 1.
                    let outcome: Choice<'E, exn> option ref = ref None

                    let stop (why: Choice<'E, exn>) =
                        if Interlocked.CompareExchange(&stopped.contents, 1, 0) = 0 then
                            outcome.Value <- Some why
                            cts.Cancel()

                    let worker () : Task<unit> =
                        task {
                            let mutable go = true

                            while go do
                                let i = Interlocked.Increment(&next.contents)

                                if i >= inputs.Length || Volatile.Read(&stopped.contents) = 1 || cts.IsCancellationRequested then
                                    go <- false
                                else
                                    try
                                        let (Effect g) = f inputs.[i]

                                        match! g r cts.Token with
                                        | Ok b -> results.[i] <- b
                                        | Error e ->
                                            stop (Choice1Of2 e)
                                            go <- false
                                    with
                                    | :? OperationCanceledException when cts.IsCancellationRequested -> go <- false
                                    | ex ->
                                        stop (Choice2Of2 ex)
                                        go <- false
                        }

                    let workers =
                        Array.init (min maxParallel inputs.Length) (fun _ ->
                            TaskHelper.runAsync worker CancellationToken.None)

                    let! _ = Task.WhenAll(workers)

                    match outcome.Value with
                    | Some(Choice2Of2 ex) ->
                        ExceptionDispatchInfo.Capture(ex).Throw()
                        return Unchecked.defaultof<_>
                    | Some(Choice1Of2 e) -> return Error e
                    | None ->
                        ct.ThrowIfCancellationRequested()
                        return Ok(List.ofArray results)
                })

    /// Runs the effects with at most maxParallel running at once; see forEachPar.
    let collectAllPar (maxParallel: int) (effects: Effect<'R, 'E, 'A> list) : Effect<'R, 'E, 'A list> =
        forEachPar maxParallel effects id

    /// Runs eff with a time limit, measured on the current clock (see Clock): Some result if it
    /// finishes in time, None if not (eff is then cancelled and awaited). An invalid duration
    /// fails before eff starts.
    let timeout (duration: TimeSpan) (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A option> =
        let (Effect f) = eff

        Effect(fun r ct ->
            task {
                use timerCts = new CancellationTokenSource()
                // Created before the work starts, so an invalid duration throws with nothing running.
                let delay = Clock.current().Sleep(duration, timerCts.Token)

                use cts = LinkedSource.Create ct
                let work = TaskHelper.runAsync (fun () -> f r cts.Token) CancellationToken.None

                let! completed = Task.WhenAny(work :> Task, delay)

                if obj.ReferenceEquals(completed, work) then
                    timerCts.Cancel()
                    let! result = work

                    match result with
                    | Ok a -> return Ok(Some a)
                    | Error e -> return Error e
                else
                    cts.Cancel()

                    try
                        let! _ = work
                        ()
                    with
                    | :? OperationCanceledException -> ()

                    // The timer can win because the parent was cancelled: that is cancellation,
                    // not a timeout. A timer that failed (a custom clock) is not a timeout either.
                    ct.ThrowIfCancellationRequested()

                    if delay.IsFaulted || delay.IsCanceled then
                        do! delay

                    return (Ok None: Result<'A option, 'E>)
            })

    /// Runs parent while the children run in the background. When parent finishes, the children
    /// are cancelled and all awaited, so none outlives supervised. The result is parent's, except
    /// that a child that died with a defect (an exception other than its cancellation) makes
    /// supervised throw it, unless parent threw too: parent's own exception wins. A child's
    /// OperationCanceledException counts as a defect when nobody had cancelled it. The children's
    /// own results and typed errors are discarded.
    let supervised
        (children: Effect<'R, 'E, 'A> list)
        (parent: Effect<'R, 'E, 'B>)
        : Effect<'R, 'E, 'B> =
        Effect(fun r ct ->
            task {
                use cts = LinkedSource.Create ct

                let childTasks =
                    children
                    |> List.map (fun (Effect f) -> TaskHelper.runAsync (fun () -> f r cts.Token) CancellationToken.None :> Task)

                let (Effect parentF) = parent

                let! outcome =
                    task {
                        try
                            let! result = parentF r ct
                            return Choice1Of2 result
                        with ex ->
                            return Choice2Of2 ex
                    }

                // A child that ended with OperationCanceledException before anyone cancelled it
                // (neither us nor the parent's token) died on its own: that is a defect.
                let endedBeforeCancel = childTasks |> List.map (fun t -> t.IsCompleted)
                cts.Cancel()

                try
                    do! Task.WhenAll(childTasks)
                with _ ->
                    ()

                let exceptionsOf (t: Task) : exn list =
                    if t.IsFaulted then
                        List.ofSeq t.Exception.InnerExceptions
                    elif t.IsCanceled then
                        try
                            t.GetAwaiter().GetResult()
                            []
                        with ex ->
                            [ ex ]
                    else
                        []

                let childDefect =
                    List.zip childTasks endedBeforeCancel
                    |> List.tryPick (fun (t, early) ->
                        exceptionsOf t
                        |> List.tryFind (fun e ->
                            not (e :? OperationCanceledException) || (early && not ct.IsCancellationRequested)))

                match outcome, childDefect with
                | Choice2Of2 ex, _
                | Choice1Of2 _, Some ex ->
                    ExceptionDispatchInfo.Capture(ex).Throw()
                    return Unchecked.defaultof<_>
                | Choice1Of2 result, None -> return result
            })
