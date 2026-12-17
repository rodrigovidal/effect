namespace Eff

open System
open System.Threading
open System.Threading.Tasks

type FiberStatus<'E, 'A> =
    | Running
    | Completed of 'A
    | Failed of 'E
    | Interrupted

type Fiber<'E, 'A> =
    { Task: Task<Result<'A, 'E>>
      CancellationSource: CancellationTokenSource }
    interface System.IDisposable with
        member this.Dispose() = this.CancellationSource.Dispose()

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
        if fiber.CancellationSource.IsCancellationRequested then
            Interrupted
        elif not fiber.Task.IsCompleted then
            Running
        elif fiber.Task.IsFaulted then
            Interrupted
        else
            match fiber.Task.Result with
            | Ok a -> Completed a
            | Error e -> Failed e

    /// Waits for the fiber and returns its result. A typed failure of the fiber becomes this
    /// effect's typed error. If the fiber was interrupted, join propagates the cancellation as an
    /// OperationCanceledException, as cancellation does everywhere else in the library; use
    /// Fiber.await to get interruption as a value (None) instead.
    let join (fiber: Fiber<'E, 'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ ->
            task {
                try
                    return! fiber.Task
                with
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

    let interrupt (fiber: Fiber<'E, 'A>) : Effect<'R, 'E2, unit> =
        Effect(fun _ _ ->
            task {
                fiber.CancellationSource.Cancel()

                try
                    let! _ = fiber.Task
                    ()
                with
                | :? OperationCanceledException -> ()
                | :? AggregateException -> ()

                return (Ok(): Result<unit, 'E2>)
            })

    /// Waits for the fiber without throwing on interruption: Some value when it completed,
    /// None when it was interrupted, and the fiber's typed error when it failed.
    let await (fiber: Fiber<'E, 'A>) : Effect<'R, 'E, 'A option> =
        Effect(fun _ _ ->
            task {
                try
                    let! result = fiber.Task

                    match result with
                    | Ok a -> return Ok(Some a)
                    | Error e -> return Error e
                with
                | :? OperationCanceledException ->
                    return Ok None
                | :? AggregateException as ae
                    when ae.InnerExceptions |> Seq.forall (fun e -> e :? OperationCanceledException) ->
                    return Ok None
            })

module EffectConcurrency =

    let fork (env: 'R) (eff: Effect<'R, 'E, 'A>) : Effect<'R2, 'E2, Fiber<'E, 'A>> =
        let (Effect f) = eff

        Effect(fun _ _ ->
            task {
                let cts = new CancellationTokenSource()
                let fiberTask = TaskHelper.runAsync (fun () -> f env cts.Token) cts.Token

                return
                    (Ok
                        { Task = fiberTask
                          CancellationSource = cts }
                     : Result<Fiber<'E, 'A>, 'E2>)
            })

    let forkEffect (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E2, Fiber<'E, 'A>> =
        Effect(fun r _ ->
            task {
                let (Effect f) = eff
                let cts = new CancellationTokenSource()
                let fiberTask = TaskHelper.runAsync (fun () -> f r cts.Token) cts.Token

                return
                    (Ok
                        { Task = fiberTask
                          CancellationSource = cts }
                     : Result<Fiber<'E, 'A>, 'E2>)
            })

    let zipPar (eff1: Effect<'R, 'E, 'A>) (eff2: Effect<'R, 'E, 'B>) : Effect<'R, 'E, 'A * 'B> =
        let (Effect f1) = eff1
        let (Effect f2) = eff2

        Effect(fun r ct ->
            task {
                use cts = CancellationTokenSource.CreateLinkedTokenSource(ct)
                let linkedCt = cts.Token

                let task1 = f1 r linkedCt
                let task2 = f2 r linkedCt

                let! result1 = task1

                match result1 with
                | Error e ->
                    cts.Cancel()
                    try let! _ = task2 in () with _ -> ()
                    return Error e
                | Ok a ->
                    let! result2 = task2
                    match result2 with
                    | Ok b -> return Ok(a, b)
                    | Error e -> return Error e
            })

    let raceAll (effects: Effect<'R, 'E, 'A> list) : Effect<'R, 'E, 'A> =
        Effect(fun r ct ->
            task {
                let ctsList =
                    effects |> List.map (fun _ -> CancellationTokenSource.CreateLinkedTokenSource(ct))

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

    let timeout (duration: TimeSpan) (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A option> =
        let (Effect f) = eff

        Effect(fun r ct ->
            task {
                use cts = CancellationTokenSource.CreateLinkedTokenSource(ct)
                let work = TaskHelper.runAsync (fun () -> f r cts.Token) cts.Token
                let delay = Task.Delay(duration)

                let! completed = Task.WhenAny(work :> Task, delay)

                if completed = (work :> Task) then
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
                    | :? AggregateException -> ()

                    return (Ok None: Result<'A option, 'E>)
            })

    let supervised
        (children: Effect<'R, 'E, 'A> list)
        (parent: Effect<'R, 'E, 'B>)
        : Effect<'R, 'E, 'B> =
        Effect(fun r ct ->
            task {
                let childCtsList =
                    children |> List.map (fun _ -> CancellationTokenSource.CreateLinkedTokenSource(ct))

                try
                    let childTasks =
                        children
                        |> List.mapi (fun i (Effect f) ->
                            TaskHelper.runAsync (fun () -> f r childCtsList.[i].Token) childCtsList.[i].Token)

                    let (Effect parentF) = parent

                    let cancelAndWait () =
                        task {
                            for cts in childCtsList do
                                cts.Cancel()

                            for t in childTasks do
                                try let! _ = t in ()
                                with
                                | :? OperationCanceledException -> ()
                                | :? AggregateException -> ()
                        }

                    try
                        let! result = parentF r ct
                        do! cancelAndWait ()
                        return result
                    with ex ->
                        do! cancelAndWait ()
                        return raise ex
                finally
                    for cts in childCtsList do
                        cts.Dispose()
            })
