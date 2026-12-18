namespace Eff

open System
open System.Threading.Tasks

type DeferredState<'E, 'A> =
    | Pending
    | Resolved of Result<'A, 'E>

type Deferred<'E, 'A> private (source: TaskCompletionSource<Result<'A, 'E>>) =

    static member internal Create() =
        // Waiters resume on the thread pool, not inline on the thread that completes the
        // Deferred: succeed/fail return right away instead of running the waiters' code.
        Deferred(TaskCompletionSource<Result<'A, 'E>>(TaskCreationOptions.RunContinuationsAsynchronously))

    member internal _.Source = source

module Deferred =

    let make<'R, 'E, 'A> () : Effect<'R, 'E, Deferred<'E, 'A>> =
        Effect(fun _ _ ->
            task {
                return (Ok(Deferred<'E, 'A>.Create()): Result<Deferred<'E, 'A>, 'E>)
            })

    let succeed (value: 'A) (deferred: Deferred<'E, 'A>) : Effect<'R, 'E2, bool> =
        Effect(fun _ _ ->
            task {
                let completed = deferred.Source.TrySetResult(Ok value)
                return (Ok completed: Result<bool, 'E2>)
            })

    let fail (error: 'E) (deferred: Deferred<'E, 'A>) : Effect<'R, 'E2, bool> =
        Effect(fun _ _ ->
            task {
                let completed = deferred.Source.TrySetResult(Error error)
                return (Ok completed: Result<bool, 'E2>)
            })

    let await (deferred: Deferred<'E, 'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ ct ->
            task {
                let! result = deferred.Source.Task.WaitAsync(ct)
                return result
            })

    let poll (deferred: Deferred<'E, 'A>) : Effect<'R, 'E, 'A option> =
        Effect(fun _ _ ->
            task {
                if deferred.Source.Task.IsCompleted then
                    match deferred.Source.Task.Result with
                    | Ok a -> return Ok(Some a)
                    | Error e -> return Error e
                else
                    return (Ok None: Result<'A option, 'E>)
            })

    let state (deferred: Deferred<'E, 'A>) : Effect<'R, 'E2, DeferredState<'E, 'A>> =
        Effect(fun _ _ ->
            task {
                if deferred.Source.Task.IsCompleted then
                    return (Ok(Resolved deferred.Source.Task.Result): Result<DeferredState<'E, 'A>, 'E2>)
                else
                    return (Ok Pending: Result<DeferredState<'E, 'A>, 'E2>)
            })
