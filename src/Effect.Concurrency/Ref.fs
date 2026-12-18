namespace Eff

open System
open System.Threading
open System.Threading.Tasks

/// Completed tasks cached per error type, so operations that succeed with unit don't allocate.
type internal CompletedTasks<'E> private () =
    static let unitTask: Task<Result<unit, 'E>> = Task.FromResult(Ok())
    static let trueTask: Task<Result<bool, 'E>> = Task.FromResult(Ok true)
    static let falseTask: Task<Result<bool, 'E>> = Task.FromResult(Ok false)
    static member Unit = unitTask
    static member Bool(b: bool) = if b then trueTask else falseTask

/// A mutable reference whose updates are atomic. The update functions must be pure and
/// synchronous: they run while holding a lock.
type Ref<'A> private (initial: 'A) =
    let mutable value = initial
    let gate = obj ()

    static member internal Create(v) = new Ref<'A>(v)

    member internal _.Gate = gate
    member internal _.GetValue() = value
    member internal _.SetValue(v) = value <- v

    /// Kept for compatibility: a Ref no longer holds resources that need disposing.
    interface IDisposable with
        member _.Dispose() = ()

module Ref =

    let private reentered () =
        InvalidOperationException(
            "A Ref was accessed from inside an update or modify function of the same Ref. "
            + "Update functions must be pure and must not touch the Ref they update.")

    /// Runs body under the Ref's lock. A re-entrant access from inside body (same thread, same
    /// Ref) fails instead of interleaving with the outer update, and exceptions from body become a
    /// faulted Task rather than a synchronous throw.
    let inline private withLock (ref: Ref<'A>) ([<InlineIfLambda>] body: unit -> 'T) : Task<Result<'T, 'E>> =
        if Monitor.IsEntered ref.Gate then
            Task.FromException<Result<'T, 'E>>(reentered ())
        else
            try
                Task.FromResult(Ok(lock ref.Gate body))
            with ex ->
                Task.FromException<Result<'T, 'E>>(ex)

    /// Same as withLock for operations returning unit, without allocating on success.
    let inline private withLockUnit (ref: Ref<'A>) ([<InlineIfLambda>] body: unit -> unit) : Task<Result<unit, 'E>> =
        if Monitor.IsEntered ref.Gate then
            Task.FromException<Result<unit, 'E>>(reentered ())
        else
            try
                lock ref.Gate body
                CompletedTasks<'E>.Unit
            with ex ->
                Task.FromException<Result<unit, 'E>>(ex)

    let make (initial: 'A) : Effect<'R, 'E, Ref<'A>> =
        Effect(fun _ _ -> Task.FromResult(Ok(Ref<'A>.Create(initial))))

    let get (ref: Ref<'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ -> withLock ref (fun () -> ref.GetValue()))

    let set (value: 'A) (ref: Ref<'A>) : Effect<'R, 'E, unit> =
        Effect(fun _ _ -> withLockUnit ref (fun () -> ref.SetValue(value)))

    /// Applies f atomically. f must be pure and must not access this Ref: it runs under a lock.
    let update (f: 'A -> 'A) (ref: Ref<'A>) : Effect<'R, 'E, unit> =
        Effect(fun _ _ -> withLockUnit ref (fun () -> ref.SetValue(f (ref.GetValue()))))

    /// Applies f atomically and returns its second result. f must be pure and must not access
    /// this Ref: it runs under a lock.
    let modify (f: 'A -> 'A * 'B) (ref: Ref<'A>) : Effect<'R, 'E, 'B> =
        Effect(fun _ _ ->
            withLock ref (fun () ->
                let (newValue, result) = f (ref.GetValue())
                ref.SetValue(newValue)
                result))

    let getAndSet (value: 'A) (ref: Ref<'A>) : Effect<'R, 'E, 'A> =
        ref |> modify (fun old -> (value, old))

    let updateAndGet (f: 'A -> 'A) (ref: Ref<'A>) : Effect<'R, 'E, 'A> =
        ref |> modify (fun old ->
            let newVal = f old
            (newVal, newVal))
