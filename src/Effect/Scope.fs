namespace Eff

open System
open System.Threading
open System.Threading.Tasks

/// Adds resources and finalizers to a Scope (see Effect.scoped).
module Scope =

    /// Registers fin, run with the environment of this effect, or runs it right away and throws
    /// ObjectDisposedException when the scope is already closed (a scope used after its effect).
    let private register (scope: Scope<'R, 'E>) (r: 'R) (Effect fin: Effect<'R, 'E, unit>) : Task<Result<unit, 'E>> =
        let finalizer () = Runtime.invoke fin r CancellationToken.None

        if scope.TryAdd finalizer then
            Task.FromResult(Ok())
        else
            task {
                let! _ = finalizer ()
                return raise (ObjectDisposedException("Scope", "The scope is already closed."))
            }

    /// Adds a finalizer that runs when the scope closes.
    let addFinalizer (finalizer: Effect<'R, 'E, unit>) (scope: Scope<'R, 'E>) : Effect<'R, 'E, unit> =
        Effect(fun r _ -> register scope r finalizer)

    /// Acquires a resource and adds its release to the scope. If acquire fails, nothing is added.
    /// Once acquire has succeeded, the release is registered before anything else can run, so the
    /// resource can't leak.
    let acquireRelease
        (acquire: Effect<'R, 'E, 'A>)
        (release: 'A -> Effect<'R, 'E, unit>)
        (scope: Scope<'R, 'E>)
        : Effect<'R, 'E, 'A> =
        let (Effect acq) = acquire

        Effect(fun r ct ->
            task {
                match! Runtime.invoke acq r ct with
                | Error e -> return Error e
                | Ok resource ->
                    let releasing = Effect(fun r ct -> let (Effect rel) = release resource in rel r ct)

                    match! register scope r releasing with
                    | Ok() -> return Ok resource
                    | Error e -> return Error e
            })

    /// Acquires a disposable resource and disposes of it when the scope closes (DisposeAsync for
    /// an IAsyncDisposable). Like use, a null resource is not disposed.
    let acquireDisposable (acquire: Effect<'R, 'E, 'A>) (scope: Scope<'R, 'E>) : Effect<'R, 'E, 'A> when 'A :> IDisposable =
        acquireRelease
            acquire
            (fun resource ->
                Effect(fun _ _ ->
                    match box resource with
                    | null -> Task.FromResult(Ok())
                    | :? IAsyncDisposable as d ->
                        task {
                            do! d.DisposeAsync()
                            return (Ok(): Result<unit, 'E>)
                        }
                    | _ ->
                        resource.Dispose()
                        Task.FromResult(Ok())))
            scope
