namespace Eff

open System
open System.Runtime.ExceptionServices
open System.Threading.Tasks

/// For `return ()`, which is also what a trailing `do!` turns into: the cached unit effect, so it
/// allocates nothing. A static check rather than a Return overload, which would break type
/// inference of `return x` when the type of x isn't known yet.
type internal ReturnCache<'R, 'E, 'A> private () =
    static let isUnit = typeof<'A> = typeof<unit>
    static let unitEffect: Effect<'R, 'E, 'A> =
        if isUnit then unbox<Effect<'R, 'E, 'A>> (box Cached<'R, 'E>.Unit) else Unchecked.defaultof<_>

    static member IsUnit = isUnit
    static member Unit = unitEffect

type EffectBuilder() =

    member _.Return(a: 'A) : Effect<'R, 'E, 'A> =
        if ReturnCache<'R, 'E, 'A>.IsUnit then ReturnCache<'R, 'E, 'A>.Unit else Effect.succeed a

    member _.ReturnFrom(eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> = eff

    member _.Bind(Effect f: Effect<'R, 'E, 'A>, k: 'A -> Effect<'R, 'E, 'B>) : Effect<'R, 'E, 'B> =
        Effect(fun r ct ->
            Runtime.bindTask
                (Runtime.invoke f r ct)
                (fun a ->
                    let (Effect g) = k a
                    Runtime.invoke g r ct)
                Runtime.error)

    member _.Zero() : Effect<'R, 'E, unit> = Cached<'R, 'E>.Unit

    member _.Delay(f: unit -> Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        // The body is built on every run, so a recursive effect { } unfolds one step at a time.
        Effect(fun r ct -> Runtime.invokeDelayed f r ct)

    member _.Combine(Effect f: Effect<'R, 'E, unit>, Effect g: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        Effect(fun r ct -> Runtime.bindTask (Runtime.invoke f r ct) (fun () -> Runtime.invoke g r ct) Runtime.error)

    member this.TryWith(Effect f: Effect<'R, 'E, 'A>, handler: exn -> Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        Effect(fun r ct ->
            task {
                try
                    return! f r ct
                with ex ->
                    // Cancellation of the effect is not an error to handle: it propagates.
                    // Use try/finally for cleanup on cancellation.
                    if ex :? OperationCanceledException && ct.IsCancellationRequested then
                        ExceptionDispatchInfo.Capture(ex).Throw()

                    let (Effect g) = handler ex
                    return! g r ct
            })

    member this.TryFinally(Effect f: Effect<'R, 'E, 'A>, compensation: unit -> unit) : Effect<'R, 'E, 'A> =
        Effect(fun r ct ->
            task {
                try
                    return! f r ct
                finally
                    compensation ()
            })

    member this.Using(resource: 'T when 'T :> System.IDisposable, body: 'T -> Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        // The body is built inside the effect, so a throw while building it still disposes.
        let usage = Effect(fun r ct -> let (Effect g) = body resource in g r ct)

        this.TryFinally(usage, fun () ->
            if not (isNull (box resource)) then
                resource.Dispose())

    member this.For(sequence: 'T seq, body: 'T -> Effect<'R, 'E, unit>) : Effect<'R, 'E, unit> =
        Effect(fun r ct ->
            task {
                let mutable error = None

                use enumerator = sequence.GetEnumerator()
                let mutable count = 0

                while error.IsNone && (ct.ThrowIfCancellationRequested(); enumerator.MoveNext()) do
                    count <- count + 1

                    if count % Runtime.YieldEvery = 0 then
                        do! Task.Yield()

                    let (Effect f) = body enumerator.Current

                    match! Runtime.invoke f r ct with
                    | Ok () -> ()
                    | Error e -> error <- Some e

                match error with
                | Some e -> return Error e
                | None -> return (Ok(): Result<unit, 'E>)
            })

    member this.While(guard: unit -> bool, body: Effect<'R, 'E, unit>) : Effect<'R, 'E, unit> =
        Effect(fun r ct ->
            task {
                let mutable error = None

                let mutable count = 0

                while error.IsNone && (ct.ThrowIfCancellationRequested(); guard ()) do
                    count <- count + 1

                    if count % Runtime.YieldEvery = 0 then
                        do! Task.Yield()

                    let (Effect f) = body

                    match! Runtime.invoke f r ct with
                    | Ok () -> ()
                    | Error e -> error <- Some e

                match error with
                | Some e -> return Error e
                | None -> return (Ok(): Result<unit, 'E>)
            })

[<AutoOpen>]
module EffectBuilderModule =
    let effect = EffectBuilder()
