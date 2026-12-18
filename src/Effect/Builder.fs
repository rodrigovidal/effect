namespace Eff

open System.Threading.Tasks

type EffectBuilder() =

    member _.Return(a: 'A) : Effect<'R, 'E, 'A> = Effect.succeed a

    /// `return ()`, which is also what a trailing `do!` turns into: no allocation.
    member _.Return(() : unit) : Effect<'R, 'E, unit> = Cached<'R, 'E>.Unit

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

                while error.IsNone && enumerator.MoveNext() do
                    ct.ThrowIfCancellationRequested()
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

                while error.IsNone && guard () do
                    ct.ThrowIfCancellationRequested()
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
