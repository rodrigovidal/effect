namespace EffectFs

open System
open System.Threading

type Ref<'A> private (initial: 'A) =
    let mutable value = initial
    let lock = new SemaphoreSlim(1, 1)

    static member internal Create(v) = Ref(v)

    member internal _.Lock = lock
    member internal _.GetValue() = value
    member internal _.SetValue(v) = value <- v

    interface IDisposable with
        member _.Dispose() = lock.Dispose()

module Ref =

    let make (initial: 'A) : Effect<'R, 'E, Ref<'A>> =
        Effect(fun _ _ ->
            task {
                return (Ok(Ref<'A>.Create(initial)): Result<Ref<'A>, 'E>)
            })

    let get (ref: Ref<'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ ->
            task {
                do! ref.Lock.WaitAsync()
                try
                    return (Ok(ref.GetValue()): Result<'A, 'E>)
                finally
                    ref.Lock.Release() |> ignore
            })

    let set (value: 'A) (ref: Ref<'A>) : Effect<'R, 'E, unit> =
        Effect(fun _ _ ->
            task {
                do! ref.Lock.WaitAsync()
                try
                    ref.SetValue(value)
                    return (Ok(): Result<unit, 'E>)
                finally
                    ref.Lock.Release() |> ignore
            })

    let update (f: 'A -> 'A) (ref: Ref<'A>) : Effect<'R, 'E, unit> =
        Effect(fun _ _ ->
            task {
                do! ref.Lock.WaitAsync()
                try
                    ref.SetValue(f (ref.GetValue()))
                    return (Ok(): Result<unit, 'E>)
                finally
                    ref.Lock.Release() |> ignore
            })

    let modify (f: 'A -> 'A * 'B) (ref: Ref<'A>) : Effect<'R, 'E, 'B> =
        Effect(fun _ _ ->
            task {
                do! ref.Lock.WaitAsync()
                try
                    let (newValue, result) = f (ref.GetValue())
                    ref.SetValue(newValue)
                    return (Ok result: Result<'B, 'E>)
                finally
                    ref.Lock.Release() |> ignore
            })

    let getAndSet (value: 'A) (ref: Ref<'A>) : Effect<'R, 'E, 'A> =
        ref |> modify (fun old -> (value, old))

    let updateAndGet (f: 'A -> 'A) (ref: Ref<'A>) : Effect<'R, 'E, 'A> =
        ref |> modify (fun old ->
            let newVal = f old
            (newVal, newVal))
