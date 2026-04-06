namespace EffectFs

open System.Threading
open System.Threading.Tasks

type Effect<'R, 'E, 'A> = Effect of ('R -> CancellationToken -> Task<Result<'A, 'E>>)

module Effect =

    let succeed (a: 'A) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ -> Task.FromResult(Ok a))

    let fail (e: 'E) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ -> Task.FromResult(Error e))

    let fromTask (t: Task<'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ ->
            task {
                let! a = t
                return (Ok a: Result<'A, 'E>)
            })

    let fromTaskResult (t: Task<Result<'A, 'E>>) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ -> t)

    let fromTaskFn (f: unit -> Task<'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ ->
            task {
                let! a = f ()
                return (Ok a: Result<'A, 'E>)
            })

    let fromTaskResultFn (f: unit -> Task<Result<'A, 'E>>) : Effect<'R, 'E, 'A> =
        Effect(fun _ _ -> f ())

    let env<'R, 'E> : Effect<'R, 'E, 'R> =
        Effect(fun r _ -> Task.FromResult(Ok r: Result<'R, 'E>))

    let cancellationToken<'R, 'E> : Effect<'R, 'E, CancellationToken> =
        Effect(fun _ ct -> Task.FromResult(Ok ct: Result<CancellationToken, 'E>))

    let isCancelled<'R, 'E> : Effect<'R, 'E, bool> =
        Effect(fun _ ct -> Task.FromResult(Ok ct.IsCancellationRequested: Result<bool, 'E>))

    let run (env: 'R) (Effect f) : Task<Result<'A, 'E>> =
        f env CancellationToken.None

    let runWithCancellation (env: 'R) (ct: CancellationToken) (Effect f) : Task<Result<'A, 'E>> =
        f env ct

    let map (f: 'A -> 'B) (Effect g) : Effect<'R, 'E, 'B> =
        Effect(fun r ct ->
            task {
                match! g r ct with
                | Ok a -> return Ok(f a)
                | Error e -> return Error e
            })

    let mapError (f: 'E1 -> 'E2) (Effect g) : Effect<'R, 'E2, 'A> =
        Effect(fun r ct ->
            task {
                match! g r ct with
                | Ok a -> return Ok a
                | Error e -> return Error(f e)
            })

    let flatMap (f: 'A -> Effect<'R, 'E, 'B>) (Effect g) : Effect<'R, 'E, 'B> =
        Effect(fun r ct ->
            task {
                match! g r ct with
                | Ok a ->
                    let (Effect h) = f a
                    return! h r ct
                | Error e -> return Error e
            })

    let catchAll (handler: 'E1 -> Effect<'R, 'E2, 'A>) (Effect g) : Effect<'R, 'E2, 'A> =
        Effect(fun r ct ->
            task {
                match! g r ct with
                | Ok a -> return Ok a
                | Error e ->
                    let (Effect h) = handler e
                    return! h r ct
            })

    let zip (Effect f) (Effect g) : Effect<'R, 'E, 'A * 'B> =
        Effect(fun r ct ->
            task {
                match! f r ct with
                | Ok a ->
                    match! g r ct with
                    | Ok b -> return Ok(a, b)
                    | Error e -> return Error e
                | Error e -> return Error e
            })

    let provide (env: 'R) (Effect f) : Effect<unit, 'E, 'A> =
        Effect(fun () ct -> f env ct)

    let orElse (fallback: Effect<'R, 'E2, 'A>) (Effect f) : Effect<'R, 'E2, 'A> =
        Effect(fun r ct ->
            task {
                match! f r ct with
                | Ok a -> return Ok a
                | Error _ ->
                    let (Effect g) = fallback
                    return! g r ct
            })

    let tap (f: 'A -> unit) (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        eff
        |> map (fun a ->
            f a
            a)

    let tapError (f: 'E -> unit) (Effect g) : Effect<'R, 'E, 'A> =
        Effect(fun r ct ->
            task {
                match! g r ct with
                | Ok a -> return Ok a
                | Error e ->
                    f e
                    return Error e
            })

    let ignore (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, unit> =
        eff |> map (fun _ -> ())

    let forEach (items: 'A list) (f: 'A -> Effect<'R, 'E, 'B>) : Effect<'R, 'E, 'B list> =
        Effect(fun r ct ->
            task {
                let results = System.Collections.Generic.List<'B>()

                let mutable error = None
                let mutable i = 0

                while error.IsNone && i < items.Length do
                    let (Effect g) = f items.[i]

                    match! g r ct with
                    | Ok b -> results.Add(b)
                    | Error e -> error <- Some e

                    i <- i + 1

                match error with
                | Some e -> return Error e
                | None -> return Ok(results |> Seq.toList)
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
