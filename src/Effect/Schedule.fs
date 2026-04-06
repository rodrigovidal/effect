namespace EffectFs

open System
open System.Threading.Tasks

type ScheduleDecision =
    | Continue of delay: TimeSpan
    | Done

type Schedule<'A> =
    { Step: 'A -> int -> ScheduleDecision }

module Schedule =

    let once<'A> : Schedule<'A> =
        { Step = fun _ n -> if n < 1 then Continue TimeSpan.Zero else Done }

    let recurs<'A> (times: int) : Schedule<'A> =
        { Step = fun _ n -> if n < times then Continue TimeSpan.Zero else Done }

    let spaced<'A> (delay: TimeSpan) : Schedule<'A> =
        { Step = fun _ _ -> Continue delay }

    let spacedN<'A> (delay: TimeSpan) (times: int) : Schedule<'A> =
        { Step = fun _ n -> if n < times then Continue delay else Done }

    let exponential<'A> (baseDelay: TimeSpan) : Schedule<'A> =
        { Step = fun _ n ->
            let ms = baseDelay.TotalMilliseconds * Math.Pow(2.0, float n)
            Continue(TimeSpan.FromMilliseconds ms) }

    let exponentialN<'A> (baseDelay: TimeSpan) (times: int) : Schedule<'A> =
        { Step = fun _ n ->
            if n < times then
                let ms = baseDelay.TotalMilliseconds * Math.Pow(2.0, float n)
                Continue(TimeSpan.FromMilliseconds ms)
            else
                Done }

    let maxRetries<'A> (max: int) (schedule: Schedule<'A>) : Schedule<'A> =
        { Step = fun a n ->
            if n >= max then Done
            else schedule.Step a n }

    let map (f: TimeSpan -> TimeSpan) (schedule: Schedule<'A>) : Schedule<'A> =
        { Step = fun a n ->
            match schedule.Step a n with
            | Continue delay -> Continue(f delay)
            | Done -> Done }

    let jitter (maxMs: float) (schedule: Schedule<'A>) : Schedule<'A> =
        schedule |> map (fun delay ->
            let jitterMs = Random.Shared.NextDouble() * maxMs
            delay + TimeSpan.FromMilliseconds jitterMs)

module EffectSchedule =

    let retry (schedule: Schedule<'E>) (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        let (Effect f) = eff
        Effect(fun r ct ->
            task {
                let mutable attempt = 0
                let mutable result = Unchecked.defaultof<Result<'A, 'E>>
                let mutable keepGoing = true

                while keepGoing do
                    let! res = f r ct
                    result <- res

                    match res with
                    | Ok _ -> keepGoing <- false
                    | Error e ->
                        match schedule.Step e attempt with
                        | Continue delay ->
                            if delay > TimeSpan.Zero then
                                do! Task.Delay(delay, ct)
                            attempt <- attempt + 1
                        | Done -> keepGoing <- false

                return result
            })

    let repeat (schedule: Schedule<'A>) (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        let (Effect f) = eff
        Effect(fun r ct ->
            task {
                let mutable attempt = 0
                let mutable result = Unchecked.defaultof<Result<'A, 'E>>
                let mutable keepGoing = true

                let! initial = f r ct
                result <- initial

                match initial with
                | Error _ -> keepGoing <- false
                | Ok a ->
                    match schedule.Step a attempt with
                    | Continue delay ->
                        if delay > TimeSpan.Zero then
                            do! Task.Delay(delay, ct)
                        attempt <- attempt + 1
                    | Done -> keepGoing <- false

                while keepGoing do
                    let! res = f r ct
                    result <- res

                    match res with
                    | Error _ -> keepGoing <- false
                    | Ok a ->
                        match schedule.Step a attempt with
                        | Continue delay ->
                            if delay > TimeSpan.Zero then
                                do! Task.Delay(delay, ct)
                            attempt <- attempt + 1
                        | Done -> keepGoing <- false

                return result
            })
