namespace EffectFs

open System
open System.Collections.Generic
open System.Threading
open System.Threading.Tasks

type TestClock() =
    let mutable currentTime = DateTimeOffset(2000, 1, 1, 0, 0, 0, TimeSpan.Zero)
    let lockObj = obj ()
    let sleepers = SortedDictionary<DateTimeOffset, ResizeArray<TaskCompletionSource<unit>>>()

    let addSleeper (wakeTime: DateTimeOffset) (tcs: TaskCompletionSource<unit>) =
        match sleepers.TryGetValue(wakeTime) with
        | true, list -> list.Add(tcs)
        | false, _ ->
            let list = ResizeArray<TaskCompletionSource<unit>>()
            list.Add(tcs)
            sleepers.[wakeTime] <- list

    let wakeSleepers () =
        let keysToWake =
            sleepers.Keys
            |> Seq.takeWhile (fun k -> k <= currentTime)
            |> Seq.toList

        for key in keysToWake do
            match sleepers.TryGetValue(key) with
            | true, list ->
                for tcs in list do
                    tcs.TrySetResult(()) |> ignore
                sleepers.Remove(key) |> ignore
            | false, _ -> ()

    let countSleepers () =
        let mutable count = 0
        for kvp in sleepers do
            count <- count + kvp.Value.Count
        count

    member _.Now =
        lock lockObj (fun () -> currentTime)

    member _.Sleep(ms: int) : Effect<'R, 'E, unit> =
        Effect(fun _ ct ->
            task {
                let tcs = TaskCompletionSource<unit>()

                lock lockObj (fun () ->
                    let wake = currentTime.AddMilliseconds(float ms)
                    addSleeper wake tcs)

                use _ = ct.Register(fun () -> tcs.TrySetCanceled() |> ignore)

                do! tcs.Task
                return (Ok(): Result<unit, 'E>)
            })

    member _.SleepTimeSpan(duration: TimeSpan) : Effect<'R, 'E, unit> =
        Effect(fun _ ct ->
            task {
                let tcs = TaskCompletionSource<unit>()

                lock lockObj (fun () ->
                    let wake = currentTime.Add(duration)
                    addSleeper wake tcs)

                use _ = ct.Register(fun () -> tcs.TrySetCanceled() |> ignore)

                do! tcs.Task
                return (Ok(): Result<unit, 'E>)
            })

    member _.Advance(duration: TimeSpan) =
        lock lockObj (fun () ->
            currentTime <- currentTime.Add(duration)
            wakeSleepers ())

    member _.AdvanceByMillis(ms: int) =
        lock lockObj (fun () ->
            currentTime <- currentTime.AddMilliseconds(float ms)
            wakeSleepers ())

    member _.Set(time: DateTimeOffset) =
        lock lockObj (fun () ->
            currentTime <- time
            wakeSleepers ())

    member _.PendingSleepCount =
        lock lockObj (fun () -> countSleepers ())

    member this.WaitForSleepers(count: int, ?timeout: int) : Task<bool> =
        let timeoutMs = defaultArg timeout 1000

        task {
            let sw = Diagnostics.Stopwatch.StartNew()

            while this.PendingSleepCount < count
                  && sw.ElapsedMilliseconds < int64 timeoutMs do
                do! Task.Delay(1)

            return this.PendingSleepCount >= count
        }
