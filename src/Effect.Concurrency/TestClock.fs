namespace Eff

open System
open System.Collections.Generic
open System.Threading
open System.Threading.Tasks

/// A virtual clock for tests. Sleepers wait until the clock is moved past their wake time with
/// Advance, AdvanceByMillis or Set. Sleepers are woken synchronously: when Advance returns,
/// they have already resumed up to their next await.
///
/// Run code under it with Clock.withClock, and Effect.sleep, schedules, timeouts and
/// Stream.throttle all wait on it:
///
///     let clock = TestClock()
///     let fiber = program |> Clock.withClock clock |> ...fork...
///     clock.Advance(TimeSpan.FromMinutes 5.0)
type TestClock() =
    let mutable currentTime = DateTimeOffset(2000, 1, 1, 0, 0, 0, TimeSpan.Zero)
    let lockObj = obj ()
    let sleepers = SortedDictionary<DateTimeOffset, ResizeArray<TaskCompletionSource<unit>>>()

    let addSleeper (wakeTime: DateTimeOffset) (tcs: TaskCompletionSource<unit>) =
        match sleepers.TryGetValue(wakeTime) with
        | true, list -> list.Add(tcs)
        | false, _ -> sleepers.[wakeTime] <- ResizeArray [ tcs ]

    let removeSleeper (wakeTime: DateTimeOffset) (tcs: TaskCompletionSource<unit>) =
        match sleepers.TryGetValue(wakeTime) with
        | true, list ->
            list.Remove(tcs) |> ignore
            if list.Count = 0 then sleepers.Remove(wakeTime) |> ignore
        | false, _ -> ()

    /// Removes the sleepers that are due, under the lock. They are woken after the lock is
    /// released, so a woken sleeper can sleep again without touching a collection in use.
    let takeDueSleepers () : TaskCompletionSource<unit> list =
        let due = sleepers.Keys |> Seq.takeWhile (fun k -> k <= currentTime) |> List.ofSeq

        [ for key in due do
              yield! sleepers.[key]
              sleepers.Remove(key) |> ignore ]

    let moveTo (update: DateTimeOffset -> DateTimeOffset) =
        let due =
            lock lockObj (fun () ->
                currentTime <- update currentTime
                takeDueSleepers ())

        for tcs in due do
            tcs.TrySetResult(()) |> ignore

    /// Sleeps for duration of virtual time. Timeout.InfiniteTimeSpan waits until cancelled.
    /// Like Task.Delay, a negative duration (other than infinite) or one longer than about 49.7
    /// days throws ArgumentOutOfRangeException right away, so code behaves the same on the test
    /// clock and on the real one.
    let sleepFor (duration: TimeSpan) (ct: CancellationToken) : Task =
        if duration <> Timeout.InfiniteTimeSpan
           && (duration < TimeSpan.Zero || duration.TotalMilliseconds > float UInt32.MaxValue - 1.0) then
            raise (ArgumentOutOfRangeException(nameof duration, duration, "The duration must be infinite, or between zero and about 49.7 days."))

        task {
            // Like Task.Delay: an already-cancelled sleep is cancelled, even with no time to wait.
            ct.ThrowIfCancellationRequested()
            let tcs = TaskCompletionSource<unit>()
            let forever = duration = Timeout.InfiniteTimeSpan

            // A wake time that is not in the future (Sleep 0) is due now. A sleep forever is
            // never registered: no Advance can reach it.
            let wake =
                lock lockObj (fun () ->
                    if forever then
                        DateTimeOffset.MaxValue
                    else
                        let wake =
                            if duration >= DateTimeOffset.MaxValue - currentTime then DateTimeOffset.MaxValue
                            else currentTime.Add(duration)

                        if wake <= currentTime then
                            tcs.TrySetResult(()) |> ignore
                        else
                            addSleeper wake tcs

                        wake)

            // A cancelled sleep is forgotten, so it doesn't count as pending any more.
            use _ =
                ct.Register(fun () ->
                    if not forever then
                        lock lockObj (fun () -> removeSleeper wake tcs)

                    tcs.TrySetCanceled(ct) |> ignore)

            do! tcs.Task
        }

    interface IClock with
        member _.Now = lock lockObj (fun () -> currentTime)
        member _.Sleep(duration, ct) = sleepFor duration ct

    member _.Now = lock lockObj (fun () -> currentTime)

    /// Sleeps ms milliseconds of virtual time, whatever the current clock is.
    member this.Sleep(ms: int) : Effect<'R, 'E, unit> =
        Clock.sleep (TimeSpan.FromMilliseconds(float ms)) |> Clock.withClock this

    /// Sleeps for duration of virtual time, whatever the current clock is.
    member this.SleepTimeSpan(duration: TimeSpan) : Effect<'R, 'E, unit> =
        Clock.sleep duration |> Clock.withClock this

    member _.Advance(duration: TimeSpan) = moveTo (fun now -> now.Add(duration))

    member _.AdvanceByMillis(ms: int) = moveTo (fun now -> now.AddMilliseconds(float ms))

    member _.Set(time: DateTimeOffset) = moveTo (fun _ -> time)

    member _.PendingSleepCount =
        lock lockObj (fun () -> sleepers.Values |> Seq.sumBy (fun list -> list.Count))

    member this.WaitForSleepers(count: int, ?timeout: int) : Task<bool> =
        let timeoutMs = defaultArg timeout 1000

        task {
            let sw = Diagnostics.Stopwatch.StartNew()

            while this.PendingSleepCount < count && sw.ElapsedMilliseconds < int64 timeoutMs do
                do! Task.Delay(1)

            return this.PendingSleepCount >= count
        }
