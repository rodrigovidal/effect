namespace Eff

open System
open System.Collections.Generic
open System.Threading
open System.Threading.Tasks

/// A virtual clock for tests. Sleepers wait until the clock is moved past their wake time with
/// Advance, AdvanceByMillis or Set. Moving the clock forward goes from one wake time to the next,
/// in order: each sleeper wakes at its own time (that is what Now reads when it resumes), and
/// a sleep it starts then counts from there, so a chain of sleeps advances as it would in real
/// time. Sleepers are woken synchronously: they resume, up to their next await, before the clock
/// moves on. Work that resumes on another thread instead (a Task.Run, say) is not waited for;
/// use WaitForSleepers to advance step by step around it.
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

    /// Moves to the earliest wake time not after target and takes its sleepers, under the lock;
    /// or, when none is left, moves to target and returns no sleepers.
    let stepTowards (target: DateTimeOffset) : ResizeArray<TaskCompletionSource<unit>> =
        lock lockObj (fun () ->
            if sleepers.Count > 0 && (Seq.head sleepers.Keys) <= target then
                let wake = Seq.head sleepers.Keys
                let due = sleepers.[wake]
                sleepers.Remove(wake) |> ignore
                if wake > currentTime then currentTime <- wake
                due
            else
                currentTime <- target
                ResizeArray())

    /// Wakes the sleepers one wake time after the other, up to target. They are woken after the
    /// lock is released, so a woken sleeper can sleep again, and that new sleep is taken into
    /// account by the next step if it is due by target.
    let moveTo (update: DateTimeOffset -> DateTimeOffset) =
        let target = lock lockObj (fun () -> update currentTime)
        let mutable go = true

        while go do
            let due = stepTowards target

            if due.Count = 0 then
                go <- false
            else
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

            // A wake time that is not in the future is due now. Like Task.Delay, a duration is
            // counted in whole milliseconds, so one under 1 ms is no wait at all. A sleep forever
            // is never registered: no Advance can reach it.
            let wake =
                lock lockObj (fun () ->
                    if forever then
                        DateTimeOffset.MaxValue
                    else
                        let whole = TimeSpan.FromMilliseconds(Math.Floor duration.TotalMilliseconds)

                        let wake =
                            if whole >= DateTimeOffset.MaxValue - currentTime then DateTimeOffset.MaxValue
                            else currentTime.Add(whole)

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
