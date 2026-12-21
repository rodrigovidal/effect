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
    // Sleeps of Timeout.InfiniteTimeSpan: no Advance wakes them, but they are pending until
    // cancelled, so WaitForSleepers sees them.
    let mutable foreverCount = 0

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

    // Where the Advance and Set calls in progress are taking the clock; never behind
    // currentTime. Advance adds to it under the lock, so concurrent calls and calls made by a
    // woken sleeper all count, and the clock never goes backwards.
    let mutable target = currentTime

    /// Under the lock: moves to the earliest wake time not after target and takes its oldest
    /// sleeper; or, when none is left, moves to target and returns none. One sleeper at a time,
    /// so a woken sleeper that moves the clock itself still lets the others due at its own time
    /// wake first, at that time.
    let nextDue () : TaskCompletionSource<unit> voption =
        lock lockObj (fun () ->
            if sleepers.Count > 0 && (Seq.head sleepers.Keys) <= target then
                let wake = Seq.head sleepers.Keys
                let due = sleepers.[wake]
                let tcs = due.[0]
                due.RemoveAt 0
                if due.Count = 0 then sleepers.Remove(wake) |> ignore
                if wake > currentTime then currentTime <- wake
                ValueSome tcs
            else
                if target > currentTime then currentTime <- target
                ValueNone)

    /// Wakes the sleepers one wake time after the other, up to target. They are woken after the
    /// lock is released, so a woken sleeper can sleep again (or advance the clock), and that is
    /// taken into account by the next step. .NET only resumes an awaiter inline on a thread with
    /// no SynchronizationContext, so the caller's context (a UI's, a test runner's) is set aside
    /// while waking them.
    let drain () =
        let context = SynchronizationContext.Current
        SynchronizationContext.SetSynchronizationContext null

        try
            let mutable go = true

            while go do
                match nextDue () with
                | ValueSome tcs -> tcs.TrySetResult(()) |> ignore
                | ValueNone -> go <- false
        finally
            SynchronizationContext.SetSynchronizationContext context

    /// Sleeps for duration of virtual time, with the rules of Task.Delay, so code behaves the
    /// same on the test clock and on the real one: the duration is truncated to whole
    /// milliseconds, -1 ms (Timeout.InfiniteTimeSpan) waits until cancelled, and any other
    /// negative value, or one over about 49.7 days, throws ArgumentOutOfRangeException right away.
    let sleepFor (duration: TimeSpan) (ct: CancellationToken) : Task =
        let ms = int64 duration.TotalMilliseconds

        if ms < -1L || ms > int64 UInt32.MaxValue - 1L then
            raise (ArgumentOutOfRangeException(nameof duration, duration, "The duration must be infinite, or between zero and about 49.7 days."))

        task {
            // Like Task.Delay: an already-cancelled sleep is cancelled, even with no time to wait.
            ct.ThrowIfCancellationRequested()
            let tcs = TaskCompletionSource<unit>()
            let forever = ms = -1L

            // A wake time that is not in the future is due now. A sleep forever is only
            // counted: no Advance can reach it.
            let wake =
                lock lockObj (fun () ->
                    if forever then
                        foreverCount <- foreverCount + 1
                        DateTimeOffset.MaxValue
                    else
                        let whole = TimeSpan.FromMilliseconds(float ms)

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
                    lock lockObj (fun () ->
                        if forever then foreverCount <- foreverCount - 1
                        else removeSleeper wake tcs)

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

    /// Moves the clock forward by duration, waking the sleepers due on the way. Advance calls
    /// add up, including concurrent ones and ones made by a woken sleeper. A negative duration
    /// throws ArgumentOutOfRangeException: the clock never goes backwards.
    member _.Advance(duration: TimeSpan) =
        if duration < TimeSpan.Zero then
            raise (ArgumentOutOfRangeException(nameof duration, duration, "The clock cannot go backwards."))

        lock lockObj (fun () -> target <- target.Add(duration))
        drain ()

    /// Advance by ms milliseconds.
    member this.AdvanceByMillis(ms: int) = this.Advance(TimeSpan.FromMilliseconds(float ms))

    /// Moves the clock forward to time, waking the sleepers due on the way. A time before Now
    /// throws ArgumentOutOfRangeException: the clock never goes backwards.
    member _.Set(time: DateTimeOffset) =
        lock lockObj (fun () ->
            if time < currentTime then
                raise (ArgumentOutOfRangeException(nameof time, time, "The clock cannot go backwards."))

            // Never behind an Advance in progress.
            if time > target then target <- time)

        drain ()

    /// The sleeps waiting on this clock, sleeps of Timeout.InfiniteTimeSpan included (until they
    /// are cancelled).
    member _.PendingSleepCount =
        lock lockObj (fun () -> foreverCount + (sleepers.Values |> Seq.sumBy (fun list -> list.Count)))

    /// Waits (polling, up to timeout ms, 1000 by default) until at least count sleeps are
    /// pending; false if they never are. A sleep is pending as soon as it is registered, a moment
    /// before the code that started it is actually waiting on it: if Advance woke it in that
    /// moment, that code would resume on its own thread rather than inside Advance. So once the
    /// count is reached, this waits a few more milliseconds for that code to settle.
    member this.WaitForSleepers(count: int, ?timeout: int) : Task<bool> =
        let timeoutMs = defaultArg timeout 1000

        task {
            let sw = Diagnostics.Stopwatch.StartNew()

            while this.PendingSleepCount < count && sw.ElapsedMilliseconds < int64 timeoutMs do
                do! Task.Delay(1)

            if this.PendingSleepCount >= count then
                do! Task.Delay(5)

            return this.PendingSleepCount >= count
        }
