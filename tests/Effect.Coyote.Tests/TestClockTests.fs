/// TestClock under every interleaving Coyote explores. Coyote schedules every continuation on
/// its own, so TestClock's promise that a woken sleeper resumes inline before the clock moves on
/// (which holds in a real run) can't be checked here: these tests only check what does not
/// depend on it.
module Eff.Tests.Coyote.TestClockTests

open System
open System.Threading
open System.Threading.Tasks
open Microsoft.Coyote.Specifications
open Xunit
open Eff
open Eff.Tests.Coyote.Harness

let private seconds (s: float) = TimeSpan.FromSeconds s

[<Fact>]
let ``concurrent Advance calls add up`` () =
    check "testclock/concurrent-advance" (fun () ->
        task {
            let clock = TestClock()
            let start = clock.Now
            let a = Task.Run(fun () -> clock.Advance(seconds 1.0))
            let b = Task.Run(fun () -> clock.Advance(seconds 2.0))
            do! Task.WhenAll(a, b)
            let moved = clock.Now - start
            Specification.Assert((moved = seconds 3.0), sprintf "the clock moved %O instead of 3s" moved)
        })

[<Fact>]
let ``sleepers racing an Advance all wake, none early`` () =
    check "testclock/sleepers-vs-advance" (fun () ->
        task {
            let clock = TestClock()
            let start = clock.Now
            let woke = ref 0

            let sleeper (s: float) =
                Task.Run(fun () ->
                    task {
                        do! (clock :> IClock).Sleep(seconds s, CancellationToken.None)
                        let late = clock.Now - start
                        Specification.Assert((late >= seconds s), sprintf "a %gs sleeper woke at %O" s late)
                        Interlocked.Increment(&woke.contents) |> ignore
                    }
                    :> Task)

            let one = sleeper 1.0
            let two = sleeper 2.0
            do! clock.WaitForSleepers 2 :> Task
            clock.Advance(seconds 5.0)
            do! Task.WhenAll(one, two)
            Specification.Assert((woke.Value = 2), sprintf "%d sleeper(s) woke" woke.Value)
        })

[<Fact>]
let ``a sleep cancelled while the clock advances neither wakes nor blocks the others`` () =
    check "testclock/cancel-vs-advance" (fun () ->
        task {
            let clock = TestClock()
            use cts = new CancellationTokenSource()
            let cancelled = (clock :> IClock).Sleep(seconds 1.0, cts.Token)
            let other = (clock :> IClock).Sleep(seconds 2.0, CancellationToken.None)
            let cancelling = Task.Run(fun () -> cts.Cancel())
            clock.Advance(seconds 3.0)
            do! cancelling
            do! other

            try
                do! cancelled
            with :? OperationCanceledException ->
                ()
        })
