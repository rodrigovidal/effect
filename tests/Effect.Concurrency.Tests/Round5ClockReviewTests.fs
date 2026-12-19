/// Round 5 review: TestClock re-entrancy.
module Eff.Tests.Round5ClockReviewTests

open System
open System.Collections.Concurrent
open System.Threading.Tasks
open Xunit
open Eff

[<Fact>]
let ``R5 a sleeper that advances the clock when woken does not wake later sleepers before one due at its own time`` () =
    task {
        let clock = TestClock()
        let t0 = clock.Now
        let log = ConcurrentQueue<string * float>()
        let note name = log.Enqueue((name, (clock.Now - t0).TotalMilliseconds))

        // A and B are both due at 5 ms (A registered first), C at 7 ms.
        let a =
            effect {
                do! Effect.sleep 5
                note "A"
                clock.AdvanceByMillis 10
                return ()
            }
            |> Clock.withClock clock
            |> Effect.run ()

        let b =
            effect {
                do! Effect.sleep 5
                note "B"
                return ()
            }
            |> Clock.withClock clock
            |> Effect.run ()

        let c =
            effect {
                do! Effect.sleep 7
                note "C"
                return ()
            }
            |> Clock.withClock clock
            |> Effect.run ()

        let! ready = clock.WaitForSleepers 3
        Assert.True ready

        clock.AdvanceByMillis 5
        let! (_: Result<unit, string>[]) = Task.WhenAll(a, b, c).WaitAsync(TimeSpan.FromSeconds 10.0)

        // In real time B wakes at 5 ms, before C at 7 ms.
        Assert.Equal<(string * float) list>([ ("A", 5.0); ("B", 5.0); ("C", 7.0) ], List.ofSeq log)
    }

[<Fact>]
let ``R5 Set from a woken sleeper does not take back the rest of an Advance in progress`` () =
    task {
        let clock = TestClock()
        let t0 = clock.Now

        let run =
            effect {
                do! Effect.sleep 1
                // Moves the clock forward to t0 + 2 ms: forward from where it is (t0 + 1 ms).
                clock.Set(t0.AddMilliseconds 2.0)
                return ()
            }
            |> Clock.withClock clock
            |> Effect.run ()

        let! ready = clock.WaitForSleepers 1
        Assert.True ready

        clock.AdvanceByMillis 10
        let! (_: Result<unit, string>) = run.WaitAsync(TimeSpan.FromSeconds 10.0)

        // Advance(10 ms) moves the clock forward by 10 ms; the Set inside only moved it forward too.
        Assert.Equal(t0.AddMilliseconds 10.0, clock.Now)
    }
