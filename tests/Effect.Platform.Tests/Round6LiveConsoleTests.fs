namespace Eff.Tests

open Xunit

/// Runs alone, after the parallel tests: it swaps the process-wide Console.In.
[<CollectionDefinition("R6 live console", DisableParallelization = true)>]
type R6LiveConsoleCollection() = class end

[<Collection("R6 live console")>]
module Round6LiveConsoleTests =

    open System
    open System.IO
    open System.Reflection
    open System.Threading.Tasks
    open Eff
    open Eff.Platform

    // ── Console.live: a read that died is never retried ───────────────────────────────

    type FailsOnceReader() =
        inherit TextReader()
        let mutable calls = 0
        override _.ReadLine() =
            calls <- calls + 1
            if calls = 1 then raise (InvalidOperationException "transient reader failure")
            "second"

    /// Clears Console.live's pending read, so a failure here doesn't leak into other tests.
    let private clearPendingRead () =
        for t in typeof<IConsole>.Assembly.GetTypes() do
            for f in t.GetFields(BindingFlags.Static ||| BindingFlags.NonPublic ||| BindingFlags.Public) do
                if f.FieldType = typeof<Task<string>> then f.SetValue(null, null)

    [<Fact>]
    let ``R6 live ReadLine after a read that threw reads again instead of rethrowing forever`` () =
        task {
            let original = Console.In
            Console.SetIn(new FailsOnceReader())

            try
                // The first read dies: a defect, fine.
                let! first =
                    task {
                        try
                            let! _ = Console.live.ReadLine() |> Effect.run ()
                            return None
                        with ex -> return Some ex
                    }

                Assert.True(first.IsSome, "the first read should have thrown")

                // The reader works now: the next ReadLine should read its line.
                let! second =
                    task {
                        try
                            let! r = (Console.live.ReadLine() |> Effect.run ()).WaitAsync(TimeSpan.FromSeconds 10.0)
                            return Choice1Of2 r
                        with ex -> return Choice2Of2 ex
                    }

                match second with
                | Choice1Of2(Ok(Some line)) -> Assert.Equal("second", line)
                | Choice1Of2 other -> failwithf "unexpected %A" other
                | Choice2Of2 ex -> failwithf "the second ReadLine rethrew the first read's exception: %s" ex.Message
            finally
                clearPendingRead ()
                Console.SetIn original
        }

