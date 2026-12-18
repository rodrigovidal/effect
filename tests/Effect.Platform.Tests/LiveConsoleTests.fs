module Eff.Tests.LiveConsoleTests

// Tests of Console.live. They swap the process-wide Console.In / Console.Out, and a cancelled read
// stays pending for the next ReadLine, so they live in one module: xUnit runs a module's tests one
// at a time, while different modules run in parallel.

open System
open System.IO
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff
open Eff.Platform

type BlockingReader(release: ManualResetEventSlim) =
    inherit TextReader()
    override _.ReadLine() =
        release.Wait()
        "late"

[<Fact>]
let ``R5 live Console ReadLine honours cancellation`` () =
    task {
        let original = Console.In
        use release = new ManualResetEventSlim(false)
        Console.SetIn(new BlockingReader(release))
        try
            use cts = new CancellationTokenSource()
            let running =
                Task.Run<Result<string option, ConsoleError>>(fun () ->
                    Console.live.ReadLine() |> Effect.runWithCancellation () cts.Token)
            do! Task.Delay 100
            cts.Cancel()
            let! winner = Task.WhenAny(running, Task.Delay 2000)
            let cancelledPromptly = obj.ReferenceEquals(winner, running) && running.IsCanceled
            release.Set()
            Assert.True(cancelledPromptly, "ReadLine kept blocking after cancellation")
            // The cancelled read is still pending: take its line so it doesn't reach the next test.
            let! late = Console.live.ReadLine() |> Effect.run ()
            Assert.Equal(sprintf "%A" (Ok(Some "late"): Result<string option, ConsoleError>), sprintf "%A" late)
        finally
            Console.SetIn original
    }

type LineReader(lines: string list) =
    inherit TextReader()
    let mutable remaining = lines
    let gate = new SemaphoreSlim(0)
    member _.Release() = gate.Release() |> ignore
    override _.ReadLine() =
        gate.Wait()
        match remaining with
        | h :: t -> remaining <- t; h
        | [] -> null

[<Fact>]
let ``K live ReadLine after a cancelled read gets the next line`` () =
    task {
        let original = Console.In
        let reader = new LineReader([ "first" ])
        Console.SetIn reader
        try
            use cts = new CancellationTokenSource(50)
            try
                let! _ = Console.live.ReadLine() |> Effect.runWithCancellation () cts.Token
                ()
            with :? OperationCanceledException -> ()
            let second = Console.live.ReadLine() |> Effect.run ()
            reader.Release()
            let! winner = Task.WhenAny(second, Task.Delay 1000)
            reader.Release()
            Assert.True(obj.ReferenceEquals(winner, second), "second ReadLine lost the line to the abandoned read")
            let! r = second
            Assert.Equal(sprintf "%A" (Ok(Some "first"): Result<string option, ConsoleError>), sprintf "%A" r)
        finally
            Console.SetIn original
    }

type BrokenWriter() =
    inherit TextWriter()
    override _.Encoding = Text.Encoding.UTF8
    override _.Write(_c: char) : unit = raise (IOException "broken pipe")
    override _.Write(_s: string) : unit = raise (IOException "broken pipe")
    override _.WriteLine(_s: string) : unit = raise (IOException "broken pipe")

[<Fact>]
let ``a failing console write is a WriteError`` () =
    task {
        let original = Console.Out
        Console.SetOut(new BrokenWriter())
        try
            let! result = Console.live.WriteLine "x" |> Effect.run ()
            match result with
            | Error(WriteError msg) -> Assert.Contains("broken pipe", msg)
            | other -> failwithf "expected WriteError, got %A" other
        finally
            Console.SetOut original
    }
