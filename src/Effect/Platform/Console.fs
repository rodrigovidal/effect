namespace Eff.Platform

open System
open System.Threading.Tasks
open Eff

/// Console I/O as effects. Each method works in any environment 'R, so it can be used
/// directly inside an effect { } that has its own environment.
type IConsole =
    abstract ReadLine<'R> : unit -> Effect<'R, ConsoleError, string option>
    abstract WriteLine<'R> : string -> Effect<'R, ConsoleError, unit>
    abstract Write<'R> : string -> Effect<'R, ConsoleError, unit>
    abstract Error<'R> : string -> Effect<'R, ConsoleError, unit>

module Console =

    /// The read of the live console in progress, if any. A read that was cancelled can't be
    /// stopped, so it is kept here and the next ReadLine takes its line instead of starting
    /// another read: no line is lost.
    let private readGate = obj ()
    let mutable private pendingRead: Task<string> = null

    /// Runs a console write, turning an I/O failure (a closed or broken output) into WriteError.
    let private consoleWrite (f: unit -> unit) : Effect<'R, ConsoleError, unit> =
        Effect(fun _ _ ->
            try
                f ()
                Task.FromResult(Ok())
            with :? IO.IOException as ex ->
                Task.FromResult(Error(WriteError ex.Message)))

    let live : IConsole =
        { new IConsole with
            /// Reads a line on a thread-pool thread. Cancelling the effect returns at once; the
            /// read goes on, and the next ReadLine gets its line.
            member _.ReadLine() =
                Effect(fun _ ct ->
                    task {
                        let mutable line = ValueNone

                        while line.IsNone do
                            let read =
                                lock readGate (fun () ->
                                    if isNull pendingRead then
                                        pendingRead <- Task.Run<string>(fun () -> System.Console.ReadLine())

                                    pendingRead)

                            // Cancellation propagates here, leaving the read pending for the next
                            // caller. A read that failed is cleared below like one that succeeded,
                            // so the next ReadLine reads again instead of seeing the same failure.
                            let! outcome =
                                task {
                                    try
                                        let! text = read.WaitAsync(ct)
                                        return Choice1Of2(Ok text)
                                    with
                                    | :? IO.IOException as ex -> return Choice1Of2(Error ex)
                                    | ex when read.IsFaulted -> return Choice2Of2 ex
                                }

                            // Whoever clears the pending read owns its line; a concurrent reader
                            // that was waiting on the same read starts a new one.
                            let mine =
                                lock readGate (fun () ->
                                    if obj.ReferenceEquals(pendingRead, read) then
                                        pendingRead <- null
                                        true
                                    else
                                        false)

                            if mine then
                                line <- ValueSome outcome

                        match line.Value with
                        | Choice1Of2(Ok text) -> return Ok(Option.ofObj text)
                        | Choice1Of2(Error ex) -> return Error(ReadError ex.Message)
                        | Choice2Of2 ex ->
                            Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex).Throw()
                            return Unchecked.defaultof<_>
                    })

            member _.WriteLine(text) = consoleWrite (fun () -> System.Console.WriteLine(text))
            member _.Write(text) = consoleWrite (fun () -> System.Console.Write(text))
            member _.Error(text) = consoleWrite (fun () -> System.Console.Error.WriteLine(text)) }

    /// A console for tests: ReadLine reads from Input, writes go to Output and Errors. Input can be
    /// filled while the program runs; read Output and Errors once the program has finished.
    let testConsole () =
        let input = System.Collections.Concurrent.ConcurrentQueue<string>()
        let output = System.Collections.Generic.List<string>()
        let errors = System.Collections.Generic.List<string>()

        let console =
            { new IConsole with
                member _.ReadLine() =
                    Effect(fun _ _ ->
                        task {
                            let line =
                                match input.TryDequeue() with
                                | true, line -> Some line
                                | false, _ -> None

                            return Ok line
                        })

                member _.WriteLine(text) =
                    Effect(fun _ _ ->
                        task {
                            lock output (fun () -> output.Add(text))
                            return (Ok(): Result<unit, ConsoleError>)
                        })

                member _.Write(text) =
                    Effect(fun _ _ ->
                        task {
                            lock output (fun () -> output.Add(text))
                            return (Ok(): Result<unit, ConsoleError>)
                        })

                member _.Error(text) =
                    Effect(fun _ _ ->
                        task {
                            lock errors (fun () -> errors.Add(text))
                            return (Ok(): Result<unit, ConsoleError>)
                        }) }

        {| Console = console
           Input = input
           Output = output
           Errors = errors |}

    let readLine (console: IConsole) = console.ReadLine()
    let writeLine (text: string) (console: IConsole) = console.WriteLine text
    let write (text: string) (console: IConsole) = console.Write text
    let writeError (text: string) (console: IConsole) = console.Error text
