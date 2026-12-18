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

    let live : IConsole =
        { new IConsole with
            /// Reads a line on a thread-pool thread. Cancelling the effect returns at once, but the
            /// read itself can't be interrupted: it keeps waiting, and the line it then reads is lost.
            member _.ReadLine() =
                Effect(fun _ ct ->
                    task {
                        try
                            let! line = Task.Run<string>(fun () -> System.Console.ReadLine()).WaitAsync(ct)
                            return Ok(Option.ofObj line)
                        with :? IO.IOException as ex ->
                            return Error(ReadError ex.Message)
                    })

            member _.WriteLine(text) =
                Effect(fun _ _ ->
                    task {
                        System.Console.WriteLine(text)
                        return (Ok(): Result<unit, ConsoleError>)
                    })

            member _.Write(text) =
                Effect(fun _ _ ->
                    task {
                        System.Console.Write(text)
                        return (Ok(): Result<unit, ConsoleError>)
                    })

            member _.Error(text) =
                Effect(fun _ _ ->
                    task {
                        System.Console.Error.WriteLine(text)
                        return (Ok(): Result<unit, ConsoleError>)
                    }) }

    /// A console for tests: ReadLine reads from Input, writes go to Output and Errors. Safe to use
    /// from several fibers at once; read Output and Errors once the program has finished.
    let testConsole () =
        let input = System.Collections.Generic.Queue<string>()
        let output = System.Collections.Generic.List<string>()
        let errors = System.Collections.Generic.List<string>()

        let console =
            { new IConsole with
                member _.ReadLine() =
                    Effect(fun _ _ ->
                        task {
                            let line =
                                lock input (fun () ->
                                    match input.TryDequeue() with
                                    | true, line -> Some line
                                    | false, _ -> None)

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
