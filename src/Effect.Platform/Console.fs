namespace Eff.Platform

open System
open Eff

type IConsole =
    abstract ReadLine: unit -> Effect<unit, ConsoleError, string option>
    abstract WriteLine: string -> Effect<unit, ConsoleError, unit>
    abstract Write: string -> Effect<unit, ConsoleError, unit>
    abstract Error: string -> Effect<unit, ConsoleError, unit>

module Console =

    let live : IConsole =
        { new IConsole with
            member _.ReadLine() =
                Effect(fun _ _ ->
                    task {
                        try
                            let line = System.Console.ReadLine()
                            return Ok(Option.ofObj line)
                        with ex ->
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

    let testConsole () =
        let input = System.Collections.Generic.Queue<string>()
        let output = System.Collections.Generic.List<string>()
        let errors = System.Collections.Generic.List<string>()

        let console =
            { new IConsole with
                member _.ReadLine() =
                    Effect(fun _ _ ->
                        task {
                            if input.Count > 0 then
                                return Ok(Some(input.Dequeue()))
                            else
                                return Ok None
                        })

                member _.WriteLine(text) =
                    Effect(fun _ _ ->
                        task {
                            output.Add(text)
                            return (Ok(): Result<unit, ConsoleError>)
                        })

                member _.Write(text) =
                    Effect(fun _ _ ->
                        task {
                            output.Add(text)
                            return (Ok(): Result<unit, ConsoleError>)
                        })

                member _.Error(text) =
                    Effect(fun _ _ ->
                        task {
                            errors.Add(text)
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
