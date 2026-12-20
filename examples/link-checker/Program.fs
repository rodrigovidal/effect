open System
open System.Threading

[<EntryPoint>]
let main argv =
    use cts = new CancellationTokenSource()

    // Ctrl+C cancels the checks in flight; the HttpClient layer is still released.
    Console.CancelKeyPress.Add(fun e ->
        e.Cancel <- true
        cts.Cancel())

    try
        LinkChecker.App.run (List.ofArray argv) cts.Token |> _.GetAwaiter().GetResult()
    with :? OperationCanceledException ->
        eprintfn "link-checker: cancelled"
        130
