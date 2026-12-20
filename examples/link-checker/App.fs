module LinkChecker.App

open System
open System.Diagnostics
open System.Net.Http
open System.Threading
open System.Threading.Tasks
open Eff
open Eff.Platform

// ── Configuration and services ─────────────────────────────────

type Config =
    { InputPath: string
      MaxParallel: int
      RequestTimeout: TimeSpan
      Retries: int
      Live: bool }

/// Logs progress to stderr, so the report on stdout stays clean. Logging never fails the
/// program, so it works with any error type.
type ILogger =
    abstract Info<'R, 'E> : string -> Effect<'R, 'E, unit>

/// Everything the program needs. Built once at the edge by the layers below.
type IAppEnv =
    abstract Config: Config
    abstract Logger: ILogger
    abstract Http: IHttpClient
    abstract Files: IFileSystem
    abstract Console: IConsole

// ── Errors ─────────────────────────────────────────────────────

/// Errors that stop the program.
type AppError =
    | BadArguments of message: string
    | InputUnreadable of FileSystemError
    | NoUrls of path: string
    | OutputFailed of ConsoleError

/// Why one link is broken. These end up in the report; they never stop the program.
type LinkError =
    | InvalidUrl
    | Unreachable of message: string
    | TimedOut
    | HttpStatus of code: int

/// Worth trying again: the network, a timeout, or the server's fault (5xx, 429).
let isTransient =
    function
    | Unreachable _
    | TimedOut -> true
    | HttpStatus code -> code >= 500 || code = 429
    | InvalidUrl -> false

let describe =
    function
    | InvalidUrl -> "not an http(s) URL"
    | Unreachable message -> $"unreachable: {message}"
    | TimedOut -> "timed out"
    | HttpStatus code -> $"HTTP {code}"

// ── Layers ─────────────────────────────────────────────────────

let private usage =
    "usage: link-checker [urls.txt] [--live] [--parallel N] [--timeout MS] [--retries N]"

let parseArgs (args: string list) : Result<Config, AppError> =
    let rec loop config =
        function
        | [] -> Ok config
        | "--live" :: rest -> loop { config with Live = true } rest
        | "--parallel" :: (n: string) :: rest when fst (Int32.TryParse n) && int n > 0 -> loop { config with MaxParallel = int n } rest
        | "--timeout" :: (ms: string) :: rest when fst (Int32.TryParse ms) && int ms > 0 ->
            loop { config with RequestTimeout = TimeSpan.FromMilliseconds(float ms) } rest
        | "--retries" :: (n: string) :: rest when fst (Int32.TryParse n) && int n >= 0 -> loop { config with Retries = int n } rest
        | path :: rest when not (path.StartsWith "--") -> loop { config with InputPath = path } rest
        | other :: _ -> Error(BadArguments $"unexpected argument {other}\n{usage}")

    loop
        { InputPath = IO.Path.Combine(AppContext.BaseDirectory, "urls.txt")
          MaxParallel = 4
          RequestTimeout = TimeSpan.FromMilliseconds 800.0
          Retries = 2
          Live = false }
        args

let configLayer (args: string list) : Layer<unit, AppError, Config> =
    Layer.fromEffect (Effect.fromResult (parseArgs args))

/// The HttpClient is a resource: the layer creates it and disposes it once the program is done.
/// Offline it talks to the simulated web in FakeWeb.fs.
let httpLayer: Layer<Config, AppError, IHttpClient> =
    Layer.scoped
        (Effect.env
         |> Effect.map (fun (config: Config) ->
             if config.Live then
                 // The client's own timeout is a backstop; the per-request timeout is the effect's.
                 new HttpClient(Timeout = TimeSpan.FromSeconds 30.0)
             else
                 FakeWeb.client 42))
        (fun client -> task { client.Dispose() })
    |> Layer.map Http.fromHttpClient

let consoleLayer: Layer<Config, AppError, IConsole> = Layer.fromEffect (Effect.succeed Console.live)

let filesLayer: Layer<Config, AppError, IFileSystem> = Layer.fromEffect (Effect.succeed FileSystem.live)

let private stopwatch = Stopwatch.StartNew()

let consoleLogger (console: IConsole) : ILogger =
    { new ILogger with
        member _.Info message =
            console.Error $"[{stopwatch.ElapsedMilliseconds, 5} ms] {message}"
            |> Effect.catchAll (fun _ -> Effect.succeed ()) }

/// Config, then the services built from it, assembled into one environment.
let appLayer (args: string list) : Layer<unit, AppError, IAppEnv> =
    let services =
        Layer.merge (Layer.fromEffect Effect.env) (Layer.merge consoleLayer (Layer.merge filesLayer httpLayer))
        |> Layer.map (fun (config, (console, (files, http))) ->
            let logger = consoleLogger console

            { new IAppEnv with
                member _.Config = config
                member _.Logger = logger
                member _.Http = http
                member _.Files = files
                member _.Console = console })

    configLayer args |> Layer.compose services

// ── Checking links ─────────────────────────────────────────────

type LinkResult =
    { Url: string
      Outcome: Result<int, LinkError>
      Attempts: int
      Elapsed: TimeSpan }

let private toLinkError =
    function
    | RequestFailed(_, Some code) -> HttpStatus code
    | RequestFailed(message, None) -> Unreachable message
    | HttpError.Timeout _ -> TimedOut
    | ConnectionError message -> Unreachable message

let private isHttpUrl (url: string) =
    match Uri.TryCreate(url, UriKind.Absolute) with
    | true, uri -> uri.Scheme = Uri.UriSchemeHttp || uri.Scheme = Uri.UriSchemeHttps
    | _ -> false

/// One request, with its own timeout. Succeeds with the status code of a 2xx answer.
let private request (env: IAppEnv) (url: string) : Effect<IAppEnv, LinkError, int> =
    effect {
        use! response = env.Http.Get url |> Effect.mapError toLinkError
        return int response.StatusCode
    }
    |> EffectConcurrency.timeout env.Config.RequestTimeout
    |> Effect.flatMap (function
        | Some code -> Effect.succeed code
        | None -> Effect.fail TimedOut)

/// Checks one link, retrying transient failures with exponential backoff. A broken link is a
/// result, not an error: the other checks go on.
let checkLink (url: string) : Effect<IAppEnv, AppError, LinkResult> =
    effect {
        let! (env: IAppEnv) = Effect.env
        let started = Stopwatch.GetTimestamp()
        let mutable attempts = 0

        let attempt =
            effect {
                // effect { } is built anew on every run, so this counts the retries too.
                attempts <- attempts + 1

                if not (isHttpUrl url) then
                    return! Effect.fail InvalidUrl
                else
                    return! request env url
            }
            |> Effect.catchAll (fun error ->
                effect {
                    if isTransient error && attempts <= env.Config.Retries then
                        do! env.Logger.Info $"{url}: {describe error}, will retry"

                    return! Effect.fail error
                })

        let! outcome =
            attempt
            |> EffectSchedule.retry (
                Schedule.exponentialN (TimeSpan.FromMilliseconds 100.0) env.Config.Retries
                |> Schedule.whileInput isTransient
            )
            |> Effect.either

        return
            { Url = url
              Outcome = outcome
              Attempts = attempts
              Elapsed = Stopwatch.GetElapsedTime started }
    }

let readUrls: Effect<IAppEnv, AppError, string list> =
    effect {
        let! (env: IAppEnv) = Effect.env
        let! lines = env.Files.ReadLines env.Config.InputPath |> Effect.mapError InputUnreadable

        let urls =
            lines
            |> List.map _.Trim()
            |> List.filter (fun line -> line <> "" && not (line.StartsWith "#"))

        if urls.IsEmpty then
            return! Effect.fail (NoUrls env.Config.InputPath)
        else
            return urls
    }

let printReport (results: LinkResult list) : Effect<IAppEnv, AppError, unit> =
    effect {
        let! (env: IAppEnv) = Effect.env
        let print line = env.Console.WriteLine line |> Effect.mapError OutputFailed
        let broken = results |> List.filter (fun r -> Result.isError r.Outcome)

        do! print ""

        for r in results do
            let status =
                match r.Outcome with
                | Ok code -> $"ok    {r.Url, -42} {code}"
                | Error error -> $"FAIL  {r.Url, -42} {describe error}"

            let tries = if r.Attempts > 1 then $", {r.Attempts} attempts" else ""
            do! print $"  {status}  ({r.Elapsed.TotalMilliseconds:F0} ms{tries})"

        do! print ""
        do! print $"{results.Length - broken.Length} of {results.Length} links ok, {broken.Length} broken"
    }

/// Reads the URLs, checks them MaxParallel at a time (results keep the file's order), and prints
/// the report. Returns the number of broken links.
let program: Effect<IAppEnv, AppError, int> =
    effect {
        let! (env: IAppEnv) = Effect.env
        let! urls = readUrls
        let mode = if env.Config.Live then "live" else "offline, simulated web"
        do! env.Logger.Info $"checking {urls.Length} links, {env.Config.MaxParallel} at a time ({mode})"
        let! results = EffectConcurrency.forEachPar env.Config.MaxParallel urls checkLink
        do! printReport results
        return results |> List.filter (fun r -> Result.isError r.Outcome) |> List.length
    }

/// Runs the program with the layers built from args. Exit code: 0 when every link is ok,
/// 1 when some are broken, 2 when the program itself failed.
let run (args: string list) (ct: CancellationToken) : Task<int> =
    task {
        match! Layer.buildAndRunWithCancellation (appLayer args) ct program with
        | Ok 0 -> return 0
        | Ok _ -> return 1
        | Error error ->
            let message =
                match error with
                | BadArguments message -> message
                | InputUnreadable error -> $"cannot read the URL list: %A{error}"
                | NoUrls path -> $"no URLs in {path}"
                | OutputFailed error -> $"cannot write the report: %A{error}"

            eprintfn $"link-checker: {message}"
            return 2
    }
