namespace Eff.Platform

open System
open System.Net.Http
open System.Threading
open System.Threading.Tasks
open Eff

/// HTTP requests as effects. Each method works in any environment 'R, so it can be used
/// directly inside an effect { } that has its own environment.
///
/// The caller owns a successful HttpResponseMessage and should dispose it once the body is read.
/// Non-success responses are disposed and returned as RequestFailed.
type IHttpClient =
    abstract Get<'R> : url: string -> Effect<'R, HttpError, HttpResponseMessage>
    abstract Post<'R> : url: string * content: HttpContent -> Effect<'R, HttpError, HttpResponseMessage>
    abstract Put<'R> : url: string * content: HttpContent -> Effect<'R, HttpError, HttpResponseMessage>
    abstract Delete<'R> : url: string -> Effect<'R, HttpError, HttpResponseMessage>
    /// Sends the request createRequest builds. A request message can be sent only once, so it is
    /// built anew on every run of the effect, which lets the effect be retried or repeated.
    abstract Send<'R> : createRequest: (unit -> HttpRequestMessage) -> Effect<'R, HttpError, HttpResponseMessage>

module Http =

    let private checkStatus (response: HttpResponseMessage) : Result<HttpResponseMessage, HttpError> =
        if response.IsSuccessStatusCode then
            Ok response
        else
            let error = RequestFailed(response.ReasonPhrase |> Option.ofObj |> Option.defaultValue "Unknown", Some(int response.StatusCode))
            response.Dispose()
            Error error

    /// The URL a request goes to, as it is sent: resolved against the client's BaseAddress and
    /// still escaped.
    let private describe (client: HttpClient) (uri: Uri) : string =
        match uri, client.BaseAddress with
        | null, null -> ""
        | null, baseAddress -> baseAddress.AbsoluteUri
        | uri, _ when uri.IsAbsoluteUri -> uri.AbsoluteUri
        | uri, null -> uri.OriginalString
        | uri, baseAddress -> Uri(baseAddress, uri).AbsoluteUri

    /// A network failure is ConnectionError, unless the exception carries a status code (a proxy
    /// refusing the request, say): then it is RequestFailed with that code.
    let private fromRequestException (ex: HttpRequestException) : HttpError =
        if ex.StatusCode.HasValue then RequestFailed(ex.Message, Some(int ex.StatusCode.Value))
        else ConnectionError ex.Message

    /// Sends the request createRequest builds, on every run of the effect. A timeout of the
    /// HttpClient becomes Timeout and a network failure ConnectionError; cancellation of the
    /// effect itself propagates as OperationCanceledException. The request is disposed once sent;
    /// its content too when ownsContent (Send), not when the caller passed it in (Post, Put).
    let private request
        (client: HttpClient)
        (ownsContent: bool)
        (createRequest: unit -> HttpRequestMessage)
        : Effect<'R, HttpError, HttpResponseMessage> =
        Effect(fun _ ct ->
            task {
                let req = createRequest ()

                try
                    try
                        let! response = client.SendAsync(req, ct)
                        return checkStatus response
                    with
                    // Only the client's own Timeout: .NET reports it with an inner TimeoutException.
                    // Other cancellations (CancelPendingRequests, a handler's) are not timeouts.
                    | :? TaskCanceledException as ex when not ct.IsCancellationRequested && (ex.InnerException :? TimeoutException) ->
                        return Error(HttpError.Timeout(describe client req.RequestUri))
                    | :? HttpRequestException as ex -> return Error(fromRequestException ex)
                finally
                    if not ownsContent then
                        req.Content <- null

                    req.Dispose()
            })

    let fromHttpClient (client: HttpClient) : IHttpClient =
        let withContent (method: HttpMethod) (url: string) (content: HttpContent) () =
            new HttpRequestMessage(method, url, Content = content)

        { new IHttpClient with
            member _.Get(url) = request client true (fun () -> new HttpRequestMessage(HttpMethod.Get, url))
            member _.Post(url, content) = request client false (withContent HttpMethod.Post url content)
            member _.Put(url, content) = request client false (withContent HttpMethod.Put url content)
            member _.Delete(url) = request client true (fun () -> new HttpRequestMessage(HttpMethod.Delete, url))
            member _.Send(createRequest) = request client true createRequest }

    let get (url: string) (client: IHttpClient) = client.Get(url)
    let post (url: string) (content: HttpContent) (client: IHttpClient) = client.Post(url, content)
    let put (url: string) (content: HttpContent) (client: IHttpClient) = client.Put(url, content)
    let delete (url: string) (client: IHttpClient) = client.Delete(url)
    let send (createRequest: unit -> HttpRequestMessage) (client: IHttpClient) = client.Send(createRequest)

    /// Reads the body. A network or I/O failure while reading becomes RequestFailed; anything else
    /// (a disposed response, cancellation of the effect) propagates.
    let private readBody (read: CancellationToken -> Task<'A>) : Effect<'R, HttpError, 'A> =
        Effect(fun _ ct ->
            task {
                try
                    let! body = read ct
                    return Ok body
                with
                | :? HttpRequestException as ex -> return Error(RequestFailed(ex.Message, None))
                | :? IO.IOException as ex -> return Error(RequestFailed(ex.Message, None))
            })

    let getText (response: HttpResponseMessage) : Effect<'R, HttpError, string> =
        readBody (fun ct -> response.Content.ReadAsStringAsync(ct))

    let getBytes (response: HttpResponseMessage) : Effect<'R, HttpError, byte array> =
        readBody (fun ct -> response.Content.ReadAsByteArrayAsync(ct))

    let getStream (response: HttpResponseMessage) : Effect<'R, HttpError, IO.Stream> =
        readBody (fun ct -> response.Content.ReadAsStreamAsync(ct))
