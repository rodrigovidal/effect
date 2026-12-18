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
    abstract Send<'R> : request: HttpRequestMessage -> Effect<'R, HttpError, HttpResponseMessage>

module Http =

    let private checkStatus (response: HttpResponseMessage) : Result<HttpResponseMessage, HttpError> =
        if response.IsSuccessStatusCode then
            Ok response
        else
            let error = RequestFailed(response.ReasonPhrase |> Option.ofObj |> Option.defaultValue "Unknown", Some(int response.StatusCode))
            response.Dispose()
            Error error

    /// Sends a request. A timeout of the HttpClient becomes Timeout and a network failure
    /// ConnectionError; cancellation of the effect itself propagates as OperationCanceledException.
    let private request
        (url: string)
        (send: CancellationToken -> Task<HttpResponseMessage>)
        : Effect<'R, HttpError, HttpResponseMessage> =
        Effect(fun _ ct ->
            task {
                try
                    let! response = send ct
                    return checkStatus response
                with
                | :? TaskCanceledException when not ct.IsCancellationRequested -> return Error(HttpError.Timeout url)
                | :? HttpRequestException as ex -> return Error(ConnectionError ex.Message)
            })

    let fromHttpClient (client: HttpClient) : IHttpClient =
        { new IHttpClient with
            member _.Get(url) = request url (fun ct -> client.GetAsync(url, ct))
            member _.Post(url, content) = request url (fun ct -> client.PostAsync(url, content, ct))
            member _.Put(url, content) = request url (fun ct -> client.PutAsync(url, content, ct))
            member _.Delete(url) = request url (fun ct -> client.DeleteAsync(url, ct))

            member _.Send(req) =
                request (req.RequestUri |> Option.ofObj |> Option.map string |> Option.defaultValue "") (fun ct ->
                    client.SendAsync(req, ct)) }

    let get (url: string) (client: IHttpClient) = client.Get(url)
    let post (url: string) (content: HttpContent) (client: IHttpClient) = client.Post(url, content)
    let put (url: string) (content: HttpContent) (client: IHttpClient) = client.Put(url, content)
    let delete (url: string) (client: IHttpClient) = client.Delete(url)
    let send (request: HttpRequestMessage) (client: IHttpClient) = client.Send(request)

    /// Reads the body. A failure while reading becomes RequestFailed; cancellation of the effect
    /// itself propagates as OperationCanceledException.
    let private readBody (read: CancellationToken -> Task<'A>) : Effect<'R, HttpError, 'A> =
        Effect(fun _ ct ->
            task {
                try
                    let! body = read ct
                    return Ok body
                with ex when not (ex :? OperationCanceledException && ct.IsCancellationRequested) ->
                    return Error(RequestFailed(ex.Message, None))
            })

    let getText (response: HttpResponseMessage) : Effect<'R, HttpError, string> =
        readBody (fun ct -> response.Content.ReadAsStringAsync(ct))

    let getBytes (response: HttpResponseMessage) : Effect<'R, HttpError, byte array> =
        readBody (fun ct -> response.Content.ReadAsByteArrayAsync(ct))

    let getStream (response: HttpResponseMessage) : Effect<'R, HttpError, IO.Stream> =
        readBody (fun ct -> response.Content.ReadAsStreamAsync(ct))
