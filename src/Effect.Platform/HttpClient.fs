namespace Eff.Platform

open System
open System.Net.Http
open System.Threading.Tasks
open Eff

type IHttpClient =
    abstract Get: url: string -> Effect<unit, HttpError, HttpResponseMessage>
    abstract Post: url: string * content: HttpContent -> Effect<unit, HttpError, HttpResponseMessage>
    abstract Put: url: string * content: HttpContent -> Effect<unit, HttpError, HttpResponseMessage>
    abstract Delete: url: string -> Effect<unit, HttpError, HttpResponseMessage>
    abstract Send: request: HttpRequestMessage -> Effect<unit, HttpError, HttpResponseMessage>

module Http =

    let private checkStatus (response: HttpResponseMessage) : Result<HttpResponseMessage, HttpError> =
        if response.IsSuccessStatusCode then
            Ok response
        else
            let error = RequestFailed(response.ReasonPhrase |> Option.ofObj |> Option.defaultValue "Unknown", Some(int response.StatusCode))
            response.Dispose()
            Error error

    let fromHttpClient (client: HttpClient) : IHttpClient =
        { new IHttpClient with
            member _.Get(url) =
                Effect(fun _ ct ->
                    task {
                        try
                            let! response = client.GetAsync(url, ct)
                            return checkStatus response
                        with
                        | :? TaskCanceledException ->
                            return Error(Timeout url)
                        | :? HttpRequestException as ex ->
                            return Error(ConnectionError ex.Message)
                    })

            member _.Post(url, content) =
                Effect(fun _ ct ->
                    task {
                        try
                            let! response = client.PostAsync(url, content, ct)
                            return checkStatus response
                        with
                        | :? TaskCanceledException ->
                            return Error(Timeout url)
                        | :? HttpRequestException as ex ->
                            return Error(ConnectionError ex.Message)
                    })

            member _.Put(url, content) =
                Effect(fun _ ct ->
                    task {
                        try
                            let! response = client.PutAsync(url, content, ct)
                            return checkStatus response
                        with
                        | :? TaskCanceledException ->
                            return Error(Timeout url)
                        | :? HttpRequestException as ex ->
                            return Error(ConnectionError ex.Message)
                    })

            member _.Delete(url) =
                Effect(fun _ ct ->
                    task {
                        try
                            let! response = client.DeleteAsync(url, ct)
                            return checkStatus response
                        with
                        | :? TaskCanceledException ->
                            return Error(Timeout url)
                        | :? HttpRequestException as ex ->
                            return Error(ConnectionError ex.Message)
                    })

            member _.Send(request) =
                Effect(fun _ ct ->
                    task {
                        try
                            let! response = client.SendAsync(request, ct)
                            return checkStatus response
                        with
                        | :? TaskCanceledException ->
                            return Error(Timeout(request.RequestUri |> string))
                        | :? HttpRequestException as ex ->
                            return Error(ConnectionError ex.Message)
                    }) }

    let get (url: string) (client: IHttpClient) = client.Get(url)
    let post (url: string) (content: HttpContent) (client: IHttpClient) = client.Post(url, content)
    let put (url: string) (content: HttpContent) (client: IHttpClient) = client.Put(url, content)
    let delete (url: string) (client: IHttpClient) = client.Delete(url)
    let send (request: HttpRequestMessage) (client: IHttpClient) = client.Send(request)

    let getText (response: HttpResponseMessage) : Effect<'R, HttpError, string> =
        Effect(fun _ ct ->
            task {
                try
                    let! body = response.Content.ReadAsStringAsync(ct)
                    return Ok body
                with ex ->
                    return Error(RequestFailed(ex.Message, None))
            })

    let getBytes (response: HttpResponseMessage) : Effect<'R, HttpError, byte array> =
        Effect(fun _ ct ->
            task {
                try
                    let! body = response.Content.ReadAsByteArrayAsync(ct)
                    return Ok body
                with ex ->
                    return Error(RequestFailed(ex.Message, None))
            })

    let getStream (response: HttpResponseMessage) : Effect<'R, HttpError, IO.Stream> =
        Effect(fun _ ct ->
            task {
                try
                    let! stream = response.Content.ReadAsStreamAsync(ct)
                    return Ok stream
                with ex ->
                    return Error(RequestFailed(ex.Message, None))
            })
