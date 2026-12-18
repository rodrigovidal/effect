module Eff.Tests.HttpClientTests

open System
open System.Net
open System.Net.Http
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff
open Eff.Platform

type MockHandler(handler: HttpRequestMessage -> HttpResponseMessage) =
    inherit HttpMessageHandler()

    override _.SendAsync(request, _ct) =
        Task.FromResult(handler request)

let mockClient (handler: HttpRequestMessage -> HttpResponseMessage) =
    let httpClient = new HttpClient(new MockHandler(handler))
    Http.fromHttpClient httpClient

[<Fact>]
let ``get returns response on success`` () =
    task {
        let client =
            mockClient (fun _ ->
                new HttpResponseMessage(HttpStatusCode.OK, Content = new StringContent("hello")))

        let! result =
            client.Get "http://test.com/api"
            |> Effect.flatMap Http.getText
            |> Effect.run ()

        Assert.Equal(Ok "hello", result)
    }

[<Fact>]
let ``get returns RequestFailed on 404`` () =
    task {
        let client =
            mockClient (fun _ ->
                new HttpResponseMessage(HttpStatusCode.NotFound))

        let! result =
            client.Get "http://test.com/missing"
            |> Effect.run ()

        match result with
        | Error(RequestFailed(_, Some 404)) -> ()
        | other -> failwith $"Expected RequestFailed 404, got {other}"
    }

[<Fact>]
let ``get returns RequestFailed on 500`` () =
    task {
        let client =
            mockClient (fun _ ->
                new HttpResponseMessage(HttpStatusCode.InternalServerError))

        let! result =
            client.Get "http://test.com/error"
            |> Effect.run ()

        match result with
        | Error(RequestFailed(_, Some 500)) -> ()
        | other -> failwith $"Expected RequestFailed 500, got {other}"
    }

[<Fact>]
let ``post sends content and returns response`` () =
    task {
        let mutable receivedBody = ""

        let client =
            mockClient (fun req ->
                receivedBody <- req.Content.ReadAsStringAsync().Result
                new HttpResponseMessage(HttpStatusCode.Created, Content = new StringContent("created")))

        let! result =
            client.Post("http://test.com/api", new StringContent("payload"))
            |> Effect.flatMap Http.getText
            |> Effect.run ()

        Assert.Equal(Ok "created", result)
        Assert.Equal("payload", receivedBody)
    }

[<Fact>]
let ``put sends content`` () =
    task {
        let client =
            mockClient (fun _ ->
                new HttpResponseMessage(HttpStatusCode.OK, Content = new StringContent("updated")))

        let! result =
            client.Put("http://test.com/api/1", new StringContent("data"))
            |> Effect.flatMap Http.getText
            |> Effect.run ()

        Assert.Equal(Ok "updated", result)
    }

[<Fact>]
let ``delete returns response`` () =
    task {
        let client =
            mockClient (fun _ ->
                new HttpResponseMessage(HttpStatusCode.NoContent))

        let! result =
            client.Delete "http://test.com/api/1"
            |> Effect.run ()

        match result with
        | Ok response -> Assert.Equal(HttpStatusCode.NoContent, response.StatusCode)
        | Error e -> failwith $"Expected Ok, got {e}"
    }

[<Fact>]
let ``send with custom request`` () =
    task {
        let mutable receivedMethod = ""

        let client =
            mockClient (fun req ->
                receivedMethod <- req.Method.Method
                new HttpResponseMessage(HttpStatusCode.OK, Content = new StringContent("custom")))

        let createRequest () =
            new HttpRequestMessage(HttpMethod.Patch, "http://test.com/api/1", Content = new StringContent("patch-data"))

        let! result =
            client.Send createRequest
            |> Effect.flatMap Http.getText
            |> Effect.run ()

        Assert.Equal(Ok "custom", result)
        Assert.Equal("PATCH", receivedMethod)
    }

[<Fact>]
let ``getBytes returns byte array`` () =
    task {
        let data = [| 1uy; 2uy; 3uy |]

        let client =
            mockClient (fun _ ->
                new HttpResponseMessage(HttpStatusCode.OK, Content = new ByteArrayContent(data)))

        let! result =
            client.Get "http://test.com/binary"
            |> Effect.flatMap Http.getBytes
            |> Effect.run ()

        match result with
        | Ok bytes -> Assert.Equal<byte array>(data, bytes)
        | Error e -> failwith $"Expected Ok, got {e}"
    }
