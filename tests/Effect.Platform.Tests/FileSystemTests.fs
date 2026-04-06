module Eff.Tests.FileSystemTests

open System
open System.IO
open Xunit
open Eff
open Eff.Platform

[<Fact>]
let ``writeAllText and readAllText round-trip`` () =
    task {
        let fs = FileSystem.live
        let path = Path.Combine(Path.GetTempPath(), $"effect-test-{Guid.NewGuid()}.txt")

        try
            let! writeResult = FileSystem.writeAllText path "hello world" fs |> Effect.run ()
            Assert.Equal(Ok(), writeResult)

            let! readResult = FileSystem.readAllText path fs |> Effect.run ()
            Assert.Equal(Ok "hello world", readResult)
        finally
            if File.Exists(path) then File.Delete(path)
    }

[<Fact>]
let ``readAllText returns error for missing file`` () =
    task {
        let fs = FileSystem.live
        let! result = FileSystem.readAllText "/nonexistent/path/file.txt" fs |> Effect.run ()

        match result with
        | Error(FileNotFound _) -> ()
        | Error(DirectoryNotFound _) -> ()
        | other -> failwith $"Expected FileNotFound or DirectoryNotFound, got {other}"
    }

[<Fact>]
let ``writeAllBytes and readAllBytes round-trip`` () =
    task {
        let fs = FileSystem.live
        let path = Path.Combine(Path.GetTempPath(), $"effect-test-{Guid.NewGuid()}.bin")
        let data = [| 1uy; 2uy; 3uy; 4uy; 5uy |]

        try
            let! _ = FileSystem.writeAllBytes path data fs |> Effect.run ()
            let! result = FileSystem.readAllBytes path fs |> Effect.run ()

            match result with
            | Ok bytes -> Assert.Equal<byte array>(data, bytes)
            | Error e -> failwith $"Expected Ok, got {e}"
        finally
            if File.Exists(path) then File.Delete(path)
    }

[<Fact>]
let ``readLines returns lines as list`` () =
    task {
        let fs = FileSystem.live
        let path = Path.Combine(Path.GetTempPath(), $"effect-test-{Guid.NewGuid()}.txt")

        try
            File.WriteAllText(path, "line1\nline2\nline3")

            let! result = FileSystem.readLines path fs |> Effect.run ()
            Assert.Equal(Ok [ "line1"; "line2"; "line3" ], result)
        finally
            if File.Exists(path) then File.Delete(path)
    }

[<Fact>]
let ``appendText appends to existing file`` () =
    task {
        let fs = FileSystem.live
        let path = Path.Combine(Path.GetTempPath(), $"effect-test-{Guid.NewGuid()}.txt")

        try
            let! _ = FileSystem.writeAllText path "hello" fs |> Effect.run ()
            let! _ = FileSystem.appendText path " world" fs |> Effect.run ()
            let! result = FileSystem.readAllText path fs |> Effect.run ()
            Assert.Equal(Ok "hello world", result)
        finally
            if File.Exists(path) then File.Delete(path)
    }

[<Fact>]
let ``exists returns true for existing file`` () =
    task {
        let fs = FileSystem.live
        let path = Path.Combine(Path.GetTempPath(), $"effect-test-{Guid.NewGuid()}.txt")

        try
            File.WriteAllText(path, "test")
            let! result = FileSystem.exists path fs |> Effect.run ()
            Assert.Equal(Ok true, result)
        finally
            if File.Exists(path) then File.Delete(path)
    }

[<Fact>]
let ``exists returns false for missing file`` () =
    task {
        let fs = FileSystem.live
        let! result = FileSystem.exists "/nonexistent/file.txt" fs |> Effect.run ()
        Assert.Equal(Ok false, result)
    }

[<Fact>]
let ``delete removes file`` () =
    task {
        let fs = FileSystem.live
        let path = Path.Combine(Path.GetTempPath(), $"effect-test-{Guid.NewGuid()}.txt")
        File.WriteAllText(path, "test")

        let! _ = FileSystem.delete path fs |> Effect.run ()
        Assert.False(File.Exists(path))
    }

[<Fact>]
let ``copy copies file`` () =
    task {
        let fs = FileSystem.live
        let src = Path.Combine(Path.GetTempPath(), $"effect-test-{Guid.NewGuid()}.txt")
        let dst = Path.Combine(Path.GetTempPath(), $"effect-test-{Guid.NewGuid()}.txt")

        try
            File.WriteAllText(src, "original")
            let! _ = FileSystem.copy src dst fs |> Effect.run ()
            Assert.Equal("original", File.ReadAllText(dst))
        finally
            if File.Exists(src) then File.Delete(src)
            if File.Exists(dst) then File.Delete(dst)
    }

[<Fact>]
let ``move moves file`` () =
    task {
        let fs = FileSystem.live
        let src = Path.Combine(Path.GetTempPath(), $"effect-test-{Guid.NewGuid()}.txt")
        let dst = Path.Combine(Path.GetTempPath(), $"effect-test-{Guid.NewGuid()}.txt")

        try
            File.WriteAllText(src, "moved")
            let! _ = FileSystem.move src dst fs |> Effect.run ()
            Assert.False(File.Exists(src))
            Assert.Equal("moved", File.ReadAllText(dst))
        finally
            if File.Exists(src) then File.Delete(src)
            if File.Exists(dst) then File.Delete(dst)
    }

[<Fact>]
let ``createDirectory and listFiles`` () =
    task {
        let fs = FileSystem.live
        let dir = Path.Combine(Path.GetTempPath(), $"effect-test-{Guid.NewGuid()}")

        try
            let! _ = FileSystem.createDirectory dir fs |> Effect.run ()
            File.WriteAllText(Path.Combine(dir, "a.txt"), "a")
            File.WriteAllText(Path.Combine(dir, "b.txt"), "b")

            let! result = FileSystem.listFiles dir fs |> Effect.run ()

            match result with
            | Ok files ->
                let names = files |> List.map Path.GetFileName |> List.sort
                Assert.Equal<string list>([ "a.txt"; "b.txt" ], names)
            | Error e -> failwith $"Expected Ok, got {e}"
        finally
            if Directory.Exists(dir) then Directory.Delete(dir, true)
    }

[<Fact>]
let ``listDirectories returns subdirectories`` () =
    task {
        let fs = FileSystem.live
        let dir = Path.Combine(Path.GetTempPath(), $"effect-test-{Guid.NewGuid()}")

        try
            Directory.CreateDirectory(Path.Combine(dir, "sub1")) |> ignore
            Directory.CreateDirectory(Path.Combine(dir, "sub2")) |> ignore

            let! result = FileSystem.listDirectories dir fs |> Effect.run ()

            match result with
            | Ok dirs ->
                let names = dirs |> List.map (fun d -> Path.GetFileName(d)) |> List.sort
                Assert.Equal<string list>([ "sub1"; "sub2" ], names)
            | Error e -> failwith $"Expected Ok, got {e}"
        finally
            if Directory.Exists(dir) then Directory.Delete(dir, true)
    }
