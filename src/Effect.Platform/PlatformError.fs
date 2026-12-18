namespace Eff.Platform

open System

/// Typed errors of the Http module. Cancellation of the caller's token is never one of them: it
/// propagates as OperationCanceledException.
type HttpError =
    /// The server answered with a non-success status (statusCode is Some), or the request or the
    /// body failed with an HTTP or I/O error (statusCode is Some when the error carries one).
    | RequestFailed of message: string * statusCode: int option
    /// The HttpClient's own Timeout elapsed. url is absolute when the client has a BaseAddress.
    | Timeout of url: string
    /// The request never got a response: DNS, connection refused, TLS and similar failures.
    | ConnectionError of message: string

/// Typed errors of the FileSystem module. Paths are the ones the caller passed.
type FileSystemError =
    | FileNotFound of path: string
    | DirectoryNotFound of path: string
    | AccessDenied of path: string
    | PathTooLong of path: string
    /// Any other I/O failure, such as a file in use or a directory where a file was expected.
    | IOError of message: string

/// Typed errors of the Console module.
type ConsoleError =
    /// Reading the input failed.
    | ReadError of message: string
    /// Writing to the output or the error output failed, for example because it was closed.
    | WriteError of message: string
