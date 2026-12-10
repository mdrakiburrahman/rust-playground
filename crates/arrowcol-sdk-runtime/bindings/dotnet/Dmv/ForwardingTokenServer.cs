using System;
using System.Buffers.Binary;
using System.ComponentModel;
using System.Diagnostics;
using System.IO;
using System.IO.Pipes;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Security.AccessControl;
using System.Security.Cryptography;
using System.Security.Principal;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Win32.SafeHandles;

namespace Arrowcol.Dmv;

/// <summary>A bearer token for the collector's authenticated <c>exporter:arrow_flight</c>.</summary>
/// <param name="Token">An RFC 6750 bearer token, such as an Entra access token. Never logged or persisted.</param>
/// <param name="ExpiresOn">When the token stops being valid; the collector refreshes it ahead of this time.</param>
public sealed record ForwardingToken(string Token, DateTimeOffset ExpiresOn)
{
    public override string ToString() => $"ForwardingToken {{ ExpiresOn = {ExpiresOn:O} }}";
}

/// <summary>One collector request for a <see cref="ForwardingToken"/>.</summary>
/// <param name="ForceRefresh">
/// The downstream rejected the collector's current token: bypass any token cache, for example with MSAL's
/// <c>WithForceRefresh(true)</c>. False for first use and for refreshes ahead of expiry.
/// </param>
public sealed record ForwardingTokenRequest(bool ForceRefresh);

/// <summary>
/// Serves <see cref="WindowsLocalRuntimeOptions.ForwardingTokenProvider"/> to the launched collector, and only to it,
/// over a per-run named pipe: a protected DACL for the current user, first-instance creation, remote clients rejected
/// and every client's process ID checked. Each request invokes the provider once with its force-refresh flag; tokens are never logged or stored.
/// </summary>
/// <remarks>
/// One request per connection, little-endian and length-prefixed. Request: <c>u32 3</c>, <c>u8 version 1</c>,
/// <c>u8 kind 1</c>, <c>u8 flags</c> (bit 0: force refresh). Response: <c>u32 length</c>, <c>u8 version 1</c>,
/// <c>u8 status</c>; status 0 adds <c>i64 expires-unix-ms</c>, <c>u32 token-length</c> and the ASCII token.
/// </remarks>
internal sealed class ForwardingTokenServer : IDisposable
{
    internal const string EnvironmentVariable = "ARROWCOL_FORWARD_TOKEN_PIPE";
    internal const string PipePrefix = @"\\.\pipe\";
    internal const string NamePrefix = "arrowcol-token-";
    internal const byte Version = 1;
    internal const byte GetToken = 1;
    internal const byte ForceRefresh = 1;
    internal const int MaxToken = 32 * 1024;
    private const int MaxInstances = 4;
    private const int BufferSize = 4096;
    private const uint PipeAccessDuplex = 0x3;
    private const uint FileFlagOverlapped = 0x40000000;
    private const uint FileFlagFirstPipeInstance = 0x00080000;
    private const uint PipeRejectRemoteClients = 0x8;

    /// <summary>Bound for a client to be authorized, send its request and receive its response.</summary>
    internal static readonly TimeSpan ClientDeadline = TimeSpan.FromSeconds(10);

    private readonly Func<ForwardingTokenRequest, CancellationToken, ValueTask<ForwardingToken>> provider;
    private readonly TimeSpan timeout;
    private readonly Action<string>? log;
    private readonly CancellationTokenSource stop = new();
    private readonly TaskCompletionSource<Process> collector = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Task accepting;
    private int disposed;

    /// <summary>Full pipe path, passed to the collector in <see cref="EnvironmentVariable"/>.</summary>
    public string PipeName { get; }

    [SupportedOSPlatform("windows")]
    private ForwardingTokenServer(
        Func<ForwardingTokenRequest, CancellationToken, ValueTask<ForwardingToken>> provider, TimeSpan timeout, Action<string>? log, string name)
    {
        this.provider = provider;
        this.timeout = timeout;
        this.log = log;
        PipeName = PipePrefix + name;
        // Created here so a name that already exists fails start instead of serving a squatter's pipe.
        var first = CreateInstance(PipeName, first: true);
        accepting = Task.Run(() => AcceptAsync(first));
    }

    /// <summary>Creates the pipe under a fresh random name and starts accepting connections.</summary>
    /// <exception cref="Win32Exception">The pipe could not be created, for example because the name exists.</exception>
    [SupportedOSPlatform("windows")]
    public static ForwardingTokenServer Start(
        Func<ForwardingTokenRequest, CancellationToken, ValueTask<ForwardingToken>> provider, TimeSpan timeout, Action<string>? log, string? name = null) =>
        new(provider, timeout, log, name ?? NamePrefix + Convert.ToHexString(RandomNumberGenerator.GetBytes(32)).ToLowerInvariant());

    /// <summary>
    /// Admits <paramref name="process"/> as the only client. Connections that arrive earlier wait, bounded by
    /// <see cref="ClientDeadline"/>; every other process is disconnected without a response.
    /// </summary>
    public void Authorize(Process process) => collector.TrySetResult(process);

    /// <summary>Stops accepting, cancels any provider call and closes the pipe.</summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0) return;
        stop.Cancel();
        collector.TrySetCanceled();
        try
        {
            if (!accepting.Wait(ClientDeadline)) log?.Invoke("ArrowCol forwarding token pipe did not stop within its deadline");
        }
        catch (AggregateException)
        {
        }
        stop.Dispose();
    }

    [SupportedOSPlatform("windows")]
    private async Task AcceptAsync(NamedPipeServerStream listening)
    {
        var token = stop.Token;
        var failures = 0;
        try
        {
            while (!token.IsCancellationRequested)
            {
                NamedPipeServerStream connected;
                try
                {
                    await listening.WaitForConnectionAsync(token).WaitAsync(token).ConfigureAwait(false);
                    connected = listening;
                    // The next instance exists before this one closes, so the name is never free for another creator.
                    listening = CreateInstance(PipeName, first: false);
                    failures = 0;
                }
                catch (Exception error) when (!token.IsCancellationRequested && error is IOException or Win32Exception)
                {
                    log?.Invoke($"ArrowCol forwarding token pipe accept failed: {error.GetType().Name} (0x{error.HResult:X8})");
                    var broken = listening;
                    listening = CreateInstance(PipeName, first: false);
                    await broken.DisposeAsync().ConfigureAwait(false);
                    if (++failures > 3) await Task.Delay(TimeSpan.FromMilliseconds(100 * failures), token).ConfigureAwait(false);
                    continue;
                }
                await using (connected.ConfigureAwait(false))
                {
                    try
                    {
                        await ServeAsync(connected, token).ConfigureAwait(false);
                    }
                    catch (Exception error) when (error is IOException or OperationCanceledException or ObjectDisposedException)
                    {
                        if (!token.IsCancellationRequested)
                            log?.Invoke($"ArrowCol forwarding token request ended early: {error.GetType().Name}");
                    }
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        catch (Exception error)
        {
            log?.Invoke($"ArrowCol forwarding token pipe stopped: {error.GetType().Name} (0x{error.HResult:X8})");
        }
        finally
        {
            await listening.DisposeAsync().ConfigureAwait(false);
        }
    }

    private async Task ServeAsync(NamedPipeServerStream pipe, CancellationToken stopping)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(stopping);
        deadline.CancelAfter(ClientDeadline);
        if (!GetNamedPipeClientProcessId(pipe.SafePipeHandle, out var clientId))
        {
            log?.Invoke($"ArrowCol forwarding token pipe could not identify a client (error {Marshal.GetLastWin32Error()})");
            return;
        }
        Process process;
        try
        {
            process = await collector.Task.WaitAsync(deadline.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            if (!stopping.IsCancellationRequested)
                log?.Invoke($"ArrowCol forwarding token pipe rejected process {clientId}: no collector was launched");
            return;
        }
        bool admitted;
        try
        {
            admitted = clientId == (uint)process.Id && !process.HasExited;
        }
        catch (InvalidOperationException)
        {
            admitted = false;
        }
        if (!admitted)
        {
            log?.Invoke($"ArrowCol forwarding token pipe rejected process {clientId}; only the launched collector may connect");
            return;
        }
        var request = await ReadRequestAsync(pipe, deadline.Token).ConfigureAwait(false);
        byte[] response;
        if (request is not [Version, GetToken, var flags] || (flags & ~ForceRefresh) != 0)
        {
            response = Failure(TokenStatus.BadRequest);
        }
        else
        {
            if ((flags & ForceRefresh) != 0)
                log?.Invoke("ArrowCol collector requested a new forwarding token because the downstream rejected the previous one");
            response = await InvokeProviderAsync(new ForwardingTokenRequest((flags & ForceRefresh) != 0), stopping).ConfigureAwait(false);
        }
        try
        {
            using var write = CancellationTokenSource.CreateLinkedTokenSource(stopping);
            write.CancelAfter(ClientDeadline);
            await pipe.WriteAsync(response, write.Token).AsTask().WaitAsync(write.Token).ConfigureAwait(false);
            // The client closes after reading the response; waiting for that keeps it from being discarded.
            await pipe.ReadAsync(new byte[1], write.Token).AsTask().WaitAsync(write.Token).ConfigureAwait(false);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(response);
        }
    }

    /// <summary>Reads one request; <see cref="Task.WaitAsync(CancellationToken)"/> bounds reads the pipe cannot cancel.</summary>
    private static async Task<byte[]?> ReadRequestAsync(Stream pipe, CancellationToken cancellationToken)
    {
        var header = new byte[4];
        await pipe.ReadExactlyAsync(header, cancellationToken).AsTask().WaitAsync(cancellationToken).ConfigureAwait(false);
        var length = BinaryPrimitives.ReadUInt32LittleEndian(header);
        if (length is 0 or > 64) return null;
        var body = new byte[length];
        await pipe.ReadExactlyAsync(body, cancellationToken).AsTask().WaitAsync(cancellationToken).ConfigureAwait(false);
        return body;
    }

    private async Task<byte[]> InvokeProviderAsync(ForwardingTokenRequest request, CancellationToken stopping)
    {
        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(stopping);
        bounded.CancelAfter(timeout);
        ForwardingToken? token;
        try
        {
            // WaitAsync also bounds a provider that ignores its cancellation token.
            token = await provider(request, bounded.Token).AsTask().WaitAsync(bounded.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            return Failure(TokenStatus.ShuttingDown);
        }
        catch (OperationCanceledException) when (bounded.IsCancellationRequested)
        {
            log?.Invoke($"ArrowCol forwarding token provider did not return within {timeout.TotalSeconds:0.#}s");
            return Failure(TokenStatus.ProviderTimeout);
        }
        catch (Exception error)
        {
            // The exception text is caller-controlled and could carry credentials, so only its type is reported.
            log?.Invoke($"ArrowCol forwarding token provider failed with {error.GetType().FullName}");
            return Failure(TokenStatus.ProviderFailed);
        }
        if (token is null || !IsBearerToken(token.Token) || token.ExpiresOn <= DateTimeOffset.UtcNow)
        {
            log?.Invoke("ArrowCol forwarding token provider returned an empty, malformed or expired token");
            return Failure(TokenStatus.InvalidToken);
        }
        return Success(token);
    }

    /// <summary>RFC 6750 <c>b64token</c>, at most <see cref="MaxToken"/> characters.</summary>
    internal static bool IsBearerToken(string? value)
    {
        if (string.IsNullOrEmpty(value) || value.Length > MaxToken) return false;
        var body = value.AsSpan().TrimEnd('=');
        if (body.IsEmpty) return false;
        foreach (var c in body)
            if (!(char.IsAsciiLetterOrDigit(c) || c is '-' or '.' or '_' or '~' or '+' or '/')) return false;
        return true;
    }

    internal static byte[] Success(ForwardingToken token)
    {
        var length = 2 + 8 + 4 + token.Token.Length;
        var frame = new byte[4 + length];
        BinaryPrimitives.WriteUInt32LittleEndian(frame, (uint)length);
        frame[4] = Version;
        frame[5] = (byte)TokenStatus.Ok;
        BinaryPrimitives.WriteInt64LittleEndian(frame.AsSpan(6), token.ExpiresOn.ToUnixTimeMilliseconds());
        BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(14), (uint)token.Token.Length);
        Encoding.ASCII.GetBytes(token.Token, frame.AsSpan(18));
        return frame;
    }

    internal static byte[] Failure(TokenStatus status) => [2, 0, 0, 0, Version, (byte)status];

    internal enum TokenStatus : byte
    {
        Ok = 0,
        ProviderFailed = 1,
        ProviderTimeout = 2,
        InvalidToken = 3,
        BadRequest = 4,
        ShuttingDown = 5,
    }

    /// <summary>
    /// One byte-mode, overlapped instance whose protected DACL denies network logons and allows only the current user,
    /// who also owns it. Remote clients are rejected by the pipe itself.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private static NamedPipeServerStream CreateInstance(string path, bool first)
    {
        var user = WindowsIdentity.GetCurrent().User!.Value;
        var descriptor = new RawSecurityDescriptor($"O:{user}D:P(D;;GA;;;NU)(A;;GA;;;{user})");
        var binary = new byte[descriptor.BinaryLength];
        descriptor.GetBinaryForm(binary, 0);
        var pinned = GCHandle.Alloc(binary, GCHandleType.Pinned);
        SafePipeHandle handle;
        try
        {
            var attributes = new SecurityAttributes
            {
                Length = Marshal.SizeOf<SecurityAttributes>(),
                Descriptor = pinned.AddrOfPinnedObject(),
                Inherit = 0,
            };
            handle = CreateNamedPipeW(
                path, PipeAccessDuplex | FileFlagOverlapped | (first ? FileFlagFirstPipeInstance : 0), PipeRejectRemoteClients,
                MaxInstances, BufferSize, BufferSize, 0, ref attributes);
        }
        finally
        {
            pinned.Free();
        }
        if (handle.IsInvalid)
        {
            var error = new Win32Exception();
            handle.Dispose();
            throw error;
        }
        return new NamedPipeServerStream(PipeDirection.InOut, isAsync: true, isConnected: false, handle);
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct SecurityAttributes
    {
        public int Length;
        public IntPtr Descriptor;
        public int Inherit;
    }

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern SafePipeHandle CreateNamedPipeW(
        string name, uint openMode, uint pipeMode, uint maxInstances, uint outBufferSize, uint inBufferSize,
        uint defaultTimeout, ref SecurityAttributes attributes);

    [DllImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool GetNamedPipeClientProcessId(SafePipeHandle pipe, out uint clientProcessId);
}
