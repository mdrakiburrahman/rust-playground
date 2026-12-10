using System.Buffers.Binary;
using System.Diagnostics;
using System.Runtime.Versioning;
using System.IO.Pipes;
using System.Security.AccessControl;
using System.Security.Principal;
using System.Text;
using Arrowcol.Dmv;
using Xunit;

namespace Arrowcol.Sdk.Tests;

public sealed class ForwardingTokenServerTests
{
    private const string Token = "eyJ0eXAiOiJKV1QifQ.eyJzdWIiOiJzY20ifQ.c2lnbmF0dXJl";
    private static readonly byte[] GetToken = [3, 0, 0, 0, 1, 1, 0];
    private static readonly byte[] ForceRefresh = [3, 0, 0, 0, 1, 1, 1];

    private sealed record Response(byte Status, string? Token = null, DateTimeOffset? ExpiresOn = null);

    /// <summary>Sends one request as the collector does; null when the server hung up without answering.</summary>
    private static async Task<Response?> RequestAsync(string pipe, byte[] request, TimeSpan? wait = null)
    {
        using var client = new NamedPipeClientStream(".", pipe[@"\\.\pipe\".Length..], PipeDirection.InOut, PipeOptions.Asynchronous);
        using var deadline = new CancellationTokenSource(wait ?? TimeSpan.FromSeconds(30));
        await client.ConnectAsync(deadline.Token);
        await client.WriteAsync(request, deadline.Token);
        await client.FlushAsync(deadline.Token);
        var header = new byte[4];
        try
        {
            if (await client.ReadAtLeastAsync(header, 4, throwOnEndOfStream: false, deadline.Token) < 4) return null;
        }
        catch (IOException)
        {
            return null;
        }
        var body = new byte[BinaryPrimitives.ReadUInt32LittleEndian(header)];
        await client.ReadExactlyAsync(body, deadline.Token);
        Assert.Equal(1, body[0]);
        if (body[1] != 0) return new Response(body[1]);
        var expires = DateTimeOffset.FromUnixTimeMilliseconds(BinaryPrimitives.ReadInt64LittleEndian(body.AsSpan(2)));
        var length = (int)BinaryPrimitives.ReadUInt32LittleEndian(body.AsSpan(10));
        Assert.Equal(body.Length - 14, length);
        return new Response(0, Encoding.ASCII.GetString(body, 14, length), expires);
    }

    private static void RequireWindows() => Assert.SkipUnless(OperatingSystem.IsWindows(), "Named pipe security is Windows-only");

    [Fact]
    public void ForwardingTokenNeverPrintsItsValue()
    {
        var token = new ForwardingToken(Token, DateTimeOffset.UnixEpoch);
        Assert.DoesNotContain(Token, token.ToString(), StringComparison.Ordinal);
        Assert.Contains("ExpiresOn", token.ToString(), StringComparison.Ordinal);
        Assert.True(ForwardingTokenServer.IsBearerToken(Token + "=="));
        Assert.All(["", "=", "a b", "tok\u00e9n", "a\r\nb", new string('a', ForwardingTokenServer.MaxToken + 1)],
            invalid => Assert.False(ForwardingTokenServer.IsBearerToken(invalid)));
    }

    [SupportedOSPlatform("windows")]
    [Fact]
    public async Task ServesTheLaunchedProcessEvenWhenItConnectsBeforeLaunchReturns()
    {
        RequireWindows();
        var expires = DateTimeOffset.UtcNow.AddHours(1);
        var requests = new List<ForwardingTokenRequest>();
        using var server = ForwardingTokenServer.Start((request, _) =>
        {
            lock (requests) requests.Add(request);
            // As MSAL does: the cached token, or a new one when the cache must be bypassed.
            return ValueTask.FromResult(new ForwardingToken(request.ForceRefresh ? "refreshed" : Token, expires));
        }, TimeSpan.FromSeconds(5), null);
        Assert.StartsWith(@"\\.\pipe\arrowcol-token-", server.PipeName, StringComparison.Ordinal);

        var early = RequestAsync(server.PipeName, GetToken);
        await Task.Delay(200, TestContext.Current.CancellationToken);
        Assert.False(early.IsCompleted, "a connection waits until the collector's process is known");
        server.Authorize(Process.GetCurrentProcess());
        var response = await early;
        Assert.Equal(new Response(0, Token, DateTimeOffset.FromUnixTimeMilliseconds(expires.ToUnixTimeMilliseconds())), response);
        Assert.Equal(new Response(0, "refreshed", response!.ExpiresOn), await RequestAsync(server.PipeName, ForceRefresh));
        lock (requests) Assert.Equal([new(false), new(true)], requests);
    }

    [SupportedOSPlatform("windows")]
    [Fact]
    public async Task RejectsEveryProcessButTheLaunchedCollector()
    {
        RequireWindows();
        var logged = new List<string>();
        var calls = 0;
        using var other = Process.Start(new ProcessStartInfo("cmd.exe", "/c ping -n 30 127.0.0.1 >nul") { CreateNoWindow = true, UseShellExecute = false })!;
        try
        {
            using var server = ForwardingTokenServer.Start((_, _) =>
            {
                Interlocked.Increment(ref calls);
                return ValueTask.FromResult(new ForwardingToken(Token, DateTimeOffset.UtcNow.AddHours(1)));
            }, TimeSpan.FromSeconds(5), message => { lock (logged) logged.Add(message); });
            server.Authorize(other);

            Assert.Null(await RequestAsync(server.PipeName, GetToken));
            Assert.Equal(0, calls);
            lock (logged) Assert.Contains(logged, line => line.Contains($"rejected process {Environment.ProcessId}", StringComparison.Ordinal));
        }
        finally
        {
            other.Kill();
        }
    }

    [SupportedOSPlatform("windows")]
    [Fact]
    public void PipeIsPrivateToTheCurrentUserAndCannotBeSquatted()
    {
        RequireWindows();
        using var server = ForwardingTokenServer.Start((_, _) => throw new InvalidOperationException(), TimeSpan.FromSeconds(5), null);
        var name = server.PipeName[@"\\.\pipe\".Length..];
        using (var client = new NamedPipeClientStream(".", name, PipeDirection.InOut))
        {
            client.Connect(5000);
            var security = client.GetAccessControl();
            var user = WindowsIdentity.GetCurrent().User!;
            Assert.True(security.AreAccessRulesProtected, "inherited ACEs must not apply");
            Assert.Equal(user, security.GetOwner(typeof(SecurityIdentifier)));
            var rules = security.GetAccessRules(true, true, typeof(SecurityIdentifier)).Cast<PipeAccessRule>()
                .Select(rule => ((SecurityIdentifier)rule.IdentityReference, rule.AccessControlType)).ToArray();
            var expected = new (SecurityIdentifier, AccessControlType)[]
            {
                (new SecurityIdentifier(WellKnownSidType.NetworkSid, null), AccessControlType.Deny),
                (user, AccessControlType.Allow),
            };
            Assert.Equal(expected, rules);
        }
        var squat = Assert.Throws<System.ComponentModel.Win32Exception>(() =>
            ForwardingTokenServer.Start((_, _) => default, TimeSpan.FromSeconds(1), null, name));
        Assert.Equal(5, squat.NativeErrorCode);
    }

    public static TheoryData<string, byte> ProviderFailures => new()
    {
        { "throws", 1 },
        { "cancellable-timeout", 2 },
        { "ignores-cancellation", 2 },
        { "expired", 3 },
        { "malformed", 3 },
        { "null", 3 },
    };

    [SupportedOSPlatform("windows")]
    [Theory]
    [MemberData(nameof(ProviderFailures))]
    public async Task ProviderFailuresAnswerWithAnErrorCodeAndNoDetail(string failure, byte status)
    {
        RequireWindows();
        var logged = new List<string>();
        using var server = ForwardingTokenServer.Start(async (_, cancellation) =>
        {
            switch (failure)
            {
                case "throws": throw new InvalidOperationException($"credential {Token} rejected");
                case "cancellable-timeout": await Task.Delay(Timeout.Infinite, cancellation); break;
                case "ignores-cancellation": await Task.Delay(TimeSpan.FromSeconds(5), CancellationToken.None); break;
                case "expired": return new ForwardingToken(Token, DateTimeOffset.UtcNow.AddSeconds(-1));
                case "malformed": return new ForwardingToken("Bearer " + Token, DateTimeOffset.UtcNow.AddHours(1));
            }
            return null!;
        }, TimeSpan.FromMilliseconds(300), message => { lock (logged) logged.Add(message); });
        server.Authorize(Process.GetCurrentProcess());

        var clock = Stopwatch.StartNew();
        Assert.Equal(new Response(status), await RequestAsync(server.PipeName, GetToken));
        Assert.True(clock.Elapsed < TimeSpan.FromSeconds(4), $"the provider timeout bounds the request: {clock.Elapsed}");
        lock (logged)
        {
            Assert.NotEmpty(logged);
            Assert.All(logged, line => Assert.DoesNotContain(Token, line, StringComparison.Ordinal));
        }
        if (failure == "throws") lock (logged) Assert.Contains(logged, line => line.Contains(nameof(InvalidOperationException), StringComparison.Ordinal));
    }

    [SupportedOSPlatform("windows")]
    [Fact]
    public async Task MalformedRequestsAreRefused()
    {
        RequireWindows();
        var calls = 0;
        using var server = ForwardingTokenServer.Start((_, _) =>
        {
            Interlocked.Increment(ref calls);
            return ValueTask.FromResult(new ForwardingToken(Token, DateTimeOffset.UtcNow.AddHours(1)));
        }, TimeSpan.FromSeconds(5), null);
        server.Authorize(Process.GetCurrentProcess());
        foreach (var request in new byte[][] { [3, 0, 0, 0, 2, 1, 0], [3, 0, 0, 0, 1, 2, 0], [3, 0, 0, 0, 1, 1, 2], [2, 0, 0, 0, 1, 1] })
            Assert.Equal(new Response(4), await RequestAsync(server.PipeName, request));
        Assert.Equal(0, calls);
    }

    [SupportedOSPlatform("windows")]
    [Fact]
    public async Task DisposeCancelsTheProviderAndRemovesThePipe()
    {
        RequireWindows();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var server = ForwardingTokenServer.Start(async (_, cancellation) =>
        {
            started.TrySetResult();
            try
            {
                await Task.Delay(Timeout.Infinite, cancellation);
            }
            finally
            {
                cancelled.TrySetResult();
            }
            return null!;
        }, TimeSpan.FromMinutes(1), null);
        server.Authorize(Process.GetCurrentProcess());
        var pending = RequestAsync(server.PipeName, GetToken);
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        var clock = Stopwatch.StartNew();
        server.Dispose();
        Assert.True(clock.Elapsed < TimeSpan.FromSeconds(5), $"Dispose was not prompt: {clock.Elapsed}");
        await cancelled.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.True(await pending is null or { Status: 5 });
        using var late = new NamedPipeClientStream(".", server.PipeName[@"\\.\pipe\".Length..], PipeDirection.InOut);
        Assert.ThrowsAny<Exception>(() => late.Connect(200));
        server.Dispose();
    }
}
