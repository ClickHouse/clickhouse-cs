using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Authentication;
using ClickHouse.Driver.Tests.Utilities;

namespace ClickHouse.Driver.Tests.Authentication;

public class CredentialsCacheTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);

    private DateTimeOffset now;

    [SetUp]
    public void SetUp() => now = Start;

    /// <summary>
    /// A provider that records each call and returns the next credentials from <see cref="Next"/>.
    /// </summary>
    private sealed class FakeProvider : IClickHouseCredentialsProvider
    {
        private readonly ConcurrentQueue<ClickHouseCredentialsRequest> requests = new();

        public Func<int, CancellationToken, Task<ClickHouseCredentials>> Next { get; set; }

        public ConcurrentBag<CancellationToken> Tokens { get; } = new();

        public IReadOnlyList<ClickHouseCredentialsRefreshReason> Reasons => requests.Select(r => r.Reason).ToList();

        public int Calls => requests.Count;

        public async ValueTask<ClickHouseCredentials> GetCredentialsAsync(ClickHouseCredentialsRequest request, CancellationToken token)
        {
            requests.Enqueue(request);
            Tokens.Add(token);
            return await Next(requests.Count, token).ConfigureAwait(false);
        }
    }

    private CredentialsCache CreateCache(FakeProvider provider, Action<Exception> onBackgroundRefreshFailed = null)
        => new(provider, onBackgroundRefreshFailed, () => now);

    private ClickHouseCredentials Bearer(int n, TimeSpan lifetime) => ClickHouseCredentials.CreateBearer($"token-{n}", now + lifetime);

    [Test]
    public async Task GetAsync_CredentialsWithoutExpiry_CallsProviderEachTime()
    {
        var provider = new FakeProvider { Next = (n, _) => Task.FromResult(ClickHouseCredentials.CreateBasic("user", $"password-{n}")) };
        using var cache = CreateCache(provider);

        var first = await cache.GetAsync(CancellationToken.None);
        var second = await cache.GetAsync(CancellationToken.None);
        var third = await cache.GetAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(new[] { first.Password, second.Password, third.Password }, Is.EqualTo(new[] { "password-1", "password-2", "password-3" }));
            Assert.That(provider.Reasons, Is.EqualTo(new[]
            {
                ClickHouseCredentialsRefreshReason.Initial,
                ClickHouseCredentialsRefreshReason.Expiring,
                ClickHouseCredentialsRefreshReason.Expiring,
            }));
        });
    }

    [Test]
    public async Task GetAsync_JwtWithExpClaim_IsCachedUntilItExpires()
    {
        var exp = (now + TimeSpan.FromHours(1)).ToUnixTimeSeconds();
        var provider = new FakeProvider
        {
            Next = (n, _) => Task.FromResult(ClickHouseCredentials.CreateBearer(ClickHouseCredentialsTests.Jwt($"{{\"n\":{n},\"exp\":{exp}}}"))),
        };
        using var cache = CreateCache(provider);

        var first = await cache.GetAsync(CancellationToken.None);
        now += TimeSpan.FromMinutes(50);
        var second = await cache.GetAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(second, Is.SameAs(first));
            Assert.That(provider.Calls, Is.EqualTo(1));
        });
    }

    [Test]
    public async Task GetAsync_CredentialsExpiringSoon_ReturnsCachedAndStartsOneBackgroundRefresh()
    {
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var refreshStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new FakeProvider();
        provider.Next = async (n, _) =>
        {
            if (n == 1)
                return Bearer(1, TimeSpan.FromHours(1));
            refreshStarted.TrySetResult(true);
            await release.Task;
            return Bearer(n, TimeSpan.FromHours(1));
        };
        using var cache = CreateCache(provider);
        var original = await cache.GetAsync(CancellationToken.None);

        // 30 s before the expiry: inside the 60 s refresh window, outside the 10 s expired margin.
        now = original.EffectiveExpiresAt.Value - TimeSpan.FromSeconds(30);
        var duringRefresh = new[]
        {
            await cache.GetAsync(CancellationToken.None),
            await cache.GetAsync(CancellationToken.None),
            await cache.GetAsync(CancellationToken.None),
        };
        await refreshStarted.Task.WaitAsync(Timeout);
        release.SetResult(true);
        var refreshed = await WaitForAsync(cache, c => !ReferenceEquals(c, original));

        Assert.Multiple(() =>
        {
            Assert.That(duringRefresh, Is.All.SameAs(original));
            Assert.That(refreshed.BearerToken, Is.EqualTo("token-2"));
            Assert.That(provider.Calls, Is.EqualTo(2));
            Assert.That(provider.Reasons[1], Is.EqualTo(ClickHouseCredentialsRefreshReason.Expiring));
        });
    }

    [TestCase(15, false)]
    [TestCase(21, true)]
    public async Task GetAsync_ShortLifetime_RefreshWindowIsHalfTheLifetime(int secondsAfterFetch, bool expectRefresh)
    {
        var refreshed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new FakeProvider();
        provider.Next = (n, _) =>
        {
            if (n > 1)
                refreshed.TrySetResult(true);
            return Task.FromResult(Bearer(n, TimeSpan.FromSeconds(40)));
        };
        using var cache = CreateCache(provider);
        await cache.GetAsync(CancellationToken.None);

        // Lifetime 40 s: the refresh window is 20 s, so the refresh starts 20 s after the fetch.
        now += TimeSpan.FromSeconds(secondsAfterFetch);
        await cache.GetAsync(CancellationToken.None);

        if (expectRefresh)
        {
            await refreshed.Task.WaitAsync(Timeout);
        }
        else
        {
            // A refresh would run on another thread: give it the time to show.
            await Task.Delay(200);
        }

        Assert.That(provider.Calls, Is.EqualTo(expectRefresh ? 2 : 1));
    }

    [Test]
    public async Task GetAsync_CredentialsExpired_WaitsForNewCredentials()
    {
        var provider = new FakeProvider { Next = (n, _) => Task.FromResult(Bearer(n, TimeSpan.FromHours(1))) };
        using var cache = CreateCache(provider);
        var original = await cache.GetAsync(CancellationToken.None);

        // 5 s before the expiry is inside the 10 s expired margin.
        now = original.EffectiveExpiresAt.Value - TimeSpan.FromSeconds(5);
        var current = await cache.GetAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(current.BearerToken, Is.EqualTo("token-2"));
            Assert.That(provider.Reasons, Is.EqualTo(new[] { ClickHouseCredentialsRefreshReason.Initial, ClickHouseCredentialsRefreshReason.Expiring }));
        });
    }

    [Test]
    public async Task GetAsync_FiftyParallelCallers_CallProviderOnce()
    {
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new FakeProvider();
        provider.Next = async (n, _) =>
        {
            await release.Task;
            return Bearer(n, TimeSpan.FromHours(1));
        };
        using var cache = CreateCache(provider);

        var entered = 0;
        var callers = Enumerable.Range(0, 50)
            .Select(_ => Task.Run(async () =>
            {
                // GetAsync decides synchronously whether to join the running call.
                var result = cache.GetAsync(CancellationToken.None);
                Interlocked.Increment(ref entered);
                return await result;
            }))
            .ToArray();
        while (Volatile.Read(ref entered) < 50)
        {
            await Task.Delay(5);
        }

        release.SetResult(true);
        var results = await Task.WhenAll(callers).WaitAsync(Timeout);

        Assert.Multiple(() =>
        {
            Assert.That(provider.Calls, Is.EqualTo(1));
            Assert.That(results, Is.All.SameAs(results[0]));
        });
    }

    [Test]
    public async Task GetAsync_BackgroundRefreshFails_KeepsCachedCredentialsAndWaitsBeforeTheNextTry()
    {
        var failure = new InvalidOperationException("identity provider down");
        var reported = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new FakeProvider
        {
            Next = (n, _) => n == 1 ? Task.FromResult(Bearer(1, TimeSpan.FromHours(1))) : Task.FromException<ClickHouseCredentials>(failure),
        };
        using var cache = CreateCache(provider, ex => reported.TrySetResult(ex));
        var original = await cache.GetAsync(CancellationToken.None);
        now = original.EffectiveExpiresAt.Value - TimeSpan.FromSeconds(30);

        var duringFailure = await cache.GetAsync(CancellationToken.None);
        var reportedException = await reported.Task.WaitAsync(Timeout);
        var beforeBackoffEnds = await cache.GetAsync(CancellationToken.None);
        var callsBeforeBackoffEnds = provider.Calls;
        now += CredentialsCache.FailedRefreshBackoff;
        var afterBackoff = await cache.GetAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(new[] { duringFailure, beforeBackoffEnds, afterBackoff }, Is.All.SameAs(original));
            Assert.That(reportedException, Is.SameAs(failure));
            Assert.That(callsBeforeBackoffEnds, Is.EqualTo(2));
        });
        await WaitForCallsAsync(provider, 3);
    }

    [Test]
    public void GetAsync_RefreshThatACallerWaitsForFails_ThrowsTheProviderException()
    {
        var failure = new InvalidOperationException("identity provider down");
        var provider = new FakeProvider { Next = (_, _) => Task.FromException<ClickHouseCredentials>(failure) };
        using var cache = CreateCache(provider);

        var thrown = Assert.ThrowsAsync<InvalidOperationException>(async () => await cache.GetAsync(CancellationToken.None));

        Assert.That(thrown, Is.SameAs(failure));
    }

    [Test]
    public void GetAsync_ProviderThrowsSynchronously_ThrowsTheProviderException()
    {
        var failure = new InvalidOperationException("bad configuration");
        using var cache = new CredentialsCache(new FuncCredentialsProvider((_, _) => throw failure), utcNow: () => now);

        var thrown = Assert.ThrowsAsync<InvalidOperationException>(async () => await cache.GetAsync(CancellationToken.None));

        Assert.That(thrown, Is.SameAs(failure));
    }

    [Test]
    public async Task GetAsync_CancelledCaller_DoesNotCancelTheSharedRefresh()
    {
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new FakeProvider();
        provider.Next = async (n, _) =>
        {
            await release.Task;
            return Bearer(n, TimeSpan.FromHours(1));
        };
        using var cache = CreateCache(provider);
        using var cancelled = new CancellationTokenSource();

        var cancelledCaller = cache.GetAsync(cancelled.Token).AsTask();
        var otherCaller = cache.GetAsync(CancellationToken.None).AsTask();
        cancelled.Cancel();

        Assert.ThrowsAsync<TaskCanceledException>(async () => await cancelledCaller);
        release.SetResult(true);
        var result = await otherCaller.WaitAsync(Timeout);

        Assert.Multiple(() =>
        {
            Assert.That(result.BearerToken, Is.EqualTo("token-1"));
            Assert.That(provider.Calls, Is.EqualTo(1));
            Assert.That(provider.Tokens.Single().IsCancellationRequested, Is.False);
        });
    }

    [Test]
    public async Task GetAsync_ProviderBlocksBeforeItsFirstAwait_CancelledCallerStopsWaiting()
    {
        using var release = new ManualResetEventSlim();
        var provider = new FakeProvider();
        provider.Next = (n, _) =>
        {
            release.Wait(Timeout);
            return Task.FromResult(Bearer(n, TimeSpan.FromHours(1)));
        };
        using var cache = CreateCache(provider);
        using var cancelled = new CancellationTokenSource();

        try
        {
            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            var caller = cache.GetAsync(cancelled.Token).AsTask();
            cancelled.Cancel();

            Assert.ThrowsAsync<TaskCanceledException>(async () => await caller.WaitAsync(Timeout));
            Assert.That(stopwatch.Elapsed, Is.LessThan(Timeout / 2));
        }
        finally
        {
            release.Set();
        }

        // The shared call goes on, and its result serves the next caller.
        var result = await cache.GetAsync(CancellationToken.None).AsTask().WaitAsync(Timeout);
        Assert.Multiple(() =>
        {
            Assert.That(result.BearerToken, Is.EqualTo("token-1"));
            Assert.That(provider.Calls, Is.EqualTo(1));
        });
    }

    [TestCase(3539, 1, TestName = "RefreshIfExpiring_ExpiryMoreThan60SecondsAway_DoesNotCallTheProvider")]
    [TestCase(3540, 2, TestName = "RefreshIfExpiring_ExpiryIn60Seconds_CallsTheProviderOnce")]
    [TestCase(3590, 1, TestName = "RefreshIfExpiring_AlreadyExpired_LeavesTheCallToTheNextUse")]
    public async Task RefreshIfExpiring(int secondsAfterFetch, int expectedCalls)
    {
        var release = new TaskCompletionSource<ClickHouseCredentials>(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new FakeProvider();
        provider.Next = (n, _) => n == 1 ? Task.FromResult(Bearer(n, TimeSpan.FromHours(1))) : release.Task;
        using var cache = CreateCache(provider);
        await cache.GetAsync(CancellationToken.None);

        now = Start.AddSeconds(secondsAfterFetch);
        cache.RefreshIfExpiring();
        cache.RefreshIfExpiring();

        Assert.That(() => provider.Calls, Is.EqualTo(expectedCalls).After(expectedCalls == 1 ? 200 : 10_000, 10));
        release.SetResult(Bearer(2, TimeSpan.FromHours(1)));
    }

    [Test]
    public void RefreshIfExpiring_NothingCachedOrDisposed_DoesNothing()
    {
        var provider = new FakeProvider { Next = (n, _) => Task.FromResult(Bearer(n, TimeSpan.FromHours(1))) };
        var cache = CreateCache(provider);

        cache.RefreshIfExpiring();
        cache.Dispose();
        cache.RefreshIfExpiring();

        Assert.That(provider.Calls, Is.Zero);
    }

    [Test]
    public async Task Invalidate_SameToken_NextCallAsksWithReasonRejected([Values] bool sameInstance)
    {
        var provider = new FakeProvider { Next = (n, _) => Task.FromResult(Bearer(n, TimeSpan.FromHours(1))) };
        using var cache = CreateCache(provider);
        var rejected = await cache.GetAsync(CancellationToken.None);

        // The server rejects a token, not an instance: another instance with the same token counts too.
        cache.Invalidate(sameInstance ? rejected : ClickHouseCredentials.CreateBearer(rejected.BearerToken, rejected.ExpiresAt));
        var replacement = await cache.GetAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(replacement.BearerToken, Is.EqualTo("token-2"));
            Assert.That(provider.Reasons, Is.EqualTo(new[] { ClickHouseCredentialsRefreshReason.Initial, ClickHouseCredentialsRefreshReason.Rejected }));
        });
    }

    [Test]
    public async Task Invalidate_BackgroundRefreshStoredTheSameToken_NextCallAsksWithReasonRejected([Values] bool sameInstance)
    {
        var expiry = now + TimeSpan.FromHours(1);
        var shared = ClickHouseCredentials.CreateBearer("token-1", expiry);
        var provider = new FakeProvider
        {
            Next = (n, _) => Task.FromResult(n switch
            {
                // The background refresh gets the same token again, as from a provider that caches its token.
                <= 2 => sameInstance ? shared : ClickHouseCredentials.CreateBearer("token-1", expiry),
                _ => ClickHouseCredentials.CreateBearer($"token-{n - 1}", expiry + TimeSpan.FromHours(1)),
            }),
        };
        using var cache = CreateCache(provider);
        var rejected = await cache.GetAsync(CancellationToken.None);

        // 30 s before the expiry: the cache stores a new copy of token-1 before the rejection of the old one comes.
        now = expiry - TimeSpan.FromSeconds(30);
        cache.RefreshIfExpiring();
        var refreshed = await WaitForAsync(cache, c => !ReferenceEquals(c, rejected));
        cache.Invalidate(rejected);
        var replacement = await cache.GetAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(refreshed, Is.Not.SameAs(rejected));
            Assert.That(refreshed.BearerToken, Is.EqualTo("token-1"));
            Assert.That(replacement.BearerToken, Is.EqualTo("token-2"));
            Assert.That(provider.Reasons, Is.EqualTo(new[]
            {
                ClickHouseCredentialsRefreshReason.Initial,
                ClickHouseCredentialsRefreshReason.Expiring,
                ClickHouseCredentialsRefreshReason.Rejected,
            }));
        });
    }

    [Test]
    public async Task Invalidate_ManyRejectionsOfTheSameCredentials_CauseOneRefresh()
    {
        var provider = new FakeProvider { Next = (n, _) => Task.FromResult(Bearer(n, TimeSpan.FromHours(1))) };
        using var cache = CreateCache(provider);
        var rejected = await cache.GetAsync(CancellationToken.None);

        cache.Invalidate(rejected);
        var replacement = await cache.GetAsync(CancellationToken.None);
        cache.Invalidate(rejected);
        cache.Invalidate(rejected);
        var afterLateRejections = await cache.GetAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(afterLateRejections, Is.SameAs(replacement));
            Assert.That(provider.Calls, Is.EqualTo(2));
        });
    }

    // Requests in flight hold the credentials of several provider calls when the expiry is not known.
    [TestCase(new[] { 0, 0, 0, 0 }, TestName = "Invalidate_ParallelRejectionsOfOneProviderCall_CauseOneRefresh")]
    [TestCase(new[] { 0, 0, 1, 1 }, TestName = "Invalidate_ParallelRejectionsOfTwoProviderCalls_CauseOneRefresh")]
    [TestCase(new[] { 0, 1, 0, 1 }, TestName = "Invalidate_AlternatingRejectionsOfTwoProviderCalls_CauseOneRefresh")]
    public async Task Invalidate_PasswordRotates_CausesOneRefresh(int[] rejectionOrder)
    {
        var provider = new FakeProvider { Next = (n, _) => Task.FromResult(ClickHouseCredentials.CreateBasic("user", n <= 2 ? "old" : "new")) };
        using var cache = CreateCache(provider);
        var old = new[] { await cache.GetAsync(CancellationToken.None), await cache.GetAsync(CancellationToken.None) };

        // Each request reports its rejection and asks again before the next one does.
        foreach (var index in rejectionOrder)
        {
            cache.Invalidate(old[index]);
            await cache.GetAsync(CancellationToken.None);
        }

        Assert.That(provider.Reasons.Count(reason => reason == ClickHouseCredentialsRefreshReason.Rejected), Is.EqualTo(1));
    }

    [Test]
    public async Task Invalidate_ReplacementIsRejectedToo_CausesAnotherRefresh([Values] bool expiryKnown, [Values] bool sameInstance)
    {
        ClickHouseCredentials Create() => ClickHouseCredentials.CreateBearer("revoked", expiryKnown ? now.AddHours(1) : null);
        var shared = Create();
        var provider = new FakeProvider { Next = (_, _) => Task.FromResult(sameInstance ? shared : Create()) };
        using var cache = CreateCache(provider);
        var first = await cache.GetAsync(CancellationToken.None);

        cache.Invalidate(first);
        var second = await cache.GetAsync(CancellationToken.None);
        cache.Invalidate(first);
        cache.Invalidate(second);
        await cache.GetAsync(CancellationToken.None);

        Assert.That(provider.Reasons, Is.EqualTo(new[]
        {
            ClickHouseCredentialsRefreshReason.Initial,
            ClickHouseCredentialsRefreshReason.Rejected,
            ClickHouseCredentialsRefreshReason.Rejected,
        }));
    }

    [Test]
    public async Task Invalidate_TokenThatABackgroundRefreshReplaced_KeepsTheNewToken()
    {
        var provider = new FakeProvider { Next = (n, _) => Task.FromResult(Bearer(n, TimeSpan.FromHours(1))) };
        using var cache = CreateCache(provider);
        var replaced = await cache.GetAsync(CancellationToken.None);
        now = replaced.EffectiveExpiresAt.Value - TimeSpan.FromSeconds(30);
        cache.RefreshIfExpiring();
        Assert.That(() => cache.GetAsync(CancellationToken.None).AsTask().Result.BearerToken, Is.EqualTo("token-2").After(10_000, 10));
        var current = await cache.GetAsync(CancellationToken.None);

        cache.Invalidate(replaced);
        Assert.That(await cache.GetAsync(CancellationToken.None), Is.SameAs(current));

        cache.Invalidate(current);
        await cache.GetAsync(CancellationToken.None);
        Assert.That(provider.Reasons, Is.EqualTo(new[]
        {
            ClickHouseCredentialsRefreshReason.Initial,
            ClickHouseCredentialsRefreshReason.Expiring,
            ClickHouseCredentialsRefreshReason.Rejected,
        }));
    }

    [Test]
    public async Task Invalidate_CredentialsWithoutExpiry_NextCallAsksWithReasonRejected()
    {
        var provider = new FakeProvider { Next = (n, _) => Task.FromResult(ClickHouseCredentials.CreateBasic("user", $"password-{n}")) };
        using var cache = CreateCache(provider);
        var rejected = await cache.GetAsync(CancellationToken.None);

        cache.Invalidate(rejected);
        await cache.GetAsync(CancellationToken.None);

        Assert.That(provider.Reasons[1], Is.EqualTo(ClickHouseCredentialsRefreshReason.Rejected));
    }

    [TestCase(516, true, TestName = "IsRejection_AuthenticationFailed_IsTrue")]
    [TestCase(194, true, TestName = "IsRejection_RequiredPassword_IsTrue")]
    [TestCase(767, false, TestName = "IsRejection_RequiredSecondFactor_IsFalse")]
    [TestCase(60, false, TestName = "IsRejection_UnknownTable_IsFalse")]
    [TestCase(-1, false, TestName = "IsRejection_NoErrorCode_IsFalse")]
    public void IsRejection(int errorCode, bool expected)
        => Assert.That(CredentialsCache.IsRejection(errorCode), Is.EqualTo(expected));

    [Test]
    public async Task Invalidate_OlderCredentialsWithoutExpiry_NextCallAsksWithReasonRejected()
    {
        var provider = new FakeProvider { Next = (n, _) => Task.FromResult(ClickHouseCredentials.CreateBasic("user", $"password-{n}")) };
        using var cache = CreateCache(provider);
        var first = await cache.GetAsync(CancellationToken.None);
        await cache.GetAsync(CancellationToken.None);

        // Each request has its own credentials without an expiry, so a rejection of the older one counts too.
        cache.Invalidate(first);
        await cache.GetAsync(CancellationToken.None);

        Assert.That(provider.Reasons[2], Is.EqualTo(ClickHouseCredentialsRefreshReason.Rejected));
    }

    [Test]
    public async Task GetAsync_RejectionWhileARefreshRuns_CallsProviderAgainAfterItWithReasonRejected()
    {
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var refreshStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var running = 0;
        var maxRunning = 0;
        var provider = new FakeProvider();
        provider.Next = async (n, _) =>
        {
            var nowRunning = Interlocked.Increment(ref running);
            InterlockedMax(ref maxRunning, nowRunning);
            try
            {
                if (n == 2)
                {
                    refreshStarted.TrySetResult(true);
                    await release.Task;
                }

                return Bearer(n, TimeSpan.FromHours(1));
            }
            finally
            {
                Interlocked.Decrement(ref running);
            }
        };
        using var cache = CreateCache(provider);
        var rejected = await cache.GetAsync(CancellationToken.None);
        now = rejected.EffectiveExpiresAt.Value - TimeSpan.FromSeconds(30);
        await cache.GetAsync(CancellationToken.None); // starts the background refresh (call 2)
        await refreshStarted.Task.WaitAsync(Timeout);

        cache.Invalidate(rejected);
        var retry = cache.GetAsync(CancellationToken.None).AsTask();
        release.SetResult(true);
        var replacement = await retry.WaitAsync(Timeout);
        var next = await cache.GetAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(replacement.BearerToken, Is.EqualTo("token-3"));
            Assert.That(next, Is.SameAs(replacement));
            Assert.That(provider.Reasons, Is.EqualTo(new[]
            {
                ClickHouseCredentialsRefreshReason.Initial,
                ClickHouseCredentialsRefreshReason.Expiring,
                ClickHouseCredentialsRefreshReason.Rejected,
            }));
            Assert.That(maxRunning, Is.EqualTo(1));
        });
    }

    [Test]
    public async Task GetAsync_RefreshThatStartedBeforeARejection_DoesNotKeepItsResult()
    {
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var refreshStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var refreshReturned = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        ClickHouseCredentials first = null;
        var provider = new FakeProvider();
        provider.Next = async (n, _) =>
        {
            if (n == 1)
                return first = Bearer(1, TimeSpan.FromHours(1));
            if (n == 2)
            {
                // A provider with its own cache: it gives the same credentials until it is told they were rejected.
                refreshStarted.TrySetResult(true);
                await release.Task;
                refreshReturned.TrySetResult(true);
                return first;
            }

            return Bearer(n, TimeSpan.FromHours(1));
        };
        using var cache = CreateCache(provider);
        var rejected = await cache.GetAsync(CancellationToken.None);
        now = first.EffectiveExpiresAt.Value - TimeSpan.FromSeconds(30);
        await cache.GetAsync(CancellationToken.None); // starts the background refresh (call 2)
        await refreshStarted.Task.WaitAsync(Timeout);

        cache.Invalidate(rejected);
        release.SetResult(true);
        await refreshReturned.Task.WaitAsync(Timeout);
        await Task.Delay(100); // let call 2 finish
        var current = await cache.GetAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(current.BearerToken, Is.EqualTo("token-3"));
            Assert.That(provider.Reasons.Last(), Is.EqualTo(ClickHouseCredentialsRefreshReason.Rejected));
        });
    }

    // The result of a call that a rejection overtook can be the rejected credentials, so its waiters do not get it:
    // they get the result of the next call, which has the reason Rejected. With anotherCallerFirst, a caller that came
    // after the rejection has already started that call, and the waiters join it.
    [Test]
    public async Task GetAsync_RejectionWhileACallerWaits_CallerGetsTheResultOfTheNextCall([Values] bool expiryKnown, [Values] bool anotherCallerFirst)
    {
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondCallStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        ClickHouseCredentials first = null;
        var provider = new FakeProvider();
        provider.Next = async (n, _) =>
        {
            if (n == 2)
            {
                // A provider with its own cache: it gives the same credentials until it is told they were rejected.
                secondCallStarted.TrySetResult(true);
                await release.Task;
                return first;
            }

            var credentials = expiryKnown ? Bearer(n, TimeSpan.FromHours(1)) : ClickHouseCredentials.CreateBasic("user", $"password-{n}");
            first ??= credentials;
            return credentials;
        };
        using var cache = CreateCache(provider);
        var rejected = await cache.GetAsync(CancellationToken.None);
        if (expiryKnown)
            now = rejected.EffectiveExpiresAt.Value - TimeSpan.FromSeconds(5); // expired: a caller waits for a new token
        var waiting = cache.GetAsync(CancellationToken.None).AsTask(); // starts call 2 and waits for it
        await secondCallStarted.Task.WaitAsync(Timeout);

        cache.Invalidate(rejected);
        var later = anotherCallerFirst ? cache.GetAsync(CancellationToken.None).AsTask() : null;
        release.SetResult(true);
        var result = await waiting.WaitAsync(Timeout);
        var laterResult = later is null ? null : await later.WaitAsync(Timeout);

        Assert.Multiple(() =>
        {
            Assert.That(expiryKnown ? result.BearerToken : result.Password, Is.EqualTo(expiryKnown ? "token-3" : "password-3"));
            if (anotherCallerFirst)
                Assert.That(laterResult, Is.SameAs(result));
            Assert.That(provider.Reasons, Is.EqualTo(new[]
            {
                ClickHouseCredentialsRefreshReason.Initial,
                ClickHouseCredentialsRefreshReason.Expiring,
                ClickHouseCredentialsRefreshReason.Rejected,
            }));
        });
    }

    // The waiters of a call that a rejection overtook get the error of the next call when that call fails.
    [Test]
    public async Task GetAsync_RejectionWhileACallerWaitsAndTheNextCallFails_CallerGetsTheError([Values] bool expiryKnown)
    {
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondCallStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new FakeProvider();
        provider.Next = async (n, _) =>
        {
            if (n == 3)
                throw new InvalidOperationException("provider failed at call 3");
            if (n == 2)
            {
                secondCallStarted.TrySetResult(true);
                await release.Task;
            }

            return expiryKnown ? Bearer(n, TimeSpan.FromHours(1)) : ClickHouseCredentials.CreateBasic("user", $"password-{n}");
        };
        using var cache = CreateCache(provider);
        var rejected = await cache.GetAsync(CancellationToken.None);
        if (expiryKnown)
            now = rejected.EffectiveExpiresAt.Value - TimeSpan.FromSeconds(5); // expired: a caller waits for a new token
        var waiting = cache.GetAsync(CancellationToken.None).AsTask(); // starts call 2 and waits for it
        await secondCallStarted.Task.WaitAsync(Timeout);

        cache.Invalidate(rejected);
        release.SetResult(true);

        var thrown = Assert.ThrowsAsync<InvalidOperationException>(async () => await waiting.WaitAsync(Timeout));
        Assert.Multiple(() =>
        {
            Assert.That(thrown.Message, Is.EqualTo("provider failed at call 3"));
            Assert.That(provider.Reasons, Is.EqualTo(new[]
            {
                ClickHouseCredentialsRefreshReason.Initial,
                ClickHouseCredentialsRefreshReason.Expiring,
                ClickHouseCredentialsRefreshReason.Rejected,
            }));
        });
    }

    // Nobody waits for the call that a rejection overtook: its only caller stopped waiting, or it is a background
    // refresh. The error of the next call then must not reach TaskScheduler.UnobservedTaskException.
    [TestCase(false, TestName = "GetAsync_RejectionOvertakesACallWhoseCallerStoppedWaiting_NextCallFails_ErrorIsObserved")]
    [TestCase(true, TestName = "GetAsync_RejectionOvertakesABackgroundRefresh_NextCallFails_ErrorIsObserved")]
    public async Task GetAsync_RejectionOvertakesACallThatNobodyWaitsFor_NextCallFails_ErrorIsObserved(bool background)
    {
        string providerError = $"provider failed {Guid.NewGuid():N}";
        var provider = new FakeProvider();
        var calls = new OvertakenCall(this, provider, thirdCall: () => throw new InvalidOperationException(providerError));

        var unobserved = await UnobservedErrorsAsync(async () =>
        {
            using var cache = CreateCache(provider, onBackgroundRefreshFailed: _ => { });
            await calls.RunAsync(cache, background, dispose: false);
            await calls.ThirdCallStarted.WaitAsync(Timeout);

            // The error goes from call 3 to the waiters of call 2 after the provider returns.
            await Task.Delay(200);
        });

        Assert.Multiple(() =>
        {
            Assert.That(unobserved, Has.None.Contains(providerError));
            Assert.That(provider.Reasons, Is.EqualTo(new[]
            {
                ClickHouseCredentialsRefreshReason.Initial,
                ClickHouseCredentialsRefreshReason.Expiring,
                ClickHouseCredentialsRefreshReason.Rejected,
            }));
        });
    }

    // As above, but the cache is disposed before the overtaken call returns: its ObjectDisposedException must not
    // reach TaskScheduler.UnobservedTaskException either.
    [TestCase(false, TestName = "GetAsync_RejectionOvertakesACallWhoseCallerStoppedWaiting_CacheIsDisposed_ErrorIsObserved")]
    [TestCase(true, TestName = "GetAsync_RejectionOvertakesABackgroundRefresh_CacheIsDisposed_ErrorIsObserved")]
    public async Task GetAsync_RejectionOvertakesACallThatNobodyWaitsFor_CacheIsDisposed_ErrorIsObserved(bool background)
    {
        var provider = new FakeProvider();
        var calls = new OvertakenCall(this, provider, thirdCall: () => throw new InvalidOperationException("no third call"));

        var unobserved = await UnobservedErrorsAsync(async () =>
        {
            var cache = CreateCache(provider, onBackgroundRefreshFailed: _ => { });
            await calls.RunAsync(cache, background, dispose: true);
            await Task.Delay(200);
        });

        Assert.Multiple(() =>
        {
            Assert.That(unobserved, Has.None.Match(@"(?s)^ObjectDisposedException: .*\bCredentialsCache\b"));
            Assert.That(provider.Calls, Is.EqualTo(2));
        });
    }

    // A background refresh that fails while nobody waits: its error goes to the warning, and not to
    // TaskScheduler.UnobservedTaskException.
    [Test]
    public async Task RefreshIfExpiring_BackgroundRefreshFailsWhileNobodyWaits_ErrorIsObserved()
    {
        string providerError = $"provider failed {Guid.NewGuid():N}";
        var reported = new ConcurrentQueue<Exception>();
        var provider = new FakeProvider();
        provider.Next = (n, _) => n == 1
            ? Task.FromResult(Bearer(n, TimeSpan.FromHours(1)))
            : Task.FromException<ClickHouseCredentials>(new InvalidOperationException(providerError));

        var unobserved = await UnobservedErrorsAsync(async () =>
        {
            using var cache = CreateCache(provider, onBackgroundRefreshFailed: reported.Enqueue);
            var first = await cache.GetAsync(CancellationToken.None);
            now = first.EffectiveExpiresAt.Value - TimeSpan.FromSeconds(30);
            cache.RefreshIfExpiring(); // starts call 2 in the background

            // The cache reads the error before it reports it.
            for (int i = 0; i < 500 && reported.IsEmpty; i++)
                await Task.Delay(10);
        });

        Assert.Multiple(() =>
        {
            Assert.That(reported.Select(e => e.Message), Is.EqualTo(new[] { providerError }));
            Assert.That(unobserved, Has.None.Contains(providerError));
        });
    }

    // Call 1 gives credentials with a known expiry. Call 2 starts in the background, or for a caller that then stops
    // waiting, and returns only after the rejection of call 1 (and, with dispose, after the cache is disposed).
    // A later call runs `thirdCall`.
    private sealed class OvertakenCall
    {
        private readonly TaskCompletionSource<bool> release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource<bool> secondCallStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource<bool> thirdCallStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly CredentialsCacheTests test;

        // `test` has the clock of the cache.
        internal OvertakenCall(CredentialsCacheTests test, FakeProvider provider, Func<ClickHouseCredentials> thirdCall)
        {
            this.test = test;
            provider.Next = async (n, _) =>
            {
                if (n == 2)
                {
                    secondCallStarted.TrySetResult(true);
                    await release.Task; // does not stop at the cancellation token of the provider call
                }

                if (n >= 3)
                {
                    thirdCallStarted.TrySetResult(true);
                    return thirdCall();
                }

                return test.Bearer(n, TimeSpan.FromHours(1));
            };
        }

        internal Task ThirdCallStarted => thirdCallStarted.Task;

        internal async Task RunAsync(CredentialsCache cache, bool background, bool dispose)
        {
            var rejected = await cache.GetAsync(CancellationToken.None);
            using var stopWaiting = new CancellationTokenSource();
            Task waiting = null;
            if (background)
            {
                test.now = rejected.EffectiveExpiresAt.Value - TimeSpan.FromSeconds(30);
                cache.RefreshIfExpiring(); // starts call 2 in the background
            }
            else
            {
                test.now = rejected.EffectiveExpiresAt.Value - TimeSpan.FromSeconds(5);
                waiting = cache.GetAsync(stopWaiting.Token).AsTask(); // starts call 2 and waits for it
            }

            await secondCallStarted.Task.WaitAsync(Timeout);
            cache.Invalidate(rejected);
            if (!background)
            {
                stopWaiting.Cancel();
                Assert.CatchAsync<OperationCanceledException>(async () => await waiting);
            }

            if (dispose)
                cache.Dispose();
            release.SetResult(true);
        }
    }

    // Runs `scenario`, then collects garbage until a control error is reported. Returns each error that reached
    // TaskScheduler.UnobservedTaskException meanwhile, as "<type>: <message>". The control shows that the
    // collection reports an unobserved error.
    private static async Task<IReadOnlyList<string>> UnobservedErrorsAsync(Func<Task> scenario)
    {
        string controlMessage = $"control {Guid.NewGuid():N}";
        string control = $"{nameof(InvalidOperationException)}: {controlMessage}";
        var unobserved = new ConcurrentQueue<string>();
        void OnUnobserved(object sender, UnobservedTaskExceptionEventArgs e)
        {
            foreach (var inner in e.Exception.InnerExceptions)
                unobserved.Enqueue($"{inner.GetType().Name}: {inner.Message}");
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await scenario();
            DropAFaultedTask(controlMessage);
            for (int i = 0; i < 50 && !unobserved.Contains(control); i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
                await Task.Delay(10);
            }
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }

        Assert.That(unobserved, Has.Member(control), "the garbage collection reports an unobserved error");
        return unobserved.ToArray();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void DropAFaultedTask(string message) => _ = Task.FromException(new InvalidOperationException(message));

    // A disposed cache starts no next call. So the waiters of a call that a rejection overtook get
    // ObjectDisposedException, not the result of that call, which can be the rejected credentials.
    [Test]
    public async Task GetAsync_RejectionWhileACallerWaitsAndTheCacheIsDisposed_CallerGetsObjectDisposedException()
    {
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondCallStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new FakeProvider();
        provider.Next = async (n, _) =>
        {
            if (n == 2)
            {
                // Does not stop at the cancellation token of the provider call.
                secondCallStarted.TrySetResult(true);
                await release.Task;
            }

            return ClickHouseCredentials.CreateBasic("user", $"password-{n}");
        };
        using var cache = CreateCache(provider);
        var rejected = await cache.GetAsync(CancellationToken.None);
        var waiting = cache.GetAsync(CancellationToken.None).AsTask(); // starts call 2 and waits for it
        await secondCallStarted.Task.WaitAsync(Timeout);

        cache.Invalidate(rejected);
        cache.Dispose();
        release.SetResult(true);

        Assert.ThrowsAsync<ObjectDisposedException>(async () => await waiting.WaitAsync(Timeout));
        Assert.That(provider.Calls, Is.EqualTo(2));
    }

    private sealed class RecordingSynchronizationContext : SynchronizationContext
    {
    }

    [Test]
    public async Task GetAsync_CallerHasSynchronizationContext_ProviderRunsWithoutIt()
    {
        SynchronizationContext seen = new RecordingSynchronizationContext();
        using var cache = new CredentialsCache(
            new FuncCredentialsProvider((_, _) =>
            {
                seen = SynchronizationContext.Current;
                return new ValueTask<ClickHouseCredentials>(ClickHouseCredentials.CreateBearer("token"));
            }),
            utcNow: () => now);
        var callerContext = new RecordingSynchronizationContext();
        var original = SynchronizationContext.Current;

        ValueTask<ClickHouseCredentials> call;
        SynchronizationContext.SetSynchronizationContext(callerContext);
        try
        {
            call = cache.GetAsync(CancellationToken.None);
            Assert.That(SynchronizationContext.Current, Is.SameAs(callerContext));
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(original);
        }

        await call;
        Assert.That(seen, Is.Null);
    }

    [Test]
    public async Task GetAsync_ProviderReturnsNull_ReturnsNull()
    {
        var provider = new FakeProvider { Next = (_, _) => Task.FromResult<ClickHouseCredentials>(null) };
        using var cache = CreateCache(provider);

        Assert.That(await cache.GetAsync(CancellationToken.None), Is.Null);
    }

    [Test]
    public void Dispose_ProviderCallRuns_CancelsItsToken()
    {
        var provider = new FakeProvider();
        provider.Next = async (_, token) =>
        {
            await Task.Delay(System.Threading.Timeout.Infinite, token);
            return null;
        };
        var cache = CreateCache(provider);
        var waiting = cache.GetAsync(CancellationToken.None).AsTask();

        cache.Dispose();

        Assert.Multiple(() =>
        {
            Assert.ThrowsAsync<TaskCanceledException>(async () => await waiting.WaitAsync(Timeout));
            Assert.Throws<ObjectDisposedException>(() => cache.GetAsync(CancellationToken.None));
        });
    }

    private static void InterlockedMax(ref int target, int value)
    {
        int current;
        while ((current = Volatile.Read(ref target)) < value && Interlocked.CompareExchange(ref target, value, current) != current)
        {
        }
    }

    private static async Task<ClickHouseCredentials> WaitForAsync(CredentialsCache cache, Func<ClickHouseCredentials, bool> condition)
    {
        var deadline = DateTime.UtcNow + Timeout;
        while (true)
        {
            var current = await cache.GetAsync(CancellationToken.None);
            if (condition(current) || DateTime.UtcNow > deadline)
                return current;
            await Task.Delay(10);
        }
    }

    private static async Task WaitForCallsAsync(FakeProvider provider, int calls)
    {
        var deadline = DateTime.UtcNow + Timeout;
        while (provider.Calls < calls && DateTime.UtcNow < deadline)
            await Task.Delay(10);

        Assert.That(provider.Calls, Is.EqualTo(calls));
    }
}
