using SPS.Abstractions;

namespace SPS.Student;

/// <summary>
/// Profit-oriented system policy for Lab 2.
/// Goals: maximize paid on-time results (especially Generate), keep instance costs under control,
/// use cache coalescing for Metadata/Preview, and recover from crashed/unhealthy endpoints.
/// </summary>
public sealed class ProfitSystemPolicy : ISystemPolicy
{
    public IRequestPolicy RpcPolicy { get; } = new AdaptiveRpcPolicy();

    private SystemSettings? _settings;

    // Endpoint health: smoothed failure rate and probe state.
    private readonly Dictionary<long, EndpointHealth> _health = new();

    // Soft arrival / completion tracking for capacity decisions.
    private double _pendingApiPressure;
    private double _queuedJobPressure;
    private double _workerFloor; // hysteresis: slow decay after scale-ups
    private TimeSpan _lastRequestArrival;

    // Cache popularity for smarter eviction.
    private readonly Dictionary<string, int> _keyHits = new(StringComparer.Ordinal);
    private readonly Dictionary<string, TimeSpan> _keyLastAccess = new(StringComparer.Ordinal);

    public TimeSpan? GetProcessingBudget(RequestInfo request, Random random)
    {
        // Bound hopeless Metadata/Preview so they do not occupy queues forever.
        // Generate pays the most — give it room for queueing + worker execution.
        return request.Kind switch
        {
            RequestKind.Metadata => TimeSpan.FromSeconds(1.25),
            RequestKind.Preview => TimeSpan.FromSeconds(2.75),
            RequestKind.Generate => TimeSpan.FromSeconds(
                Math.Clamp(12.0 + request.EstimatedWorkSeconds * 2.5, 20.0, 55.0)),
            _ => null
        };
    }

    public CacheReadDecision OnCacheRead(CacheReadContext context, Random random)
    {
        TrackKeyAccess(context.Request.ResourceKey, context.Now);

        var entry = context.Entry;
        if (entry != null)
        {
            // Delivery adds ~2 ms; leave a tiny freshness margin.
            var age = context.Now - entry.SourceObservedAt;
            if (age + TimeSpan.FromMilliseconds(5) <= context.Request.MaxDataAge)
                return CacheReadDecision.ServeCached();
        }

        if (context.PendingFetches.Count > 0)
        {
            // Join the fetch that already has the most waiters (best coalescing).
            var best = context.PendingFetches[0];
            for (int i = 1; i < context.PendingFetches.Count; i++)
            {
                var candidate = context.PendingFetches[i];
                if (candidate.WaitingCustomers > best.WaitingCustomers ||
                    (candidate.WaitingCustomers == best.WaitingCustomers && candidate.Id < best.Id))
                    best = candidate;
            }
            return CacheReadDecision.JoinFetch(best.Id);
        }

        return CacheReadDecision.StartFetch();
    }

    public CacheWriteDecision OnCacheFill(CacheFillContext context, Random random)
    {
        var value = context.Value;
        long free = context.CapacityBytes - context.Entries.Where(e => e.Key != value.Key).Sum(e => e.SizeBytes);
        if (value.SizeBytes > context.CapacityBytes)
            return CacheWriteDecision.Skip();

        var evict = new List<string>();
        if (value.SizeBytes > free)
        {
            // Evict cold / stale / large entries first until the new value fits.
            var victims = context.Entries
                .Where(e => e.Key != value.Key)
                .Select(e =>
                {
                    _keyHits.TryGetValue(e.Key, out int hits);
                    _keyLastAccess.TryGetValue(e.Key, out var last);
                    double ageSec = (context.Now - e.SourceObservedAt).TotalSeconds;
                    double idleSec = last == default ? ageSec : (context.Now - last).TotalSeconds;
                    // Higher score = better eviction candidate.
                    double score = ageSec * 2.0 + idleSec - hits * 0.5 + e.SizeBytes / 4096.0;
                    return (e.Key, e.SizeBytes, score);
                })
                .OrderByDescending(x => x.score)
                .ToList();

            long need = value.SizeBytes - free;
            foreach (var victim in victims)
            {
                if (need <= 0) break;
                evict.Add(victim.Key);
                need -= victim.SizeBytes;
            }

            if (need > 0)
                return CacheWriteDecision.Skip();
        }

        // Keep entries long enough for coalesced hot keys, but not forever.
        // Freshness is still enforced per client MaxDataAge at delivery.
        var ttl = TimeSpan.FromSeconds(value.SizeBytes >= 8192 ? 6.0 : 4.0);
        return CacheWriteDecision.Retain(ttl, evict.ToArray());
    }

    public EndpointSelectionDecision? SelectEndpoint(RoutingContext context, Random random)
    {
        if (context.Endpoints.Count == 0)
            return null;

        EndpointInfo? best = null;
        double bestScore = double.PositiveInfinity;

        foreach (var ep in context.Endpoints)
        {
            var health = GetHealth(ep.Id);
            // Soft avoid endpoints that recently failed a lot; hard skip if blocked in our bookkeeping.
            if (health.Blocked)
                continue;

            double load = (ep.OutstandingCalls + 0.5) / Math.Max(1, ep.Slots);
            double failurePenalty = health.FailureEma * 4.0;
            double speedBonus = 1.0 / Math.Max(0.5, ep.Speed);
            double score = load + failurePenalty + speedBonus * 0.15;

            // Prefer spreading Generate registration and Preview across healthy APIs.
            if (score < bestScore || (Math.Abs(score - bestScore) < 1e-9 && ep.Id < best!.Id))
            {
                bestScore = score;
                best = ep;
            }
        }

        if (best == null)
        {
            // All soft-blocked: fall back to least loaded eligible endpoint.
            best = context.Endpoints.OrderBy(e => e.OutstandingCalls).ThenByDescending(e => e.Speed).ThenBy(e => e.Id).First();
        }

        // If every API looks saturated and this is a cheap Metadata-like path via Preview with low revenue,
        // waiting one review tick can be better than queueing into overload — but Preview patience is short,
        // so only wait when extremely overloaded on attempt 1.
        if (context.Attempt == 1 &&
            context.Request.Kind == RequestKind.Preview &&
            context.Request.Revenue < 0.15m &&
            context.Endpoints.All(e => e.OutstandingCalls >= e.Slots * 3))
            return null;

        return EndpointSelectionDecision.Assign(best.Id);
    }

    public EndpointDecision ReviewEndpoint(EndpointContext context, Random random)
    {
        var ep = context.Endpoint;
        var health = GetHealth(ep.Id);

        // Sync mode from engine.
        if (ep.Mode == EndpointMode.Probe || ep.ProbeOutstanding)
        {
            // Stay probing until we see a successful probe result.
            bool probeOk = context.RecentResults.Any(r => r.IsProbe && r.Outcome == RequestOutcome.Success &&
                context.Now - r.Time <= TimeSpan.FromSeconds(2));
            bool probeBad = context.RecentResults.Any(r => r.IsProbe && r.Outcome != RequestOutcome.Success &&
                context.Now - r.Time <= TimeSpan.FromSeconds(2));

            if (probeOk)
            {
                health.Blocked = false;
                health.FailureEma *= 0.3;
                return EndpointDecision.Allow();
            }
            if (probeBad || ep.ProbeOutstanding)
                return EndpointDecision.Probe();
            return EndpointDecision.Probe();
        }

        // Update failure EMA from recent non-probe results.
        int looked = 0;
        int failed = 0;
        for (int i = context.RecentResults.Count - 1; i >= 0 && looked < 8; i--)
        {
            var r = context.RecentResults[i];
            if (r.IsProbe) continue;
            looked++;
            if (r.Outcome is RequestOutcome.Timeout or RequestOutcome.Unavailable or RequestOutcome.Rejected)
                failed++;
        }

        if (looked > 0)
        {
            double rate = (double)failed / looked;
            health.FailureEma = health.FailureEma * 0.7 + rate * 0.3;
        }

        // Workers: keep allowing unless clearly dead (no heartbeat for long while assigned work exists).
        if (ep.Role == InstanceRole.Worker)
        {
            if (ep.LastHeartbeat is { } hb &&
                context.Now - hb > TimeSpan.FromSeconds(2.5) &&
                ep.AssignedJobs > 0)
            {
                health.Blocked = true;
                return EndpointDecision.Block();
            }
            health.Blocked = false;
            return EndpointDecision.Allow();
        }

        // APIs: block and probe when failure streak is high.
        if (health.FailureEma >= 0.55 ||
            (looked >= 3 && failed >= 3))
        {
            health.Blocked = true;
            return EndpointDecision.Probe();
        }

        health.Blocked = false;
        return EndpointDecision.Allow();
    }

    public JobAssignmentDecision? SelectJobAssignment(JobSchedulingContext context, Random random)
    {
        if (context.QueuedJobs.Count == 0 || context.AvailableWorkers.Count == 0)
            return null;

        int readyWorkers = Math.Max(1, context.AvailableWorkers.Count);
        bool overloaded = context.QueuedJobs.Count >= readyWorkers * 2;

        // Drop jobs unlikely to finish within hidden patience (~15s+).
        // Rejecting frees workers for fresher, still-payable Generate requests.
        foreach (var stale in context.QueuedJobs)
        {
            double waitSec = (context.Now - stale.QueuedAt).TotalSeconds;
            double need = Math.Max(1.0, stale.Request.EstimatedWorkSeconds) + 1.5;
            if (waitSec + need > 14.0)
                return JobAssignmentDecision.Reject(stale.Id);
        }

        // Under overload prefer short + high-revenue jobs to maximize paid completions.
        // With spare capacity prefer older high-revenue jobs (fairness / patience).
        JobInfo job;
        if (overloaded)
        {
            job = context.QueuedJobs
                .OrderByDescending(j => j.Request.Revenue)
                .ThenBy(j => j.Request.EstimatedWorkSeconds)
                .ThenBy(j => j.QueuedAt)
                .ThenBy(j => j.Id)
                .First();
        }
        else
        {
            job = context.QueuedJobs
                .OrderByDescending(j => j.Request.Revenue)
                .ThenBy(j => j.QueuedAt)
                .ThenBy(j => j.Request.EstimatedWorkSeconds)
                .ThenBy(j => j.Id)
                .First();
        }

        // Prefer healthy, fast workers with fewer assignments and fresh heartbeats.
        EndpointInfo? worker = null;
        double best = double.PositiveInfinity;
        foreach (var w in context.AvailableWorkers)
        {
            var health = GetHealth(w.Id);
            if (health.Blocked) continue;

            double heartbeatAge = w.LastHeartbeat is { } hb
                ? (context.Now - hb).TotalSeconds
                : 10.0;
            double score = w.AssignedJobs * 3.0
                + heartbeatAge * 0.4
                + health.FailureEma * 5.0
                - w.Speed
                + w.Id * 1e-6;

            if (score < best)
            {
                best = score;
                worker = w;
            }
        }

        worker ??= context.AvailableWorkers.OrderBy(w => w.AssignedJobs).ThenByDescending(w => w.Speed).ThenBy(w => w.Id).First();
        return JobAssignmentDecision.Assign(job.Id, worker.Id);
    }

    public JobRecoveryDecision ReviewJob(JobRecoveryContext context, Random random)
    {
        var job = context.Job;
        if (job.AssignedAt is not { } assignedAt)
            return JobRecoveryDecision.KeepWaiting();

        var lastSignal = job.LastHeartbeat ?? assignedAt;
        var silence = context.Now - lastSignal;
        var running = context.Now - assignedAt;
        double expected = Math.Max(1.0, job.Request.EstimatedWorkSeconds);

        // Heartbeats arrive every ~0.5s when the worker is alive.
        // Requeue only after sustained silence — early requeue creates duplicate executions.
        double silenceLimit = Math.Clamp(1.8 + expected * 0.15, 2.0, 4.5);

        if (silence.TotalSeconds >= silenceLimit && running.TotalSeconds >= Math.Min(expected * 0.35, 2.5))
        {
            // Small delay avoids thundering herd onto the next worker.
            double delay = 0.05 + random.NextDouble() * 0.25;
            return JobRecoveryDecision.RequeueAfter(TimeSpan.FromSeconds(delay));
        }

        // Hard safety: running far beyond estimate with no heartbeat.
        if (running.TotalSeconds > expected * 2.5 + 3.0 && silence.TotalSeconds >= 1.5)
            return JobRecoveryDecision.RequeueAfter(TimeSpan.FromSeconds(0.1 + random.NextDouble() * 0.2));

        return JobRecoveryDecision.KeepWaiting();
    }

    public CapacityPlan ReviewCapacity(CapacityContext context, Random random)
    {
        _settings = context.Settings;

        var settings = context.Settings;
        int currentApis = context.Instances.Count(i => i.Role == InstanceRole.Api &&
            i.State is InstanceState.Ready or InstanceState.Starting);
        int currentWorkers = context.Instances.Count(i => i.Role == InstanceRole.Worker &&
            i.State is InstanceState.Ready or InstanceState.Starting);

        int readyApis = context.Instances.Count(i => i.Role == InstanceRole.Api && i.State == InstanceState.Ready &&
            i.Mode == EndpointMode.AllowTraffic);

        int assignedJobs = context.Instances.Where(i => i.Role == InstanceRole.Worker).Sum(i => i.AssignedJobs);
        int jobDemand = context.QueuedJobs.Count + assignedJobs;

        // Smooth pressures so we do not thrash scale-up / scale-down every second.
        _queuedJobPressure = _queuedJobPressure * 0.7 + jobDemand * 0.3;
        _pendingApiPressure = _pendingApiPressure * 0.7 + context.PendingCalls * 0.3;

        // Workers earn Generate revenue and cost 0.30/s — bias hard toward the worker maximum.
        // StartupDelay is multi-second, so stay warm; only drain after arrivals fully stop.
        bool arrivalsQuiet = _lastRequestArrival > TimeSpan.Zero &&
            (context.Now - _lastRequestArrival).TotalSeconds > 10;
        bool idle = context.QueuedJobs.Count == 0 && assignedJobs == 0 && _queuedJobPressure < 0.1;

        int desiredWorkers = settings.MaximumWorkers;
        if (arrivalsQuiet && idle)
            desiredWorkers = 2;

        desiredWorkers = Math.Clamp(desiredWorkers, 2, settings.MaximumWorkers);

        // Hysteresis floor: scale up instantly, decay only after quiet idle.
        if (desiredWorkers > _workerFloor)
            _workerFloor = desiredWorkers;
        else if (arrivalsQuiet && idle)
            _workerFloor = Math.Max(2, _workerFloor - 0.25);
        desiredWorkers = Math.Max(desiredWorkers, (int)Math.Ceiling(_workerFloor - 1e-6));
        desiredWorkers = Math.Clamp(desiredWorkers, 2, settings.MaximumWorkers);

        // APIs are cheaper; size them from pending Preview/Generate registrations.
        int apiSlots = Math.Max(1, settings.Api.Slots);
        int desiredApis = 2;
        double apiNeed = _pendingApiPressure / (apiSlots * 1.8);
        desiredApis = Math.Max(desiredApis, (int)Math.Ceiling(apiNeed + 0.15));
        if (context.PendingCalls > readyApis * apiSlots * 2)
            desiredApis = Math.Max(desiredApis, Math.Min(settings.MaximumApis, readyApis + 1));
        desiredApis = Math.Clamp(desiredApis, 2, settings.MaximumApis);

        // Fit into shared compute budget — prefer workers (higher revenue leverage).
        FitCompute(settings, ref desiredApis, ref desiredWorkers);

        // Only retire when clearly above target; avoid flapping.
        var retire = new List<long>();
        if (currentApis > desiredApis)
            RetireExtras(context, InstanceRole.Api, desiredApis, retire);
        if (currentWorkers > desiredWorkers)
            RetireExtras(context, InstanceRole.Worker, desiredWorkers, retire);

        return new CapacityPlan(desiredApis, desiredWorkers, retire.Count == 0 ? null : retire);
    }

    public void Observe(SystemObservation observation)
    {
        if (observation.Kind == ObservationKind.SimulationStarted && observation.Settings != null)
            _settings = observation.Settings;

        if (observation.Kind == ObservationKind.RequestArrived)
            _lastRequestArrival = observation.Now;

        if (observation.EndpointId is { } endpointId)
        {
            var health = GetHealth(endpointId);
            switch (observation.Kind)
            {
                case ObservationKind.InstanceStarting:
                case ObservationKind.InstanceReady:
                    health.Blocked = false;
                    health.FailureEma *= 0.5;
                    break;
                case ObservationKind.InstanceStopped:
                    _health.Remove(endpointId);
                    break;
                case ObservationKind.RpcAttemptCompleted:
                    if (observation.Outcome is RequestOutcome.Timeout or RequestOutcome.Unavailable or RequestOutcome.Rejected)
                        health.FailureEma = Math.Min(1.0, health.FailureEma * 0.85 + 0.15);
                    else if (observation.Outcome == RequestOutcome.Success)
                        health.FailureEma *= 0.9;
                    break;
                case ObservationKind.ProbeCompleted:
                    if (observation.Outcome == RequestOutcome.Success)
                    {
                        health.Blocked = false;
                        health.FailureEma *= 0.25;
                    }
                    else
                    {
                        health.Blocked = true;
                        health.FailureEma = Math.Min(1.0, health.FailureEma + 0.2);
                    }
                    break;
                case ObservationKind.WorkerHeartbeatReceived:
                    health.Blocked = false;
                    break;
            }
        }

        if (observation.Kind == ObservationKind.CacheEntryRemoved && observation.Key != null)
        {
            _keyHits.Remove(observation.Key);
            _keyLastAccess.Remove(observation.Key);
        }
    }

    private static void FitCompute(SystemSettings settings, ref int desiredApis, ref int desiredWorkers)
    {
        int apiCu = settings.Api.ComputeUnits;
        int workerCu = settings.Worker.ComputeUnits;
        int limit = settings.ComputeUnitLimit;

        while (desiredApis * apiCu + desiredWorkers * workerCu > limit)
        {
            // Prefer trimming APIs first — Generate revenue depends on workers.
            if (desiredApis > 2)
                desiredApis--;
            else if (desiredWorkers > 2)
                desiredWorkers--;
            else
                break;
        }

        // If budget remains and workers are at demand, try converting spare API budget into workers.
        while (desiredWorkers < settings.MaximumWorkers &&
               (desiredApis - 1) * apiCu + (desiredWorkers + 1) * workerCu <= limit &&
               desiredApis > 2)
        {
            // Only convert when APIs are above the minimum and we still want more workers.
            desiredApis--;
            desiredWorkers++;
        }
    }

    private void RetireExtras(CapacityContext context, InstanceRole role, int desired, List<long> retire)
    {
        var owned = context.Instances
            .Where(i => i.Role == role && i.State is InstanceState.Ready or InstanceState.Starting)
            .ToList();
        int excess = owned.Count - desired;
        if (excess <= 0) return;

        foreach (var victim in owned
            .OrderBy(i => i.Mode == EndpointMode.AllowTraffic ? 1 : 0)
            .ThenBy(i => GetHealth(i.Id).Blocked ? 0 : 1)
            .ThenBy(i => i.OutstandingCalls + i.AssignedJobs)
            .ThenByDescending(i => GetHealth(i.Id).FailureEma)
            .ThenBy(i => i.Id)
            .Take(excess))
        {
            retire.Add(victim.Id);
        }
    }

    private void TrackKeyAccess(string key, TimeSpan now)
    {
        _keyHits.TryGetValue(key, out int hits);
        _keyHits[key] = hits + 1;
        _keyLastAccess[key] = now;
    }

    private EndpointHealth GetHealth(long id)
    {
        if (!_health.TryGetValue(id, out var health))
        {
            health = new EndpointHealth();
            _health[id] = health;
        }
        return health;
    }

    private sealed class EndpointHealth
    {
        public double FailureEma;
        public bool Blocked;
    }

    /// <summary>
    /// Adaptive RPC timeout/retry policy ported from Lab 1 ideas, extended for SPS outcomes.
    /// </summary>
    private sealed class AdaptiveRpcPolicy : IRequestPolicy
    {
        private const int WindowSize = 64;
        private readonly double[] _recentSamples = new double[WindowSize];
        private int _sampleCount;
        private int _writeIndex;
        private double _srttMs;
        private double _rttVarMs;
        private bool _hasObservation;
        private int _consecutiveFailures;
        private double _failRateEma;
        private int _retryBudget = 24;

        public TimeSpan GetTimeout(RequestContext context, Random random)
        {
            double baseTimeoutMs;
            if (!_hasObservation)
            {
                baseTimeoutMs = 400.0;
            }
            else
            {
                double jacobson = _srttMs + 4.0 * Math.Max(_rttVarMs, _srttMs * 0.15);
                double p95 = Percentile(0.95);
                double p99 = Percentile(0.99);
                baseTimeoutMs = Math.Max(jacobson, Math.Max(p95 * 1.35, p99 * 1.15));
            }

            if (_consecutiveFailures > 0)
                baseTimeoutMs *= Math.Pow(1.45, Math.Min(_consecutiveFailures, 5));

            if (context.Attempt > 1)
                baseTimeoutMs *= 1.0 + 0.45 * (context.Attempt - 1);

            return TimeSpan.FromMilliseconds(Math.Clamp(baseTimeoutMs, 20.0, 8_000.0));
        }

        public RetryDecision OnResult(RequestObservation observation, Random random)
        {
            double elapsedMs = Math.Max(1.0, observation.Elapsed.TotalMilliseconds);

            if (observation.Outcome == RequestOutcome.Success)
            {
                _consecutiveFailures = 0;
                _failRateEma *= 0.95;
                _retryBudget = Math.Min(80, _retryBudget + 1);
                UpdateLatency(elapsedMs, false);
                return RetryDecision.NoRetry();
            }

            // Do not retry permanent policy/freshness outcomes.
            if (observation.Outcome is RequestOutcome.Stale or RequestOutcome.PolicyRejected)
                return RetryDecision.NoRetry();

            _consecutiveFailures++;
            _failRateEma = _failRateEma * 0.9 + 0.1;
            if (!_hasObservation || elapsedMs > _srttMs)
                UpdateLatency(elapsedMs * 1.2, true);

            bool retriable = observation.Outcome is RequestOutcome.Timeout
                or RequestOutcome.Rejected
                or RequestOutcome.Unavailable;

            if (!retriable || observation.Attempt >= 4)
                return RetryDecision.NoRetry();

            if (observation.Attempt >= 2 && (_retryBudget <= 0 || _failRateEma > 0.55))
                return RetryDecision.NoRetry();

            _retryBudget = Math.Max(-8, _retryBudget - 3);

            double scale = _hasObservation ? Math.Max(8.0, _srttMs * 0.2) : 25.0;
            double delay = scale * Math.Pow(1.8, observation.Attempt - 1);
            if (_failRateEma > 0.2)
                delay *= 1.0 + 2.5 * _failRateEma;
            delay *= 0.5 + random.NextDouble();
            return RetryDecision.RetryAfter(TimeSpan.FromMilliseconds(Math.Clamp(delay, 5.0, 2_500.0)));
        }

        private void UpdateLatency(double sampleMs, bool isFailure)
        {
            if (!_hasObservation)
            {
                _srttMs = sampleMs;
                _rttVarMs = sampleMs * 0.5;
                _hasObservation = true;
            }
            else if (!isFailure)
            {
                double diff = Math.Abs(_srttMs - sampleMs);
                _rttVarMs = 0.75 * _rttVarMs + 0.25 * diff;
                _srttMs = 0.875 * _srttMs + 0.125 * sampleMs;
            }
            else
            {
                _srttMs = Math.Max(_srttMs, sampleMs);
                _rttVarMs = Math.Max(_rttVarMs, sampleMs * 0.25);
            }

            _recentSamples[_writeIndex] = sampleMs;
            _writeIndex = (_writeIndex + 1) % WindowSize;
            if (_sampleCount < WindowSize) _sampleCount++;
        }

        private double Percentile(double p)
        {
            if (_sampleCount == 0) return _srttMs;
            Span<double> buf = stackalloc double[_sampleCount];
            for (int i = 0; i < _sampleCount; i++) buf[i] = _recentSamples[i];
            buf.Sort();
            int index = Math.Clamp((int)Math.Ceiling(p * _sampleCount) - 1, 0, _sampleCount - 1);
            return buf[index];
        }
    }
}
