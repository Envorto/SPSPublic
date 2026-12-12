using System;
using System.Collections.Generic;
using System.Linq;
using SPS.Abstractions;

namespace SPS.Student;

public sealed class MyProfitStrategy : ISystemPolicy
{
    public IRequestPolicy RpcPolicy { get; } = new MyRequestPolicy();

    // --- Внутреннее состояние стратегии ---
    private TimeSpan _lastCapacityReview = TimeSpan.Zero;
    private int _currentApiTarget = 2;
    private int _currentWorkerTarget = 2;

    // Для отслеживания проблемных API (если упал, засекаем время для пробы)
    private readonly Dictionary<long, TimeSpan> _blockedEndpoints = new();

    // --- 1. Ограничение времени жизни запроса (GetProcessingBudget) ---
    public TimeSpan? GetProcessingBudget(RequestInfo request, Random random)
    {
        return request.Kind switch
        {
            // Metadata живет до 1.5с, даем чуть меньше, чтобы не тратить ресурсы на "мертвые" запросы
            RequestKind.Metadata => TimeSpan.FromMilliseconds(1300),
            // Preview живет до 3с
            RequestKind.Preview => TimeSpan.FromMilliseconds(2500),
            // Generate живет до 35с в открытом сценарии
            RequestKind.Generate => TimeSpan.FromSeconds(40),
            _ => null
        };
    }

    // --- 2. Выбор API для запроса (SelectEndpoint) ---
    public EndpointSelectionDecision? SelectEndpoint(RoutingContext context, Random random)
    {
        if (context.Endpoints.Count == 0) return null;

        // Ищем готовый API, который не заблокирован и имеет свободные слоты
        var bestApi = context.Endpoints
            .Where(e => e.State == InstanceState.Ready && e.Mode == EndpointMode.AllowTraffic)
            .Where(e => e.OutstandingCalls < e.Slots) // Есть свободные слоты
            .OrderBy(e => e.OutstandingCalls) // Сначала те, где меньше очередь
            .ThenByDescending(e => e.LastHeartbeat ?? TimeSpan.Zero) // С самым свежим heartbeat
            .FirstOrDefault();

        if (bestApi != null)
        {
            return EndpointSelectionDecision.Assign(bestApi.Id);
        }

        // Если все заняты — возвращаем null (ждем следующего ревью). 
        // Reject() используем только если запрос уже безнадежно старый.
        if (context.Request.CreatedAt + TimeSpan.FromSeconds(10) < context.Now)
        {
            return EndpointSelectionDecision.Reject();
        }

        return null;
    }

    // --- 3. Проверка здоровья API/Воркеров (ReviewEndpoint) ---
    public EndpointDecision ReviewEndpoint(EndpointContext context, Random random)
    {
        var ep = context.Endpoint;

        // Если инстанс уже в процессе остановки — не трогаем его
        if (ep.State == InstanceState.Draining || ep.State == InstanceState.Stopped)
            return EndpointDecision.Allow();

        // Анализируем последние 2 вызова
        var recentCalls = context.RecentResults.Take(2).ToList();
        bool hasRecentFailures = recentCalls.Count >= 2 && recentCalls.All(r => r.Outcome != RequestOutcome.Success);

        if (hasRecentFailures)
        {
            // Если сервер сломался — блокируем
            if (ep.Mode == EndpointMode.AllowTraffic)
            {
                _blockedEndpoints[ep.Id] = context.Now;
                return EndpointDecision.Block();
            }

            // Если он уже заблокирован, проверяем, сколько времени прошло (ждем 3 секунды)
            if (ep.Mode == EndpointMode.BlockTraffic && _blockedEndpoints.TryGetValue(ep.Id, out var blockTime))
            {
                if (context.Now - blockTime > TimeSpan.FromSeconds(3))
                {
                    return EndpointDecision.Probe(); // Отправляем пробный запрос
                }
            }
        }
        else if (ep.Mode == EndpointMode.BlockTraffic)
        {
            // Если вызовы в порядке, но сервер все еще заблокирован — шлем пробу
            return EndpointDecision.Probe();
        }

        return EndpointDecision.Allow();
    }

    // --- 4. Чтение из кэша (OnCacheRead) ---
    public CacheReadDecision OnCacheRead(CacheReadContext context, Random random)
    {
        // Если в кэше есть запись и она свежая для этого клиента
        if (context.Entry != null)
        {
            var age = context.Now - context.Entry.SourceObservedAt;
            if (age <= context.Request.MaxDataAge)
            {
                return CacheReadDecision.ServeCached();
            }
        }

        // Если кто-то уже качает этот ключ (PendingFetches) — присоединяемся
        if (context.PendingFetches.Count > 0)
        {
            // Берем самую "молодую" загрузку, чтобы данные пришли быстрее
            var bestFetch = context.PendingFetches.OrderByDescending(f => f.StartedAt).First();
            return CacheReadDecision.JoinFetch(bestFetch.Id);
        }

        // Иначе начинаем новую
        return CacheReadDecision.StartFetch();
    }

    // --- 5. Запись в кэш (OnCacheFill) ---
    public CacheWriteDecision OnCacheFill(CacheFillContext context, Random random)
    {
        // Храним данные в 2 раза дольше, чем требуется самому строгому клиенту
        var ttl = TimeSpan.FromSeconds(10);

        var keysToEvict = new List<string>();
        long currentSize = context.Entries.Sum(e => e.SizeBytes);

        // Если места не хватает, удаляем самые старые данные
        if (currentSize + context.Value.SizeBytes > context.CapacityBytes)
        {
            var sortedOldest = context.Entries.OrderBy(e => e.SourceObservedAt).ToList();
            foreach (var entry in sortedOldest)
            {
                keysToEvict.Add(entry.Key);
                currentSize -= entry.SizeBytes;

                if (currentSize + context.Value.SizeBytes <= context.CapacityBytes)
                    break;
            }
        }

        // Проверка: если даже после очистки не влезает (слишком большой файл) — не кэшируем
        if (currentSize + context.Value.SizeBytes > context.CapacityBytes)
            return CacheWriteDecision.Skip();

        return CacheWriteDecision.Retain(ttl, keysToEvict.ToArray());
    }

    // --- 6. Назначение заданий воркерам (SelectJobAssignment) ---
    public JobAssignmentDecision? SelectJobAssignment(JobSchedulingContext context, Random random)
    {
        if (context.QueuedJobs.Count == 0 || context.AvailableWorkers.Count == 0)
            return null;

        // Ищем самое выгодное задание: максимум денег за минимум времени
        var bestJob = context.QueuedJobs
            .OrderByDescending(j => (double)j.Request.Revenue / Math.Max(0.1, j.Request.EstimatedWorkSeconds))
            .First();

        // Ищем самого свободного воркера
        var bestWorker = context.AvailableWorkers
            .OrderBy(w => w.AssignedJobs) // У кого меньше задач
            .ThenByDescending(w => w.LastHeartbeat ?? TimeSpan.Zero)
            .First();

        return JobAssignmentDecision.Assign(bestJob.Id, bestWorker.Id);
    }

    // --- 7. Восстановление заданий (ReviewJob) ---
    public JobRecoveryDecision ReviewJob(JobRecoveryContext context, Random random)
    {
        var job = context.Job;

        // Если задание еще не назначено на воркера — ждем
        if (!job.AssignedAt.HasValue) return JobRecoveryDecision.KeepWaiting();

        // Если воркер давно не присылал heartbeat (например, 5 секунд) — возвращаем в очередь
        if (job.LastHeartbeat.HasValue)
        {
            var timeSinceHeartbeat = context.Now - job.LastHeartbeat.Value;
            if (timeSinceHeartbeat > TimeSpan.FromSeconds(5))
            {
                return JobRecoveryDecision.RequeueAfter(TimeSpan.FromSeconds(1));
            }
        }
        // Если heartbeat вообще не было, но прошло уже 6 секунд с момента назначения
        else if (context.Now - job.AssignedAt.Value > TimeSpan.FromSeconds(6))
        {
            return JobRecoveryDecision.RequeueAfter(TimeSpan.FromSeconds(1));
        }

        return JobRecoveryDecision.KeepWaiting();
    }

    // --- 8. Масштабирование (ReviewCapacity) ---
    public CapacityPlan ReviewCapacity(CapacityContext context, Random random)
    {
        // Проверяем не чаще раза в 2 секунды (гистерезис)
        if (context.Now - _lastCapacityReview < TimeSpan.FromSeconds(2))
        {
            return new CapacityPlan(_currentApiTarget, _currentWorkerTarget);
        }
        _lastCapacityReview = context.Now;

        int targetApi = _currentApiTarget;
        int targetWorker = _currentWorkerTarget;

        // Масштабирование API (если много ожидающих запросов)
        if (context.PendingCalls > _currentApiTarget * 2)
        {
            targetApi = Math.Min(_currentApiTarget + 1, context.Settings.MaximumApis);
        }
        else if (context.PendingCalls == 0 && _currentApiTarget > 2)
        {
            targetApi = Math.Max(2, _currentApiTarget - 1);
        }

        // Масштабирование Воркеров (если много заданий в очереди)
        if (context.QueuedJobs.Count > _currentWorkerTarget)
        {
            targetWorker = Math.Min(_currentWorkerTarget + 1, context.Settings.MaximumWorkers);
        }
        else if (context.QueuedJobs.Count == 0 && _currentWorkerTarget > 2)
        {
            targetWorker = Math.Max(2, _currentWorkerTarget - 1);
        }

        // Проверка лимита вычислительных ресурсов (ComputeUnitLimit)
        // (Упрощенно: просто не даем уйти в бесконечный рост)
        int maxPossibleUnits = context.Settings.ComputeUnitLimit;
        int apiUnits = targetApi * context.Settings.Api.ComputeUnits;
        int workerUnits = targetWorker * context.Settings.Worker.ComputeUnits;

        if (apiUnits + workerUnits > maxPossibleUnits)
        {
            // Если превышаем лимит, приоритет отдаем API, так как без них система встанет
            int availableForWorkers = (maxPossibleUnits - apiUnits) / context.Settings.Worker.ComputeUnits;
            targetWorker = Math.Max(2, availableForWorkers);
        }

        _currentApiTarget = targetApi;
        _currentWorkerTarget = targetWorker;

        return new CapacityPlan(_currentApiTarget, _currentWorkerTarget);
    }

    // --- 9. Сбор статистики (Observe) ---
    public void Observe(SystemObservation observation)
    {
        // Когда проба завершилась и сервер снова в строю, убираем его из "заблокированных"
        if (observation.Kind == ObservationKind.ProbeCompleted && observation.Outcome == RequestOutcome.Success)
        {
            if (observation.EndpointId.HasValue)
            {
                _blockedEndpoints.Remove(observation.EndpointId.Value);
            }
        }
    }

    // --- 10. RPC-политика из первой лабы ---
    private sealed class MyRequestPolicy : IRequestPolicy
    {
        public TimeSpan GetTimeout(RequestContext context, Random random)
        {
            // Первая попытка — 1 секунда, вторая — 1.5 секунды
            return context.Attempt == 1
                ? TimeSpan.FromSeconds(1)
                : TimeSpan.FromMilliseconds(1500);
        }

        public RetryDecision OnResult(RequestObservation observation, Random random)
        {
            // Если таймаут или сервер недоступен — пробуем еще раз
            if (observation.Outcome == RequestOutcome.Timeout || observation.Outcome == RequestOutcome.Unavailable)
            {
                if (observation.Attempt < 3)
                {
                    return RetryDecision.RetryAfter(TimeSpan.FromMilliseconds(100));
                }
            }
            return RetryDecision.NoRetry();
        }
    }
}   