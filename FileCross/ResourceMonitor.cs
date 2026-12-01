using System.Diagnostics;

namespace FileCross;

sealed class ResourceMonitor
{
    readonly CancellationTokenSource _cts = new();
    Process? _process;
    DateTime _lastWall;
    TimeSpan _lastCpu;
    bool _hasBaseline;
    Task? _loop;
    int _tick;

    public void Start()
    {
        _process = Process.GetCurrentProcess();
        _lastWall = DateTime.UtcNow;
        _lastCpu = _process.TotalProcessorTime;
        _hasBaseline = true;
        _loop = Task.Run(() => LoopAsync(_cts.Token));
    }

    public void Stop()
    {
        try { _cts.Cancel(); } catch { }
    }

    async Task LoopAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                _tick++;
                var busy = Volatile.Read(ref RuntimeSignals.Active) > 0;
                if (busy && _tick % 2 == 0)
                    Sample("传输中");
                else if (!busy && _tick % 60 == 0)
                    Sample("空闲");
            }
        }
        catch (OperationCanceledException) { }
    }

    void Sample(string state)
    {
        var proc = _process;
        if (proc == null)
            return;
        try
        {
            proc.Refresh();
            var now = DateTime.UtcNow;
            var cpu = proc.TotalProcessorTime;
            double cpuPct = 0;
            var wall = (now - _lastWall).TotalSeconds;
            if (_hasBaseline && wall > 0)
                cpuPct = (cpu - _lastCpu).TotalSeconds / wall / Environment.ProcessorCount * 100;
            _lastWall = now;
            _lastCpu = cpu;
            _hasBaseline = true;
            var intervalBytes = RuntimeSignals.TakeBytes();
            var rate = wall > 0 ? intervalBytes / 1024d / 1024d / wall : 0;
            Log.Information(
                "资源 状态 {State} CPU% {Cpu:0.0} 工作集MB {WorkingSet:0.0} 专用内存MB {Private:0.0} GC堆MB {GcHeap:0.0} 线程 {Threads} GC次数 {Gen0}/{Gen1}/{Gen2} 速率MBps {Rate:0.00} 文件 {File} 已完成 {Done}/{Size}",
                state,
                cpuPct,
                proc.WorkingSet64 / 1024d / 1024d,
                proc.PrivateMemorySize64 / 1024d / 1024d,
                GC.GetTotalMemory(false) / 1024d / 1024d,
                proc.Threads.Count,
                GC.CollectionCount(0),
                GC.CollectionCount(1),
                GC.CollectionCount(2),
                rate,
                RuntimeSignals.CurrentFile,
                RuntimeSignals.CurrentDone,
                RuntimeSignals.CurrentSize);
        }
        catch (Exception ex)
        {
            Log.Warning(ex, "采样进程资源失败");
        }
    }
}
