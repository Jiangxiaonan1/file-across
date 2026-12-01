using System.Diagnostics;
using System.IO.Hashing;
using System.Threading.Channels;

namespace FileCross;

enum WireState { Idle, Claiming, LocalActive, RemoteActive }

static class FileHash
{
    public static async Task<XxHash64> HashPrefixAsync(string path, long count, CancellationToken ct)
    {
        var hash = new XxHash64();
        if (count <= 0 || !File.Exists(path))
            return hash;
        var buffer = ArrayPool<byte>.Shared.Rent(256 * 1024);
        try
        {
            await using var fs = new FileStream(
                path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite,
                256 * 1024, FileOptions.Asynchronous | FileOptions.SequentialScan);
            long left = count;
            while (left > 0)
            {
                var n = await fs.ReadAsync(buffer.AsMemory(0, (int)Math.Min(buffer.Length, left)), ct).ConfigureAwait(false);
                if (n == 0)
                    break;
                hash.Append(buffer.AsSpan(0, n));
                left -= n;
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
        return hash;
    }

    public static byte[] Snapshot(XxHash64 hash)
    {
        var bytes = new byte[8];
        hash.GetCurrentHash(bytes);
        return bytes;
    }
}

sealed class PeerLink : IAsyncDisposable
{
    readonly Guid _localId;
    readonly string _localName;
    readonly TcpClient _client;
    readonly Socket _socket;
    readonly NetworkStream _stream;
    readonly bool _isOutbound;
    readonly SemaphoreSlim _writeLock = new(1, 1);
    readonly byte[] _header = new byte[4];
    readonly byte[] _lenBuf = new byte[4];
    readonly object _gate = new();
    readonly PendingMap<bool> _grants = new();
    readonly PendingMap<bool> _accepts = new();
    readonly PendingMap<long> _startAcks = new();
    readonly PendingMap<byte> _fileAcks = new();
    readonly List<TaskCompletionSource> _idleWaiters = new();
    readonly CancellationTokenSource _lifetime = new();
    readonly TaskCompletionSource _done = new(TaskCreationOptions.RunContinuationsAsynchronously);

    Channel<Msg>? _receiveChannel;
    Task? _receiveWorker;
    Task? _readTask;
    CancellationTokenSource? _operationCts;
    CancellationTokenSource? _receiveCts;
    WireState _state = WireState.Idle;
    Guid _localClaimId;
    int _dead;
    long _payloadBytes;
    bool _remoteCancelled;

    public string RemoteName { get; private set; } = "";
    public Guid RemoteId => _remoteId;
    Guid _remoteId;
    public bool IsOutbound => _isOutbound;
    public bool IsAlive => Volatile.Read(ref _dead) == 0;
    public Task Completion => _done.Task;
    public string SaveFolder { get; set; } = "";
    public Action<ItemUpdate>? OnItem { get; set; }
    public long LastResumeOffset { get; private set; }
    public long FaultAfterPayloadBytes { get; set; }
    public event Action? Closed;

    PeerLink(TcpClient client, Guid localId, string localName, bool isOutbound)
    {
        _client = client;
        _socket = client.Client;
        _stream = client.GetStream();
        _localId = localId;
        _localName = localName;
        _isOutbound = isOutbound;
    }

    public static async Task<PeerLink> ConnectAsync(
        IPEndPoint endpoint, Guid localId, string localName, Guid expectedRemoteId, CancellationToken ct)
    {
        var client = new TcpClient();
        Prepare(client.Client);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(8));
        try
        {
            await client.ConnectAsync(endpoint, timeout.Token).ConfigureAwait(false);
            var link = new PeerLink(client, localId, localName, true);
            await link.RunOutboundHandshakeAsync(expectedRemoteId, ct).ConfigureAwait(false);
            link.StartReadLoop();
            return link;
        }
        catch
        {
            client.Dispose();
            throw;
        }
    }

    public static async Task<PeerLink> AcceptAsync(
        TcpClient client, Guid localId, string localName, Func<Guid, IPAddress, bool> allow, CancellationToken ct)
    {
        Prepare(client.Client);
        var link = new PeerLink(client, localId, localName, false);
        try
        {
            await link.RunInboundHandshakeAsync(allow, ct).ConfigureAwait(false);
            link.StartReadLoop();
            return link;
        }
        catch
        {
            link.Die(null);
            throw;
        }
    }

    public void CancelActive()
    {
        try { _operationCts?.Cancel(); } catch { }
        try { _receiveCts?.Cancel(); } catch { }
    }

    public async Task SendAsync(IReadOnlyList<OutgoingFile> files, CancellationToken ct)
    {
        if (!IsAlive)
            throw new IOException("连接已断开");
        var batchId = Guid.NewGuid();
        var sw = Stopwatch.StartNew();
        var settled = new HashSet<int>();
        var okFiles = 0;
        var failedFiles = 0;
        long transferred = 0;
        var fileCount = files.Count(f => !f.IsDirectory);
        var dirCount = files.Count - fileCount;
        var totalBytes = files.Where(f => !f.IsDirectory).Sum(f => f.Size);
        var op = CancellationTokenSource.CreateLinkedTokenSource(ct, _lifetime.Token);
        _operationCts = op;
        _remoteCancelled = false;
        var entered = false;
        Log.Information(
            "开始发送 对方 {Peer} 文件 {Files} 文件夹 {Dirs} 字节 {Bytes} 批次 {Batch}",
            RemoteName, fileCount, dirCount, totalBytes, batchId);
        try
        {
            await AcquireAsync(op.Token).ConfigureAwait(false);
            RuntimeSignals.Enter();
            entered = true;
            var origin = 0;
            foreach (var group in files.Chunk(Protocol.GroupSize))
            {
                var (bytes, ok, failed) = await SendGroupAsync(group, origin, batchId, settled, op.Token).ConfigureAwait(false);
                transferred += bytes;
                okFiles += ok;
                failedFiles += failed;
                origin += group.Length;
            }
        }
        catch (OperationCanceledException)
        {
            failedFiles += MarkUnfinished(files, batchId, settled, "已取消", "已取消");
            Log.Warning("发送已取消 对方 {Peer} 批次 {Batch}", RemoteName, batchId);
            throw;
        }
        catch (Exception ex)
        {
            failedFiles += MarkUnfinished(files, batchId, settled, "失败", ex.Message);
            Log.Error(ex, "发送失败 对方 {Peer} 批次 {Batch}", RemoteName, batchId);
            throw;
        }
        finally
        {
            var release = false;
            lock (_gate)
                release = _state == WireState.LocalActive;
            if (release)
                await ReleaseWireAsync().ConfigureAwait(false);
            if (entered)
                RuntimeSignals.Leave();
            var elapsed = sw.Elapsed.TotalSeconds;
            Log.Information(
                "批次结束 方向 {Direction} 对方 {Peer} 文件 {FileCount} 字节 {Bytes} 耗时 {ElapsedMs} 吞吐MBps {Mbps:0.00} 成功 {Ok} 失败 {Failed} 批次 {Batch}",
                "发送", RemoteName, fileCount, transferred, sw.ElapsedMilliseconds,
                elapsed > 0 ? transferred / 1024d / 1024d / elapsed : 0,
                okFiles, failedFiles, batchId);
            _operationCts = null;
            op.Dispose();
        }
    }

    async Task<(long Bytes, int Ok, int Failed)> SendGroupAsync(
        IReadOnlyList<OutgoingFile> group, int origin, Guid batchId, HashSet<int> settled, CancellationToken ct)
    {
        var offerId = Guid.NewGuid();
        var payload = BuildOffer(offerId, group);
        await SendRawAsync(payload, ct).ConfigureAwait(false);
        await _accepts.WaitAsync(offerId.ToString("N"), TimeSpan.FromSeconds(30), ct).ConfigureAwait(false);
        long bytes = 0;
        var ok = 0;
        var failed = 0;
        for (var i = 0; i < group.Count; i++)
        {
            var file = group[i];
            var row = origin + i;
            if (file.IsDirectory)
            {
                if (file.ShowInList)
                {
                    Report(new ItemUpdate(batchId, row, file.RelativePath, 0, 0, "发送", "完成", null));
                    settled.Add(row);
                }
                continue;
            }
            if (file.ShowInList)
                Report(new ItemUpdate(batchId, row, file.RelativePath, file.Size, 0, "发送", "传输中", null));
            RuntimeSignals.CurrentFile = file.RelativePath;
            RuntimeSignals.CurrentSize = file.Size;
            var fileSw = Stopwatch.StartNew();
            byte status;
            try
            {
                status = await SendOneAsync(offerId, i, file, batchId, row, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException)
            {
                Log.Error(ex, "发送文件失败 {RelativePath}", file.RelativePath);
                throw;
            }
            if (status == 0)
            {
                bytes += Math.Max(0, file.Size - LastResumeOffset);
                ok++;
                settled.Add(row);
                if (file.ShowInList)
                    Report(new ItemUpdate(batchId, row, file.RelativePath, file.Size, file.Size, "发送", "完成", null));
                Log.Information(
                    "文件完成 方向 {Direction} {RelativePath} 大小 {Size} 耗时 {ElapsedMs} 起始偏移 {Offset}",
                    "发送", file.RelativePath, file.Size, fileSw.ElapsedMilliseconds, LastResumeOffset);
            }
            else
            {
                failed++;
                settled.Add(row);
                var reason = status == 1 ? "校验不一致" : "对方无法保存";
                if (file.ShowInList)
                    Report(new ItemUpdate(batchId, row, file.RelativePath, file.Size, 0, "发送", "失败", reason));
                Log.Warning("文件失败 方向 {Direction} {RelativePath} 原因 {Reason}", "发送", file.RelativePath, reason);
            }
        }
        await SendSimpleAsync(MsgType.BatchDone, offerId, ct).ConfigureAwait(false);
        return (bytes, ok, failed);
    }

    async Task<byte> SendOneAsync(Guid offerId, int index, OutgoingFile file, Guid batchId, int row, CancellationToken ct)
    {
        var start = new Buf();
        start.U8(MsgType.FileStart);
        start.G(offerId);
        start.I32(index);
        start.I64(file.Size);
        await SendRawAsync(start.ToArray(), ct).ConfigureAwait(false);
        var offset = await _startAcks.WaitAsync(Key(offerId, index), TimeSpan.FromSeconds(30), ct).ConfigureAwait(false);
        LastResumeOffset = offset;
        if (offset < 0)
            return 2;
        if (offset > file.Size)
            offset = 0;
        var hash = await FileHash.HashPrefixAsync(file.FullPath, offset, ct).ConfigureAwait(false);
        await using var fs = new FileStream(
            file.FullPath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite,
            256 * 1024, FileOptions.Asynchronous | FileOptions.SequentialScan);
        fs.Position = offset;
        var buffer = ArrayPool<byte>.Shared.Rent(Protocol.ChunkSize);
        try
        {
            long pos = offset;
            long lastUi = 0;
            while (pos < file.Size)
            {
                ct.ThrowIfCancellationRequested();
                var n = await fs.ReadAsync(buffer.AsMemory(0, (int)Math.Min(Protocol.ChunkSize, file.Size - pos)), ct).ConfigureAwait(false);
                if (n == 0)
                    break;
                hash.Append(buffer.AsSpan(0, n));
                await SendChunkAsync(offerId, index, pos, buffer, n, ct).ConfigureAwait(false);
                pos += n;
                RuntimeSignals.CurrentDone = pos;
                RuntimeSignals.AddBytes(n);
                var now = Environment.TickCount64;
                if (file.ShowInList && (now - lastUi >= 100 || pos >= file.Size))
                {
                    lastUi = now;
                    Report(new ItemUpdate(batchId, row, file.RelativePath, file.Size, pos, "发送", "传输中", null));
                }
                if (AppLog.ChunkDetail)
                    Log.Debug("分块 方向 {Direction} 文件 {Index} 偏移 {Offset} 长度 {Length}", "发送", index, pos - n, n);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
        var done = new Buf();
        done.U8(MsgType.FileDone);
        done.G(offerId);
        done.I32(index);
        done.Raw(FileHash.Snapshot(hash));
        await SendRawAsync(done.ToArray(), ct).ConfigureAwait(false);
        return await _fileAcks.WaitAsync(Key(offerId, index), TimeSpan.FromMinutes(60), ct).ConfigureAwait(false);
    }

    async Task AcquireAsync(CancellationToken ct)
    {
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            var claimId = Guid.NewGuid();
            var ready = false;
            lock (_gate)
            {
                if (_state == WireState.Idle)
                {
                    _state = WireState.Claiming;
                    _localClaimId = claimId;
                    ready = true;
                }
            }
            if (!ready)
            {
                await WaitIdleAsync(ct).ConfigureAwait(false);
                continue;
            }
            var wait = _grants.WaitAsync(claimId.ToString("N"), TimeSpan.FromSeconds(30), ct);
            await SendSimpleAsync(MsgType.Claim, claimId, ct).ConfigureAwait(false);
            bool won;
            try
            {
                won = await wait.ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                lock (_gate)
                {
                    if (_state == WireState.Claiming)
                        _state = WireState.Idle;
                }
                Log.Warning(ex, "占用传输通道失败");
                Die(ex);
                throw;
            }
            if (won)
            {
                lock (_gate)
                    _state = WireState.LocalActive;
                return;
            }
            await WaitIdleAsync(ct).ConfigureAwait(false);
        }
    }

    async Task ReleaseWireAsync()
    {
        try
        {
            if (!_remoteCancelled && (_operationCts?.IsCancellationRequested ?? false))
                await SendSimpleAsync(MsgType.Cancel, _localClaimId, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Log.Debug(ex, "发送取消消息失败");
        }
        try
        {
            await SendSimpleAsync(MsgType.Release, _localClaimId, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Log.Debug(ex, "发送释放消息失败");
        }
        lock (_gate)
        {
            if (_state is WireState.LocalActive or WireState.Claiming)
                _state = WireState.Idle;
            SignalIdleLocked();
        }
    }

    async Task ReceiveLoopAsync(Channel<Msg> channel, CancellationToken ct)
    {
        var batchId = Guid.NewGuid();
        var rowBase = 0;
        var ok = 0;
        var failed = 0;
        long bytes = 0;
        var sawOffer = false;
        var sw = Stopwatch.StartNew();
        RuntimeSignals.Enter();
        try
        {
            while (true)
            {
                Msg msg;
                try
                {
                    msg = await channel.Reader.ReadAsync(ct).ConfigureAwait(false);
                }
                catch (ChannelClosedException)
                {
                    break;
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                if (msg.Type == MsgType.Release)
                {
                    msg.Dispose();
                    break;
                }
                if (msg.Type == MsgType.Cancel)
                {
                    msg.Dispose();
                    continue;
                }
                if (msg.Type != MsgType.Offer)
                {
                    Log.Warning("接收时忽略消息 {Type}", msg.Type);
                    msg.Dispose();
                    continue;
                }
                sawOffer = true;
                var result = await HandleOfferAsync(msg, channel, batchId, rowBase, ct).ConfigureAwait(false);
                rowBase = result.NextRow;
                ok += result.Ok;
                failed += result.Failed;
                bytes += result.Bytes;
                if (result.Stop)
                    break;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Log.Error(ex, "接收失败 对方 {Peer}", RemoteName);
        }
        finally
        {
            if (sawOffer)
            {
                var elapsed = sw.Elapsed.TotalSeconds;
                Log.Information(
                    "批次结束 方向 {Direction} 对方 {Peer} 文件 {FileCount} 字节 {Bytes} 耗时 {ElapsedMs} 吞吐MBps {Mbps:0.00} 成功 {Ok} 失败 {Failed} 批次 {Batch}",
                    "接收", RemoteName, ok + failed, bytes, sw.ElapsedMilliseconds,
                    elapsed > 0 ? bytes / 1024d / 1024d / elapsed : 0,
                    ok, failed, batchId);
            }
            RuntimeSignals.Leave();
            FinishRemote();
        }
    }

    async Task<(int NextRow, int Ok, int Failed, long Bytes, bool Stop)> HandleOfferAsync(
        Msg offer, Channel<Msg> channel, Guid batchId, int rowBase, CancellationToken ct)
    {
        var entries = offer.Entries ?? throw new InvalidDataException("缺少文件清单");
        var offerId = offer.Id;
        offer.Dispose();
        if (string.IsNullOrWhiteSpace(SaveFolder))
            throw new IOException("没有接收目录");
        try
        {
            var driveRoot = Path.GetPathRoot(SaveFolder);
            if (!string.IsNullOrEmpty(driveRoot))
            {
                var drive = new DriveInfo(driveRoot);
                Log.Information("接收盘 {Drive} 可用字节 {Free} 目录 {Folder}", drive.Name, drive.AvailableFreeSpace, SaveFolder);
            }
        }
        catch (Exception ex)
        {
            Log.Warning(ex, "读取接收盘空间失败");
        }
        foreach (var entry in entries)
        {
            if (!entry.IsDirectory)
                continue;
            try { ReceiveLayout.EnsureDirectory(SaveFolder, entry.RelativePath); }
            catch (Exception ex) { Log.Warning(ex, "创建文件夹失败 {Path}", entry.RelativePath); }
        }
        var rowOf = new int[entries.Count];
        var ok = 0;
        var failed = 0;
        long bytes = 0;
        for (var i = 0; i < entries.Count; i++)
        {
            rowOf[i] = rowBase + i;
            if (!ShowEntry(entries[i], entries))
                continue;
            if (entries[i].IsDirectory)
            {
                Report(new ItemUpdate(batchId, rowOf[i], entries[i].RelativePath, 0, 0, "接收", "完成", null));
                ok++;
            }
            else
            {
                Report(new ItemUpdate(batchId, rowOf[i], entries[i].RelativePath, entries[i].Size, 0, "接收", "等待", null));
            }
        }
        await SendSimpleAsync(MsgType.Accept, offerId, ct).ConfigureAwait(false);

        FileStream? fs = null;
        XxHash64? hash = null;
        PlannedFile plan = default;
        var hasPlan = false;
        var openIndex = -1;
        long written = 0;
        long lastUi = 0;
        var fileSw = new Stopwatch();
        var done = new bool[entries.Count];
        try
        {
            while (true)
            {
                Msg incoming = await channel.Reader.ReadAsync(ct).ConfigureAwait(false);
                using (incoming)
                {
                    if (incoming.Type == MsgType.Release)
                        return (rowBase + entries.Count, ok, failed, bytes, true);
                    if (incoming.Type == MsgType.Cancel)
                    {
                        failed += MarkRemaining(entries, rowOf, done, batchId, "已取消", "已取消");
                        return (rowBase + entries.Count, ok, failed, bytes, false);
                    }
                    if (incoming.Type == MsgType.BatchDone)
                        return (rowBase + entries.Count, ok, failed, bytes, false);
                    if (incoming.Type == MsgType.FileStart)
                    {
                        await CloseWriteAsync(fs).ConfigureAwait(false);
                        fs = null;
                        hasPlan = false;
                        openIndex = incoming.Index;
                        if (openIndex < 0 || openIndex >= entries.Count || entries[openIndex].IsDirectory)
                        {
                            await SendFileStartAckAsync(offerId, openIndex, -1, ct).ConfigureAwait(false);
                            continue;
                        }
                        var entry = entries[openIndex];
                        RuntimeSignals.CurrentFile = entry.RelativePath;
                        RuntimeSignals.CurrentSize = entry.Size;
                        fileSw.Restart();
                        Report(new ItemUpdate(batchId, rowOf[openIndex], entry.RelativePath, entry.Size, 0, "接收", "传输中", null));
                        try
                        {
                            plan = ReceiveLayout.Plan(SaveFolder, entry.RelativePath, entry.Size);
                            hasPlan = true;
                        }
                        catch (Exception ex)
                        {
                            Log.Warning(ex, "无法保存 {Path}", entry.RelativePath);
                            await SendFileStartAckAsync(offerId, openIndex, -1, ct).ConfigureAwait(false);
                            Report(new ItemUpdate(batchId, rowOf[openIndex], entry.RelativePath, entry.Size, 0, "接收", "失败", ex.Message));
                            done[openIndex] = true;
                            failed++;
                            continue;
                        }
                        written = plan.ResumeOffset;
                        hash = await FileHash.HashPrefixAsync(plan.PartPath, written, ct).ConfigureAwait(false);
                        fs = new FileStream(
                            plan.PartPath, FileMode.OpenOrCreate, FileAccess.Write, FileShare.None,
                            256 * 1024, FileOptions.Asynchronous | FileOptions.SequentialScan);
                        if (written == 0)
                            fs.SetLength(0);
                        fs.Position = written;
                        await SendFileStartAckAsync(offerId, openIndex, written, ct).ConfigureAwait(false);
                        continue;
                    }
                    if (incoming.Type == MsgType.Chunk)
                    {
                        if (fs == null || hash == null || incoming.Index != openIndex || incoming.Pool == null)
                            throw new IOException("收到了无法对应的文件分块");
                        if (incoming.Offset != written)
                            throw new IOException("分块顺序错误");
                        var data = incoming.Pool.AsMemory(incoming.DataOffset, incoming.DataLength);
                        await fs.WriteAsync(data, ct).ConfigureAwait(false);
                        hash.Append(incoming.Pool.AsSpan(incoming.DataOffset, incoming.DataLength));
                        written += incoming.DataLength;
                        RuntimeSignals.CurrentDone = written;
                        RuntimeSignals.AddBytes(incoming.DataLength);
                        var now = Environment.TickCount64;
                        if (now - lastUi >= 100)
                        {
                            lastUi = now;
                            var entry = entries[openIndex];
                            Report(new ItemUpdate(batchId, rowOf[openIndex], entry.RelativePath, entry.Size, written, "接收", "传输中", null));
                        }
                        if (AppLog.ChunkDetail)
                            Log.Debug("分块 方向 {Direction} 文件 {Index} 偏移 {Offset} 长度 {Length}", "接收", openIndex, incoming.Offset, incoming.DataLength);
                        continue;
                    }
                    if (incoming.Type == MsgType.FileDone)
                    {
                        if (fs == null || hash == null || !hasPlan || incoming.Index != openIndex || incoming.Hash == null)
                            throw new IOException("文件结束消息无法对应");
                        var entry = entries[openIndex];
                        var actual = FileHash.Snapshot(hash);
                        var matched = actual.AsSpan().SequenceEqual(incoming.Hash);
                        await fs.FlushAsync(ct).ConfigureAwait(false);
                        await fs.DisposeAsync().ConfigureAwait(false);
                        fs = null;
                        if (!matched)
                        {
                            ReceiveLayout.TryDelete(plan.PartPath);
                            ReceiveLayout.TryDelete(plan.MetaPath);
                            await SendFileAckAsync(offerId, openIndex, 1, ct).ConfigureAwait(false);
                            Report(new ItemUpdate(batchId, rowOf[openIndex], entry.RelativePath, entry.Size, written, "接收", "失败", "校验不一致"));
                            Log.Warning("校验不一致 {RelativePath} 大小 {Size}", entry.RelativePath, entry.Size);
                            done[openIndex] = true;
                            failed++;
                            continue;
                        }
                        try
                        {
                            if (File.Exists(plan.FinalPath))
                                throw new IOException("目标文件已存在");
                            File.Move(plan.PartPath, plan.FinalPath);
                            ReceiveLayout.TryDelete(plan.MetaPath);
                        }
                        catch (Exception ex)
                        {
                            Log.Error(ex, "落盘失败 {Path}", plan.FinalPath);
                            await SendFileAckAsync(offerId, openIndex, 2, ct).ConfigureAwait(false);
                            Report(new ItemUpdate(batchId, rowOf[openIndex], entry.RelativePath, entry.Size, written, "接收", "失败", ex.Message));
                            done[openIndex] = true;
                            failed++;
                            continue;
                        }
                        await SendFileAckAsync(offerId, openIndex, 0, ct).ConfigureAwait(false);
                        Report(new ItemUpdate(batchId, rowOf[openIndex], entry.RelativePath, entry.Size, entry.Size, "接收", "完成", null));
                        Log.Information(
                            "文件完成 方向 {Direction} {RelativePath} 大小 {Size} 本次字节 {Transferred} 耗时 {ElapsedMs} 起始偏移 {Offset}",
                            "接收", entry.RelativePath, entry.Size, Math.Max(0, written - plan.ResumeOffset), fileSw.ElapsedMilliseconds, plan.ResumeOffset);
                        bytes += Math.Max(0, written - plan.ResumeOffset);
                        ok++;
                        done[openIndex] = true;
                        hasPlan = false;
                    }
                }
            }
        }
        catch (Exception ex) when (ex is IOException or OperationCanceledException or ChannelClosedException)
        {
            if (fs != null)
            {
                try { await fs.DisposeAsync().ConfigureAwait(false); } catch { }
                fs = null;
            }
            var status = ex is OperationCanceledException ? "已取消" : "失败";
            MarkRemaining(entries, rowOf, done, batchId, status, ex.Message);
            Log.Warning(ex, "接收批次中断");
            throw;
        }
        finally
        {
            if (fs != null)
                await fs.DisposeAsync().ConfigureAwait(false);
        }
    }

    int MarkRemaining(List<WireEntry> entries, int[] rowOf, bool[] done, Guid batchId, string status, string error)
    {
        var count = 0;
        for (var i = 0; i < entries.Count; i++)
        {
            if (done[i] || entries[i].IsDirectory || !ShowEntry(entries[i], entries))
                continue;
            Report(new ItemUpdate(batchId, rowOf[i], entries[i].RelativePath, entries[i].Size, 0, "接收", status, error));
            done[i] = true;
            count++;
        }
        return count;
    }

    static bool ShowEntry(WireEntry entry, List<WireEntry> all)
    {
        if (!entry.IsDirectory)
            return true;
        var prefix = entry.RelativePath.TrimEnd('\\') + "\\";
        return !all.Any(f => !f.IsDirectory && f.RelativePath.StartsWith(prefix, StringComparison.OrdinalIgnoreCase));
    }

    async Task RunOutboundHandshakeAsync(Guid expectedRemoteId, CancellationToken ct)
    {
        var hello = new Buf();
        hello.U8(MsgType.Hello);
        hello.U8(Protocol.Version);
        hello.G(_localId);
        hello.Str(_localName);
        await SendRawAsync(hello.ToArray(), ct).ConfigureAwait(false);
        var frame = await ReadFrameAsync(ct).ConfigureAwait(false) ?? throw new IOException("对方在握手时断开");
        try
        {
            var reply = ParseHello(frame.Buffer, frame.Length);
            if (reply.Type == MsgType.Error)
                throw new IOException(string.IsNullOrWhiteSpace(reply.Name) ? "握手失败" : reply.Name);
            if (reply.Type != MsgType.HelloAck)
                throw new IOException("握手回应无效");
            if (reply.Version != Protocol.Version)
                throw new IOException("对方版本不一致，请两边使用同一版本");
            if (reply.Id != expectedRemoteId)
                throw new IOException("连到了另一台电脑");
            _remoteId = reply.Id;
            RemoteName = reply.Name;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(frame.Buffer);
        }
        Log.Information("链路已建立 对方 {Peer} {RemoteId} 角色 {Role}", RemoteName, _remoteId, "发起");
    }

    async Task RunInboundHandshakeAsync(Func<Guid, IPAddress, bool> allow, CancellationToken ct)
    {
        var remoteIp = ((IPEndPoint)_socket.RemoteEndPoint!).Address;
        var frame = await ReadFrameAsync(ct).ConfigureAwait(false) ?? throw new IOException("对方在握手时断开");
        Guid remoteId;
        string remoteName;
        try
        {
            var hello = ParseHello(frame.Buffer, frame.Length);
            if (hello.Type != MsgType.Hello)
                throw new IOException("握手消息无效");
            if (hello.Version != Protocol.Version)
                throw new IOException("对方版本不一致，请两边使用同一版本");
            remoteId = hello.Id;
            remoteName = hello.Name;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(frame.Buffer);
        }
        if (!allow(remoteId, remoteIp))
        {
            try { await SendErrorAsync("未在局域网中发现这台电脑", ct).ConfigureAwait(false); } catch { }
            throw new IOException("拒绝了未发现的电脑 " + remoteName);
        }
        var ack = new Buf();
        ack.U8(MsgType.HelloAck);
        ack.U8(Protocol.Version);
        ack.G(_localId);
        ack.Str(_localName);
        await SendRawAsync(ack.ToArray(), ct).ConfigureAwait(false);
        _remoteId = remoteId;
        RemoteName = remoteName;
        Log.Information("链路已建立 对方 {Peer} {RemoteId} 角色 {Role}", RemoteName, _remoteId, "接受");
    }

    void StartReadLoop() => _readTask = Task.Run(() => ReadLoopAsync(_lifetime.Token));

    async Task ReadLoopAsync(CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested && IsAlive)
            {
                var frame = await ReadFrameAsync(ct).ConfigureAwait(false);
                if (frame is not { } packet)
                {
                    Die(new IOException("对方已断开"));
                    return;
                }
                Msg msg;
                try
                {
                    msg = Parse(packet.Buffer, packet.Length);
                    msg.Pool = packet.Buffer;
                }
                catch
                {
                    ArrayPool<byte>.Shared.Return(packet.Buffer);
                    throw;
                }
                await DispatchAsync(msg, ct).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or IOException or ObjectDisposedException or SocketException)
        {
            Die(ex);
        }
        catch (Exception ex)
        {
            Log.Error(ex, "读取连接数据失败");
            Die(ex);
        }
    }

    async Task DispatchAsync(Msg msg, CancellationToken ct)
    {
        try
        {
            if (msg.Type == MsgType.Error)
            {
                var error = new IOException(string.IsNullOrWhiteSpace(msg.Text) ? "对方返回错误" : msg.Text);
                Log.Warning("对方返回错误 {Message}", error.Message);
                _grants.FailAll(error);
                _accepts.FailAll(error);
                _startAcks.FailAll(error);
                _fileAcks.FailAll(error);
                try { _operationCts?.Cancel(); } catch { }
                try { _receiveCts?.Cancel(); } catch { }
                msg.Dispose();
                return;
            }
            if (msg.Type == MsgType.Grant)
            {
                _grants.Set(msg.Id.ToString("N"), true);
                msg.Dispose();
                return;
            }
            if (msg.Type == MsgType.Accept)
            {
                _accepts.Set(msg.Id.ToString("N"), true);
                msg.Dispose();
                return;
            }
            if (msg.Type == MsgType.FileStartAck)
            {
                _startAcks.Set(Key(msg.Id, msg.Index), msg.Offset);
                msg.Dispose();
                return;
            }
            if (msg.Type == MsgType.FileAck)
            {
                _fileAcks.Set(Key(msg.Id, msg.Index), msg.Status);
                msg.Dispose();
                return;
            }
            if (msg.Type == MsgType.Claim)
            {
                await HandleClaimAsync(msg.Id, ct).ConfigureAwait(false);
                msg.Dispose();
                return;
            }
            if (msg.Type == MsgType.Cancel && _state != WireState.RemoteActive)
            {
                _remoteCancelled = true;
                try { _operationCts?.Cancel(); } catch { }
                msg.Dispose();
                return;
            }
            if (msg.Type == MsgType.Release)
            {
                Channel<Msg>? releaseChannel = null;
                Task? worker = null;
                lock (_gate)
                {
                    if (_state == WireState.RemoteActive)
                    {
                        releaseChannel = _receiveChannel;
                        worker = _receiveWorker;
                    }
                }
                if (releaseChannel != null)
                {
                    await releaseChannel.Writer.WriteAsync(msg, ct).ConfigureAwait(false);
                    if (worker != null)
                        await worker.ConfigureAwait(false);
                    return;
                }
                msg.Dispose();
                FinishRemote();
                return;
            }

            Channel<Msg>? channel = null;
            lock (_gate)
            {
                if (_state == WireState.RemoteActive)
                    channel = _receiveChannel;
            }
            if (channel != null && IsReceiveMessage(msg.Type))
            {
                await channel.Writer.WriteAsync(msg, ct).ConfigureAwait(false);
                return;
            }
            Log.Warning("忽略消息 {Type} 状态 {State}", msg.Type, _state);
            msg.Dispose();
        }
        catch
        {
            msg.Dispose();
            throw;
        }
    }

    async Task HandleClaimAsync(Guid theirClaim, CancellationToken ct)
    {
        var grant = false;
        Guid? lostClaim = null;
        lock (_gate)
        {
            if (_state == WireState.Idle)
            {
                _state = WireState.RemoteActive;
                StartWorkerLocked();
                grant = true;
            }
            else if (_state == WireState.Claiming && LocalLoses())
            {
                _state = WireState.RemoteActive;
                StartWorkerLocked();
                lostClaim = _localClaimId;
                grant = true;
            }
            else if (_state != WireState.Claiming)
            {
                Log.Warning("在状态 {State} 收到占用请求", _state);
            }
        }
        if (lostClaim != null)
            _grants.Set(lostClaim.Value.ToString("N"), false);
        if (grant)
            await SendSimpleAsync(MsgType.Grant, theirClaim, ct).ConfigureAwait(false);
    }

    bool LocalLoses() => string.CompareOrdinal(_localId.ToString("N"), _remoteId.ToString("N")) > 0;

    void StartWorkerLocked()
    {
        if (_receiveWorker is { IsCompleted: false })
            return;
        _receiveChannel = Channel.CreateBounded<Msg>(new BoundedChannelOptions(4)
        {
            SingleReader = true,
            SingleWriter = true,
            FullMode = BoundedChannelFullMode.Wait
        });
        _receiveCts?.Dispose();
        _receiveCts = CancellationTokenSource.CreateLinkedTokenSource(_lifetime.Token);
        var channel = _receiveChannel;
        var token = _receiveCts.Token;
        _receiveWorker = Task.Run(() => ReceiveLoopAsync(channel, token));
    }

    void FinishRemote()
    {
        Channel<Msg>? channel;
        lock (_gate)
        {
            channel = _receiveChannel;
            _receiveChannel = null;
            if (_state == WireState.RemoteActive)
                _state = WireState.Idle;
            SignalIdleLocked();
        }
        channel?.Writer.TryComplete();
    }

    Task WaitIdleAsync(CancellationToken ct)
    {
        lock (_gate)
        {
            if (_state == WireState.Idle)
                return Task.CompletedTask;
            var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _idleWaiters.Add(tcs);
            ct.Register(() => tcs.TrySetCanceled(ct));
            return tcs.Task;
        }
    }

    void SignalIdleLocked()
    {
        foreach (var waiter in _idleWaiters)
            waiter.TrySetResult();
        _idleWaiters.Clear();
    }

    static bool IsReceiveMessage(byte type) => type is
        MsgType.Offer or MsgType.FileStart or MsgType.Chunk or MsgType.FileDone
        or MsgType.BatchDone or MsgType.Cancel or MsgType.Release;

    static string Key(Guid id, int index) => id.ToString("N") + ":" + index;

    static byte[] BuildOffer(Guid id, IReadOnlyList<OutgoingFile> group)
    {
        var buf = new Buf();
        buf.U8(MsgType.Offer);
        buf.G(id);
        buf.I32(group.Count);
        foreach (var file in group)
        {
            buf.U8(file.IsDirectory ? (byte)1 : (byte)0);
            buf.I64(file.Size);
            buf.Str(file.RelativePath);
        }
        return buf.ToArray();
    }

    async Task SendSimpleAsync(byte type, Guid id, CancellationToken ct)
    {
        var buf = new Buf();
        buf.U8(type);
        buf.G(id);
        await SendRawAsync(buf.ToArray(), ct).ConfigureAwait(false);
    }

    async Task SendErrorAsync(string text, CancellationToken ct)
    {
        var buf = new Buf();
        buf.U8(MsgType.Error);
        buf.Str(text);
        await SendRawAsync(buf.ToArray(), ct).ConfigureAwait(false);
    }

    async Task SendFileStartAckAsync(Guid id, int index, long offset, CancellationToken ct)
    {
        var buf = new Buf();
        buf.U8(MsgType.FileStartAck);
        buf.G(id);
        buf.I32(index);
        buf.I64(offset);
        await SendRawAsync(buf.ToArray(), ct).ConfigureAwait(false);
    }

    async Task SendFileAckAsync(Guid id, int index, byte status, CancellationToken ct)
    {
        var buf = new Buf();
        buf.U8(MsgType.FileAck);
        buf.G(id);
        buf.I32(index);
        buf.U8(status);
        await SendRawAsync(buf.ToArray(), ct).ConfigureAwait(false);
    }

    async Task SendChunkAsync(Guid id, int index, long offset, byte[] data, int count, CancellationToken ct)
    {
        var header = new byte[1 + 16 + 4 + 8];
        header[0] = MsgType.Chunk;
        id.TryWriteBytes(header.AsSpan(1, 16));
        BinaryPrimitives.WriteInt32LittleEndian(header.AsSpan(17, 4), index);
        BinaryPrimitives.WriteInt64LittleEndian(header.AsSpan(21, 8), offset);
        await _writeLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            BinaryPrimitives.WriteInt32LittleEndian(_lenBuf, header.Length + count);
            await _stream.WriteAsync(_lenBuf, ct).ConfigureAwait(false);
            await _stream.WriteAsync(header, ct).ConfigureAwait(false);
            await _stream.WriteAsync(data.AsMemory(0, count), ct).ConfigureAwait(false);
            _payloadBytes += count;
            if (FaultAfterPayloadBytes > 0 && _payloadBytes >= FaultAfterPayloadBytes)
            {
                _socket.Close();
                throw new IOException("连接被中断");
            }
        }
        finally
        {
            _writeLock.Release();
        }
    }

    async Task SendRawAsync(ReadOnlyMemory<byte> payload, CancellationToken ct)
    {
        if (payload.Length <= 0 || payload.Length > Protocol.MaxFrame)
            throw new InvalidDataException("报文长度异常");
        await _writeLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            BinaryPrimitives.WriteInt32LittleEndian(_lenBuf, payload.Length);
            await _stream.WriteAsync(_lenBuf, ct).ConfigureAwait(false);
            await _stream.WriteAsync(payload, ct).ConfigureAwait(false);
        }
        finally
        {
            _writeLock.Release();
        }
    }

    async Task<(byte[] Buffer, int Length)?> ReadFrameAsync(CancellationToken ct)
    {
        if (!await ReadExactAsync(_header, ct).ConfigureAwait(false))
            return null;
        var len = BinaryPrimitives.ReadInt32LittleEndian(_header);
        if (len <= 0 || len > Protocol.MaxFrame)
            throw new InvalidDataException("报文长度异常: " + len);
        var buf = ArrayPool<byte>.Shared.Rent(len);
        if (!await ReadExactAsync(buf.AsMemory(0, len), ct).ConfigureAwait(false))
        {
            ArrayPool<byte>.Shared.Return(buf);
            return null;
        }
        return (buf, len);
    }

    async Task<bool> ReadExactAsync(Memory<byte> destination, CancellationToken ct)
    {
        var offset = 0;
        while (offset < destination.Length)
        {
            var n = await _stream.ReadAsync(destination[offset..], ct).ConfigureAwait(false);
            if (n == 0)
                return false;
            offset += n;
        }
        return true;
    }

    readonly record struct HelloInfo(byte Type, byte Version, Guid Id, string Name);

    static HelloInfo ParseHello(byte[] buffer, int length)
    {
        var reader = new Reader(buffer.AsSpan(0, length));
        var type = reader.U8();
        if (type == MsgType.Error)
            return new HelloInfo(type, 0, Guid.Empty, reader.Str());
        return new HelloInfo(type, reader.U8(), reader.Guid(), reader.Str());
    }

    static Msg Parse(byte[] pool, int length)
    {
        var reader = new Reader(pool.AsSpan(0, length));
        var msg = new Msg { Type = reader.U8() };
        switch (msg.Type)
        {
            case MsgType.Claim:
            case MsgType.Grant:
            case MsgType.Release:
            case MsgType.Accept:
            case MsgType.BatchDone:
            case MsgType.Cancel:
                msg.Id = reader.Guid();
                break;
            case MsgType.Error:
                msg.Text = reader.Str();
                break;
            case MsgType.FileStart:
                msg.Id = reader.Guid();
                msg.Index = reader.I32();
                msg.Size = reader.I64();
                break;
            case MsgType.FileStartAck:
                msg.Id = reader.Guid();
                msg.Index = reader.I32();
                msg.Offset = reader.I64();
                break;
            case MsgType.FileAck:
                msg.Id = reader.Guid();
                msg.Index = reader.I32();
                msg.Status = reader.U8();
                break;
            case MsgType.FileDone:
                msg.Id = reader.Guid();
                msg.Index = reader.I32();
                msg.Hash = reader.Bytes(8);
                break;
            case MsgType.Chunk:
                msg.Id = reader.Guid();
                msg.Index = reader.I32();
                msg.Offset = reader.I64();
                msg.DataOffset = reader.Position;
                msg.DataLength = length - reader.Position;
                if (msg.DataLength < 0)
                    throw new InvalidDataException("分块长度异常");
                break;
            case MsgType.Offer:
                msg.Id = reader.Guid();
                var count = reader.I32();
                if (count < 0 || count > Protocol.GroupSize)
                    throw new InvalidDataException("清单数量异常");
                var entries = new List<WireEntry>(count);
                for (var i = 0; i < count; i++)
                {
                    var flags = reader.U8();
                    var size = reader.I64();
                    var path = reader.Str();
                    entries.Add(new WireEntry
                    {
                        RelativePath = path,
                        Size = size,
                        IsDirectory = (flags & 1) != 0
                    });
                }
                msg.Entries = entries;
                break;
            default:
                throw new InvalidDataException("未知消息 " + msg.Type);
        }
        return msg;
    }

    int MarkUnfinished(IReadOnlyList<OutgoingFile> files, Guid batchId, HashSet<int> settled, string status, string error)
    {
        var count = 0;
        for (var i = 0; i < files.Count; i++)
        {
            if (settled.Contains(i) || !files[i].ShowInList || files[i].IsDirectory)
                continue;
            Report(new ItemUpdate(batchId, i, files[i].RelativePath, files[i].Size, 0, "发送", status, error));
            settled.Add(i);
            count++;
        }
        return count;
    }

    void Report(ItemUpdate update)
    {
        try { OnItem?.Invoke(update); }
        catch (Exception ex) { Log.Error(ex, "更新传输界面失败"); }
    }

    static async Task CloseWriteAsync(FileStream? stream)
    {
        if (stream != null)
            await stream.DisposeAsync().ConfigureAwait(false);
    }

    static void Prepare(Socket socket)
    {
        socket.NoDelay = true;
        socket.SendBufferSize = 1024 * 1024;
        socket.ReceiveBufferSize = 1024 * 1024;
        try
        {
            socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
            socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveTime, 30);
            socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveInterval, 5);
            socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveRetryCount, 3);
        }
        catch
        {
            // 保持默认存活探测即可。
        }
    }

    void Die(Exception? ex)
    {
        if (Interlocked.Exchange(ref _dead, 1) != 0)
            return;
        var error = ex ?? new IOException("连接已断开");
        _grants.FailAll(error);
        _accepts.FailAll(error);
        _startAcks.FailAll(error);
        _fileAcks.FailAll(error);
        try { _lifetime.Cancel(); } catch { }
        try { _operationCts?.Cancel(); } catch { }
        try { _receiveCts?.Cancel(); } catch { }
        Channel<Msg>? channel;
        lock (_gate)
            channel = _receiveChannel;
        channel?.Writer.TryComplete(error);
        try { _socket.Close(); } catch { }
        if (ex == null || ex is IOException or SocketException or ObjectDisposedException or OperationCanceledException)
            Log.Information("连接中断 {Peer} {Reason}", string.IsNullOrEmpty(RemoteName) ? _remoteId.ToString() : RemoteName, ex?.Message ?? "本地关闭");
        else
            Log.Error(ex, "连接异常 {Peer}", RemoteName);
        try { Closed?.Invoke(); }
        catch (Exception callbackEx) { Log.Error(callbackEx, "断开回调失败"); }
        _done.TrySetResult();
    }

    public async ValueTask DisposeAsync()
    {
        Die(null);
        try
        {
            if (_readTask != null)
                await _readTask.WaitAsync(TimeSpan.FromSeconds(2)).ConfigureAwait(false);
        }
        catch { }
        try { _client.Dispose(); } catch { }
    }
}
