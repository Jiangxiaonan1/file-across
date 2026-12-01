namespace FileCross;

sealed class AppController : IAsyncDisposable
{
    readonly TcpListener _listener;
    readonly DiscoveryService _discovery;
    readonly CancellationTokenSource _lifetime = new();
    readonly SemaphoreSlim _connectGate = new(1, 1);
    readonly SemaphoreSlim _sendGate = new(1, 1);
    readonly object _linkLock = new();
    readonly object _retryLock = new();
    readonly List<OutgoingFile> _lastSend = new();
    readonly HashSet<string> _failedRel = new(StringComparer.OrdinalIgnoreCase);
    PeerLink? _link;
    int _stopped;

    public Guid LocalId { get; }
    public string LocalName { get; }
    public AppSettings Settings { get; }
    public event Action? PeersChanged;
    public event Action<bool, string, Guid>? ConnectionChanged;
    public event Action<ItemUpdate>? ItemUpdated;
    public event Action<string>? StatusMessage;

    public AppController(AppSettings settings)
    {
        Settings = settings;
        LocalId = LoadOrCreateId();
        LocalName = Environment.MachineName;
        _listener = new TcpListener(IPAddress.Any, 0);
        _listener.Start();
        var port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _discovery = new DiscoveryService(LocalId, LocalName, port);
        _discovery.PeersChanged += () => PeersChanged?.Invoke();
        _discovery.ConnectRequested += peer => _ = OnConnectRequestedAsync(peer);
    }

    public void Start()
    {
        var port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        var ips = string.Join(", ", NetInfo.LocalIPv4().Select(ip => ip.ToString()));
        Log.Information("监听 TCP {Port} 本机地址 {Addresses} 设备 {DeviceId}", port, ips, LocalId);
        _discovery.Start();
        _ = Task.Run(() => ListenLoopAsync(_lifetime.Token));
    }

    public IReadOnlyList<PeerInfo> Peers() => _discovery.Snapshot();

    public string SaveFolder
    {
        get => Settings.SaveFolder;
        set
        {
            if (string.IsNullOrWhiteSpace(value))
                return;
            Directory.CreateDirectory(value);
            Settings.SaveFolder = value;
            Settings.Save();
            lock (_linkLock)
            {
                if (_link != null)
                    _link.SaveFolder = value;
            }
            Log.Information("接收目录改为 {Folder}", value);
        }
    }

    public Task ConnectAsync(PeerInfo peer) => Task.Run(() => ConnectCoreAsync(peer, _lifetime.Token));

    public Task DisconnectAsync() => Task.Run(DisconnectCoreAsync);

    public Task SendPathsAsync(string[] paths, CancellationToken ct) => Task.Run(() => SendCoreAsync(paths, ct));

    public Task RetryFailedAsync(CancellationToken ct) => Task.Run(() => RetryCoreAsync(ct));

    public void CancelTransfer()
    {
        PeerLink? link;
        lock (_linkLock)
            link = _link;
        link?.CancelActive();
    }

    async Task ConnectCoreAsync(PeerInfo peer, CancellationToken ct)
    {
        if (peer.Id == LocalId)
            throw new InvalidOperationException("这是本机");
        if (Roles.LocalIsClient(LocalId, peer.Id))
        {
            await ConnectOutboundAsync(peer, ct).ConfigureAwait(false);
            return;
        }

        Log.Information("等待对方连入 {Name} {Address}", peer.Name, peer.Address);
        var until = DateTime.UtcNow + TimeSpan.FromSeconds(6);
        while (DateTime.UtcNow < until)
        {
            ct.ThrowIfCancellationRequested();
            if (IsConnectedTo(peer.Id))
                return;
            try { _discovery.SendConnectRequest(peer.Address, peer.Id); }
            catch (Exception ex) { Log.Warning(ex, "发送连接请求失败 {Name}", peer.Name); }
            await Task.Delay(400, ct).ConfigureAwait(false);
        }
        if (!IsConnectedTo(peer.Id))
            throw new TimeoutException("对方没有回应。请确认那边的窗口开着。");
    }

    async Task OnConnectRequestedAsync(PeerInfo peer)
    {
        try
        {
            if (!Roles.LocalIsClient(LocalId, peer.Id))
                return;
            if (IsConnectedTo(peer.Id))
                return;
            await ConnectOutboundAsync(peer, _lifetime.Token).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Log.Warning(ex, "回应连接请求失败 {Name}", peer.Name);
            StatusMessage?.Invoke("连接失败：" + ex.Message);
        }
    }

    async Task ConnectOutboundAsync(PeerInfo peer, CancellationToken ct)
    {
        await _connectGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (IsConnectedTo(peer.Id))
                return;
            PeerLink? old;
            lock (_linkLock)
            {
                old = _link;
                _link = null;
            }
            if (old != null)
            {
                old.CancelActive();
                await old.DisposeAsync().ConfigureAwait(false);
            }
            var fresh = _discovery.Find(peer.Id) ?? peer;
            var link = await PeerLink.ConnectAsync(fresh.EndPoint, LocalId, LocalName, fresh.Id, ct).ConfigureAwait(false);
            Attach(link);
        }
        finally
        {
            _connectGate.Release();
        }
    }

    async Task ListenLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await _listener.AcceptTcpClientAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                Log.Error(ex, "接受连接失败");
                try { await Task.Delay(300, ct).ConfigureAwait(false); } catch { break; }
                continue;
            }
            _ = Task.Run(() => AdoptInboundAsync(client), ct);
        }
    }

    async Task AdoptInboundAsync(TcpClient client)
    {
        try
        {
            var link = await PeerLink.AcceptAsync(client, LocalId, LocalName, AllowPeer, _lifetime.Token).ConfigureAwait(false);
            await _connectGate.WaitAsync(_lifetime.Token).ConfigureAwait(false);
            try
            {
                PeerLink? current;
                lock (_linkLock)
                    current = _link;
                if (current is { IsAlive: true })
                {
                    Log.Information("已有连接，关闭新的接入 {Name}", link.RemoteName);
                    await link.DisposeAsync().ConfigureAwait(false);
                    return;
                }
                Attach(link);
            }
            finally
            {
                _connectGate.Release();
            }
        }
        catch (Exception ex)
        {
            Log.Information("拒绝连接 {Reason}", ex.Message);
            try { client.Close(); } catch { }
        }
    }

    bool AllowPeer(Guid id, IPAddress address)
    {
        var peer = _discovery.Find(id);
        return peer != null && (peer.Address.Equals(address) || IPAddress.IsLoopback(address));
    }

    void Attach(PeerLink link)
    {
        link.SaveFolder = Settings.SaveFolder;
        link.OnItem = OnLinkItem;
        link.Closed += () => Detach(link);
        lock (_linkLock)
            _link = link;
        Log.Information("已连接 {Peer} {RemoteId} 角色 {Role}", link.RemoteName, link.RemoteId, link.IsOutbound ? "发起" : "接受");
        ConnectionChanged?.Invoke(true, link.RemoteName, link.RemoteId);
        StatusMessage?.Invoke("已连接 " + link.RemoteName);
    }

    void Detach(PeerLink link)
    {
        var removed = false;
        lock (_linkLock)
        {
            if (_link == link)
            {
                _link = null;
                removed = true;
            }
        }
        if (!removed)
            return;
        Log.Information("连接已断开 {Peer}", link.RemoteName);
        ConnectionChanged?.Invoke(false, "", Guid.Empty);
        StatusMessage?.Invoke("连接已断开");
    }

    void OnLinkItem(ItemUpdate update)
    {
        if (update.Direction == "发送")
        {
            lock (_retryLock)
            {
                if (update.Status is "失败" or "已取消")
                    _failedRel.Add(update.RelativePath);
                else if (update.Status == "完成")
                    _failedRel.Remove(update.RelativePath);
            }
        }
        ItemUpdated?.Invoke(update);
    }

    async Task SendCoreAsync(string[] paths, CancellationToken ct)
    {
        await _sendGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            PeerLink? link;
            lock (_linkLock)
                link = _link;
            if (link is not { IsAlive: true })
                throw new IOException("先连接一台电脑，再拖入文件");
            StatusMessage?.Invoke("正在读取文件列表…");
            var files = FileListing.Collect(paths);
            if (files.Count == 0 || files.All(f => f.IsDirectory && !f.ShowInList))
            {
                if (!files.Any(f => !f.IsDirectory) && !files.Any(f => f.IsDirectory && f.ShowInList))
                    throw new IOException("没有可发送的文件");
            }
            if (files.Count == 0)
                throw new IOException("没有可发送的文件");
            lock (_retryLock)
            {
                _lastSend.Clear();
                _lastSend.AddRange(files);
                _failedRel.Clear();
            }
            var sendable = files.Count(f => !f.IsDirectory);
            Log.Information("拖入 文件 {Files} 文件夹 {Dirs}", sendable, files.Count - sendable);
            StatusMessage?.Invoke("正在发送…");
            link.SaveFolder = Settings.SaveFolder;
            await link.SendAsync(files, ct).ConfigureAwait(false);
            StatusMessage?.Invoke(FailedCount() > 0 ? "发送结束，有失败项" : "发送完成");
        }
        finally
        {
            _sendGate.Release();
        }
    }

    async Task RetryCoreAsync(CancellationToken ct)
    {
        List<OutgoingFile> files;
        lock (_retryLock)
        {
            files = _lastSend.Where(f => !f.IsDirectory && _failedRel.Contains(f.RelativePath)).ToList();
        }
        if (files.Count == 0)
            throw new IOException("没有失败的发送项");
        await _sendGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            PeerLink? link;
            lock (_linkLock)
                link = _link;
            if (link is not { IsAlive: true })
                throw new IOException("连接已断开，请重新连接后再重试");
            Log.Information("重试失败项 {Count}", files.Count);
            StatusMessage?.Invoke("正在重试…");
            link.SaveFolder = Settings.SaveFolder;
            await link.SendAsync(files, ct).ConfigureAwait(false);
            StatusMessage?.Invoke(FailedCount() > 0 ? "重试结束，仍有失败项" : "重试完成");
        }
        finally
        {
            _sendGate.Release();
        }
    }

    int FailedCount()
    {
        lock (_retryLock)
            return _failedRel.Count;
    }

    async Task DisconnectCoreAsync()
    {
        PeerLink? link;
        lock (_linkLock)
        {
            link = _link;
            _link = null;
        }
        if (link == null)
            return;
        link.CancelActive();
        await link.DisposeAsync().ConfigureAwait(false);
        ConnectionChanged?.Invoke(false, "", Guid.Empty);
        StatusMessage?.Invoke("已断开");
    }

    bool IsConnectedTo(Guid id)
    {
        lock (_linkLock)
            return _link is { IsAlive: true } && _link.RemoteId == id;
    }

    public void Shutdown()
    {
        if (Interlocked.Exchange(ref _stopped, 1) != 0)
            return;
        try { _lifetime.Cancel(); } catch { }
        PeerLink? link;
        lock (_linkLock)
        {
            link = _link;
            _link = null;
        }
        try { link?.CancelActive(); } catch { }
        try { link?.DisposeAsync().AsTask().Wait(TimeSpan.FromSeconds(1)); } catch { }
        try { _listener.Stop(); } catch { }
        try { _discovery.DisposeAsync().AsTask().Wait(TimeSpan.FromSeconds(1)); } catch { }
    }

    public ValueTask DisposeAsync()
    {
        Shutdown();
        return ValueTask.CompletedTask;
    }

    static Guid LoadOrCreateId()
    {
        try
        {
            if (File.Exists(DataPaths.DeviceIdFile) &&
                Guid.TryParse(File.ReadAllText(DataPaths.DeviceIdFile).Trim(), out var existing))
                return existing;
        }
        catch (Exception ex)
        {
            Log.Warning(ex, "读取设备标识失败，重新生成");
        }
        var created = Guid.NewGuid();
        File.WriteAllText(DataPaths.DeviceIdFile, created.ToString("D"));
        return created;
    }
}
