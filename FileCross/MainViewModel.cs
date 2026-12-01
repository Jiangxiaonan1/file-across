using System.Collections.ObjectModel;
using System.Windows;
using System.Windows.Media;
using System.Windows.Threading;

namespace FileCross;

sealed class PeerRow : Observable
{
    public PeerRow(PeerInfo info)
    {
        Id = info.Id;
        Update(info);
    }

    public Guid Id { get; }
    public string Name { get; private set; } = "";
    public string AddressText { get; private set; } = "";
    public bool IsCurrent { get; private set; }
    public bool CanConnect { get; private set; } = true;
    public string ActionText => IsCurrent ? "已连接" : "连接";

    public PeerInfo ToInfo() => new(Id, Name, IPAddress.Parse(AddressText), _port);

    int _port;

    public void Update(PeerInfo info)
    {
        Name = info.Name;
        AddressText = info.Address.ToString();
        _port = info.TcpPort;
        Raise(nameof(Name));
        Raise(nameof(AddressText));
    }

    public void SetState(bool current, bool canConnect)
    {
        IsCurrent = current;
        CanConnect = canConnect;
        Raise(nameof(IsCurrent));
        Raise(nameof(CanConnect));
        Raise(nameof(ActionText));
    }
}

sealed class TransferRow : Observable
{
    static readonly SolidColorBrush Green = Freeze(Color.FromRgb(31, 122, 77));
    static readonly SolidColorBrush Red = Freeze(Color.FromRgb(156, 59, 49));
    static readonly SolidColorBrush Accent = Freeze(Color.FromRgb(14, 107, 82));
    static readonly SolidColorBrush Muted = Freeze(Color.FromRgb(110, 103, 95));

    public TransferRow(ItemUpdate update)
    {
        Index = update.Index;
        RelativePath = update.RelativePath;
        Direction = update.Direction;
        Size = update.Size;
        Apply(update);
    }

    public int Index { get; }
    public string RelativePath { get; }
    public string Direction { get; }
    public long Size { get; private set; }
    public long Done { get; private set; }
    public string Status { get; private set; } = "等待";
    public string? Error { get; private set; }

    public double Percent => Size <= 0
        ? Status == "完成" ? 100 : 0
        : Math.Min(100, Done * 100d / Size);

    public string MetaText => $"{Direction} · {TextFmt.Bytes(Size)} · {Percent:0}%";

    public Brush StatusBrush => Status switch
    {
        "完成" => Green,
        "失败" or "已取消" => Red,
        "传输中" => Accent,
        _ => Muted
    };

    public void Apply(ItemUpdate update)
    {
        if (update.Size > 0)
            Size = update.Size;
        Done = update.Done;
        Status = update.Status;
        Error = update.Error;
        Raise(nameof(Size));
        Raise(nameof(Done));
        Raise(nameof(Status));
        Raise(nameof(Error));
        Raise(nameof(Percent));
        Raise(nameof(MetaText));
        Raise(nameof(StatusBrush));
    }

    static SolidColorBrush Freeze(Color color)
    {
        var brush = new SolidColorBrush(color);
        brush.Freeze();
        return brush;
    }
}

abstract class Observable : System.ComponentModel.INotifyPropertyChanged
{
    public event System.ComponentModel.PropertyChangedEventHandler? PropertyChanged;

    protected void Raise(string name) =>
        PropertyChanged?.Invoke(this, new System.ComponentModel.PropertyChangedEventArgs(name));
}

sealed class MainViewModel : Observable
{
    readonly AppController _controller;
    readonly SynchronizationContext _ui;
    readonly DispatcherTimer _timer;
    readonly Dictionary<int, TransferRow> _rows = new();
    Guid _batch = Guid.Empty;
    Guid _connectedId;
    long _lastSpeedBytes;
    DateTime _lastSpeedAt = DateTime.UtcNow;
    double _speed;
    int _transfers;
    bool _logChunks;

    public MainViewModel(AppController controller)
    {
        _controller = controller;
        _ui = SynchronizationContext.Current ?? new SynchronizationContext();
        LocalName = controller.LocalName;
        DataRoot = DataPaths.Root;
        SaveFolder = controller.SaveFolder;
        _logChunks = controller.Settings.LogChunks;
        StatusText = "正在寻找同一 WiFi 上的电脑…";
        DropTitle = "把文件或文件夹拖到这里";
        DropSubtitle = "连接后即可发送";
        SummaryText = "还没有传输";
        _controller.PeersChanged += () => RefreshPeers();
        _controller.ConnectionChanged += (connected, name, id) => OnConnectionChanged(connected, name, id);
        _controller.ItemUpdated += OnItem;
        _controller.StatusMessage += text => Ui(() => StatusText = text);
        _timer = new DispatcherTimer { Interval = TimeSpan.FromMilliseconds(500) };
        _timer.Tick += (_, _) => RefreshSummary(true);
        _timer.Start();
    }

    public ObservableCollection<PeerRow> Peers { get; } = new();
    public ObservableCollection<TransferRow> Items { get; } = new();

    public string LocalName { get; }
    public string DataRoot { get; }
    public string SaveFolder { get; private set; }
    public string StatusText { get; private set; }
    public string ConnectedName { get; private set; } = "";
    public string DropTitle { get; private set; }
    public string DropSubtitle { get; private set; }
    public string SummaryText { get; private set; }
    public bool IsConnected { get; private set; }
    public bool IsTransferring { get; private set; }
    public bool IsConnecting { get; private set; }
    public bool IsDragOver { get; set; }
    public bool CanRetry { get; private set; }
    public Visibility PeerHintVisibility => Peers.Count == 0 ? Visibility.Visible : Visibility.Collapsed;

    public bool LogChunks
    {
        get => _logChunks;
        set
        {
            if (_logChunks == value)
                return;
            _logChunks = value;
            AppLog.SetChunkDetail(value);
            _controller.Settings.LogChunks = value;
            _controller.Settings.Save();
            Raise(nameof(LogChunks));
        }
    }

    public void RefreshPeers() => Ui(() => SyncPeers(_controller.Peers()));

    public async Task ConnectAsync(PeerRow row)
    {
        if (IsTransferring)
        {
            StatusText = "这一批传完再切换电脑";
            Raise(nameof(StatusText));
            return;
        }
        IsConnecting = true;
        StatusText = "正在连接 " + row.Name + "…";
        Raise(nameof(IsConnecting));
        Raise(nameof(StatusText));
        RefreshPeerButtons();
        try
        {
            await _controller.ConnectAsync(row.ToInfo());
        }
        catch (Exception ex)
        {
            Log.Error(ex, "连接失败 {Name}", row.Name);
            StatusText = "连接失败：" + ex.Message;
            Raise(nameof(StatusText));
        }
        finally
        {
            IsConnecting = false;
            Raise(nameof(IsConnecting));
            RefreshPeerButtons();
        }
    }

    public async Task DisconnectAsync()
    {
        try { await _controller.DisconnectAsync(); }
        catch (Exception ex)
        {
            Log.Error(ex, "断开失败");
            StatusText = "断开失败：" + ex.Message;
            Raise(nameof(StatusText));
        }
    }

    public async Task DropAsync(string[] paths)
    {
        if (!IsConnected)
        {
            StatusText = "先连接一台电脑，再拖入文件";
            Raise(nameof(StatusText));
            return;
        }
        Interlocked.Increment(ref _transfers);
        Ui(() =>
        {
            IsTransferring = true;
            Raise(nameof(IsTransferring));
            RefreshPeerButtons();
            UpdateDropHint();
        });
        try
        {
            await _controller.SendPathsAsync(paths, CancellationToken.None);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Log.Error(ex, "发送失败");
            Ui(() =>
            {
                StatusText = ex.Message;
                Raise(nameof(StatusText));
            });
        }
        finally
        {
            if (Interlocked.Decrement(ref _transfers) == 0)
            {
                Ui(() =>
                {
                    IsTransferring = false;
                    Raise(nameof(IsTransferring));
                    RefreshPeerButtons();
                    UpdateDropHint();
                    RefreshSummary(false);
                });
            }
        }
    }

    public async Task RetryAsync()
    {
        if (!CanRetry || IsTransferring)
            return;
        Interlocked.Increment(ref _transfers);
        Ui(() =>
        {
            IsTransferring = true;
            Raise(nameof(IsTransferring));
            UpdateDropHint();
        });
        try
        {
            await _controller.RetryFailedAsync(CancellationToken.None);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Log.Error(ex, "重试失败");
            Ui(() =>
            {
                StatusText = ex.Message;
                Raise(nameof(StatusText));
            });
        }
        finally
        {
            if (Interlocked.Decrement(ref _transfers) == 0)
                Ui(() =>
                {
                    IsTransferring = false;
                    Raise(nameof(IsTransferring));
                    UpdateDropHint();
                    RefreshSummary(false);
                });
        }
    }

    public void Cancel() => _controller.CancelTransfer();

    public void ChangeSaveFolder(string folder)
    {
        _controller.SaveFolder = folder;
        SaveFolder = _controller.SaveFolder;
        Raise(nameof(SaveFolder));
    }

    void OnConnectionChanged(bool connected, string name, Guid id)
    {
        Ui(() =>
        {
            IsConnected = connected;
            ConnectedName = connected ? name : "";
            _connectedId = connected ? id : Guid.Empty;
            StatusText = connected ? "已连接 " + name : "连接已断开";
            Raise(nameof(IsConnected));
            Raise(nameof(ConnectedName));
            Raise(nameof(StatusText));
            RefreshPeerButtons();
            UpdateDropHint();
        });
    }

    void OnItem(ItemUpdate update) => Ui(() =>
    {
        if (update.BatchId != _batch)
        {
            _batch = update.BatchId;
            Items.Clear();
            _rows.Clear();
            _lastSpeedBytes = 0;
            _lastSpeedAt = DateTime.UtcNow;
            _speed = 0;
        }
        if (!_rows.TryGetValue(update.Index, out var row))
        {
            row = new TransferRow(update);
            _rows[update.Index] = row;
            Items.Add(row);
        }
        else
        {
            row.Apply(update);
        }
        RefreshSummary(false);
    });

    void SyncPeers(IReadOnlyList<PeerInfo> peers)
    {
        var ids = peers.Select(p => p.Id).ToHashSet();
        for (var i = Peers.Count - 1; i >= 0; i--)
        {
            if (!ids.Contains(Peers[i].Id))
                Peers.RemoveAt(i);
        }
        foreach (var peer in peers)
        {
            var row = Peers.FirstOrDefault(p => p.Id == peer.Id);
            if (row == null)
                Peers.Add(new PeerRow(peer));
            else
                row.Update(peer);
        }
        if (IsConnected)
        {
            var current = Peers.FirstOrDefault(p => p.IsCurrent) ?? Peers.FirstOrDefault(p => p.Id == _connectedId);
            if (current != null)
                _connectedId = current.Id;
        }
        RefreshPeerButtons();
        Raise(nameof(PeerHintVisibility));
    }

    void RefreshPeerButtons()
    {
        foreach (var peer in Peers)
            peer.SetState(IsConnected && peer.Id == _connectedId, !IsTransferring && !IsConnecting && !(IsConnected && peer.Id == _connectedId));
    }

    void UpdateDropHint()
    {
        if (!IsConnected)
        {
            DropTitle = "把文件或文件夹拖到这里";
            DropSubtitle = "连接后即可发送";
        }
        else if (IsTransferring)
        {
            DropTitle = "正在传输";
            DropSubtitle = "这一批结束后可以继续拖入";
        }
        else
        {
            DropTitle = "拖放到这里，发给 " + ConnectedName;
            DropSubtitle = "文件和文件夹都可以，松手即开始";
        }
        Raise(nameof(DropTitle));
        Raise(nameof(DropSubtitle));
    }

    void RefreshSummary(bool fromTimer)
    {
        var total = Items.Count;
        var done = Items.Count(i => i.Status == "完成");
        var failed = Items.Count(i => i.Status is "失败" or "已取消");
        var bytesDone = Items.Sum(i => i.Done);
        var bytesTotal = Items.Sum(i => Math.Max(i.Size, i.Done));
        if (fromTimer && IsTransferring)
        {
            var now = DateTime.UtcNow;
            var seconds = (now - _lastSpeedAt).TotalSeconds;
            if (seconds >= 0.4)
            {
                _speed = Math.Max(0, bytesDone - _lastSpeedBytes) / seconds;
                _lastSpeedBytes = bytesDone;
                _lastSpeedAt = now;
            }
        }
        if (!IsTransferring)
            _speed = 0;
        SummaryText = total == 0
            ? "还没有传输"
            : IsTransferring
                ? $"{done}/{total} · {TextFmt.Bytes(bytesDone)} / {TextFmt.Bytes(bytesTotal)} · {TextFmt.Bytes((long)_speed)}/s"
                : failed > 0
                    ? $"完成 {done} 个，失败 {failed} 个"
                    : $"完成 {done} 个 · {TextFmt.Bytes(bytesTotal)}";
        CanRetry = IsConnected && !IsTransferring && Items.Any(i => i.Direction == "发送" && i.Status is "失败" or "已取消");
        Raise(nameof(SummaryText));
        Raise(nameof(CanRetry));
    }

    void Ui(Action action)
    {
        if (SynchronizationContext.Current == _ui)
            action();
        else
            _ui.Post(_ => action(), null);
    }
}
