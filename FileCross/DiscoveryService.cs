using System.Net.NetworkInformation;
using System.Text;

namespace FileCross;

static class NetInfo
{
    public static List<IPAddress> LocalIPv4()
    {
        var list = new List<IPAddress>();
        foreach (var ni in NetworkInterface.GetAllNetworkInterfaces())
        {
            if (ni.OperationalStatus != OperationalStatus.Up)
                continue;
            if (ni.NetworkInterfaceType == NetworkInterfaceType.Loopback)
                continue;
            foreach (var ua in ni.GetIPProperties().UnicastAddresses)
            {
                if (ua.Address.AddressFamily == AddressFamily.InterNetwork)
                    list.Add(ua.Address);
            }
        }
        return list;
    }

    public static bool SharesSubnet(IPAddress remote)
    {
        if (IPAddress.IsLoopback(remote))
            return true;
        var remoteBytes = remote.GetAddressBytes();
        foreach (var ni in NetworkInterface.GetAllNetworkInterfaces())
        {
            if (ni.OperationalStatus != OperationalStatus.Up)
                continue;
            foreach (var ua in ni.GetIPProperties().UnicastAddresses)
            {
                if (ua.Address.AddressFamily != AddressFamily.InterNetwork || ua.IPv4Mask == null)
                    continue;
                var ip = ua.Address.GetAddressBytes();
                var mask = ua.IPv4Mask.GetAddressBytes();
                var same = true;
                for (var i = 0; i < 4; i++)
                {
                    if ((ip[i] & mask[i]) != (remoteBytes[i] & mask[i]))
                    {
                        same = false;
                        break;
                    }
                }
                if (same)
                    return true;
            }
        }
        return false;
    }

    public static List<IPAddress> Broadcasts()
    {
        var list = new List<IPAddress> { IPAddress.Broadcast };
        foreach (var ni in NetworkInterface.GetAllNetworkInterfaces())
        {
            if (ni.OperationalStatus != OperationalStatus.Up)
                continue;
            if (ni.NetworkInterfaceType == NetworkInterfaceType.Loopback)
                continue;
            foreach (var ua in ni.GetIPProperties().UnicastAddresses)
            {
                if (ua.Address.AddressFamily != AddressFamily.InterNetwork || ua.IPv4Mask == null)
                    continue;
                var ip = ua.Address.GetAddressBytes();
                var mask = ua.IPv4Mask.GetAddressBytes();
                var broadcast = new byte[4];
                for (var i = 0; i < 4; i++)
                    broadcast[i] = (byte)(ip[i] | (byte)~mask[i]);
                list.Add(new IPAddress(broadcast));
            }
        }
        return list;
    }
}

sealed record PeerInfo(Guid Id, string Name, IPAddress Address, int TcpPort)
{
    public IPEndPoint EndPoint => new(Address, TcpPort);
}

static class DiscoveryPacket
{
    public const byte Announce = 0;
    public const byte ConnectRequest = 1;
    public const int Port = 47821;

    public static byte[] Build(byte kind, Guid self, int tcpPort, Guid target, string name)
    {
        var nameBytes = Encoding.UTF8.GetBytes(string.IsNullOrWhiteSpace(name) ? "电脑" : name);
        if (nameBytes.Length > 64)
            nameBytes = nameBytes[..64];
        var buf = new byte[41 + nameBytes.Length];
        buf[0] = (byte)'F';
        buf[1] = (byte)'C';
        buf[2] = (byte)'0';
        buf[3] = (byte)'1';
        buf[4] = Protocol.Version;
        buf[5] = kind;
        self.TryWriteBytes(buf.AsSpan(6, 16));
        BinaryPrimitives.WriteUInt16LittleEndian(buf.AsSpan(22, 2), (ushort)tcpPort);
        target.TryWriteBytes(buf.AsSpan(24, 16));
        buf[40] = (byte)nameBytes.Length;
        nameBytes.CopyTo(buf.AsSpan(41));
        return buf;
    }

    public readonly struct Parsed
    {
        public byte Kind { get; init; }
        public Guid DeviceId { get; init; }
        public int TcpPort { get; init; }
        public Guid TargetId { get; init; }
        public string Name { get; init; }
    }

    public static bool TryParse(ReadOnlySpan<byte> buf, out Parsed parsed)
    {
        parsed = default;
        if (buf.Length < 41)
            return false;
        if (buf[0] != 'F' || buf[1] != 'C' || buf[2] != '0' || buf[3] != '1' || buf[4] != Protocol.Version)
            return false;
        var nameLen = buf[40];
        if (buf.Length < 41 + nameLen)
            return false;
        parsed = new Parsed
        {
            Kind = buf[5],
            DeviceId = new Guid(buf.Slice(6, 16)),
            TcpPort = BinaryPrimitives.ReadUInt16LittleEndian(buf.Slice(22, 2)),
            TargetId = new Guid(buf.Slice(24, 16)),
            Name = Encoding.UTF8.GetString(buf.Slice(41, nameLen))
        };
        return parsed.TcpPort > 0 && !string.IsNullOrWhiteSpace(parsed.Name);
    }
}

sealed class DiscoveryService : IAsyncDisposable
{
    readonly Guid _self;
    readonly string _name;
    readonly int _tcpPort;
    readonly object _gate = new();
    readonly Dictionary<Guid, Slot> _peers = new();
    readonly CancellationTokenSource _cts = new();
    Socket? _socket;
    Task? _announce;
    Task? _receive;
    bool _broadcastErrorLogged;

    public event Action? PeersChanged;
    public event Action<PeerInfo>? ConnectRequested;

    sealed class Slot
    {
        public required PeerInfo Info { get; set; }
        public DateTime LastSeenUtc { get; set; }
    }

    public DiscoveryService(Guid self, string name, int tcpPort)
    {
        _self = self;
        _name = name;
        _tcpPort = tcpPort;
    }

    public void Start()
    {
        _socket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        _socket.ExclusiveAddressUse = false;
        _socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
        _socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.Broadcast, true);
        _socket.Bind(new IPEndPoint(IPAddress.Any, DiscoveryPacket.Port));
        Announce();
        _receive = Task.Run(() => ReceiveLoopAsync(_cts.Token));
        _announce = Task.Run(() => AnnounceLoopAsync(_cts.Token));
    }

    public IReadOnlyList<PeerInfo> Snapshot()
    {
        lock (_gate)
            return _peers.Values.Select(s => s.Info).OrderBy(p => p.Name, StringComparer.CurrentCultureIgnoreCase).ToList();
    }

    public PeerInfo? Find(Guid id)
    {
        lock (_gate)
            return _peers.TryGetValue(id, out var slot) ? slot.Info : null;
    }

    public void SendConnectRequest(IPAddress address, Guid targetId)
    {
        var socket = _socket;
        if (socket == null)
            return;
        var packet = DiscoveryPacket.Build(DiscoveryPacket.ConnectRequest, _self, _tcpPort, targetId, _name);
        socket.SendTo(packet, new IPEndPoint(address, DiscoveryPacket.Port));
    }

    async Task AnnounceLoopAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(2));
        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                Sweep();
                Announce();
            }
        }
        catch (OperationCanceledException) { }
    }

    void Announce()
    {
        var socket = _socket;
        if (socket == null)
            return;
        var packet = DiscoveryPacket.Build(DiscoveryPacket.Announce, _self, _tcpPort, Guid.Empty, _name);
        var sent = 0;
        Exception? last = null;
        foreach (var address in NetInfo.Broadcasts().Distinct())
        {
            try
            {
                socket.SendTo(packet, new IPEndPoint(address, DiscoveryPacket.Port));
                sent++;
            }
            catch (Exception ex)
            {
                last = ex;
            }
        }
        if (sent == 0 && !_broadcastErrorLogged)
        {
            _broadcastErrorLogged = true;
            Log.Warning(last, "局域网广播失败");
        }
    }

    void Sweep()
    {
        List<PeerInfo> removed = new();
        var now = DateTime.UtcNow;
        lock (_gate)
        {
            foreach (var pair in _peers.ToList())
            {
                if (now - pair.Value.LastSeenUtc <= TimeSpan.FromSeconds(6))
                    continue;
                _peers.Remove(pair.Key);
                removed.Add(pair.Value.Info);
            }
        }
        foreach (var peer in removed)
            Log.Information("设备离线 {Name} {DeviceId} {Address}", peer.Name, peer.Id, peer.Address);
        if (removed.Count > 0)
            PeersChanged?.Invoke();
    }

    async Task ReceiveLoopAsync(CancellationToken ct)
    {
        var buffer = new byte[512];
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var result = await _socket!.ReceiveFromAsync(buffer, SocketFlags.None, new IPEndPoint(IPAddress.Any, 0), ct).ConfigureAwait(false);
                if (result.RemoteEndPoint is not IPEndPoint remote)
                    continue;
                Handle(buffer.AsSpan(0, result.ReceivedBytes), remote.Address);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                Log.Error(ex, "发现端口读取失败");
                try { await Task.Delay(1000, ct).ConfigureAwait(false); } catch { break; }
            }
        }
    }

    void Handle(ReadOnlySpan<byte> data, IPAddress remote)
    {
        if (!NetInfo.SharesSubnet(remote))
            return;
        if (!DiscoveryPacket.TryParse(data, out var parsed))
            return;
        if (parsed.DeviceId == _self)
            return;
        var info = new PeerInfo(parsed.DeviceId, parsed.Name, remote, parsed.TcpPort);
        if (parsed.Kind == DiscoveryPacket.ConnectRequest)
        {
            if (parsed.TargetId != _self)
                return;
            Log.Information("收到连接请求 {Name} {Address} {DeviceId}", info.Name, info.Address, info.Id);
            Upsert(info, logArrival: true);
            ConnectRequested?.Invoke(info);
            return;
        }
        if (parsed.Kind != DiscoveryPacket.Announce)
            return;
        Upsert(info, logArrival: true);
    }

    void Upsert(PeerInfo info, bool logArrival)
    {
        var changed = false;
        var isNew = false;
        lock (_gate)
        {
            if (_peers.TryGetValue(info.Id, out var slot))
            {
                slot.LastSeenUtc = DateTime.UtcNow;
                if (slot.Info != info)
                {
                    slot.Info = info;
                    changed = true;
                }
            }
            else
            {
                _peers[info.Id] = new Slot { Info = info, LastSeenUtc = DateTime.UtcNow };
                changed = true;
                isNew = true;
            }
        }
        if (isNew && logArrival)
            Log.Information("设备上线 {Name} {Address} {DeviceId} 端口 {Port}", info.Name, info.Address, info.Id, info.TcpPort);
        if (changed)
            PeersChanged?.Invoke();
    }

    public async ValueTask DisposeAsync()
    {
        try { _cts.Cancel(); } catch { }
        try { _socket?.Close(); } catch { }
        try
        {
            if (_announce != null)
                await _announce.ConfigureAwait(false);
            if (_receive != null)
                await _receive.ConfigureAwait(false);
        }
        catch { }
        _socket?.Dispose();
        _cts.Dispose();
    }
}
