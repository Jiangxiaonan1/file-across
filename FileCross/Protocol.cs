using System.Text;

namespace FileCross;

static class MsgType
{
    public const byte Hello = 1;
    public const byte HelloAck = 2;
    public const byte Claim = 3;
    public const byte Grant = 4;
    public const byte Release = 5;
    public const byte Offer = 6;
    public const byte Accept = 7;
    public const byte FileStart = 8;
    public const byte FileStartAck = 9;
    public const byte Chunk = 10;
    public const byte FileDone = 11;
    public const byte FileAck = 12;
    public const byte BatchDone = 13;
    public const byte Cancel = 14;
    public const byte Error = 15;
}

static class Protocol
{
    public const byte Version = 1;
    public const int ChunkSize = 1024 * 1024;
    public const int MaxFrame = 16 * 1024 * 1024;
    public const int GroupSize = 2000;
}

static class Roles
{
    public static bool LocalIsClient(Guid local, Guid remote) =>
        string.CompareOrdinal(local.ToString("N"), remote.ToString("N")) < 0;
}

readonly record struct ItemUpdate(
    Guid BatchId,
    int Index,
    string RelativePath,
    long Size,
    long Done,
    string Direction,
    string Status,
    string? Error);

sealed class WireEntry
{
    public required string RelativePath { get; init; }
    public long Size { get; init; }
    public bool IsDirectory { get; init; }
}

sealed class Msg : IDisposable
{
    public byte Type;
    public Guid Id;
    public int Index;
    public long Offset;
    public long Size;
    public byte Status;
    public byte[]? Hash;
    public string? Text;
    public List<WireEntry>? Entries;
    public byte[]? Pool;
    public int DataOffset;
    public int DataLength;

    public void Dispose()
    {
        if (Pool == null)
            return;
        ArrayPool<byte>.Shared.Return(Pool);
        Pool = null;
    }
}

ref struct Reader
{
    readonly ReadOnlySpan<byte> _buf;
    int _o;

    public Reader(ReadOnlySpan<byte> buf) => _buf = buf;

    public int Position => _o;

    void Need(int n)
    {
        if ((uint)n > (uint)(_buf.Length - _o))
            throw new InvalidDataException("报文不完整");
    }

    public byte U8()
    {
        Need(1);
        return _buf[_o++];
    }

    public ushort U16()
    {
        Need(2);
        var v = BinaryPrimitives.ReadUInt16LittleEndian(_buf.Slice(_o, 2));
        _o += 2;
        return v;
    }

    public int I32()
    {
        Need(4);
        var v = BinaryPrimitives.ReadInt32LittleEndian(_buf.Slice(_o, 4));
        _o += 4;
        return v;
    }

    public long I64()
    {
        Need(8);
        var v = BinaryPrimitives.ReadInt64LittleEndian(_buf.Slice(_o, 8));
        _o += 8;
        return v;
    }

    public Guid Guid()
    {
        Need(16);
        var g = new Guid(_buf.Slice(_o, 16));
        _o += 16;
        return g;
    }

    public string Str()
    {
        var n = U16();
        Need(n);
        var s = Encoding.UTF8.GetString(_buf.Slice(_o, n));
        _o += n;
        return s;
    }

    public byte[] Bytes(int n)
    {
        Need(n);
        var copy = _buf.Slice(_o, n).ToArray();
        _o += n;
        return copy;
    }
}

sealed class Buf
{
    readonly MemoryStream _ms = new();

    public void U8(byte v) => _ms.WriteByte(v);

    public void U16(ushort v)
    {
        Span<byte> b = stackalloc byte[2];
        BinaryPrimitives.WriteUInt16LittleEndian(b, v);
        _ms.Write(b);
    }

    public void I32(int v)
    {
        Span<byte> b = stackalloc byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(b, v);
        _ms.Write(b);
    }

    public void I64(long v)
    {
        Span<byte> b = stackalloc byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(b, v);
        _ms.Write(b);
    }

    public void G(Guid id)
    {
        Span<byte> b = stackalloc byte[16];
        id.TryWriteBytes(b);
        _ms.Write(b);
    }

    public void Str(string value)
    {
        var bytes = Encoding.UTF8.GetBytes(value);
        if (bytes.Length > ushort.MaxValue)
            throw new InvalidDataException("文本过长");
        U16((ushort)bytes.Length);
        _ms.Write(bytes);
    }

    public void Raw(ReadOnlySpan<byte> data) => _ms.Write(data);

    public byte[] ToArray() => _ms.ToArray();
}

sealed class PendingMap<T>
{
    readonly object _gate = new();
    readonly Dictionary<string, T> _early = new();
    readonly Dictionary<string, TaskCompletionSource<T>> _waiters = new();

    public async Task<T> WaitAsync(string key, TimeSpan timeout, CancellationToken ct)
    {
        TaskCompletionSource<T> tcs;
        CancellationTokenSource linked;
        lock (_gate)
        {
            if (_early.Remove(key, out var ready))
                return ready;
            tcs = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
            _waiters[key] = tcs;
            linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
            linked.CancelAfter(timeout);
        }

        linked.Token.Register(() =>
        {
            lock (_gate)
                _waiters.Remove(key);
            if (ct.IsCancellationRequested)
                tcs.TrySetCanceled(ct);
            else
                tcs.TrySetException(new TimeoutException("等待对方回应超时"));
        });

        try
        {
            return await tcs.Task.ConfigureAwait(false);
        }
        finally
        {
            linked.Dispose();
        }
    }

    public void Set(string key, T value)
    {
        TaskCompletionSource<T>? tcs = null;
        lock (_gate)
        {
            if (!_waiters.Remove(key, out tcs))
                _early[key] = value;
        }
        tcs?.TrySetResult(value);
    }

    public void FailAll(Exception ex)
    {
        List<TaskCompletionSource<T>> pending;
        lock (_gate)
        {
            pending = _waiters.Values.ToList();
            _waiters.Clear();
            _early.Clear();
        }
        foreach (var item in pending)
            item.TrySetException(ex);
    }
}
