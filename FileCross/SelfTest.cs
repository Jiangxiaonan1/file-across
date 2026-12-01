using System.IO.Hashing;

namespace FileCross;

static class SelfTest
{
    public static async Task<int> RunAsync()
    {
        var root = @"D:\FileCross\selftest";
        try
        {
            if (Directory.Exists(root))
                Directory.Delete(root, true);
        }
        catch
        {
            // 残留目录不阻止自检，后续写入会覆盖。
        }
        DataPaths.Configure(root);
        AppLog.Init();
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(90));
            await RunCoreAsync(root, cts.Token).ConfigureAwait(false);
            await File.WriteAllTextAsync(@"D:\FileCross\selftest-result.txt", "OK " + DateTime.Now.ToString("s")).ConfigureAwait(false);
            Log.Information("自检通过");
            return 0;
        }
        catch (Exception ex)
        {
            Log.Error(ex, "自检失败");
            try { await File.WriteAllTextAsync(@"D:\FileCross\selftest-result.txt", ex.ToString()).ConfigureAwait(false); } catch { }
            return 1;
        }
    }

    static async Task RunCoreAsync(string root, CancellationToken ct)
    {
        var self = Guid.Parse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1");
        var packet = DiscoveryPacket.Build(DiscoveryPacket.Announce, self, 47822, Guid.Empty, "自检机");
        Check(DiscoveryPacket.TryParse(packet, out var parsed), "发现报文无法解析");
        Check(parsed.DeviceId == self && parsed.TcpPort == 47822 && parsed.Name == "自检机", "发现报文内容不对");

        var src = Path.Combine(root, "src");
        Directory.CreateDirectory(Path.Combine(src, "资料", "子目录"));
        Directory.CreateDirectory(Path.Combine(src, "资料", "空目录"));
        await File.WriteAllTextAsync(Path.Combine(src, "资料", "子目录", "说明.txt"), "你好FileCross", ct).ConfigureAwait(false);
        await File.WriteAllTextAsync(Path.Combine(src, "my file.txt"), "space", ct).ConfigureAwait(false);
        await File.WriteAllBytesAsync(Path.Combine(src, "空.txt"), Array.Empty<byte>(), ct).ConfigureAwait(false);
        var sample = new byte[256 * 1024];
        new Random(1).NextBytes(sample);
        await File.WriteAllBytesAsync(Path.Combine(src, "资料", "bin.dat"), sample, ct).ConfigureAwait(false);

        var inboxB = Path.Combine(root, "inbox-b");
        var inboxA = Path.Combine(root, "inbox-a");
        Directory.CreateDirectory(inboxB);
        Directory.CreateDirectory(inboxA);

        var idA = Guid.Parse("00000000-0000-0000-0000-000000000001");
        var idB = Guid.Parse("00000000-0000-0000-0000-000000000002");
        var (linkA, linkB, listener) = await PairAsync(idA, idB, "A", "B", ct).ConfigureAwait(false);
        try
        {
            linkA.SaveFolder = inboxA;
            linkB.SaveFolder = inboxB;
            var outgoing = FileListing.Collect(new[] { src });
            Check(outgoing.Any(f => !f.IsDirectory), "没有枚举到待发送文件");
            await linkA.SendAsync(outgoing, ct).ConfigureAwait(false);
            SameText(Path.Combine(inboxB, "src", "资料", "子目录", "说明.txt"), "你好FileCross");
            SameText(Path.Combine(inboxB, "src", "my file.txt"), "space");
            Check(new FileInfo(Path.Combine(inboxB, "src", "空.txt")).Length == 0, "空文件大小不对");
            Check(Directory.Exists(Path.Combine(inboxB, "src", "资料", "空目录")), "空文件夹没有创建");
            SameBytes(Path.Combine(src, "资料", "bin.dat"), Path.Combine(inboxB, "src", "资料", "bin.dat"));

            var replyDir = Path.Combine(root, "reply");
            Directory.CreateDirectory(replyDir);
            var reply = Path.Combine(replyDir, "回传.txt");
            await File.WriteAllTextAsync(reply, "pong", ct).ConfigureAwait(false);
            await linkB.SendAsync(FileListing.Collect(new[] { reply }), ct).ConfigureAwait(false);
            SameText(Path.Combine(inboxA, "回传.txt"), "pong");

            var conflictDir = Path.Combine(root, "conflict-src");
            Directory.CreateDirectory(conflictDir);
            var conflictSrc = Path.Combine(conflictDir, "已有.txt");
            await File.WriteAllTextAsync(conflictSrc, "new", ct).ConfigureAwait(false);
            await File.WriteAllTextAsync(Path.Combine(inboxB, "已有.txt"), "old", ct).ConfigureAwait(false);
            await linkA.SendAsync(FileListing.Collect(new[] { conflictSrc }), ct).ConfigureAwait(false);
            SameText(Path.Combine(inboxB, "已有.txt"), "old");
            SameText(Path.Combine(inboxB, "已有 (1).txt"), "new");
        }
        finally
        {
            await linkA.DisposeAsync().ConfigureAwait(false);
            await linkB.DisposeAsync().ConfigureAwait(false);
            listener.Stop();
        }

        var bigDir = Path.Combine(root, "big-src");
        Directory.CreateDirectory(bigDir);
        var big = Path.Combine(bigDir, "big.bin");
        var bigBytes = new byte[2 * 1024 * 1024];
        new Random(2).NextBytes(bigBytes);
        await File.WriteAllBytesAsync(big, bigBytes, ct).ConfigureAwait(false);
        var resumeInbox = Path.Combine(root, "inbox-resume");
        Directory.CreateDirectory(resumeInbox);

        var (cutA, cutB, cutListener) = await PairAsync(idA, idB, "A2", "B2", ct).ConfigureAwait(false);
        cutA.SaveFolder = resumeInbox;
        cutB.SaveFolder = resumeInbox;
        cutA.FaultAfterPayloadBytes = 512 * 1024;
        try
        {
            await cutA.SendAsync(FileListing.Collect(new[] { big }), ct).ConfigureAwait(false);
            throw new InvalidOperationException("中断测试没有断开连接");
        }
        catch (IOException)
        {
            await cutB.Completion.WaitAsync(TimeSpan.FromSeconds(10), ct).ConfigureAwait(false);
        }
        finally
        {
            await cutA.DisposeAsync().ConfigureAwait(false);
            await cutB.DisposeAsync().ConfigureAwait(false);
            cutListener.Stop();
        }

        var part = Path.Combine(resumeInbox, "big.bin.filecross.part");
        Check(File.Exists(part) && new FileInfo(part).Length > 0, "中断后没有留下可续传的临时文件");

        var (againA, againB, againListener) = await PairAsync(idA, idB, "A3", "B3", ct).ConfigureAwait(false);
        try
        {
            againA.SaveFolder = resumeInbox;
            againB.SaveFolder = resumeInbox;
            await againA.SendAsync(FileListing.Collect(new[] { big }), ct).ConfigureAwait(false);
            Check(againA.LastResumeOffset > 0, "重试没有从已传偏移继续");
            SameBytes(big, Path.Combine(resumeInbox, "big.bin"));
            Check(!File.Exists(part), "完成后临时文件还在");
        }
        finally
        {
            await againA.DisposeAsync().ConfigureAwait(false);
            await againB.DisposeAsync().ConfigureAwait(false);
            againListener.Stop();
        }
    }

    static async Task<(PeerLink A, PeerLink B, TcpListener Listener)> PairAsync(
        Guid idA, Guid idB, string nameA, string nameB, CancellationToken ct)
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var acceptTask = Task.Run(async () =>
        {
            var tcp = await listener.AcceptTcpClientAsync(ct).ConfigureAwait(false);
            return await PeerLink.AcceptAsync(tcp, idB, nameB, (_, _) => true, ct).ConfigureAwait(false);
        }, ct);
        var linkA = await PeerLink.ConnectAsync(new IPEndPoint(IPAddress.Loopback, port), idA, nameA, idB, ct).ConfigureAwait(false);
        var linkB = await acceptTask.ConfigureAwait(false);
        return (linkA, linkB, listener);
    }

    static void SameText(string path, string expected)
    {
        Check(File.Exists(path), "缺少文件 " + path);
        var actual = File.ReadAllText(path);
        Check(actual == expected, "内容不符 " + path + " => " + actual);
    }

    static void SameBytes(string left, string right)
    {
        Check(File.Exists(right), "缺少文件 " + right);
        var a = Hash(left);
        var b = Hash(right);
        Check(a.AsSpan().SequenceEqual(b), "二进制内容不符 " + right);
    }

    static byte[] Hash(string path)
    {
        var hash = new XxHash64();
        var buffer = new byte[128 * 1024];
        using var stream = File.OpenRead(path);
        int read;
        while ((read = stream.Read(buffer)) > 0)
            hash.Append(buffer.AsSpan(0, read));
        return hash.GetCurrentHash();
    }

    static void Check(bool condition, string message)
    {
        if (!condition)
            throw new InvalidOperationException(message);
    }
}
