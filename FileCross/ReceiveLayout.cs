namespace FileCross;

readonly record struct PlannedFile(string FinalPath, string PartPath, string MetaPath, long ResumeOffset);

static class ReceiveLayout
{
    public static PlannedFile Plan(string root, string relative, long size)
    {
        var desired = SafeCombine(root, relative);
        var parent = Path.GetDirectoryName(desired);
        if (!string.IsNullOrEmpty(parent))
            Directory.CreateDirectory(parent);

        for (var i = 0; i < 10000; i++)
        {
            var candidate = i == 0 ? desired : WithIndex(desired, i);
            if (File.Exists(candidate) || Directory.Exists(candidate))
                continue;

            var part = candidate + ".filecross.part";
            var meta = candidate + ".filecross.meta";
            if (File.Exists(part))
            {
                var metaSize = ReadMeta(meta);
                var len = new FileInfo(part).Length;
                if (metaSize == size && len <= size)
                    return new PlannedFile(candidate, part, meta, len);
                TryDelete(part);
                TryDelete(meta);
            }
            WriteMeta(meta, size);
            return new PlannedFile(candidate, part, meta, 0);
        }
        throw new IOException("同名文件过多，无法保存 " + relative);
    }

    public static void EnsureDirectory(string root, string relative)
    {
        var path = SafeCombine(root, relative);
        if (File.Exists(path))
            throw new IOException("同名文件已占用文件夹位置 " + relative);
        Directory.CreateDirectory(path);
    }

    public static string SafeCombine(string root, string relative)
    {
        if (string.IsNullOrWhiteSpace(relative))
            throw new InvalidDataException("空路径");
        relative = relative.Replace('/', Path.DirectorySeparatorChar).TrimStart(Path.DirectorySeparatorChar);
        var parts = relative.Split(Path.DirectorySeparatorChar, StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length == 0 || parts.Any(p => p == "." || p == ".." || p.Contains(':')))
            throw new InvalidDataException("不安全的路径 " + relative);
        var fullRoot = Path.GetFullPath(root);
        var combined = Path.GetFullPath(Path.Combine(fullRoot, string.Join(Path.DirectorySeparatorChar, parts)));
        var prefix = fullRoot.TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar;
        if (!combined.StartsWith(prefix, StringComparison.OrdinalIgnoreCase) &&
            !combined.Equals(fullRoot, StringComparison.OrdinalIgnoreCase))
            throw new InvalidDataException("路径越出接收目录 " + relative);
        return combined;
    }

    static string WithIndex(string path, int index)
    {
        var dir = Path.GetDirectoryName(path)!;
        var name = Path.GetFileNameWithoutExtension(path);
        var ext = Path.GetExtension(path);
        return Path.Combine(dir, $"{name} ({index}){ext}");
    }

    static long ReadMeta(string meta)
    {
        try
        {
            var bytes = File.ReadAllBytes(meta);
            if (bytes.Length < 8)
                return -1;
            return BinaryPrimitives.ReadInt64LittleEndian(bytes);
        }
        catch
        {
            return -1;
        }
    }

    public static void WriteMeta(string meta, long size)
    {
        Span<byte> buf = stackalloc byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(buf, size);
        File.WriteAllBytes(meta, buf.ToArray());
    }

    public static void TryDelete(string path)
    {
        try
        {
            if (File.Exists(path))
                File.Delete(path);
        }
        catch (Exception ex)
        {
            Log.Warning(ex, "删除临时文件失败 {Path}", path);
        }
    }
}
