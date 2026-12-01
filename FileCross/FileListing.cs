namespace FileCross;

sealed class OutgoingFile
{
    public required string FullPath { get; init; }
    public required string RelativePath { get; init; }
    public long Size { get; init; }
    public bool IsDirectory { get; init; }
    public bool ShowInList { get; set; }
}

static class FileListing
{
    public static List<OutgoingFile> Collect(IEnumerable<string> paths)
    {
        var list = new List<OutgoingFile>();
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var raw in paths)
        {
            try
            {
                Add(raw, list, seen);
            }
            catch (Exception ex)
            {
                Log.Warning(ex, "读取拖入路径失败 {Path}", raw);
            }
        }
        MarkVisibility(list);
        return list;
    }

    static void Add(string raw, List<OutgoingFile> list, HashSet<string> seen)
    {
        var full = Path.GetFullPath(raw);
        if (!seen.Add(full))
            return;
        if (Directory.Exists(full))
        {
            var name = Path.GetFileName(full.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar));
            if (string.IsNullOrEmpty(name))
                name = "磁盘根目录";
            AddDirectory(full, name, list);
            return;
        }
        if (!File.Exists(full))
            return;
        var fileName = Path.GetFileName(full);
        if (SkipName(fileName))
            return;
        list.Add(new OutgoingFile
        {
            FullPath = full,
            RelativePath = fileName,
            Size = new FileInfo(full).Length,
            IsDirectory = false
        });
    }

    static void AddDirectory(string rootFull, string rootRelative, List<OutgoingFile> list)
    {
        var stack = new Stack<(string Full, string Relative)>();
        stack.Push((rootFull, rootRelative));
        while (stack.Count > 0)
        {
            var (full, relative) = stack.Pop();
            list.Add(new OutgoingFile
            {
                FullPath = full,
                RelativePath = relative,
                Size = 0,
                IsDirectory = true
            });
            List<string> entries;
            try
            {
                entries = Directory.EnumerateFileSystemEntries(full).ToList();
            }
            catch (Exception ex)
            {
                Log.Warning(ex, "无法列出文件夹 {Path}", full);
                continue;
            }
            foreach (var entry in entries)
            {
                var name = Path.GetFileName(entry);
                var rel = relative + "\\" + name;
                if (Directory.Exists(entry))
                {
                    var attrs = File.GetAttributes(entry);
                    if ((attrs & FileAttributes.ReparsePoint) != 0)
                    {
                        Log.Warning("跳过重解析点 {Path}", entry);
                        continue;
                    }
                    stack.Push((entry, rel));
                    continue;
                }
                if (SkipName(name))
                    continue;
                long size;
                try { size = new FileInfo(entry).Length; }
                catch (Exception ex)
                {
                    Log.Warning(ex, "无法读取文件大小 {Path}", entry);
                    continue;
                }
                list.Add(new OutgoingFile
                {
                    FullPath = entry,
                    RelativePath = rel,
                    Size = size,
                    IsDirectory = false
                });
            }
        }
    }

    static bool SkipName(string name) =>
        name.EndsWith(".filecross.part", StringComparison.OrdinalIgnoreCase)
        || name.EndsWith(".filecross.meta", StringComparison.OrdinalIgnoreCase);

    static void MarkVisibility(List<OutgoingFile> items)
    {
        var files = items.Where(i => !i.IsDirectory).Select(i => i.RelativePath).ToList();
        foreach (var item in items)
        {
            if (!item.IsDirectory)
            {
                item.ShowInList = true;
                continue;
            }
            var prefix = item.RelativePath.TrimEnd('\\') + "\\";
            item.ShowInList = !files.Any(f => f.StartsWith(prefix, StringComparison.OrdinalIgnoreCase));
        }
    }
}
