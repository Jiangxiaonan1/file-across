namespace FileCross;

static class DataPaths
{
    public const string DefaultRoot = @"D:\FileCross";

    public static string Root { get; private set; } = DefaultRoot;

    public static string Logs => Path.Combine(Root, "logs");

    public static string InboxDefault => Path.Combine(Root, "inbox");

    public static string DeviceIdFile => Path.Combine(Root, "device.id");

    public static string SettingsFile => Path.Combine(Root, "settings.json");

    public static void Configure(string? overrideRoot)
    {
        if (!string.IsNullOrWhiteSpace(overrideRoot))
            Root = Path.GetFullPath(overrideRoot);
        else if (!Directory.Exists(@"D:\"))
            Root = Path.Combine(AppContext.BaseDirectory, "data");
        else
            Root = DefaultRoot;

        Directory.CreateDirectory(Root);
        Directory.CreateDirectory(Logs);
        Directory.CreateDirectory(InboxDefault);
    }
}
