namespace FileCross;

static class AppLog
{
    public static readonly LoggingLevelSwitch LevelSwitch = new(LogEventLevel.Information);

    public static bool ChunkDetail { get; private set; }

    public static void Init()
    {
        var path = Path.Combine(DataPaths.Logs, "filecross-.log");
        Log.Logger = new LoggerConfiguration()
            .MinimumLevel.ControlledBy(LevelSwitch)
            .WriteTo.Async(write => write.File(
                path,
                rollingInterval: RollingInterval.Day,
                fileSizeLimitBytes: 20 * 1024 * 1024,
                rollOnFileSizeLimit: true,
                retainedFileCountLimit: 14,
                flushToDiskInterval: TimeSpan.FromSeconds(1),
                outputTemplate: "{Timestamp:yyyy-MM-dd HH:mm:ss.fff} [{Level:u3}] {Message:lj}{NewLine}{Exception}"),
                bufferSize: 1000)
            .CreateLogger();
    }

    public static void SetChunkDetail(bool enabled)
    {
        ChunkDetail = enabled;
        LevelSwitch.MinimumLevel = enabled ? LogEventLevel.Debug : LogEventLevel.Information;
    }
}
