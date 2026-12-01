using System.Text.Json;

namespace FileCross;

sealed class AppSettings
{
    public string SaveFolder { get; set; } = DataPaths.InboxDefault;
    public bool LogChunks { get; set; }

    public static AppSettings Load()
    {
        try
        {
            if (File.Exists(DataPaths.SettingsFile))
            {
                var loaded = JsonSerializer.Deserialize<AppSettings>(File.ReadAllText(DataPaths.SettingsFile));
                if (loaded != null && !string.IsNullOrWhiteSpace(loaded.SaveFolder))
                    return loaded;
            }
        }
        catch (Exception ex)
        {
            Log.Warning(ex, "读取设置失败，改用默认设置");
        }

        var created = new AppSettings();
        created.Save();
        return created;
    }

    public void Save()
    {
        var json = JsonSerializer.Serialize(this, new JsonSerializerOptions { WriteIndented = true });
        File.WriteAllText(DataPaths.SettingsFile, json);
    }
}
