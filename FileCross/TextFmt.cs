namespace FileCross;

static class TextFmt
{
    public static string Bytes(long n)
    {
        if (n < 1024)
            return n + " B";
        double v = n;
        string[] units = ["KB", "MB", "GB", "TB"];
        var i = -1;
        do
        {
            v /= 1024;
            i++;
        }
        while (v >= 1024 && i < units.Length - 1);
        return v.ToString("0.##") + " " + units[i];
    }
}
