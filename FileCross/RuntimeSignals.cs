namespace FileCross;

static class RuntimeSignals
{
    public static int Active;
    public static string CurrentFile = "";
    public static long CurrentDone;
    public static long CurrentSize;
    static long _bytes;

    public static void AddBytes(long n)
    {
        if (n > 0)
            Interlocked.Add(ref _bytes, n);
    }

    public static long TakeBytes() => Interlocked.Exchange(ref _bytes, 0);

    public static void Enter() => Interlocked.Increment(ref Active);

    public static void Leave()
    {
        Interlocked.Decrement(ref Active);
        CurrentFile = "";
        CurrentDone = 0;
        CurrentSize = 0;
    }
}
