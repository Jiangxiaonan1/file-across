using System.Reflection;
using System.Runtime.InteropServices;
using System.Windows;
using System.Windows.Threading;

namespace FileCross;

public partial class App : Application
{
    ResourceMonitor? _monitor;
    AppController? _controller;

    protected override void OnStartup(StartupEventArgs e)
    {
        base.OnStartup(e);
        if (e.Args.Any(arg => arg == "--selftest"))
        {
            var code = Task.Run(SelfTest.RunAsync).GetAwaiter().GetResult();
            Shutdown(code);
            return;
        }

        DispatcherUnhandledException += OnDispatcherException;
        AppDomain.CurrentDomain.UnhandledException += (_, args) =>
        {
            if (args.ExceptionObject is Exception ex)
                Log.Error(ex, "进程未处理异常");
            Log.CloseAndFlush();
        };
        TaskScheduler.UnobservedTaskException += (_, args) =>
        {
            Log.Error(args.Exception, "后台任务未观察到的异常");
            args.SetObserved();
        };

        try
        {
            DataPaths.Configure(Arg(e.Args, "--data"));
            AppLog.Init();
            var settings = AppSettings.Load();
            AppLog.SetChunkDetail(settings.LogChunks);
            try
            {
                Directory.CreateDirectory(settings.SaveFolder);
            }
            catch (Exception ex)
            {
                Log.Warning(ex, "无法使用接收目录 {Folder}", settings.SaveFolder);
                settings.SaveFolder = DataPaths.InboxDefault;
                Directory.CreateDirectory(settings.SaveFolder);
                settings.Save();
            }

            Log.Information(
                "启动 版本 {Version} 系统 {OS} 位数 {Bits} 运行时 {Runtime} 机器 {Machine} 数据目录 {DataDir} 接收目录 {Inbox}",
                Assembly.GetExecutingAssembly().GetName().Version?.ToString() ?? "1.0.0",
                Environment.OSVersion.VersionString,
                Environment.Is64BitProcess ? 64 : 32,
                RuntimeInformation.FrameworkDescription,
                Environment.MachineName,
                DataPaths.Root,
                settings.SaveFolder);

            _monitor = new ResourceMonitor();
            _monitor.Start();
            _controller = new AppController(settings);
            var window = new MainWindow(new MainViewModel(_controller));
            _controller.Start();
            window.ViewModel.RefreshPeers();
            MainWindow = window;
            window.Show();
        }
        catch (Exception ex)
        {
            try { Log.Error(ex, "启动失败"); Log.CloseAndFlush(); } catch { }
            MessageBox.Show("启动失败：" + ex.Message, "文件互传", MessageBoxButton.OK, MessageBoxImage.Error);
            Shutdown(1);
        }
    }

    protected override void OnExit(ExitEventArgs e)
    {
        try { _controller?.Shutdown(); } catch { }
        try { _monitor?.Stop(); } catch { }
        try
        {
            Log.Information("退出");
            Log.CloseAndFlush();
        }
        catch { }
        base.OnExit(e);
    }

    void OnDispatcherException(object sender, DispatcherUnhandledExceptionEventArgs e)
    {
        Log.Error(e.Exception, "界面线程未处理异常");
        e.Handled = true;
        MessageBox.Show("出现错误，详情已写入日志。\n" + e.Exception.Message, "文件互传", MessageBoxButton.OK, MessageBoxImage.Error);
    }

    static string? Arg(string[] args, string name)
    {
        for (var i = 0; i < args.Length - 1; i++)
        {
            if (string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase))
                return args[i + 1];
        }
        return null;
    }
}
