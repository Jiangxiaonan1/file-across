using System.Diagnostics;
using System.Windows;

namespace FileCross;

public partial class MainWindow : Window
{
    readonly MainViewModel _vm;

    internal MainViewModel ViewModel => _vm;

    internal MainWindow(MainViewModel viewModel)
    {
        InitializeComponent();
        _vm = viewModel;
        DataContext = viewModel;
    }

    void Connect_Click(object sender, RoutedEventArgs e)
    {
        if ((sender as FrameworkElement)?.DataContext is PeerRow row)
            _ = _vm.ConnectAsync(row);
    }

    void Disconnect_Click(object sender, RoutedEventArgs e) => _ = _vm.DisconnectAsync();

    void Retry_Click(object sender, RoutedEventArgs e) => _ = _vm.RetryAsync();

    void Cancel_Click(object sender, RoutedEventArgs e) => _vm.Cancel();

    void OpenLogs_Click(object sender, RoutedEventArgs e) => OpenFolder(DataPaths.Logs);

    void OpenInbox_Click(object sender, RoutedEventArgs e) => OpenFolder(_vm.SaveFolder);

    void ChangeFolder_Click(object sender, RoutedEventArgs e)
    {
        var dialog = new Microsoft.Win32.OpenFolderDialog
        {
            Title = "选择接收文件夹",
            InitialDirectory = _vm.SaveFolder
        };
        if (dialog.ShowDialog(this) == true && !string.IsNullOrWhiteSpace(dialog.FolderName))
            _vm.ChangeSaveFolder(dialog.FolderName);
    }

    void DropZone_DragOver(object sender, DragEventArgs e)
    {
        if (e.Data.GetDataPresent(DataFormats.FileDrop))
        {
            e.Effects = DragDropEffects.Copy;
            e.Handled = true;
        }
        else
        {
            e.Effects = DragDropEffects.None;
        }
    }

    void DropZone_DragLeave(object sender, DragEventArgs e)
    {
    }

    void DropZone_Drop(object sender, DragEventArgs e)
    {
        if (!e.Data.GetDataPresent(DataFormats.FileDrop))
            return;
        if (e.Data.GetData(DataFormats.FileDrop) is string[] paths && paths.Length > 0)
            _ = _vm.DropAsync(paths);
    }

    static void OpenFolder(string path)
    {
        Directory.CreateDirectory(path);
        Process.Start(new ProcessStartInfo
        {
            FileName = "explorer.exe",
            Arguments = "\"" + path + "\"",
            UseShellExecute = true
        });
    }
}
