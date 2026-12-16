using System;
using System.Collections.Concurrent;
using System.IO;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Crestron.SimplSharp;
using Interlocked = System.Threading.Interlocked;

namespace CrestronTcpClientLib
{
    public delegate void ConnectStatusDelegate(ushort isConnected);
    public delegate void StatusDelegate(ushort statusCode);
    public delegate void ReceiveDataDelegate(SimplSharpString data);

    public class TcpClientHandler
    {
        private TcpClient _tcpClient;
        private NetworkStream _stream;
        private string _ipAddress;
        private int _port;

        private CancellationTokenSource _loopCts;
        private Task _activeLoopTask;
        private readonly object _stateLock = new object();
        private readonly object _writeLock = new object();

        // FIFO queue guarantees commands are sent in exact sequential order
        private readonly ConcurrentQueue<byte[]> _sendQueue = new ConcurrentQueue<byte[]>();
        private int _isSending = 0;

        // 250 bytes safely fits inside standard SIMPL Windows 255-byte serial signals
        private const int SimplMaxSerialChunk = 250;

        public ConnectStatusDelegate OnConnectFb { get; set; }
        public StatusDelegate OnStatusChanged { get; set; }
        public ReceiveDataDelegate OnReceiveData { get; set; }

        public void Initialize(string ip, ushort port)
        {
            _ipAddress = ip != null ? ip.Trim() : string.Empty;
            _port = port;
        }

        public void Connect()
        {
            lock (_stateLock)
            {
                // Prevent duplicate loops if already running
                if (_loopCts != null && !_loopCts.IsCancellationRequested)
                    return;

                _loopCts = new CancellationTokenSource();
                CancellationToken token = _loopCts.Token;
                _activeLoopTask = Task.Run(() => ConnectLoop(token), token);
            }
        }

        public void Disconnect()
        {
            lock (_stateLock)
            {
                if (_loopCts != null)
                {
                    _loopCts.Cancel();
                    _loopCts.Dispose();
                    _loopCts = null;
                }
            }

            CloseConnection();
            ClearSendQueue();
            UpdateStatus(0, 0);
        }

        public void Send(string data)
        {
            if (string.IsNullOrEmpty(data) || _tcpClient == null || !_tcpClient.Connected)
                return;

            byte[] payload = Encoding.GetEncoding(28591).GetBytes(data); // ISO-8859-1 preserves all 8-bit hex bytes (\x80-\xFF)
            _sendQueue.Enqueue(payload);

            // Ensure only one worker drains the send queue at a time
            if (Interlocked.CompareExchange(ref _isSending, 1, 0) == 0)
            {
                Task.Run(() => ProcessSendQueue());
            }
        }

        private void ProcessSendQueue()
        {
            try
            {
                while (_sendQueue.TryDequeue(out byte[] buffer))
                {
                    NetworkStream currentStream = _stream;
                    if (currentStream == null || _tcpClient == null || !_tcpClient.Connected)
                    {
                        ClearSendQueue();
                        break;
                    }

                    lock (_writeLock)
                    {
                        currentStream.Write(buffer, 0, buffer.Length);
                        currentStream.Flush();
                    }
                }
            }
            catch (Exception ex)
            {
                CrestronConsole.PrintLine("TCP Send Error [{0}:{1}]: {2}", _ipAddress, _port, ex.Message);
                CloseConnection(); // Forces active ReadAsync to abort immediately and trigger reconnect
            }
            finally
            {
                Interlocked.Exchange(ref _isSending, 0);

                // Catch race condition if an item was enqueued right as loop exited
                if (!_sendQueue.IsEmpty && _tcpClient != null && _tcpClient.Connected)
                {
                    if (Interlocked.CompareExchange(ref _isSending, 1, 0) == 0)
                    {
                        Task.Run(() => ProcessSendQueue());
                    }
                }
            }
        }

        private async Task ConnectLoop(CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                try
                {
                    if (string.IsNullOrEmpty(_ipAddress) || _port <= 0)
                    {
                        await Task.Delay(5000, token);
                        continue;
                    }

                    UpdateStatus(1, 0); // 1 = Waiting for Connection

                    _tcpClient = new TcpClient
                    {
                        NoDelay = true,
                        SendTimeout = 5000
                    };

                    // Enable OS-level TCP Keep-Alive
                    _tcpClient.Client.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
                    ConfigureKeepAliveTimers(_tcpClient.Client);

                    var connectTask = _tcpClient.ConnectAsync(_ipAddress, _port);
                    var timeoutTask = Task.Delay(5000, token);

                    var completedTask = await Task.WhenAny(connectTask, timeoutTask);
                    if (completedTask != connectTask)
                    {
                        CloseConnection();
                        throw new TimeoutException("ConnectAsync timed out after 5000ms.");
                    }

                    // Propagate any socket exception from ConnectAsync
                    await connectTask;

                    if (token.IsCancellationRequested)
                    {
                        CloseConnection();
                        break;
                    }

                    _stream = _tcpClient.GetStream();
                    _stream.WriteTimeout = 5000;

                    ClearSendQueue();
                    UpdateStatus(2, 1); // 2 = Connected

                    byte[] readBuffer = new byte[4096];
                    Encoding latin1 = Encoding.GetEncoding(28591);

                    while (!token.IsCancellationRequested && _tcpClient != null && _tcpClient.Connected && _stream != null)
                    {
                        int bytesRead = await _stream.ReadAsync(readBuffer, 0, readBuffer.Length, token);
                        if (bytesRead == 0)
                        {
                            // Remote host closed connection cleanly
                            CrestronConsole.PrintLine("TCP Remote Host Closed Socket [{0}:{1}]", _ipAddress, _port);
                            break;
                        }

                        if (OnReceiveData != null)
                        {
                            // Chunk data into 250-byte blocks so SIMPL Windows STRING_OUTPUT never overflows
                            int offset = 0;
                            while (offset < bytesRead)
                            {
                                int chunkSize = Math.Min(SimplMaxSerialChunk, bytesRead - offset);
                                string chunk = latin1.GetString(readBuffer, offset, chunkSize);
                                OnReceiveData((SimplSharpString)chunk);
                                offset += chunkSize;
                            }
                        }
                    }
                }
                catch (OperationCanceledException)
                {
                    // Normal exit when Disconnect() is called
                    break;
                }
                catch (Exception ex)
                {
                    if (!token.IsCancellationRequested)
                    {
                        CrestronConsole.PrintLine("TCP Connection Fault [{0}:{1}]: {2}", _ipAddress, _port, ex.Message);
                    }
                }
                finally
                {
                    CloseConnection();
                    if (!token.IsCancellationRequested)
                    {
                        UpdateStatus(4, 0); // 4 = Connection Broken
                    }
                }

                if (!token.IsCancellationRequested)
                {
                    try
                    {
                        await Task.Delay(5000, token);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                }
            }

            UpdateStatus(0, 0);
        }

        private void ConfigureKeepAliveTimers(Socket socket)
        {
            try
            {
                // Sends a keep-alive probe after 15s of inactivity, retrying every 5s
                byte[] inOptionValues = new byte[12];
                BitConverter.GetBytes((uint)1).CopyTo(inOptionValues, 0);     // Enable = 1
                BitConverter.GetBytes((uint)15000).CopyTo(inOptionValues, 4); // Idle time = 15,000ms
                BitConverter.GetBytes((uint)5000).CopyTo(inOptionValues, 8);  // Interval = 5,000ms
                socket.IOControl(IOControlCode.KeepAliveValues, inOptionValues, null);
            }
            catch
            {
                // On Mono/Linux 4-Series kernels where IOControl KeepAliveValues is unsupported, 
                // SetSocketOption(SocketOptionName.KeepAlive, true) still remains active.
            }
        }

        private void ClearSendQueue()
        {
            while (_sendQueue.TryDequeue(out _)) { }
        }

        private void CloseConnection()
        {
            lock (_writeLock)
            {
                try
                {
                    if (_tcpClient != null && _tcpClient.Client != null)
                    {
                        _tcpClient.Client.Shutdown(SocketShutdown.Both);
                    }
                }
                catch { }

                try { _stream?.Close(); } catch { }
                try { _stream?.Dispose(); } catch { }
                try { _tcpClient?.Close(); } catch { }
                try { _tcpClient?.Dispose(); } catch { }

                _stream = null;
                _tcpClient = null;
            }
        }

        private void UpdateStatus(ushort statusCode, ushort isConnected)
        {
            if (OnStatusChanged != null) OnStatusChanged(statusCode);
            if (OnConnectFb != null) OnConnectFb(isConnected);
        }
    }
}