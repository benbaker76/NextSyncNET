// NextSync 1.1
// by Jari Komppa 2020
// http://iki.fi/sol
// https://github.com/jarikomppa/specnext/tree/master/sync
//
// C# Port by Ben Baker (https://github.com/benbaker76)

using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.RegularExpressions;

namespace NextSync
{
    internal class Program
    {
        const int PORT = 2048;
        const string VERSION3 = "NextSync3";
        const string VERSION4 = "NextSync4";
        const string VERSIONINFO = "NextSync3 (unpacked)/NextSync4 (RLE compression)";
        const string IGNOREFILE = "syncignore.txt";
        const string SYNCPOINT = "syncpoint.dat";
        static int MAX_PAYLOAD = 1024;

        static string optDrive = "/";
        static bool optAlwaysSync = false;
        static bool optSyncOnce = false;

        // For timestamp deltas
        static double lastTime = GetTime();

        // Regex for RLE runs
        static readonly Regex compressSplitter = new Regex("((.)\\2{2,8191})", RegexOptions.Singleline);

        static void Main(string[] args)
        {
            // Parse command-line options
            foreach (var x in args)
            {
                switch (x)
                {
                    case "-c":
                        optDrive = "c:/";
                        break;
                    case "-d":
                        optDrive = "d:/";
                        break;
                    case "-e":
                        optDrive = "e:/";
                        break;
                    case "-a":
                        optAlwaysSync = true;
                        break;
                    case "-o":
                        optSyncOnce = true;
                        break;
                    case "-s":
                        MAX_PAYLOAD = 256;
                        break;
                    case "-u":
                        MAX_PAYLOAD = 1455;
                        break;
                    default:
                        Console.WriteLine($"Unknown parameter: {x}");
                        Console.WriteLine(
@"Run without parameters for normal action. See nextsync.txt for details.

Optional parameters:
-a  Always sync, regardless of timestamps (doesn't skip ignore file)
-o  Sync once, then quit. Default is to keep the sync loop running.
-s  Use safe payload size (256 bytes). Slower, but more robust.
-u  To live on the edge, you can try to use really unsafe payload size (1455 bytes).
-c  Prefix filenames with c:/ (i.e., /dot/foo becomes c:/dot/foo)
-d  Prefix filenames with d:/ (i.e., /dot/foo becomes d:/dot/foo)
-e  Prefix filenames with e:/ (i.e., /dot/foo becomes e:/dot/foo)");
                        return;
                }
            }

            Console.WriteLine($"NextSync server, protocol info: {VERSIONINFO}");
            Console.WriteLine("by Jari Komppa 2023");
            Console.WriteLine();

            // Host info
            var hostName = Dns.GetHostName();
            var hostEntry = Dns.GetHostEntry(hostName);
            Console.WriteLine($"Running on host:\n    {hostName}");
            if (hostEntry.Aliases.Length > 0)
            {
                Console.WriteLine("Aliases:");
                foreach (var a in hostEntry.Aliases)
                    Console.WriteLine($"    {a}");
            }
            if (hostEntry.AddressList.Length > 0)
            {
                Console.WriteLine("IP addresses:");
                foreach (var ip in hostEntry.AddressList)
                    Console.WriteLine($"    {ip}");
            }
            // Determine primary IP if needed
            if (hostEntry.AddressList.Length > 1 || hostEntry.AddressList[0].ToString().StartsWith("127."))
            {
                using var sock = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
                sock.Connect("8.8.8.8", 80);
                if (sock.LocalEndPoint is IPEndPoint ep)
                    Console.WriteLine($"Primary IP:\n    {ep.Address}");
            }

            Warnings();

            bool working = true;
            while (working)
            {
                Console.WriteLine($"{Timestamp()} | NextSync listening to port {PORT}");
                long totalBytes = 0, payloadBytes = 0;
                int retries = 0, packets = 0, restarts = 0, gee = 0, rlePack = 0;
                double startTime = 0, endTime = 0;

                var listener = new TcpListener(IPAddress.Any, PORT);
                listener.Start();
                using (var client = listener.AcceptTcpClient())
                {
                    listener.Stop();

                    client.LingerState = new LingerOption(true, 0);
                    var fileList = GetFileList();
                    Console.WriteLine($"{Timestamp()} | Sync file list has {fileList.Count} files.");

                    var knownFiles = new HashSet<string>();
                    if (File.Exists(SYNCPOINT))
                        foreach (var line in File.ReadAllLines(SYNCPOINT))
                            knownFiles.Add(line);

                    int fn = 0;
                    byte[] fileData = Array.Empty<byte>();
                    byte[] lastPacket = Array.Empty<byte>();
                    int fileOffset = 0, packetNo = 0;

                    startTime = GetTime();
                    var stream = client.GetStream();
                    var remoteEP = (IPEndPoint)client.Client.RemoteEndPoint;
                    Console.WriteLine($"{Timestamp()} | Connected by {remoteEP.Address} port {remoteEP.Port}");

                    bool talking = true;
                    while (talking)
                    {
                        var buffer = new byte[1024];
                        int bytesRead = stream.Read(buffer, 0, buffer.Length);
                        if (bytesRead <= 0) break;

                        var data = new byte[bytesRead];
                        Array.Copy(buffer, data, bytesRead);
                        var decoded = Encoding.UTF8.GetString(data);
                        Console.WriteLine($"{Timestamp()} | Data received: \"{decoded}\", {decoded.Length} bytes");

                        if (decoded == "Sync3")
                        {
                            lastPacket = Encoding.ASCII.GetBytes(VERSION3);
                            SendPacket(stream, lastPacket, 0);
                            packets++;
                            totalBytes += lastPacket.Length;
                            rlePack = 0;
                        }
                        else if (decoded == "Sync4")
                        {
                            lastPacket = Encoding.ASCII.GetBytes(VERSION4);
                            SendPacket(stream, lastPacket, 0);
                            packets++;
                            totalBytes += lastPacket.Length;
                            rlePack = 1;
                        }
                        else if (decoded == "Next" || decoded == "Neex")
                        {
                            if (decoded == "Neex") gee++;
                            if (fn >= fileList.Count)
                            {
                                Console.WriteLine($"{Timestamp()} | Nothing (more) to sync");
                                lastPacket = new byte[5]; // five zero bytes
                                SendPacket(stream, lastPacket, 0);
                                packets++;
                                totalBytes += lastPacket.Length;
                                UpdateSyncPoint(knownFiles);
                            }
                            else
                            {
                                var (relPath, length) = fileList[fn];
                                var specFn = optDrive + relPath.Replace('\\', '/');
                                Console.WriteLine($"{Timestamp()} | File:{relPath} (as {specFn}) length:{length} bytes");

                                // Build header: 4-byte big-endian length + 1-byte filename length + filename bytes
                                int beLen = (int)IPAddress.HostToNetworkOrder(length);
                                byte[] lenBytes = BitConverter.GetBytes(beLen);
                                byte[] nameBytes = Encoding.ASCII.GetBytes(specFn);
                                var header = new byte[4 + 1 + nameBytes.Length];
                                Array.Copy(lenBytes, 0, header, 0, 4);
                                header[4] = (byte)nameBytes.Length;
                                Array.Copy(nameBytes, 0, header, 5, nameBytes.Length);

                                lastPacket = header;
                                SendPacket(stream, lastPacket, 0);
                                packets++;
                                totalBytes += lastPacket.Length;

                                // Read file
                                fileData = File.ReadAllBytes(relPath);
                                payloadBytes += fileData.Length;

                                if (rlePack == 1)
                                {
                                    Console.WriteLine($"{Timestamp()} Compressing..");
                                    int before = fileData.Length;
                                    fileData = CompressRle(fileData);
                                    Console.WriteLine($"{Timestamp()} Compression ratio {fileData.Length * 100.0 / before:F2}%");
                                }

                                if (!knownFiles.Contains(relPath))
                                    knownFiles.Add(relPath);

                                fileOffset = 0;
                                packetNo = 0;
                                fn++;
                            }
                        }
                        else if (decoded == "Get" || decoded == "Gee")
                        {
                            int toSend = Math.Min(MAX_PAYLOAD, fileData.Length - fileOffset);
                            var chunk = new byte[toSend];
                            Array.Copy(fileData, fileOffset, chunk, 0, toSend);
                            Console.WriteLine($"{Timestamp()} | Sending {toSend} bytes, offset {fileOffset}/{fileData.Length}");
                            lastPacket = chunk;
                            SendPacket(stream, lastPacket, packetNo);
                            packets++;
                            totalBytes += lastPacket.Length;
                            fileOffset += toSend;
                            packetNo++;
                            if (decoded == "Gee") gee++;
                        }
                        else if (decoded == "Retry")
                        {
                            retries++;
                            Console.WriteLine($"{Timestamp()} | Resending");
                            SendPacket(stream, lastPacket, packetNo - 1);
                        }
                        else if (decoded == "Restart")
                        {
                            restarts++;
                            Console.WriteLine($"{Timestamp()} | Restarting");
                            fileOffset = 0;
                            packetNo = 0;
                            lastPacket = Encoding.ASCII.GetBytes("Back");
                            SendPacket(stream, lastPacket, 0);
                        }
                        else if (decoded == "Bye")
                        {
                            lastPacket = Encoding.ASCII.GetBytes("Later");
                            SendPacket(stream, lastPacket, 0);
                            Console.WriteLine($"{Timestamp()} | Closing connection");
                            talking = false;
                        }
                        else if (decoded == "Sync2" || decoded == "Sync1" || decoded == "Sync")
                        {
                            lastPacket = Encoding.ASCII.GetBytes("Nextsync 0.8 or later needed");
                            Console.WriteLine($"{Timestamp()} | Old version requested");
                            SendPacket(stream, lastPacket, 0);
                            packets++;
                            totalBytes += lastPacket.Length;
                        }
                        else
                        {
                            Console.WriteLine($"{Timestamp()} | Unknown command");
                            lastPacket = Encoding.ASCII.GetBytes("Error");
                            SendPacket(stream, lastPacket, 0);
                        }
                    }

                    endTime = GetTime();
                }

                double delta = endTime - startTime;
                Console.WriteLine($"{Timestamp()} | {totalBytes / 1024.0:F2} kilobytes transferred in {delta:F2} seconds, {(totalBytes / delta) / 1024.0:F2} kBps");
                Console.WriteLine($"{Timestamp()} | {payloadBytes / 1024.0:F2} kilobytes payload, {(payloadBytes / delta) / 1024.0:F2} kBps effective speed");
                Console.WriteLine($"{Timestamp()} | packets: {packets}, retries: {retries}, restarts: {restarts}, gee: {gee}");
                Console.WriteLine($"{Timestamp()} | Disconnected");
                Console.WriteLine();

                if (optSyncOnce)
                    working = false;
            }
        }

        static double GetTime() =>
            (DateTime.UtcNow - DateTime.UnixEpoch).TotalSeconds;

        static string Timestamp()
        {
            var now = GetTime();
            var dt = now - lastTime;
            lastTime = now;
            return $"{DateTime.Now:yyyy-MM-dd HH:mm:ss} dt:{dt:F2}";
        }

        static void UpdateSyncPoint(HashSet<string> knownFiles)
        {
            File.WriteAllLines(SYNCPOINT, knownFiles);
        }

        static bool AgeCheck(string f)
        {
            if (!File.Exists(SYNCPOINT))
                return false;
            var ptime = File.GetLastWriteTimeUtc(SYNCPOINT);
            var mtime = File.GetLastWriteTimeUtc(f);
            return mtime <= ptime;
        }

        static List<(string, long)> GetFileList()
        {
            var cwd = Directory.GetCurrentDirectory();
            var known = new HashSet<string>();
            if (File.Exists(SYNCPOINT))
                foreach (var l in File.ReadAllLines(SYNCPOINT))
                    known.Add(l);

            var ignoreList = new List<string>();
            if (File.Exists(IGNOREFILE))
                ignoreList.AddRange(File.ReadAllLines(IGNOREFILE));

            var result = new List<(string, long)>();
            foreach (var file in Directory.GetFiles(cwd, "*", SearchOption.AllDirectories))
            {
                var rel = Path.GetRelativePath(cwd, file);
                bool ignored = false;
                foreach (var pat in ignoreList)
                {
                    if (MatchesWildcard(rel, pat))
                    {
                        ignored = true;
                        break;
                    }
                }
                if (!optAlwaysSync && known.Contains(rel) && AgeCheck(rel))
                    ignored = true;

                if (!ignored)
                {
                    var fi = new FileInfo(file);
                    result.Add((rel, fi.Length));
                }
            }
            return result;
        }

        static bool MatchesWildcard(string text, string pattern)
        {
            var rx = "^" + Regex.Escape(pattern).Replace("\\*", ".*").Replace("\\?", ".") + "$";
            return Regex.IsMatch(text, rx, RegexOptions.IgnoreCase);
        }

        static void SendPacket(NetworkStream stream, byte[] payload, int packetNo)
        {
            byte checksum0 = 0, checksum1 = 0;
            foreach (var b in payload)
            {
                checksum0 = (byte)((checksum0 ^ b) & 0xFF);
                checksum1 = (byte)((checksum1 + checksum0) & 0xFF);
            }
            int len = payload.Length + 5;
            // 2-byte big-endian length
            short beLen = IPAddress.HostToNetworkOrder((short)len);
            var lenBytes = BitConverter.GetBytes(beLen);

            var packet = new byte[2 + payload.Length + 1 + 1 + 1];
            Array.Copy(lenBytes, 0, packet, 0, 2);
            Array.Copy(payload, 0, packet, 2, payload.Length);
            packet[2 + payload.Length] = checksum0;
            packet[3 + payload.Length] = checksum1;
            packet[4 + payload.Length] = (byte)(packetNo & 0xFF);

            stream.Write(packet, 0, packet.Length);
            Console.WriteLine($"{Timestamp()} | Packet sent: {packet.Length} bytes, payload: {payload.Length} bytes, checksums: {checksum0}, {checksum1}, packetno: {packetNo & 0xFF}");
        }

        static void Warnings()
        {
            Console.WriteLine();
            Console.WriteLine($"Note: Using {Directory.GetCurrentDirectory()} as sync root");
            if (!File.Exists(IGNOREFILE))
                Console.WriteLine($"Warning! Ignore file {IGNOREFILE} not found in directory. All files will be synced, possibly including this file.");
            if (!File.Exists(SYNCPOINT))
                Console.WriteLine($"Note: Sync point file {SYNCPOINT} not found, syncing all files regardless of timestamp.");

            var initial = GetFileList();
            long total = 0;
            foreach (var x in initial) total += x.Item2;

            string severity;
            if (initial.Count < 10 && total < 100_000)
                severity = "Note";
            else if (initial.Count < 100 && total < 1_000_000)
                severity = "Warning";
            else
                severity = "WARNING";

            Console.WriteLine($"{severity}: Ready to sync {initial.Count} files, {total / 1024.0:F2} kilobytes.");
            Console.WriteLine();
        }

        static byte[] CompressRle(byte[] data)
        {
            // Convert to ISO-8859-1 string so that each byte maps to a single char
            var latin = Encoding.GetEncoding("ISO-8859-1");
            string s = latin.GetString(data);
            var splits = compressSplitter.Split(s);

            var result = new List<byte>();
            int prevBlock = 1;
            int skip = 0;

            foreach (var part in splits)
            {
                if (skip > 0)
                {
                    skip = 0;
                    continue;
                }

                var bytes = latin.GetBytes(part);
                int lx = bytes.Length;
                if (lx == 0) continue;

                // Detect run
                if (lx > 2 && bytes[0] == bytes[1] && bytes[0] == bytes[2])
                {
                    // run block
                    if (prevBlock == 1)
                        result.Add(0);
                    if (lx < 0xFF)
                        result.Add((byte)lx);
                    else
                    {
                        result.Add(0xFF);
                        result.Add((byte)(lx >> 8));
                        result.Add((byte)(lx & 0xFF));
                    }
                    result.Add(bytes[0]);
                    prevBlock = 1;
                    skip = 1;
                }
                else
                {
                    // skip block
                    byte[] y = bytes;
                    if (prevBlock == 0)
                    {
                        // close previous skip
                        result.Add(1);
                        result.Add(bytes[0]);
                        y = bytes[1..];
                        prevBlock = 1;
                    }
                    int ly = y.Length;
                    int offset = 0;
                    while (ly > 8192)
                    {
                        // segment large block
                        result.Add(0xFF);
                        int seg = 8192;
                        result.Add((byte)(seg >> 8));
                        result.Add((byte)(seg & 0xFF));
                        result.AddRange(y[offset..(offset + seg)]);
                        offset += seg;
                        ly -= seg;
                        // insert a 1-byte RLE to separate
                        result.Add(1);
                        result.Add(y[offset]);
                        offset++;
                    }
                    if (ly > 0)
                    {
                        if (ly < 0xFF)
                            result.Add((byte)ly);
                        else
                        {
                            result.Add(0xFF);
                            result.Add((byte)(ly >> 8));
                            result.Add((byte)(ly & 0xFF));
                        }
                        result.AddRange(y[offset..]);
                        prevBlock = 0;
                    }
                }
            }

            return result.ToArray();
        }
    }
}
