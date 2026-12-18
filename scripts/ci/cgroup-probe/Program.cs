// Probe for docs/design-memory-limits.md D8 (see .github/workflows/cgroup-probe.yml).
//   info     report what the runtime sees: the GC's available memory, the heap hard limit, and the
//            process's cgroup and its memory.max
//   managed  allocate and touch managed arrays until OutOfMemoryException; print it, exit 3
//   native   NativeMemory.Alloc and touch every page, never freeing; expected to be SIGKILLed
// Sizes here are probe-sized, chosen for a few-hundred-MiB cgroup on a CI runner. Not advice.
using System.Runtime.InteropServices;

const int ChunkMiB = 8;
const int Chunk = ChunkMiB << 20;
const int Page = 4096;
const int OomExitCode = 3;

string mode = args.Length > 0 ? args[0] : "info";
Report();
switch (mode)
{
    case "info":
        return 0;
    case "managed":
        return Managed();
    case "native":
        return Native();
    default:
        Console.Error.WriteLine($"unknown mode '{mode}'");
        return 2;
}

static void Report()
{
    GCMemoryInfo gc = GC.GetGCMemoryInfo();
    Console.WriteLine($"probe: pid={Environment.ProcessId} runtime={Environment.Version} arch={RuntimeInformation.ProcessArchitecture}");
    Console.WriteLine($"probe: TotalAvailableMemoryBytes={gc.TotalAvailableMemoryBytes} ({gc.TotalAvailableMemoryBytes >> 20} MiB)");
    Console.WriteLine($"probe: GCHeapHardLimit(AppContext)={AppContext.GetData("GCHeapHardLimit") ?? "unset"} DOTNET_GCHeapHardLimit={Environment.GetEnvironmentVariable("DOTNET_GCHeapHardLimit") ?? "unset"}");
    Console.WriteLine($"probe: ServerGC={System.Runtime.GCSettings.IsServerGC}");
    string? cgroupPath = null;
    try
    {
        foreach (string line in File.ReadAllLines("/proc/self/cgroup"))
        {
            Console.WriteLine($"probe: /proc/self/cgroup: {line}");
            if (line.StartsWith("0::", StringComparison.Ordinal))
            {
                cgroupPath = line[3..];
            }
        }
    }
    catch (IOException e)
    {
        Console.WriteLine($"probe: /proc/self/cgroup unreadable: {e.Message}");
    }
    if (cgroupPath is not null)
    {
        string dir = "/sys/fs/cgroup" + cgroupPath;
        foreach (string file in new[] { "memory.max", "memory.swap.max", "memory.current" })
        {
            string path = Path.Combine(dir, file);
            Console.WriteLine($"probe: {path} = {(File.Exists(path) ? File.ReadAllText(path).Trim() : "absent")}");
        }
    }
    Console.Out.Flush();
}

static int Managed()
{
    var held = new List<byte[]>();
    long total = 0;
    try
    {
        while (true)
        {
            byte[] chunk = GC.AllocateUninitializedArray<byte>(Chunk);
            for (int i = 0; i < chunk.Length; i += Page)
            {
                chunk[i] = 1;
            }
            held.Add(chunk);
            total += Chunk;
            if (held.Count % 4 == 0)
            {
                Console.WriteLine($"probe: managed held {total >> 20} MiB");
                Console.Out.Flush();
            }
        }
    }
    catch (OutOfMemoryException e)
    {
        held.Clear();
        GC.Collect();
        Console.WriteLine($"probe: OutOfMemoryException after {total >> 20} MiB held: {e.GetType().FullName}: {e.Message}");
        Console.Out.Flush();
        return OomExitCode;
    }
}

static unsafe int Native()
{
    long total = 0;
    int count = 0;
    while (true)
    {
        byte* p = (byte*)NativeMemory.Alloc(Chunk);
        for (int i = 0; i < Chunk; i += Page)
        {
            p[i] = 1;
        }
        total += Chunk;
        if (++count % 4 == 0)
        {
            Console.WriteLine($"probe: native touched {total >> 20} MiB");
            Console.Out.Flush();
        }
    }
}
