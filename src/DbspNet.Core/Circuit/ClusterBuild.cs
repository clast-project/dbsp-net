// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;
using System.Runtime.InteropServices;
using System.Runtime.Loader;
using DbspNet.Core.Configuration;

namespace DbspNet.Core.Circuit;

/// <summary>
/// What a process of a cluster is, beside its plan: its code, its runtime, and the settings that can change a row (docs/design-distributed.md, D13). Compared before anything is
/// compiled. In one process these cannot differ.
/// </summary>
internal static class ClusterBuild
{
    /// <summary>In an order that every process shares. Throws if this process cannot be compared (<see cref="Modules"/>).</summary>
    /// <param name="settings">Null: those in force.</param>
    internal static IReadOnlyList<PlanFact> Facts(DbspNetSettings? settings = null)
    {
        settings ??= DbspNetSettings.Current;
        return
        [
            new("runtime", ".NET", $"{Environment.Version}"),
            new("runtime", "architecture", $"{RuntimeInformation.ProcessArchitecture}"),
            new("runtime", "culture", CultureInfo.CurrentCulture.Name),
            .. Modules(
                AppContext.BaseDirectory,
                ((AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") as string) ?? "").Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries),
                typeof(ClusterBuild).Assembly,
                Assembly.GetEntryAssembly(),
                AssemblyLoadContext.All.SelectMany(c => c.Assemblies)),
            .. DbspNetSettings.Registry.Where(s => s.Shared is not null)
                .Select(s => new PlanFact("setting", s.Name, Convert.ToString(s.Shared!(settings), CultureInfo.InvariantCulture) is { Length: > 0 } v ? v : "unset")),
        ];
    }

    /// <summary>
    /// The engine and the program that run, every managed module beside the program, not only the engine's, since a row can depend on any, and what these refer to that .NET finds elsewhere, such as
    /// another shared framework. A deterministic build's id is a hash of all that was compiled in.
    /// </summary>
    /// <remarks>
    /// Two processes have not always loaded the same modules yet, so the files are compared, and what is loaded must be what its file is. It throws if it is not, if two builds of a module are
    /// there, or if one that the program refers to was loaded from where .NET does not look: then nobody can say what the process will run. The core framework's own modules go by its version.
    /// </remarks>
    /// <param name="directory">Where the program is.</param>
    /// <param name="platform">The files among which .NET finds a module by its name: the program's, and those of its frameworks.</param>
    /// <param name="engine">The engine that runs.</param>
    /// <param name="program">What the process was started with, if that is managed.</param>
    /// <param name="loaded">What the process has loaded, in any load context.</param>
    internal static IReadOnlyList<PlanFact> Modules(string directory, IEnumerable<string> platform, Assembly engine, Assembly? program, IEnumerable<Assembly> loaded)
    {
        var facts = new List<PlanFact> { new("running", "engine", $"{engine.GetName().Name} {Id(engine)}") };
        if (program is not null)
        {
            facts.Add(new("running", "program", $"{program.GetName().Name} {Id(program)}"));
        }

        directory = Path.TrimEndingDirectorySeparator(Path.GetFullPath(directory));
        var there = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase); // the id, by the module's own name, which its file need not have
        var used = new Queue<string>();
        foreach (var file in Directory.EnumerateFiles(directory, "*.dll").Order(StringComparer.Ordinal))
        {
            if (Read(file) is { } module)
            {
                facts.Add(new("module", Path.GetFileName(file), module.Id));
                if (!there.TryAdd(module.Name, module.Id) && there[module.Name] != module.Id)
                {
                    throw Cannot($"two builds of {module.Name} are in {directory}: {there[module.Name]} and {module.Id}");
                }

                used.Enqueue(module.Name);
                Array.ForEach(module.Uses, used.Enqueue);
            }
        }

        foreach (var root in (Assembly?[])[engine, program])
        {
            if (root is not null)
            {
                there.TryAdd(root.GetName().Name!, Id(root)); // it need not be beside the program
                used.Enqueue(root.GetName().Name!);
                Array.ForEach(root.GetReferencedAssemblies(), r => used.Enqueue(r.Name!));
            }
        }

        // What .NET takes from elsewhere, also where the program has one of its own, which is then the older one.
        var elsewhere = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var file in platform.Where(f => Path.GetDirectoryName(f) != directory && !IsOfRuntime(f, directory)))
        {
            elsewhere.TryAdd(Path.GetFileNameWithoutExtension(file), file);
        }

        var all = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var shared = new SortedDictionary<string, string>(StringComparer.Ordinal);
        while (used.TryDequeue(out var name))
        {
            if (all.Add(name) && elsewhere.TryGetValue(name, out var file) && Read(file) is { } module)
            {
                there[name] = shared[name] = module.Id;
                Array.ForEach(module.Uses, used.Enqueue);
            }
        }

        facts.AddRange(shared.Select(m => new PlanFact("shared module", m.Key, m.Value)));
        foreach (var assembly in loaded.Where(a => !a.IsDynamic && all.Contains(a.GetName().Name!) && !IsOfRuntime(a.Location, directory)))
        {
            var (name, id) = (assembly.GetName().Name!, Id(assembly));
            if (!there.TryGetValue(name, out var expected))
            {
                throw Cannot($"it has loaded {name} from {(assembly.Location is { Length: > 0 } from ? from : "no file")}, where .NET does not look for it");
            }

            if (id != expected)
            {
                throw Cannot($"it has loaded build {id} of {name}, where {expected} was expected");
            }
        }

        return facts;

        static string Id(Assembly a) => $"{a.ManifestModule.ModuleVersionId}";

        static InvalidOperationException Cannot(string why) => new($"this process cannot be one of a cluster, since what it runs cannot be compared: {why}");
    }

    // Null for native code.
    private static (string Name, string Id, string[] Uses)? Read(string file)
    {
        using var stream = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        using var pe = new PEReader(stream);
        try
        {
            if (!pe.HasMetadata)
            {
                return null;
            }

            var metadata = pe.GetMetadataReader();
            return (
                metadata.IsAssembly ? metadata.GetString(metadata.GetAssemblyDefinition().Name) : Path.GetFileNameWithoutExtension(file),
                $"{metadata.GetGuid(metadata.GetModuleDefinition().Mvid)}",
                [.. metadata.AssemblyReferences.Select(r => metadata.GetString(metadata.GetAssemblyReference(r).Name))]);
        }
        catch (BadImageFormatException)
        {
            return null;
        }
    }

    // Of the core framework, whose version is compared. A program that brings its own has it in its directory, with the rest.
    private static bool IsOfRuntime(string file, string directory)
    {
        var runtime = Path.TrimEndingDirectorySeparator(RuntimeEnvironment.GetRuntimeDirectory());
        return runtime != directory && Path.GetDirectoryName(file) == runtime;
    }
}
