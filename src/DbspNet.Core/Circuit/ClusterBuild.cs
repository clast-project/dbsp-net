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
            .. Modules(AppContext.BaseDirectory, typeof(ClusterBuild).Assembly, Assembly.GetEntryAssembly(), AssemblyLoadContext.All.SelectMany(c => c.Assemblies)),
            .. DbspNetSettings.Registry.Where(s => s.Shared is not null)
                .Select(s => new PlanFact("setting", s.Name, Convert.ToString(s.Shared!(settings), CultureInfo.InvariantCulture) is { Length: > 0 } v ? v : "unset")),
        ];
    }

    /// <summary>
    /// The engine and the program that run, and every managed module beside the program, not only the engine's: a row can depend on any. A deterministic build's id is a hash of all that was compiled in.
    /// </summary>
    /// <remarks>
    /// Two processes have not always loaded the same modules yet, so the files are compared, and what is loaded must be what its file is. It throws if it is not, if two builds of a module are
    /// loaded or there, or if one that the program refers to came from elsewhere: then nobody can say what the process will run. .NET's own modules go by its version.
    /// </remarks>
    /// <param name="directory">Where the program is.</param>
    /// <param name="engine">The engine that runs.</param>
    /// <param name="program">What the process was started with, if that is managed.</param>
    /// <param name="loaded">What the process has loaded, in any load context.</param>
    internal static IReadOnlyList<PlanFact> Modules(string directory, Assembly engine, Assembly? program, IEnumerable<Assembly> loaded)
    {
        var facts = new List<PlanFact> { new("running", "engine", $"{engine.GetName().Name} {Id(engine)}") };
        if (program is not null)
        {
            facts.Add(new("running", "program", $"{program.GetName().Name} {Id(program)}"));
        }

        var files = new Dictionary<string, SortedSet<string>>(StringComparer.OrdinalIgnoreCase); // the ids, by the module's own name, which its file need not have
        var used = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var file in Directory.EnumerateFiles(directory, "*.dll").Order(StringComparer.Ordinal))
        {
            using var stream = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            using var pe = new PEReader(stream);
            try
            {
                if (!pe.HasMetadata)
                {
                    continue;
                }

                var metadata = pe.GetMetadataReader();
                var id = $"{metadata.GetGuid(metadata.GetModuleDefinition().Mvid)}";
                facts.Add(new("module", Path.GetFileName(file), id));
                var name = metadata.IsAssembly ? metadata.GetString(metadata.GetAssemblyDefinition().Name) : Path.GetFileNameWithoutExtension(file);
                (CollectionsMarshal.GetValueRefOrAddDefault(files, name, out _) ??= []).Add(id);
                used.Add(name);
                used.UnionWith(metadata.AssemblyReferences.Select(r => metadata.GetString(metadata.GetAssemblyReference(r).Name)));
            }
            catch (BadImageFormatException)
            {
                // Native code.
            }
        }

        Assembly[] roots = program is null ? [engine] : [engine, program];
        used.UnionWith(roots.Select(r => r.GetName().Name!));
        var left = roots.Concat(loaded).Distinct().Where(a => !a.IsDynamic && !IsOfRuntime(a, directory)).ToList();
        var ids = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        while (left.Find(a => used.Contains(a.GetName().Name!)) is { } assembly)
        {
            left.Remove(assembly);
            used.UnionWith(assembly.GetReferencedAssemblies().Select(r => r.Name!));
            var (name, id) = (assembly.GetName().Name!, Id(assembly));
            if (!ids.TryAdd(name, id) && ids[name] != id)
            {
                throw Cannot($"it has loaded two builds of {name}: {ids[name]} and {id}");
            }

            if (files.TryGetValue(name, out var there))
            {
                if (there.Count > 1 || !there.Contains(id))
                {
                    throw Cannot($"it has loaded build {id} of {name}, and in {directory} is {string.Join(" and ", there)}");
                }
            }
            else if (!roots.Contains(assembly))
            {
                throw Cannot($"it has loaded {name} from {(assembly.Location is { Length: > 0 } from ? from : "no file")}, and it is not in {directory}");
            }
        }

        return facts;

        static string Id(Assembly a) => $"{a.ManifestModule.ModuleVersionId}";

        static InvalidOperationException Cannot(string why) => new($"this process cannot be one of a cluster, since what it runs cannot be compared: {why}");
    }

    // From an installed .NET: of its directories, one for each framework. A program that brings its own has it in its directory, with the rest.
    private static bool IsOfRuntime(Assembly assembly, string directory)
    {
        var runtime = Path.TrimEndingDirectorySeparator(RuntimeEnvironment.GetRuntimeDirectory());
        if (assembly.Location.Length == 0 || runtime == Path.TrimEndingDirectorySeparator(Path.GetFullPath(directory)))
        {
            return false;
        }

        var all = Path.GetDirectoryName(Path.GetDirectoryName(runtime)); // shared/Microsoft.NETCore.App/10.0.0
        return assembly.Location.StartsWith((Path.GetFileName(all) == "shared" ? all : runtime) + Path.DirectorySeparatorChar, StringComparison.Ordinal);
    }
}
