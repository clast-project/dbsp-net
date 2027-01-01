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
    /// <summary>In an order that every process shares.</summary>
    /// <param name="settings">Null: those in force.</param>
    /// <param name="directory">Where the code is; null: where this process was started from.</param>
    internal static IReadOnlyList<PlanFact> Facts(DbspNetSettings? settings = null, string? directory = null)
    {
        settings ??= DbspNetSettings.Current;
        return
        [
            new("runtime", ".NET", $"{Environment.Version}"),
            new("runtime", "architecture", $"{RuntimeInformation.ProcessArchitecture}"),
            new("runtime", "culture", CultureInfo.CurrentCulture.Name),
            .. Modules(directory ?? AppContext.BaseDirectory).Select(m => new PlanFact("module", m.Key, m.Value)),
            .. DbspNetSettings.Registry.Where(s => s.Shared is not null)
                .Select(s => new PlanFact("setting", s.Name, Convert.ToString(s.Shared!(settings), CultureInfo.InvariantCulture) is { Length: > 0 } v ? v : "unset")),
        ];
    }

    // Every managed module there, not only the engine's: a row can depend on any. A deterministic build's id is a hash of all that was compiled in. What is loaded counts as it is loaded,
    // since its file may have been replaced; the rest as the file is, which is what would be loaded. So processes that have loaded different ones so far can be compared.
    private static SortedDictionary<string, string> Modules(string directory)
    {
        var all = new SortedDictionary<string, string>(StringComparer.Ordinal);
        foreach (var file in Directory.EnumerateFiles(directory, "*.dll"))
        {
            using var stream = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            using var pe = new PEReader(stream);
            try
            {
                if (pe.HasMetadata)
                {
                    var metadata = pe.GetMetadataReader();
                    all[Path.GetFileName(file)] = $"{metadata.GetGuid(metadata.GetModuleDefinition().Mvid)}";
                }
            }
            catch (BadImageFormatException)
            {
                // Native code.
            }
        }

        Assembly?[] always = [typeof(ClusterBuild).Assembly, Assembly.GetEntryAssembly()]; // also if they came from elsewhere
        foreach (var assembly in AssemblyLoadContext.GetLoadContext(typeof(ClusterBuild).Assembly)!.Assemblies.Concat(always))
        {
            if (assembly is { IsDynamic: false } && assembly.GetName().Name + ".dll" is var name && (all.ContainsKey(name) || always.Contains(assembly)))
            {
                all[name] = $"{assembly.ManifestModule.ModuleVersionId}";
            }
        }

        return all;
    }
}
