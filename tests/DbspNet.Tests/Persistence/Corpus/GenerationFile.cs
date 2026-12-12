// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Text.Json;
using System.Text.Json.Serialization;

namespace DbspNet.Tests.Persistence.Corpus;

/// <summary>
/// A corpus generation's <c>generation.json</c>: the format versions its stores were written at and
/// the recipe that wrote them. What this build must do with each file follows from its format's
/// version (<see cref="CheckpointCorpus.Reads"/>): read it, or refuse it cleanly. A generation is never
/// edited once committed, so retiring a format version is a change to its reader, not to this file.
/// </summary>
internal sealed record GenerationFile(
    [property: JsonPropertyName("generation")] string Generation,
    [property: JsonPropertyName("recipe")] int Recipe,
    [property: JsonPropertyName("formats")] SortedDictionary<string, int> Formats)
{
    public const string FileName = "generation.json";

    private static readonly JsonSerializerOptions Json = new() { WriteIndented = true };

    public static string Describe(string generation, SortedDictionary<string, int> formats, int recipe) =>
        JsonSerializer.Serialize(new GenerationFile(generation, recipe, formats), Json).ReplaceLineEndings("\n") + "\n";

    public static GenerationFile Load(string dir) =>
        JsonSerializer.Deserialize<GenerationFile>(File.ReadAllBytes(Path.Combine(dir, FileName)), Json)
            ?? throw new InvalidDataException("empty " + FileName + " in " + dir);
}
