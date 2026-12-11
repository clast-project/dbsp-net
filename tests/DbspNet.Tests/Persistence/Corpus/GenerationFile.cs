// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Text.Json;
using System.Text.Json.Serialization;

namespace DbspNet.Tests.Persistence.Corpus;

/// <summary>
/// A corpus generation's <c>generation.json</c>: the format versions its stores were written at, the
/// recipe that wrote them, and what this build must do with them. <see cref="Read"/> true: every entry
/// restores, continues to the oracle and verifies. False: the generation is no longer supported
/// (docs/persistence.md, "Format compatibility"), and every entry must be refused cleanly, with a
/// message containing <see cref="Refusal"/>, before any state is loaded. Retiring a generation is an
/// edit of this file (read false, the refusal text) in the PR that bumps the format.
/// </summary>
internal sealed record GenerationFile(
    [property: JsonPropertyName("generation")] string Generation,
    [property: JsonPropertyName("recipe")] int Recipe,
    [property: JsonPropertyName("formats")] SortedDictionary<string, int> Formats,
    [property: JsonPropertyName("read")] bool Read,
    [property: JsonPropertyName("refusal")] string? Refusal)
{
    public const string FileName = "generation.json";

    private static readonly JsonSerializerOptions Json = new() { WriteIndented = true };

    public static string Describe(string generation, SortedDictionary<string, int> formats, int recipe, bool read, string? refusal) =>
        JsonSerializer.Serialize(new GenerationFile(generation, recipe, formats, read, refusal), Json).ReplaceLineEndings("\n") + "\n";

    public static GenerationFile Load(string dir) =>
        JsonSerializer.Deserialize<GenerationFile>(File.ReadAllBytes(Path.Combine(dir, FileName)), Json)
            ?? throw new InvalidDataException("empty " + FileName + " in " + dir);
}
