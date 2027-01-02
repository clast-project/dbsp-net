// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace DbspNet.Cluster;

/// <summary>What only the processes of one cluster know (<see cref="DbspNet.Core.Circuit.ClusterDoor"/>). It goes to a group on its standard input, where no other user can read it, unlike a command line or, on some
/// systems, the environment. It never prints itself, and JSON takes it only where that is asked for.</summary>
internal sealed class ClusterSecret
{
    internal const int Bytes = 32;

    private readonly byte[] _bytes;

    private ClusterSecret(byte[] bytes) => _bytes = bytes;

    internal static ClusterSecret New() => new(RandomNumberGenerator.GetBytes(Bytes));

    /// <summary>For the connections alone.</summary>
    internal ReadOnlyMemory<byte> Reveal() => _bytes;

    public override string ToString() => "***";

    /// <summary>For the line that starts a group.</summary>
    internal sealed class Converter : JsonConverter<ClusterSecret>
    {
        public override ClusterSecret Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
            reader.TokenType == JsonTokenType.String && reader.TryGetBytesFromBase64(out var bytes) && bytes.Length == Bytes ? new(bytes) : throw new JsonException("no secret");

        public override void Write(Utf8JsonWriter writer, ClusterSecret value, JsonSerializerOptions options) => writer.WriteBase64StringValue(value._bytes);
    }
}
