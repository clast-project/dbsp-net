// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Configuration;

/// <summary>Where diagnostics that write to a file (<c>DBSPNET_OUTPUT_TRACE</c>, <c>DBSPNET_PROFILE_FILE</c>)
/// append: a write that fails is dropped, so an instrument never fails the batch it measures.</summary>
internal static class DiagnosticFile
{
    public static void Append(string path, string text)
    {
        try
        {
            File.AppendAllText(path, text);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            // A diagnostic only.
        }
    }
}
