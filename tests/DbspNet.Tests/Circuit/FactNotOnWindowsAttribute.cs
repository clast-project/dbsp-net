// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Tests.Circuit;

/// <summary>A test that says nothing on Windows, and is reported there as skipped, with the reason. Not one that returns early: that would be reported as passed.</summary>
[AttributeUsage(AttributeTargets.Method)]
public sealed class FactNotOnWindowsAttribute : FactAttribute
{
    public FactNotOnWindowsAttribute(string why)
    {
        if (OperatingSystem.IsWindows())
        {
            Skip = why;
        }
    }
}
