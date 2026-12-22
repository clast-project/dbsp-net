// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Text;

namespace DbspNet.Core.Circuit;

/// <summary>
/// A type's name as a persisted fingerprint uses it: <see cref="Type.FullName"/> without the assembly
/// names it puts in generic arguments. Those carry the assembly's version, so with them a new .NET or
/// DbspNet version would change every fingerprint although no operator changed.
/// </summary>
internal static class StableTypeName
{
    public static string Of(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        var sb = new StringBuilder();
        Append(sb, type);
        return sb.ToString();
    }

    private static void Append(StringBuilder sb, Type type)
    {
        if (type.IsArray)
        {
            Append(sb, type.GetElementType()!);
            sb.Append('[').Append(',', type.GetArrayRank() - 1).Append(']');
            return;
        }

        if (!type.IsConstructedGenericType)
        {
            sb.Append(type.FullName ?? type.Name);
            return;
        }

        sb.Append(type.GetGenericTypeDefinition().FullName).Append('[');
        var first = true;
        foreach (var argument in type.GetGenericArguments())
        {
            if (!first)
            {
                sb.Append(',');
            }

            first = false;
            Append(sb, argument);
        }

        sb.Append(']');
    }
}
