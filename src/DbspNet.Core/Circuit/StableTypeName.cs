// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Text;

namespace DbspNet.Core.Circuit;

/// <summary>
/// A type's name as a persisted fingerprint uses it: its assembly's simple name and its full name, for the
/// type and each generic argument. <see cref="Type.FullName"/> puts the assembly's version in generic
/// arguments, so with it a new .NET or DbspNet version would change every fingerprint although no operator
/// changed. The simple name stays: a host's hand-built circuit has no plan fingerprint, and two assemblies
/// can each have a type of the same full name.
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
            Named(sb, type);
            return;
        }

        Named(sb, type.GetGenericTypeDefinition());
        sb.Append('[');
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

    private static void Named(StringBuilder sb, Type type) =>
        sb.Append('[').Append(type.Assembly.GetName().Name).Append(']').Append(type.FullName ?? type.Name);
}
