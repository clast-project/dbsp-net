// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Collections;

/// <summary>
/// SQL's order of scalar values, for comparisons, ORDER BY, MIN / MAX and GREATEST / LEAST: a
/// value's own <see cref="IComparable"/> order, except for DOUBLE and REAL, where every NaN is one
/// value, equal to itself and above every other value (+Infinity included), and -0.0 equals 0.0.
/// That is Feldera's order (its F64 is an <c>OrderedFloat</c>), and DuckDB's and PostgreSQL's; it
/// agrees with row equality (<see cref="StructuralRowHash.Canonical(double)"/>). .NET's own
/// <see cref="double.CompareTo(double)"/> puts NaN below everything, and IEEE comparison operators
/// make NaN unordered and unequal to itself.
/// </summary>
public static class SqlValueOrder
{
    /// <summary>Compare two non-null values of one SQL type.</summary>
    public static int Compare(object a, object b) => a switch
    {
        double x when b is double y => Compare(x, y),
        float x when b is float y => Compare(x, y),
        _ => ((IComparable)a).CompareTo(b),
    };

    public static int Compare(double a, double b)
    {
        if (double.IsNaN(a))
        {
            return double.IsNaN(b) ? 0 : 1;
        }

        if (double.IsNaN(b))
        {
            return -1;
        }

        return a < b ? -1 : a > b ? 1 : 0;
    }

    public static int Compare(float a, float b)
    {
        if (float.IsNaN(a))
        {
            return float.IsNaN(b) ? 0 : 1;
        }

        if (float.IsNaN(b))
        {
            return -1;
        }

        return a < b ? -1 : a > b ? 1 : 0;
    }
}

/// <summary>
/// <see cref="SqlValueOrder"/> as an <see cref="IComparer{T}"/>: for DOUBLE and REAL (and their
/// nullable forms) the SQL order, for every other type <see cref="Comparer{T}.Default"/>.
/// </summary>
public static class SqlComparer<T>
{
    /// <summary>The comparer for <typeparamref name="T"/>.</summary>
    public static readonly IComparer<T> Default = Create();

    /// <summary>Compare two values of <typeparamref name="T"/> in SQL order.</summary>
    public static int Compare(T a, T b) => Default.Compare(a, b);

    private static IComparer<T> Create()
    {
        if (typeof(T) == typeof(double))
        {
            return (IComparer<T>)(object)Comparer<double>.Create(SqlValueOrder.Compare);
        }

        if (typeof(T) == typeof(float))
        {
            return (IComparer<T>)(object)Comparer<float>.Create(SqlValueOrder.Compare);
        }

        if (typeof(T) == typeof(double?))
        {
            return (IComparer<T>)(object)Comparer<double?>.Create(static (a, b) =>
                a is { } x ? b is { } y ? SqlValueOrder.Compare(x, y) : 1 : b is null ? 0 : -1);
        }

        if (typeof(T) == typeof(float?))
        {
            return (IComparer<T>)(object)Comparer<float?>.Create(static (a, b) =>
                a is { } x ? b is { } y ? SqlValueOrder.Compare(x, y) : 1 : b is null ? 0 : -1);
        }

        return Comparer<T>.Default;
    }
}
