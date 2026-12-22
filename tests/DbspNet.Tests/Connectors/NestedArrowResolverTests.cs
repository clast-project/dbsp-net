// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.Linq;
using Apache.Arrow;
using Apache.Arrow.Types;
using DbspNet.Connectors.Abstractions;
using Xunit;
using ArrowSchema = Apache.Arrow.Schema;

namespace DbspNet.Tests.Connectors;

/// <summary>
/// <see cref="NestedArrowResolver"/> — resolving a lowered ROW leaf (a dotted declared
/// name) into a nested Arrow struct path and extracting it, with parent-struct null
/// propagation. Mirrors the TPC-DI CustomerMgmt shape (Customer → Account → CA_B_ID).
/// </summary>
public sealed class NestedArrowResolverTests
{
    // Customer( Account( CA_B_ID: bigint ) ), plus a flat top-level `id: bigint`.
    private static (ArrowSchema Schema, RecordBatch Batch) BuildNested()
    {
        // Leaf values; row 1 and row 2 hold stale values that must be nulled out by
        // ancestor-struct nulls (Account null at row 1, Customer null at row 2).
        var caBId = new Int64Array.Builder().Append(10).Append(99).Append(77).Build();

        var accountType = new StructType(new List<Field> { new("CA_B_ID", Int64Type.Default, nullable: true) });
        var accountValidity = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Append(true).Build();
        var account = new StructArray(accountType, length: 3, new IArrowArray[] { caBId }, accountValidity, nullCount: 1);

        var customerType = new StructType(new List<Field> { new("Account", accountType, nullable: true) });
        var customerValidity = new ArrowBuffer.BitmapBuilder().Append(true).Append(true).Append(false).Build();
        var customer = new StructArray(customerType, length: 3, new IArrowArray[] { account }, customerValidity, nullCount: 1);

        var id = new Int64Array.Builder().Append(1).Append(2).Append(3).Build();

        var schema = new ArrowSchema.Builder()
            .Field(new Field("Customer", customerType, nullable: true))
            .Field(new Field("id", Int64Type.Default, nullable: false))
            .Build();

        var batch = new RecordBatch(schema, new IArrowArray[] { customer, id }, length: 3);
        return (schema, batch);
    }

    [Fact]
    public void Resolves_nested_path_case_insensitively()
    {
        var (schema, _) = BuildNested();

        Assert.True(NestedArrowResolver.TryResolve(schema, "customer.account.ca_b_id", out var path, out var leaf));
        Assert.Equal(new[] { 0, 0, 0 }, path);
        Assert.NotNull(leaf);
        Assert.Equal("CA_B_ID", leaf!.Name);
    }

    [Fact]
    public void Resolves_flat_top_level_column()
    {
        var (schema, _) = BuildNested();

        Assert.True(NestedArrowResolver.TryResolve(schema, "id", out var path, out var leaf));
        Assert.Equal(new[] { 1 }, path);
        Assert.Equal("id", leaf!.Name);
    }

    [Fact]
    public void Unresolvable_name_returns_false()
    {
        var (schema, _) = BuildNested();

        Assert.False(NestedArrowResolver.TryResolve(schema, "customer.account.missing", out _, out _));
        Assert.False(NestedArrowResolver.TryResolve(schema, "nope", out _, out _));
    }

    [Fact]
    public void Extract_propagates_ancestor_struct_nulls()
    {
        var (schema, batch) = BuildNested();
        Assert.True(NestedArrowResolver.TryResolve(schema, "Customer.Account.CA_B_ID", out var path, out _));

        var col = Assert.IsType<Int64Array>(NestedArrowResolver.Extract(batch, path));

        Assert.Equal(3, col.Length);
        Assert.True(col.IsValid(0));
        Assert.Equal(10L, col.GetValue(0));
        Assert.False(col.IsValid(1)); // Account null → leaf null (not the stale 99)
        Assert.False(col.IsValid(2)); // Customer null → leaf null (not the stale 77)
        Assert.Equal(2, col.NullCount);
    }

    [Fact]
    public void Extract_leaf_with_own_nulls_under_partly_null_parent_keeps_valid_values()
    {
        // Mimics parquet nested nulls (the ivm-bench dim_account bug): Customer always present,
        // Account null on some rows, and the leaf carries its OWN null bitmap matching Account.
        // Valid account rows must retain their value — the bug returned all-null.
        const int n = 5;
        var caId = new Int64Array.Builder().Append(100).AppendNull().Append(300).AppendNull().Append(500).Build();
        var accountType = new StructType(new List<Field> { new("_CA_ID", Int64Type.Default, nullable: true) });
        var acctValidity = new ArrowBuffer.BitmapBuilder()
            .Append(true).Append(false).Append(true).Append(false).Append(true).Build();
        var account = new StructArray(accountType, n, new IArrowArray[] { caId }, acctValidity, nullCount: 2);

        var customerType = new StructType(new List<Field> { new("Account", accountType, nullable: true) });
        var customer = new StructArray(customerType, n, new IArrowArray[] { account }, ArrowBuffer.Empty, nullCount: 0);

        var schema = new ArrowSchema.Builder().Field(new Field("Customer", customerType, nullable: true)).Build();
        var batch = new RecordBatch(schema, new IArrowArray[] { customer }, n);

        Assert.True(NestedArrowResolver.TryResolve(schema, "Customer.Account._CA_ID", out var path, out _));
        var col = Assert.IsType<Int64Array>(NestedArrowResolver.Extract(batch, path));

        Assert.Equal(100L, col.GetValue(0));
        Assert.False(col.IsValid(1));
        Assert.Equal(300L, col.GetValue(2));
        Assert.False(col.IsValid(3));
        Assert.Equal(500L, col.GetValue(4));
    }

    // Customer( Account( CA_B_ID: bigint, Name: string ) ) over n rows, with Account null
    // where i % 3 == 1, Customer null where i % 4 == 2, and the leaves' own nulls where
    // i % 5 == 3. Stale leaf values sit under the null structs.
    private static RecordBatch BuildWide(int n)
    {
        var id = new Int64Array.Builder();
        var name = new StringArray.Builder();
        var acct = new ArrowBuffer.BitmapBuilder();
        var cust = new ArrowBuffer.BitmapBuilder();
        for (var i = 0; i < n; i++)
        {
            if (i % 5 == 3)
            {
                id.AppendNull();
                name.AppendNull();
            }
            else
            {
                id.Append(1000 + i);
                name.Append("name-" + new string('x', i % 7) + i);
            }

            acct.Append(i % 3 != 1);
            cust.Append(i % 4 != 2);
        }

        var accountType = new StructType(new List<Field>
        {
            new("CA_B_ID", Int64Type.Default, nullable: true),
            new("Name", StringType.Default, nullable: true),
        });
        var account = new StructArray(accountType, n, new IArrowArray[] { id.Build(), name.Build() }, acct.Build(), acct.UnsetBitCount);
        var customerType = new StructType(new List<Field> { new("Account", accountType, nullable: true) });
        var customer = new StructArray(customerType, n, new IArrowArray[] { account }, cust.Build(), cust.UnsetBitCount);
        var schema = new ArrowSchema.Builder().Field(new Field("Customer", customerType, nullable: true)).Build();
        return new RecordBatch(schema, new IArrowArray[] { customer }, n);
    }

    private static object?[] Cells(IArrowArray a) => a switch
    {
        Int64Array l => Enumerable.Range(0, l.Length).Select(i => (object?)l.GetValue(i)).ToArray(),
        StringArray s => Enumerable.Range(0, s.Length).Select(i => (object?)s.GetString(i)).ToArray(),
        _ => throw new InvalidOperationException(a.GetType().Name),
    };

    // The expected cells of a nested leaf at row i of BuildWide's batch, from first principles.
    private static object? ExpectedCell(int i, bool name) =>
        i % 3 == 1 || i % 4 == 2 || i % 5 == 3 ? null
        : name ? "name-" + new string('x', i % 7) + i
        : (object)(1000L + i);

    [Theory]
    [InlineData("Customer.Account.CA_B_ID", 0, 37)]
    [InlineData("Customer.Account.CA_B_ID", 2, 30)]  // the shape a deletion-vector slice has (#111)
    [InlineData("Customer.Account.CA_B_ID", 9, 1)]
    [InlineData("Customer.Account.Name", 3, 25)]     // variable-width: offsets buffer + data
    [InlineData("Customer.Account.Name", 17, 20)]
    public void Extract_over_a_sliced_batch_matches_the_rows_it_covers(string column, int offset, int length)
    {
        var batch = BuildWide(37);
        Assert.True(NestedArrowResolver.TryResolve(batch.Schema, column, out var path, out _));

        using var slice = batch.Slice(offset, length);
        var col = NestedArrowResolver.Extract(slice, path);

        Assert.Equal(length, col.Length);
        var expected = Enumerable.Range(offset, length).Select(i => ExpectedCell(i, column.EndsWith("Name", StringComparison.Ordinal))).ToArray();
        Assert.Equal(expected, Cells(col));
        Assert.Equal(expected.Count(v => v is null), col.NullCount);
    }

    [Fact]
    public void Extract_handles_a_child_at_its_own_offset_under_a_sliced_parent()
    {
        // The leaf array is itself a slice (offset 4) and the struct over it is sliced
        // again (offset 3): the leaf's logical row r is physical row 4 + 3 + r.
        const int n = 20;
        var leafB = new Int64Array.Builder();
        for (var i = 0; i < n; i++)
        {
            leafB.Append(i);
        }

        var leafFull = leafB.Build();
        var leaf = (Int64Array)leafFull.Slice(4, 12);
        var validity = new ArrowBuffer.BitmapBuilder();
        for (var r = 0; r < 12; r++)
        {
            validity.Append(r % 2 == 0);
        }

        var type = new StructType(new List<Field> { new("v", Int64Type.Default, nullable: true) });
        var parent = new StructArray(type, 12, new IArrowArray[] { leaf }, validity.Build(), nullCount: 6);
        var sliced = (StructArray)parent.Slice(3, 6);
        var schema = new ArrowSchema.Builder().Field(new Field("s", type, nullable: true)).Build();
        var batch = new RecordBatch(schema, new IArrowArray[] { sliced }, 6);

        Assert.True(NestedArrowResolver.TryResolve(schema, "s.v", out var path, out _));
        var col = Assert.IsType<Int64Array>(NestedArrowResolver.Extract(batch, path));

        // Parent rows 3..8: valid at even parent rows (4, 6, 8); values 4 + parent row.
        Assert.Equal(new long?[] { null, 8, null, 10, null, 12 }, Enumerable.Range(0, 6).Select(col.GetValue).ToArray());
        Assert.Equal(3, col.NullCount);
    }

    [Fact]
    public void Extract_flat_column_is_unchanged()
    {
        var (schema, batch) = BuildNested();
        Assert.True(NestedArrowResolver.TryResolve(schema, "id", out var path, out _));

        var col = Assert.IsType<Int64Array>(NestedArrowResolver.Extract(batch, path));
        Assert.Equal(new long?[] { 1L, 2L, 3L }, new[] { col.GetValue(0), col.GetValue(1), col.GetValue(2) });
    }
}
