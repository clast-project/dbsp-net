// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers;
using System.Buffers.Binary;
using System.Numerics;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// The running weighted sum of DOUBLEs behind SUM, AVG, VAR and STDDEV. Unlike a plain <c>double</c>
/// total, it comes back when a row that made it NaN or infinite is deleted (#209): NaN − NaN and ∞ − ∞
/// are NaN, so such a total never would.
/// </summary>
/// <remarks>
/// <para>Values below 2^800 in magnitude are added to a double, bit for bit as a plain total adds them;
/// with 63-bit weights that total cannot overflow. The others are kept beside it, exactly, so that deleting
/// one leaves no trace: NaN and the infinities as summed weights, and huge finite values as an integer
/// (a double sum of them could overflow, or keep a rounding residue larger than every other row).</para>
/// <para>A mutable struct: hold it in a field, and don't copy one that is still added to. The rare part is
/// allocated only while a group holds such a value, so an ordinary group pays one comparison per row and
/// one reference.</para>
/// </remarks>
internal struct DoubleSum
{
    // A double of at least 2^800 is a multiple of 2^(800 - 52).
    private const int HugeExponent = 800;
    private const int HugeUnit = HugeExponent - 52;

    // Every finite double is a multiple of the smallest one, 2^-1074.
    private const int SmallestExponent = -1074;

    private static readonly double Huge = Math.ScaleB(1.0, HugeExponent);

    private double _ordinary;
    private Rare? _rare;

    private sealed class Rare
    {
        // Summed weights, exact as every weight sum is (#49).
        public Int128 NaN;
        public Int128 PositiveInfinity;
        public Int128 NegativeInfinity;

        // The huge finite values' sum, in units of 2^HugeUnit.
        public BigInteger Huge;

        public bool IsZero => NaN == 0 && PositiveInfinity == 0 && NegativeInfinity == 0 && Huge.IsZero;
    }

    /// <summary>Whether NaN, an infinity or a huge value is held (tests).</summary>
    internal readonly bool HoldsRare => _rare is not null;

    /// <summary>Adds <paramref name="value"/> at <paramref name="weight"/>.</summary>
    public void Add(double value, long weight)
    {
        if (Math.Abs(value) < Huge) // false for NaN
        {
            _ordinary += value * weight;
            return;
        }

        AddRare(value, weight);
    }

    private void AddRare(double value, long weight)
    {
        var rare = _rare ??= new Rare();
        if (double.IsNaN(value))
        {
            rare.NaN += weight;
        }
        else if (double.IsPositiveInfinity(value))
        {
            rare.PositiveInfinity += weight;
        }
        else if (double.IsNegativeInfinity(value))
        {
            rare.NegativeInfinity += weight;
        }
        else
        {
            rare.Huge += new BigInteger(Math.ScaleB(value, -HugeUnit)) * weight;
        }

        if (rare.IsZero)
        {
            _rare = null;
        }
    }

    /// <summary>The sum, by IEEE rules: NaN if a NaN or both infinities are held, an infinity if one is
    /// or if the finite sum is past the DOUBLE range.</summary>
    public readonly double Value => _rare is null ? _ordinary : RareValue(_rare);

    private readonly double RareValue(Rare rare)
    {
        // An infinity at a negative weight counts as the other one, as ∞ × −1 does.
        var up = rare.PositiveInfinity > 0 || rare.NegativeInfinity < 0;
        var down = rare.PositiveInfinity < 0 || rare.NegativeInfinity > 0;
        if (rare.NaN != 0 || (up && down))
        {
            return double.NaN;
        }

        if (up || down)
        {
            return up ? double.PositiveInfinity : double.NegativeInfinity;
        }

        // Added exactly and rounded once: the ordinary part may cancel all of the huge one but its lowest bits.
        return Round((rare.Huge << (HugeUnit - SmallestExponent)) + InSmallestUnits(_ordinary));
    }

    /// <summary>A finite <paramref name="value"/> in units of 2^<see cref="SmallestExponent"/>, exactly.</summary>
    private static BigInteger InSmallestUnits(double value)
    {
        var bits = BitConverter.DoubleToInt64Bits(value);
        var exponent = (int)((bits >> 52) & 0x7FF);
        var fraction = bits & ((1L << 52) - 1);
        var magnitude = exponent == 0 ? fraction : (BigInteger)(fraction | (1L << 52)) << (exponent - 1);
        return bits < 0 ? -magnitude : magnitude;
    }

    /// <summary><paramref name="sum"/> × 2^<see cref="SmallestExponent"/>, rounded to nearest; an infinity past
    /// the DOUBLE range.</summary>
    private static double Round(BigInteger sum)
    {
        var magnitude = BigInteger.Abs(sum);
        var shift = (int)Math.Max(0, magnitude.GetBitLength() - 64);
        var top = (ulong)(magnitude >> shift);
        if (shift > 0 && !(magnitude & ((BigInteger.One << shift) - 1)).IsZero)
        {
            top |= 1; // sticky: bits below the top 64 break a tie
        }

        var rounded = Math.ScaleB((double)top, shift + SmallestExponent);
        return sum.Sign < 0 ? -rounded : rounded;
    }

    /// <summary>
    /// Writes the state exactly: the ordinary sum's bits, then a byte that is 0, or 1 followed by the three
    /// summed weights (Int128) and the huge sum (an int32 length and its little-endian two's complement).
    /// </summary>
    public readonly void Write(IBufferWriter<byte> writer)
    {
        LinearStateIo.WriteDouble(writer, _ordinary);
        writer.GetSpan(1)[0] = _rare is null ? (byte)0 : (byte)1;
        writer.Advance(1);
        if (_rare is null)
        {
            return;
        }

        var huge = _rare.Huge.ToByteArray();
        var span = writer.GetSpan(52);
        BinaryPrimitives.WriteInt128LittleEndian(span, _rare.NaN);
        BinaryPrimitives.WriteInt128LittleEndian(span[16..], _rare.PositiveInfinity);
        BinaryPrimitives.WriteInt128LittleEndian(span[32..], _rare.NegativeInfinity);
        BinaryPrimitives.WriteInt32LittleEndian(span[48..], huge.Length);
        writer.Advance(52);
        writer.Write(huge);
    }

    /// <summary>Inverse of <see cref="Write"/>; moves <paramref name="reader"/> past the state.</summary>
    public static DoubleSum Read(ref ReadOnlySpan<byte> reader)
    {
        var sum = new DoubleSum { _ordinary = LinearStateIo.ReadDouble(ref reader) };
        var holdsRare = reader[0] != 0;
        reader = reader[1..];
        if (!holdsRare)
        {
            return sum;
        }

        var length = BinaryPrimitives.ReadInt32LittleEndian(reader[48..]);
        sum._rare = new Rare
        {
            NaN = BinaryPrimitives.ReadInt128LittleEndian(reader),
            PositiveInfinity = BinaryPrimitives.ReadInt128LittleEndian(reader[16..]),
            NegativeInfinity = BinaryPrimitives.ReadInt128LittleEndian(reader[32..]),
            Huge = new BigInteger(reader.Slice(52, length)),
        };
        reader = reader[(52 + length)..];
        return sum;
    }
}
