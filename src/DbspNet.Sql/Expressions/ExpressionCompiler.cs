// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Linq.Expressions;
using System.Reflection;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using BinOp = DbspNet.Sql.Parser.Ast.BinaryOperator;
using UnOp = DbspNet.Sql.Parser.Ast.UnaryOperator;

namespace DbspNet.Sql.Expressions;

/// <summary>
/// Compiles a resolved scalar expression to a <see cref="Func{T, TResult}"/>
/// that takes a positional <c>object?[]</c> row and returns the expression's
/// value (with SQL NULL represented as <c>null</c>).
/// </summary>
/// <remarks>
/// <para>
/// <b>NULL semantics.</b> Arithmetic and comparison operators propagate NULL
/// (any NULL operand → NULL result). Boolean <c>AND</c>/<c>OR</c>/<c>NOT</c>
/// follow SQL three-valued logic via <see cref="ThreeValuedLogic"/>.
/// <c>IS [NOT] NULL</c> always returns a definite TRUE/FALSE.
/// </para>
/// <para>
/// <b>Row layout.</b> Each row is an <c>object?[]</c> whose entries are
/// either <c>null</c> (SQL NULL) or a boxed CLR value whose runtime type
/// matches the resolver-assigned <see cref="SqlType"/> for that column.
/// The compiler unboxes by the <i>resolved</i> type, so a mismatch between
/// a row's actual boxed CLR type and its declared SQL type is a caller bug.
/// </para>
/// </remarks>
public static class ExpressionCompiler
{
    private static readonly MethodInfo AndMethod =
        typeof(ThreeValuedLogic).GetMethod(nameof(ThreeValuedLogic.And))!;
    private static readonly MethodInfo OrMethod =
        typeof(ThreeValuedLogic).GetMethod(nameof(ThreeValuedLogic.Or))!;
    private static readonly MethodInfo NotMethod =
        typeof(ThreeValuedLogic).GetMethod(nameof(ThreeValuedLogic.Not))!;
    private static readonly MethodInfo StringCompareOrdinalMethod =
        typeof(string).GetMethod(nameof(string.CompareOrdinal), [typeof(string), typeof(string)])!;

    private static readonly ConstantExpression NullObject =
        Expression.Constant(null, typeof(object));

    private static readonly MethodInfo RowIndexer =
        typeof(IReadOnlyList<object?>).GetProperty("Item")!.GetGetMethod()!;

    public static Func<IReadOnlyList<object?>, object?> CompileScalar(ResolvedExpression expr) =>
        BuildLambda(expr).Compile();

    /// <summary>The expression tree <see cref="CompileScalar"/> compiles (tests measure its size).</summary>
    internal static Expression<Func<IReadOnlyList<object?>, object?>> BuildLambda(ResolvedExpression expr)
    {
        ArgumentNullException.ThrowIfNull(expr);
        var row = Expression.Parameter(typeof(IReadOnlyList<object?>), "row");
        var body = Build(expr, row);
        return Expression.Lambda<Func<IReadOnlyList<object?>, object?>>(body, row);
    }

    /// <summary>
    /// Compile a boolean expression for use at the edge of a WHERE / HAVING /
    /// JOIN ON pipeline: NULL coerces to FALSE, so the predicate is always
    /// a definite <c>bool</c>.
    /// </summary>
    public static Func<IReadOnlyList<object?>, bool> CompilePredicate(ResolvedExpression expr)
    {
        ArgumentNullException.ThrowIfNull(expr);
        if (expr.Type is not SqlBooleanType)
        {
            throw new InvalidOperationException($"predicate must be BOOLEAN, got {expr.Type.Display}");
        }

        var f = CompileScalar(expr);
        return row => f(row) is bool b && b;
    }

    // ---- Expression-tree construction ----

    /// <summary>
    /// Bind <paramref name="operands"/> to locals, in order, and build <paramref name="body"/> over the
    /// locals. A builder that reads an operand twice (its NULL test, then its value) must read a local:
    /// an expression tree is emitted once per reference, so a reused operand doubles the code, and its
    /// evaluation, at every level of nesting. Nested arithmetic over CASE and NULLIF from the
    /// sqllogictest corpus overflowed the stack that way. A constant or a parameter is read as it is.
    /// Every operand is evaluated, left to right, as in the typed compiler's
    /// <c>TypedExpressionCompiler.PropagateBinary</c> and in Feldera's generated code.
    /// </summary>
    internal static Expression Once(Expression[] operands, Func<Expression[], Expression> body)
    {
        var refs = new Expression[operands.Length];
        var locals = new List<ParameterExpression>();
        var steps = new List<Expression>();
        for (var i = 0; i < operands.Length; i++)
        {
            if (operands[i] is ConstantExpression or ParameterExpression)
            {
                refs[i] = operands[i];
                continue;
            }

            var local = Expression.Variable(operands[i].Type, "v" + i.ToString(System.Globalization.CultureInfo.InvariantCulture));
            locals.Add(local);
            steps.Add(Expression.Assign(local, operands[i]));
            refs[i] = local;
        }

        var result = body(refs);
        if (locals.Count == 0)
        {
            return result;
        }

        steps.Add(result);
        return Expression.Block(result.Type, locals, steps);
    }

    /// <summary>One operand: <see cref="Once(Expression[], Func{Expression[], Expression})"/>.</summary>
    internal static Expression Once(Expression operand, Func<Expression, Expression> body) =>
        Once([operand], o => body(o[0]));

    private static Expression Build(ResolvedExpression expr, ParameterExpression row) => expr switch
    {
        ResolvedLiteral lit => BuildLiteral(lit),
        ResolvedColumn col => BuildColumn(col, row),
        ResolvedUnary un => BuildUnary(un, row),
        ResolvedBinary bin => BuildBinary(bin, row),
        ResolvedIsNull isn => BuildIsNull(isn, row),
        ResolvedCast cast => BuildCast(cast, row),
        ResolvedFunctionCall fn => BuildFunction(fn, row),
        ResolvedInList il => BuildInList(il, row),
        ResolvedCaseWhen ce => BuildCaseWhen(ce, row),
        ResolvedCorrelationRef => throw new InvalidOperationException(
            "internal: ResolvedCorrelationRef reached ExpressionCompiler — " +
            "decorrelator should have rewritten every correlation reference"),
        _ => throw new InvalidOperationException($"unsupported expression: {expr.GetType().Name}"),
    };

    private static readonly MethodInfo InListEvaluateMethod =
        typeof(InListRuntime).GetMethod(nameof(InListRuntime.Evaluate))!;

    private static Expression BuildInList(ResolvedInList il, ParameterExpression row)
    {
        // Each value is evaluated up front and packed into an object?[].
        // The runtime helper does the search iteratively, so the C# stack
        // and the Linq.Expression tree both stay shallow regardless of N.
        var probeExpr = Build(il.Probe, row);
        var valueExprs = new Expression[il.Values.Count];
        for (var i = 0; i < il.Values.Count; i++)
        {
            valueExprs[i] = Build(il.Values[i], row);
        }

        var valuesArr = Expression.NewArrayInit(typeof(object), valueExprs);
        return Expression.Call(
            InListEvaluateMethod,
            probeExpr,
            valuesArr,
            Expression.Constant(il.IsNegated));
    }

    private static readonly MethodInfo CaseConditionIsTrueMethod =
        typeof(CaseRuntime).GetMethod(nameof(CaseRuntime.ConditionIsTrue))!;

    private static Expression BuildCaseWhen(ResolvedCaseWhen ce, ParameterExpression row)
    {
        // Right-to-left fold into a nested conditional. Lazy by construction:
        // a non-taken arm's result subexpression sits in the false branch and
        // is never evaluated. An arm is taken iff its condition is a definite
        // TRUE (NULL / FALSE fall through — SQL three-valued semantics). Each
        // result has already been cast to the common type by the resolver, so
        // every branch of the conditional is typeof(object).
        Expression result = ce.ElseResult is null ? NullObject : Build(ce.ElseResult, row);
        for (var i = ce.Whens.Count - 1; i >= 0; i--)
        {
            var cond = Build(ce.Whens[i].Condition, row);
            var taken = Expression.Call(CaseConditionIsTrueMethod, cond);
            var branch = Build(ce.Whens[i].Result, row);
            result = Expression.Condition(taken, branch, result);
        }

        return result;
    }

    private static Expression BuildLiteral(ResolvedLiteral lit)
    {
        if (lit.Value is null)
        {
            return NullObject;
        }

        return Expression.Constant(lit.Value, typeof(object));
    }

    private static Expression BuildColumn(ResolvedColumn col, ParameterExpression row)
    {
        // row[col.Index] through the IReadOnlyList<object?> indexer.
        return Expression.Call(row, RowIndexer, Expression.Constant(col.Index));
    }

    private static Expression BuildIsNull(ResolvedIsNull isn, ParameterExpression row)
    {
        var inner = Build(isn.Operand, row);
        Expression test = Expression.Equal(inner, NullObject);
        if (isn.Negated)
        {
            test = Expression.Not(test);
        }

        return Expression.Convert(test, typeof(object));
    }

    private static Expression BuildUnary(ResolvedUnary un, ParameterExpression row) =>
        Once(Build(un.Operand, row), operand => BuildUnaryOver(un, operand));

    private static Expression BuildUnaryOver(ResolvedUnary un, Expression operand)
    {
        if (un.Operator == UnOp.Not)
        {
            var asBool = Expression.TypeAs(operand, typeof(bool?));
            var result = Expression.Call(NotMethod, asBool);
            return Expression.Convert(result, typeof(object));
        }

        // Unary negate on numeric.
        var clr = ClrOf(un.Type);
        var isNull = Expression.Equal(operand, NullObject);
        var unboxed = Expression.Convert(operand, clr);
        // Decimal128 has no unary minus operator: negate through the runtime helper.
        var neg = clr == typeof(Clast.DatabaseDecimal.Values.Decimal128)
            ? (Expression)Expression.Call(typeof(DecimalRuntime).GetMethod(nameof(DecimalRuntime.Negate))!, unboxed)
            : Expression.NegateChecked(unboxed);
        return Expression.Condition(isNull, NullObject, Expression.Convert(neg, typeof(object)));
    }

    private static Expression BuildBinary(ResolvedBinary bin, ParameterExpression row)
    {
        var l = Build(bin.Left, row);
        var r = Build(bin.Right, row);
        if (bin.NullOnArithmeticError)
        {
            // DIV_NULL: the operands are evaluated (Once) outside the handler.
            return Once([l, r], o => Expression.TryCatch(
                Expression.Convert(BuildBinaryOver(bin, o[0], o[1]), typeof(object)),
                Expression.Catch(typeof(ArithmeticException), NullObject)));
        }

        return bin.Operator is BinOp.And or BinOp.Or
            ? BuildBinaryOver(bin, l, r)
            : Once([l, r], o => BuildBinaryOver(bin, o[0], o[1]));
    }

    private static Expression BuildBinaryOver(ResolvedBinary bin, Expression l, Expression r)
    {
        switch (bin.Operator)
        {
            case BinOp.And:
                return Call3VL(AndMethod, l, r);
            case BinOp.Or:
                return Call3VL(OrMethod, l, r);
            case BinOp.Add:
            case BinOp.Subtract:
            case BinOp.Multiply:
            case BinOp.Divide:
            case BinOp.Modulo:
                if (IsTemporalOrInterval(bin.Left.Type) || IsTemporalOrInterval(bin.Right.Type))
                {
                    return BuildTemporalArith(bin, l, r);
                }

                return NullPropagatingNumericOp(
                    bin.Operator, l, r, bin.Left.Type, bin.Right.Type, bin.Type, bin.DecimalDivisionTowardZero);
            case BinOp.Equal:
            case BinOp.NotEqual:
            case BinOp.Less:
            case BinOp.LessEqual:
            case BinOp.Greater:
            case BinOp.GreaterEqual:
                return NullPropagatingCompareOp(
                    bin.Operator, l, r, bin.Left.Type, bin.Right.Type);
            default:
                throw new InvalidOperationException($"unhandled binary operator {bin.Operator}");
        }
    }

    /// <summary>
    /// A DOUBLE/REAL divisor with -0.0 mapped to +0.0 (<see cref="SqlCasts.CanonicalZero(double)"/>),
    /// so <c>1/x</c> is +Infinity for both zeros. Row equality makes the two zeros one value and a
    /// Z-set keeps whichever it saw first, so a quotient that told them apart would depend on
    /// arrival order (#23). Integer divisors are returned unchanged. Shared by both compilers, and by
    /// POWER, where a negative odd exponent takes the two zeros to the two infinities.
    /// </summary>
    internal static Expression CanonicalDivisor(Expression divisor) =>
        divisor.Type == typeof(double) || divisor.Type == typeof(float)
            ? Expression.Call(typeof(SqlCasts).GetMethod(nameof(SqlCasts.CanonicalZero), new[] { divisor.Type })!, divisor)
            : divisor;

    private static Expression Call3VL(MethodInfo method, Expression l, Expression r)
    {
        var lQ = Expression.TypeAs(l, typeof(bool?));
        var rQ = Expression.TypeAs(r, typeof(bool?));
        var call = Expression.Call(method, lQ, rQ);
        return Expression.Convert(call, typeof(object));
    }

    private static Expression NullPropagatingNumericOp(
        BinOp op, Expression l, Expression r,
        SqlType leftType, SqlType rightType, SqlType resultType, bool decimalDivisionTowardZero)
    {
        var isNull = Expression.OrElse(
            Expression.Equal(l, NullObject),
            Expression.Equal(r, NullObject));

        Expression compute;
        if (resultType is SqlDecimalType decResult)
        {
            // Decimal arithmetic dispatches to a kernel with operand and
            // result DecimalType baked in as constants. The kernel handles
            // cross-scale rescaling internally via ScaleHelper.
            compute = EmitDecimalBinaryOp(op, l, leftType, r, rightType, decResult, decimalDivisionTowardZero);
        }
        else
        {
            var clr = ClrOf(resultType);
            var lv = Expression.Convert(l, clr);
            var rv = Expression.Convert(r, clr);
            compute = op switch
            {
                BinOp.Add => Expression.AddChecked(lv, rv),
                BinOp.Subtract => Expression.SubtractChecked(lv, rv),
                BinOp.Multiply => Expression.MultiplyChecked(lv, rv),
                BinOp.Divide => Expression.Divide(lv, CanonicalDivisor(rv)),
                BinOp.Modulo => Expression.Modulo(lv, rv),
                _ => throw new InvalidOperationException(),
            };
        }

        return Expression.Condition(
            isNull,
            NullObject,
            Expression.Convert(compute, typeof(object)));
    }

    /// <summary>
    /// Build a NULL-propagating date/time/interval arithmetic op. Operands are
    /// boxed <c>object</c>; the computed value is a temporal/interval struct
    /// re-boxed to <c>object</c>. Dispatch on the resolved operand types
    /// (which the resolver has already validated).
    /// </summary>
    private static Expression BuildTemporalArith(ResolvedBinary bin, Expression l, Expression r)
    {
        var isNull = Expression.OrElse(
            Expression.Equal(l, NullObject),
            Expression.Equal(r, NullObject));
        var compute = EmitTemporalCompute(bin.Operator, l, bin.Left.Type, r, bin.Right.Type);
        return Expression.Condition(isNull, NullObject, Expression.Convert(compute, typeof(object)));
    }

    private static Expression EmitTemporalCompute(
        BinOp op, Expression l, SqlType lt, Expression r, SqlType rt)
    {
        var lInterval = lt is SqlIntervalType;
        var rInterval = rt is SqlIntervalType;
        var lTemporal = lt is SqlDateType or SqlTimeType or SqlTimestampType;
        var rTemporal = rt is SqlDateType or SqlTimeType or SqlTimestampType;

        Expression Temporal(Expression e, SqlType t) => Expression.Convert(e, ClrOf(t));
        Expression Iv(Expression e) => Expression.Convert(e, typeof(Interval));
        Expression ToDouble(Expression e, SqlType t) =>
            Expression.Convert(Expression.Convert(e, ClrOf(t)), typeof(double));

        switch (op)
        {
            case BinOp.Add:
                if (lTemporal && rInterval) return AddTo(lt, Temporal(l, lt), Iv(r), sub: false);
                if (lInterval && rTemporal) return AddTo(rt, Temporal(r, rt), Iv(l), sub: false);
                if (lInterval && rInterval) return CallTemporal(nameof(TemporalArithmetic.AddIntervals), Iv(l), Iv(r));
                break;
            case BinOp.Subtract:
                if (lTemporal && rInterval) return AddTo(lt, Temporal(l, lt), Iv(r), sub: true);
                if (lTemporal && rTemporal) return Diff(lt, Temporal(l, lt), Temporal(r, rt));
                if (lInterval && rInterval) return CallTemporal(nameof(TemporalArithmetic.SubIntervals), Iv(l), Iv(r));
                break;
            case BinOp.Multiply:
                if (lInterval) return CallTemporal(nameof(TemporalArithmetic.MulInterval), Iv(l), ToDouble(r, rt));
                if (rInterval) return CallTemporal(nameof(TemporalArithmetic.MulInterval), Iv(r), ToDouble(l, lt));
                break;
            case BinOp.Divide:
                if (lInterval) return CallTemporal(nameof(TemporalArithmetic.DivInterval), Iv(l), ToDouble(r, rt));
                break;
        }

        throw new InvalidOperationException(
            $"unsupported temporal arithmetic {lt.Display} {op} {rt.Display}");
    }

    private static Expression AddTo(SqlType temporal, Expression t, Expression iv, bool sub)
    {
        var name = temporal switch
        {
            SqlDateType => sub ? nameof(TemporalArithmetic.SubFromDate) : nameof(TemporalArithmetic.AddToDate),
            SqlTimeType => sub ? nameof(TemporalArithmetic.SubFromTime) : nameof(TemporalArithmetic.AddToTime),
            SqlTimestampType => sub ? nameof(TemporalArithmetic.SubFromTimestamp) : nameof(TemporalArithmetic.AddToTimestamp),
            _ => throw new InvalidOperationException(),
        };
        return CallTemporal(name, t, iv);
    }

    private static Expression Diff(SqlType temporal, Expression a, Expression b)
    {
        var name = temporal switch
        {
            SqlDateType => nameof(TemporalArithmetic.DiffDates),
            SqlTimeType => nameof(TemporalArithmetic.DiffTimes),
            SqlTimestampType => nameof(TemporalArithmetic.DiffTimestamps),
            _ => throw new InvalidOperationException(),
        };
        return CallTemporal(name, a, b);
    }

    private static Expression CallTemporal(string method, params Expression[] args) =>
        Expression.Call(typeof(TemporalArithmetic).GetMethod(method)!, args);

    /// <summary>
    /// Convert a boxed numeric operand expression to a typed
    /// <see cref="Clast.DatabaseDecimal.Values.Decimal128"/> expression, returning
    /// the operand's <see cref="Clast.DatabaseDecimal.DecimalType"/> for the
    /// kernel. Integer source types are promoted to scale-0 decimals (matches
    /// the resolver's <c>CombineDecimal</c> rule of treating INT as
    /// <c>DECIMAL(38, 0)</c>).
    /// </summary>
    private static (Expression Value, Clast.DatabaseDecimal.DecimalType Type) ToDecimalOperand(
        Expression boxedValue, SqlType srcType)
    {
        if (srcType is SqlDecimalType d)
        {
            var unboxed = Expression.Convert(boxedValue, typeof(Clast.DatabaseDecimal.Values.Decimal128));
            return (unboxed, Clast.DatabaseDecimal.DecimalType.Numeric(d.Precision, d.Scale));
        }

        if (srcType is SqlIntegerType)
        {
            var unboxed = Expression.Convert(boxedValue, typeof(int));
            var promote = Expression.Call(
                typeof(DecimalRuntime).GetMethod(nameof(DecimalRuntime.FromInt32))!,
                unboxed);
            return (promote, Clast.DatabaseDecimal.DecimalType.Numeric(38, 0));
        }

        if (srcType is SqlBigintType)
        {
            var unboxed = Expression.Convert(boxedValue, typeof(long));
            var promote = Expression.Call(
                typeof(DecimalRuntime).GetMethod(nameof(DecimalRuntime.FromInt64))!,
                unboxed);
            return (promote, Clast.DatabaseDecimal.DecimalType.Numeric(38, 0));
        }

        throw new InvalidOperationException(
            $"cannot promote {srcType.Display} to Decimal128 in arithmetic context");
    }

    private static Expression EmitDecimalBinaryOp(
        BinOp op, Expression l, SqlType leftType, Expression r, SqlType rightType,
        SqlDecimalType resultDec, bool divisionTowardZero)
    {
        var (lExpr, lType) = ToDecimalOperand(l, leftType);
        var (rExpr, rType) = ToDecimalOperand(r, rightType);
        var resultType = Clast.DatabaseDecimal.DecimalType.Numeric(resultDec.Precision, resultDec.Scale);

        var methodName = op switch
        {
            BinOp.Add => nameof(DecimalRuntime.Add),
            BinOp.Subtract => nameof(DecimalRuntime.Subtract),
            BinOp.Multiply => nameof(DecimalRuntime.Multiply),
            // SqlDialect.Feldera truncates the quotient (see ResolvedBinary.DecimalDivisionTowardZero).
            BinOp.Divide => divisionTowardZero ? nameof(DecimalRuntime.DivideTowardZero) : nameof(DecimalRuntime.Divide),
            BinOp.Modulo => nameof(DecimalRuntime.Modulus),
            _ => throw new InvalidOperationException(),
        };
        var method = typeof(DecimalRuntime).GetMethod(methodName)!;

        return Expression.Call(
            method,
            lExpr,
            Expression.Constant(lType),
            rExpr,
            Expression.Constant(rType),
            Expression.Constant(resultType));
    }

    private static Expression NullPropagatingCompareOp(
        BinOp op, Expression l, Expression r, SqlType leftType, SqlType rightType)
    {
        var isNull = Expression.OrElse(
            Expression.Equal(l, NullObject),
            Expression.Equal(r, NullObject));

        Expression compute;
        if (leftType is SqlDecimalType || rightType is SqlDecimalType)
        {
            // Decimal comparison: rescale operands to common scale before
            // comparing Int128 mantissas. Mixed-type comparisons (e.g.
            // INT vs DECIMAL) get the integer side promoted to scale 0.
            var (lExpr, lType) = ToDecimalOperand(l, leftType);
            var (rExpr, rType) = ToDecimalOperand(r, rightType);
            var cmp = Expression.Call(
                typeof(DecimalRuntime).GetMethod(nameof(DecimalRuntime.Compare))!,
                lExpr,
                Expression.Constant(lType),
                rExpr,
                Expression.Constant(rType));
            var zero = Expression.Constant(0);
            compute = op switch
            {
                BinOp.Equal => Expression.Equal(cmp, zero),
                BinOp.NotEqual => Expression.NotEqual(cmp, zero),
                BinOp.Less => Expression.LessThan(cmp, zero),
                BinOp.LessEqual => Expression.LessThanOrEqual(cmp, zero),
                BinOp.Greater => Expression.GreaterThan(cmp, zero),
                BinOp.GreaterEqual => Expression.GreaterThanOrEqual(cmp, zero),
                _ => throw new InvalidOperationException(),
            };
        }
        else
        {
            // Operand types match for non-decimal comparisons (resolver
            // promotes both sides to a common type, but for primitives the
            // common type is the operand type, so leftType / rightType
            // are interchangeable here).
            var clr = ClrOf(leftType);
            var lv = Expression.Convert(l, clr);
            var rv = Expression.Convert(r, clr);
            if (clr == typeof(string) || clr == typeof(bool) || clr == typeof(double) || clr == typeof(float))
            {
                // bool has no ordering operators; FALSE < TRUE, as bool.CompareTo orders them.
                // DOUBLE and REAL compare in SQL order (SqlValueOrder): NaN equals NaN and is above
                // every other value, as in Feldera and DuckDB, where IEEE operators make it unordered.
                var cmp = clr == typeof(bool)
                    ? Expression.Call(lv, typeof(bool).GetMethod(nameof(bool.CompareTo), [typeof(bool)])!, rv)
                    : clr == typeof(string)
                        ? Expression.Call(StringCompareOrdinalMethod, lv, rv)
                        : Expression.Call(typeof(DbspNet.Core.Collections.SqlValueOrder).GetMethod(nameof(DbspNet.Core.Collections.SqlValueOrder.Compare), [clr, clr])!, lv, rv);
                var zero = Expression.Constant(0);
                compute = op switch
                {
                    BinOp.Equal => Expression.Equal(cmp, zero),
                    BinOp.NotEqual => Expression.NotEqual(cmp, zero),
                    BinOp.Less => Expression.LessThan(cmp, zero),
                    BinOp.LessEqual => Expression.LessThanOrEqual(cmp, zero),
                    BinOp.Greater => Expression.GreaterThan(cmp, zero),
                    BinOp.GreaterEqual => Expression.GreaterThanOrEqual(cmp, zero),
                    _ => throw new InvalidOperationException(),
                };
            }
            else
            {
                compute = op switch
                {
                    BinOp.Equal => Expression.Equal(lv, rv),
                    BinOp.NotEqual => Expression.NotEqual(lv, rv),
                    BinOp.Less => Expression.LessThan(lv, rv),
                    BinOp.LessEqual => Expression.LessThanOrEqual(lv, rv),
                    BinOp.Greater => Expression.GreaterThan(lv, rv),
                    BinOp.GreaterEqual => Expression.GreaterThanOrEqual(lv, rv),
                    _ => throw new InvalidOperationException(),
                };
            }
        }

        return Expression.Condition(
            isNull,
            NullObject,
            Expression.Convert(compute, typeof(object)));
    }

    private static Expression BuildCast(ResolvedCast cast, ParameterExpression row)
    {
        var operand = Build(cast.Operand, row);
        if (!cast.Safe) return Once(operand, o => BuildCastValue(cast, o));

        // Evaluate the operand once, outside the conversion's error handler.
        var input = Expression.Variable(typeof(object), "castInput");
        return Expression.Block([input], Expression.Assign(input, operand),
            Expression.TryCatch(BuildCastValue(cast, input),
                Expression.Catch(typeof(FormatException), NullObject),
                Expression.Catch(typeof(OverflowException), NullObject),
                Expression.Catch(typeof(ArgumentException), NullObject)));
    }

    /// <summary><paramref name="cast"/> applied to an already-built operand (only the cast's
    /// operand <em>type</em> is read).</summary>
    internal static Expression CastValue(ResolvedCast cast, Expression operand) =>
        cast.Operand.Type == cast.Type && cast.NarrowIntegerBits == 0 ? operand : BuildCastValue(cast, operand);

    private static Expression BuildCastValue(ResolvedCast cast, Expression operand)
    {
        var value = BuildCastValueCore(cast, operand);
        return cast.NarrowIntegerBits == 0
            ? value
            : Expression.Call(typeof(SqlCasts).GetMethod(nameof(SqlCasts.CheckNarrowBoxed))!,
                value, Expression.Constant(cast.NarrowIntegerBits));
    }

    private static Expression BuildCastValueCore(ResolvedCast cast, Expression operand)
    {
        if (cast.Operand.Type is SqlNullType)
        {
            return NullObject;
        }
        var srcClr = ClrOf(cast.Operand.Type);
        var dstClr = ClrOf(cast.Type);

        // Decimal carries scale in the SqlType, not the ClrType — same
        // ClrType alone is not enough to short-circuit. Branch into the
        // decimal-aware paths first, then fall through to primitive logic.
        if (cast.Type is SqlDecimalType targetDec)
        {
            return BuildCastToDecimal(operand, cast.Operand.Type, targetDec);
        }

        if (cast.Operand.Type is SqlDecimalType sourceDec)
        {
            return BuildCastFromDecimal(operand, sourceDec, cast.Type, dstClr, cast.DecimalToFloatByDivision);
        }

        if (srcClr == dstClr)
        {
            return operand;
        }

        var isNull = Expression.Equal(operand, NullObject);

        Expression converted;
        if (IsNumeric(srcClr) && IsNumeric(dstClr))
        {
            var unboxed = Expression.Convert(operand, srcClr);
            var widened = SqlCasts.ConvertNumeric(unboxed, dstClr);
            converted = Expression.Convert(widened, typeof(object));
        }
        else if (IsNumeric(srcClr) && dstClr == typeof(bool))
        {
            converted = Expression.Convert(Expression.NotEqual(
                Expression.Convert(operand, srcClr), Expression.Default(srcClr)), typeof(object));
        }
        else if (srcClr == typeof(bool) && dstClr == typeof(Utf8String))
        {
            var unboxed = Expression.Convert(operand, typeof(bool));
            converted = Expression.Convert(
                Expression.Call(typeof(SqlCasts).GetMethod(nameof(SqlCasts.BoolToUtf8))!, unboxed), typeof(object));
        }
        else if (IsNumeric(srcClr) && dstClr == typeof(Utf8String))
        {
            var unboxed = Expression.Convert(operand, srcClr);
            // Use invariant culture so CAST(1.5 AS VARCHAR) is locale-stable. Formatted straight to
            // UTF-8 where SqlCasts has the overload; through a string otherwise.
            Expression toUtf8;
            if (typeof(SqlCasts).GetMethod(nameof(SqlCasts.NumericToUtf8), [srcClr]) is { } direct)
            {
                toUtf8 = Expression.Call(direct, unboxed);
            }
            else
            {
                var method = typeof(SqlCasts).GetMethod(nameof(SqlCasts.NumericToString), [srcClr])
                    ?? throw new InvalidOperationException($"no string cast for {srcClr}");
                toUtf8 = Expression.Call(
                    typeof(Utf8String).GetMethod(nameof(Utf8String.Of), [typeof(string)])!,
                    Expression.Call(method, unboxed));
            }

            converted = Expression.Convert(toUtf8, typeof(object));
        }
        else if (srcClr == typeof(Utf8String) && IsNumeric(dstClr))
        {
            // Parsed from the UTF-8 bytes (SqlCasts.Parse*Utf8), with no .NET string in between.
            var unboxed = Expression.Convert(operand, typeof(Utf8String));
            var method = SqlCasts.Utf8ToNumericParser(dstClr, cast.StrictIntegerText)
                ?? throw new InvalidOperationException($"no string-to-{dstClr} parser");
            converted = Expression.Convert(Expression.Call(method, unboxed), typeof(object));
        }
        else if (srcClr == typeof(Utf8String) && dstClr == typeof(Date32))
        {
            var unboxed = Expression.Convert(operand, typeof(Utf8String));
            converted = Expression.Convert(
                Expression.Call(typeof(SqlCasts).GetMethod(nameof(SqlCasts.ParseDateUtf8))!, unboxed), typeof(object));
        }
        else if (srcClr == typeof(Utf8String) && IsTemporal(dstClr))
        {
            var unboxed = Expression.Convert(operand, typeof(Utf8String));
            var asString = Expression.Call(unboxed,
                typeof(Utf8String).GetMethod(nameof(Utf8String.ToStringDecoded))!);
            var method = dstClr switch
            {
                var t when t == typeof(Date32) => typeof(Date32).GetMethod(nameof(Date32.Parse), [typeof(string)])!,
                var t when t == typeof(Time64) => typeof(Time64).GetMethod(nameof(Time64.Parse), [typeof(string)])!,
                var t when t == typeof(Timestamp) => typeof(Timestamp).GetMethod(nameof(Timestamp.Parse), [typeof(string)])!,
                _ => throw new InvalidOperationException($"no string-to-{dstClr} parser"),
            };
            converted = Expression.Convert(Expression.Call(method, asString), typeof(object));
        }
        else if (IsTemporal(srcClr) && dstClr == typeof(Utf8String))
        {
            var unboxed = Expression.Convert(operand, srcClr);
            var toStr = Expression.Call(unboxed,
                srcClr.GetMethod(nameof(object.ToString), Type.EmptyTypes)!);
            var toUtf8 = Expression.Call(
                typeof(Utf8String).GetMethod(nameof(Utf8String.Of), [typeof(string)])!,
                toStr);
            converted = Expression.Convert(toUtf8, typeof(object));
        }
        else if (srcClr == typeof(Utf8String) && cast.Type is SqlIntervalType targetInterval)
        {
            var unboxed = Expression.Convert(operand, typeof(Utf8String));
            var asString = Expression.Call(unboxed,
                typeof(Utf8String).GetMethod(nameof(Utf8String.ToStringDecoded))!);
            var parse = Expression.Call(
                typeof(Interval).GetMethod(nameof(Interval.Parse), [typeof(string), typeof(IntervalQualifier)])!,
                asString,
                Expression.Constant(targetInterval.Qualifier));
            converted = Expression.Convert(parse, typeof(object));
        }
        else if (srcClr == typeof(Interval) && dstClr == typeof(Utf8String))
        {
            var unboxed = Expression.Convert(operand, typeof(Interval));
            var toStr = Expression.Call(unboxed,
                typeof(Interval).GetMethod(nameof(object.ToString), Type.EmptyTypes)!);
            var toUtf8 = Expression.Call(
                typeof(Utf8String).GetMethod(nameof(Utf8String.Of), [typeof(string)])!,
                toStr);
            converted = Expression.Convert(toUtf8, typeof(object));
        }
        else if (srcClr == typeof(Timestamp) && dstClr == typeof(Date32))
        {
            // CAST(timestamp AS date): discard the time-of-day (floor to the day).
            var unboxed = Expression.Convert(operand, typeof(Timestamp));
            var toDate = Expression.Call(
                typeof(Date32).GetMethod(nameof(Date32.FromTimestamp), [typeof(Timestamp)])!, unboxed);
            converted = Expression.Convert(toDate, typeof(object));
        }
        else if (srcClr == typeof(Date32) && dstClr == typeof(Timestamp))
        {
            // CAST(date AS timestamp): midnight (00:00:00) of that day.
            var unboxed = Expression.Convert(operand, typeof(Date32));
            var toTs = Expression.Call(
                typeof(Timestamp).GetMethod(nameof(Timestamp.FromDate), [typeof(Date32)])!, unboxed);
            converted = Expression.Convert(toTs, typeof(object));
        }
        else if (IsNumeric(srcClr) && dstClr == typeof(Timestamp))
        {
            // CAST(numeric AS timestamp): MICROSECONDS since the Unix epoch by default
            // (Timestamp's native unit); MILLISECONDS under SqlDialect.Feldera, which
            // ivm-bench needs: cdc_dsn reaches effective_timestamp through this cast (#6).
            // Spark/Hive read SECONDS. SQL leaves the unit to the implementation.
            var toTs = SqlCasts.NumericToTimestamp(
                Expression.Convert(operand, srcClr), cast.NumericEpochMillis);
            converted = Expression.Convert(toTs, typeof(object));
        }
        else
        {
            throw new InvalidOperationException(
                $"unsupported CAST from {cast.Operand.Type.Display} to {cast.Type.Display}");
        }

        return Expression.Condition(isNull, NullObject, converted);
    }

    private static Expression BuildFunction(ResolvedFunctionCall fn, ParameterExpression row)
    {
        return ScalarFunctionRegistry.BuildStructural(fn, arg => Build(arg, row));
    }

    /// <summary>
    /// Cast any source type to <see cref="SqlDecimalType"/>. Branches on
    /// the source kind: decimal-to-decimal rescales; integer-to-decimal
    /// promotes the integer with scale-up; string-to-decimal parses via
    /// <c>DecimalText</c> using the target's declared precision/scale.
    /// </summary>
    private static Expression BuildCastToDecimal(
        Expression operand, SqlType srcType, SqlDecimalType target)
    {
        var isNull = Expression.Equal(operand, NullObject);
        var targetType = Clast.DatabaseDecimal.DecimalType.Numeric(target.Precision, target.Scale);

        Expression converted;
        if (srcType is SqlDecimalType srcDec)
        {
            converted = Expression.Convert(Expression.Call(
                typeof(DecimalRuntime).GetMethod(nameof(DecimalRuntime.RescaleChecked))!,
                Expression.Convert(operand, typeof(Clast.DatabaseDecimal.Values.Decimal128)),
                Expression.Constant(srcDec.Scale), Expression.Constant(targetType)), typeof(object));
        }
        else if (srcType is SqlIntegerType or SqlBigintType)
        {
            var unboxed = Expression.Convert(operand, ClrOf(srcType));
            var asInt128 = Expression.Convert(unboxed, typeof(Int128));
            converted = Expression.Convert(Expression.Call(
                typeof(DecimalRuntime).GetMethod(nameof(DecimalRuntime.RescaleChecked))!,
                Expression.New(typeof(Clast.DatabaseDecimal.Values.Decimal128).GetConstructor([typeof(Int128)])!, asInt128),
                Expression.Constant(0), Expression.Constant(targetType)), typeof(object));
        }
        else if (srcType is SqlDoubleType or SqlRealType)
        {
            // Scale by 10^scale and round half away from zero.
            var unboxed = Expression.Convert(operand, ClrOf(srcType));
            var asDouble = srcType is SqlRealType
                ? (Expression)Expression.Convert(unboxed, typeof(double))
                : unboxed;
            var fromDouble = Expression.Call(
                typeof(DecimalRuntime).GetMethod(nameof(DecimalRuntime.FromDouble))!,
                asDouble,
                Expression.Constant(targetType));
            converted = Expression.Convert(fromDouble, typeof(object));
        }
        else if (srcType is SqlVarcharType)
        {
            // Parse via DecimalText, applying the target type's scale and
            // precision (scale-up / banker's rounding handled inside).
            var unboxed = Expression.Convert(operand, typeof(Utf8String));
            var parse = Expression.Call(
                typeof(SqlCasts).GetMethod(nameof(SqlCasts.ParseDecimal128Utf8))!,
                unboxed,
                Expression.Constant(targetType),
                Expression.Constant(Clast.DatabaseDecimal.DecimalRounding.HalfUp));
            converted = Expression.Convert(parse, typeof(object));
        }
        else
        {
            throw new InvalidOperationException(
                $"unsupported CAST from {srcType.Display} to {target.Display}");
        }

        return Expression.Condition(isNull, NullObject, converted);
    }

    /// <summary>
    /// Cast a <see cref="SqlDecimalType"/> source to a non-decimal target.
    /// Decimal → string preserves the source scale; integer targets round
    /// half away from zero, while floating-point targets preserve the fraction.
    /// </summary>
    private static Expression BuildCastFromDecimal(
        Expression operand, SqlDecimalType src, SqlType dstType, Type dstClr, bool byDivision)
    {
        var isNull = Expression.Equal(operand, NullObject);
        var sourceType = Clast.DatabaseDecimal.DecimalType.Numeric(src.Precision, src.Scale);
        var unboxed = Expression.Convert(operand, typeof(Clast.DatabaseDecimal.Values.Decimal128));

        Expression converted;
        if (dstType is SqlVarcharType)
        {
            var text = Expression.Call(
                typeof(DecimalRuntime).GetMethod(nameof(DecimalRuntime.ToUtf8))!,
                unboxed,
                Expression.Constant(sourceType));
            converted = Expression.Convert(text, typeof(object));
        }
        else if (dstClr == typeof(float) || dstClr == typeof(double))
        {
            // Float targets keep the fractional part: the value nearest the decimal's
            // (DecimalRuntime.ToDouble, ToSingle), or under Feldera the mantissa divided by
            // 10^scale (ToDoubleByDivision). Rescaling to scale 0 here would drop the
            // fraction and make CAST(60.78 AS DOUBLE) = 61.
            converted = Expression.Convert(
                DecimalToFloat(unboxed, src.Scale, dstClr, byDivision), typeof(object));
        }
        else if (dstClr == typeof(int) || dstClr == typeof(long))
        {
            var cast = Expression.Call(
                typeof(DecimalRuntime).GetMethod(dstClr == typeof(int)
                    ? nameof(DecimalRuntime.ToInt32) : nameof(DecimalRuntime.ToInt64))!,
                unboxed,
                Expression.Constant(src.Scale));
            converted = Expression.Convert(cast, typeof(object));
        }
        else
        {
            throw new InvalidOperationException(
                $"unsupported CAST from {src.Display} to {dstType.Display}");
        }

        return Expression.Condition(isNull, NullObject, converted);
    }

    /// <summary>A <see cref="Clast.DatabaseDecimal.Values.Decimal128"/> at <paramref name="scale"/> as a DOUBLE
    /// or REAL (<paramref name="dstClr"/>); both expression compilers build the cast with this.</summary>
    internal static Expression DecimalToFloat(Expression unboxed, int scale, Type dstClr, bool byDivision)
    {
        if (byDivision)
        {
            var quotient = Expression.Call(
                typeof(DecimalRuntime).GetMethod(nameof(DecimalRuntime.ToDoubleByDivision))!,
                unboxed,
                Expression.Constant(scale));
            return dstClr == typeof(float) ? Expression.Convert(quotient, typeof(float)) : quotient;
        }

        return Expression.Call(
            typeof(DecimalRuntime).GetMethod(dstClr == typeof(float) ? nameof(DecimalRuntime.ToSingle) : nameof(DecimalRuntime.ToDouble))!,
            unboxed,
            Expression.Constant(scale));
    }

    // ---- Type helpers ----

    private static Type ClrOf(SqlType t) => t switch
    {
        SqlIntegerType => typeof(int),
        SqlBigintType => typeof(long),
        SqlRealType => typeof(float),
        SqlDoubleType => typeof(double),
        SqlDecimalType => typeof(Clast.DatabaseDecimal.Values.Decimal128),
        SqlVarcharType => typeof(Utf8String),
        SqlBooleanType => typeof(bool),
        SqlDateType => typeof(Date32),
        SqlTimeType => typeof(Time64),
        SqlTimestampType => typeof(Timestamp),
        SqlIntervalType => typeof(Interval),
        _ => throw new InvalidOperationException($"no CLR mapping for {t.Display}"),
    };

    private static bool IsNumeric(Type t) =>
        t == typeof(int) || t == typeof(long) || t == typeof(float)
        || t == typeof(double) || t == typeof(decimal);

    private static bool IsTemporal(Type t) =>
        t == typeof(Date32) || t == typeof(Time64) || t == typeof(Timestamp);

    private static bool IsTemporalOrInterval(SqlType t) =>
        t is SqlDateType or SqlTimeType or SqlTimestampType or SqlIntervalType;
}

/// <summary>SQL CAST helpers shared by the structural and typed expression compilers.</summary>
internal static class SqlCasts
{
    public static Expression ConvertNumeric(Expression operand, Type target)
    {
        if ((operand.Type == typeof(float) || operand.Type == typeof(double))
            && (target == typeof(int) || target == typeof(long)))
        {
            operand = Expression.Call(typeof(SqlCasts).GetMethod(nameof(RoundIntegralCast), [operand.Type])!, operand);
        }
        if (operand.Type == typeof(double) && target == typeof(float))
        {
            return Expression.Call(typeof(SqlCasts).GetMethod(nameof(DoubleToSingleChecked))!, operand);
        }
        return Expression.ConvertChecked(operand, target);
    }

    /// <summary>
    /// <c>CAST(numeric AS TIMESTAMP)</c> over an already-unboxed numeric
    /// <paramref name="value"/>. By default the number is microseconds since the epoch
    /// (<see cref="Timestamp"/>'s native unit; a fraction truncates toward zero). With
    /// <paramref name="epochMillis"/> (<see cref="DbspNet.Sql.TypeSystem.SqlDialect.Feldera"/>)
    /// it is milliseconds, and floating-point values round half-even to the microsecond, as
    /// Feldera's sqllib does. Either way a result outside 0001-01-01 to 9999-12-31, or a NaN
    /// or infinity, is an <see cref="OverflowException"/> (<see cref="TemporalRange"/>).
    /// Shared by both expression compilers.
    /// </summary>
    public static Expression NumericToTimestamp(Expression value, bool epochMillis)
    {
        var integral = value.Type == typeof(int) || value.Type == typeof(long)
            || value.Type == typeof(short) || value.Type == typeof(sbyte) || value.Type == typeof(byte);
        var method = (integral, epochMillis) switch
        {
            (true, true) => nameof(TimestampFromEpochMillis),
            (false, true) => nameof(TimestampFromFloatEpochMillis),
            (true, false) => nameof(TimestampFromEpochMicros),
            (false, false) => nameof(TimestampFromFloatEpochMicros),
        };
        return Expression.Call(typeof(SqlCasts).GetMethod(method)!,
            Expression.Convert(value, integral ? typeof(long) : typeof(double)));
    }

    public static Timestamp TimestampFromEpochMillis(long millis) =>
        millis is >= TemporalRange.MinMicros / 1000 and <= TemporalRange.MaxMicros / 1000
            ? new(millis * 1000)
            : throw TemporalRange.TimestampOutOfRange(millis > 0 ? long.MaxValue : long.MinValue);

    public static Timestamp TimestampFromFloatEpochMillis(double millis)
    {
        var micros = Math.Round(millis * 1000.0, MidpointRounding.ToEven);
        if (!(micros >= TemporalRange.MinMicros && micros <= TemporalRange.MaxMicros))
        {
            throw new OverflowException($"{millis} milliseconds is out of range for TIMESTAMP");
        }

        // (double)MaxMicros rounds up, so the comparison admits one value past the range: check again
        // on the integer.
        return TemporalRange.Check(new Timestamp((long)micros));
    }

    public static Timestamp TimestampFromEpochMicros(long micros) => TemporalRange.Check(new Timestamp(micros));

    public static Timestamp TimestampFromFloatEpochMicros(double micros)
    {
        var whole = Math.Truncate(micros);
        if (!(whole >= TemporalRange.MinMicros && whole <= TemporalRange.MaxMicros))
        {
            throw new OverflowException($"{micros} microseconds is out of range for TIMESTAMP");
        }

        return TemporalRange.Check(new Timestamp((long)whole));  // as TimestampFromFloatEpochMillis
    }

    public static double RoundIntegralCast(double value) => Math.Round(value, MidpointRounding.ToEven);

    public static float RoundIntegralCast(float value) => MathF.Round(value, MidpointRounding.ToEven);

    public static float DoubleToSingleChecked(double value)
    {
        var result = (float)value;
        if (double.IsFinite(value) && float.IsInfinity(result))
        {
            throw new OverflowException("finite DOUBLE exceeds REAL range");
        }
        return result;
    }

    /// <summary>The VARCHAR-to-<paramref name="dstClr"/> parser: <c>Parse*Utf8</c>, or for an
    /// integer under <see cref="ResolvedCast.StrictIntegerText"/> the strict one. Null when there
    /// is none.</summary>
    internal static System.Reflection.MethodInfo? Utf8ToNumericParser(Type dstClr, bool strictInteger) => dstClr switch
    {
        var t when t == typeof(int) => typeof(SqlCasts).GetMethod(
            strictInteger ? nameof(ParseInt32Utf8Strict) : nameof(ParseInt32Utf8))!,
        var t when t == typeof(long) => typeof(SqlCasts).GetMethod(
            strictInteger ? nameof(ParseInt64Utf8Strict) : nameof(ParseInt64Utf8))!,
        var t when t == typeof(float) => typeof(SqlCasts).GetMethod(nameof(ParseSingleUtf8))!,
        var t when t == typeof(double) => typeof(SqlCasts).GetMethod(nameof(ParseDoubleUtf8))!,
        _ => null,
    };

    /// <summary>The range check of a CAST to SMALLINT (16 bits) or TINYINT (8), which are stored
    /// as INTEGER (<see cref="ResolvedCast.NarrowIntegerBits"/>).</summary>
    public static int CheckNarrow(int value, int bits) =>
        bits switch
        {
            16 when value is < short.MinValue or > short.MaxValue => throw new OverflowException(
                $"value {value} is out of range for SMALLINT"),
            8 when value is < sbyte.MinValue or > sbyte.MaxValue => throw new OverflowException(
                $"value {value} is out of range for TINYINT"),
            _ => value,
        };

    /// <summary><see cref="CheckNarrow"/> over a boxed value (the structural compiler); NULL
    /// passes.</summary>
    public static object? CheckNarrowBoxed(object? value, int bits) =>
        value is int i ? CheckNarrow(i, bits) : value;

    /// <summary>CAST(varchar AS INTEGER) as Feldera reads it (<see cref="ResolvedCast.StrictIntegerText"/>):
    /// ASCII whitespace and control characters around an optionally signed run of decimal digits.
    /// Anything else is a <see cref="FormatException"/>; a value past the type is an
    /// <see cref="OverflowException"/>.</summary>
    public static int ParseInt32Utf8Strict(Utf8String s)
    {
        var v = ParseIntegerStrict(s.Span);
        return v >= int.MinValue && v <= int.MaxValue
            ? (int)v
            : throw new OverflowException($"'{s.ToStringDecoded()}' is out of range for INTEGER");
    }

    /// <summary>CAST(varchar AS BIGINT) as Feldera reads it; see <see cref="ParseInt32Utf8Strict"/>.</summary>
    public static long ParseInt64Utf8Strict(Utf8String s)
    {
        var v = ParseIntegerStrict(s.Span);
        return v >= long.MinValue && v <= long.MaxValue
            ? (long)v
            : throw new OverflowException($"'{s.ToStringDecoded()}' is out of range for BIGINT");
    }

    private static Int128 ParseIntegerStrict(ReadOnlySpan<byte> b)
    {
        // Feldera's sqllib trims every code point at or below U+0020, then Rust's integer parse.
        var start = 0;
        var end = b.Length;
        while (start < end && b[start] <= 0x20) start++;
        while (end > start && b[end - 1] <= 0x20) end--;
        var text = b[start..end];
        var negative = false;
        if (text.Length > 0 && text[0] is (byte)'+' or (byte)'-')
        {
            negative = text[0] == (byte)'-';
            text = text[1..];
        }

        if (text.Length == 0)
        {
            throw new FormatException("invalid integer input");
        }

        Int128 value = 0;
        foreach (var d in text)
        {
            if (d is < (byte)'0' or > (byte)'9')
            {
                throw new FormatException("invalid integer input");
            }

            // Past 20 digits the value has left every integer type; stop before Int128 would.
            if (value > long.MaxValue)
            {
                throw new OverflowException("integer input exceeds BIGINT range");
            }

            value = (value * 10) + (d - '0');
        }

        return negative ? -value : value;
    }

    public static int ParseInt32(string s) =>
        int.TryParse(s, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value : checked((int)ParseRoundedInteger(s));

    public static long ParseInt64(string s) =>
        long.TryParse(s, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value : checked((long)ParseRoundedInteger(s));

    private static Int128 ParseRoundedInteger(string source)
    {
        var text = source.Trim();
        if (text.Length == 0) throw new FormatException("empty integer input");
        var negative = text[0] == '-';
        if (text[0] is '-' or '+') text = text[1..];
        var exponent = 0;
        var e = text.IndexOfAny(['e', 'E']);
        if (e >= 0)
        {
            // Match the reference integer parser's signed 16-bit exponent.
            if (!short.TryParse(text.AsSpan(e + 1), NumberStyles.AllowLeadingSign,
                    CultureInfo.InvariantCulture, out var parsedExponent))
                throw new FormatException("invalid or excessive integer exponent");
            exponent = parsedExponent;
            text = text[..e];
        }
        var dot = text.IndexOf('.');
        if (dot != text.LastIndexOf('.')) throw new FormatException("invalid integer input");
        var digits = text.Replace(".", "");
        if (digits.Length == 0 || digits.Any(c => c is < '0' or > '9'))
            throw new FormatException("invalid integer input");
        // The reference accumulates the integer part in BIGINT before applying an exponent.
        var integerPart = dot < 0 ? text : text[..dot];
        if (integerPart.Length != 0 && !long.TryParse((negative ? "-" : "") + integerPart,
                NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out _))
            throw new OverflowException("integer significand exceeds BIGINT range");
        var significant = digits.TrimStart('0');
        var point = (long)(dot < 0 ? text.Length : dot) + exponent - (digits.Length - significant.Length);
        if (significant.Length == 0 || point < 0) return 0;
        if (point > 19) throw new OverflowException("integer input exceeds BIGINT range");
        // Round the exact decimal digits, avoiding DOUBLE/DECIMAL precision loss.
        var whole = point == 0 ? "0" : point >= significant.Length
            ? significant + new string('0', (int)point - significant.Length)
            : significant[..(int)point];
        var value = Int128.Parse(whole, CultureInfo.InvariantCulture);
        if (point < significant.Length && significant[(int)point] >= '5') value++;
        return negative ? -value : value;
    }

    // A REAL or DOUBLE is read in plain or exponent notation, with no group separators: '1,5' is a
    // FormatException, as in PostgreSQL, DuckDB and Feldera, not 15 (NumberStyles.Float, where
    // float.Parse and double.Parse default to Float | AllowThousands).
    public static float ParseSingle(string s) => float.Parse(s, NumberStyles.Float, CultureInfo.InvariantCulture);

    // VARCHAR casts parse the UTF-8 bytes directly with the same NumberStyles the string parsers
    // use, and fall back to the string path whenever the fast parse fails, so every value it
    // accepts and every error it raises (rounded integers, exponents, overflow, FormatException) stays
    // the string path's. Invalid UTF-8 fails both ways: the string path sees U+FFFD, this one a byte
    // at or above 0x80, neither of which is a digit, sign or separator.
    public static int ParseInt32Utf8(Utf8String s) =>
        int.TryParse(s.Span, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value : ParseInt32(s.ToStringDecoded());

    public static long ParseInt64Utf8(Utf8String s) =>
        long.TryParse(s.Span, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value : ParseInt64(s.ToStringDecoded());

    public static float ParseSingleUtf8(Utf8String s) =>
        float.TryParse(s.Span, NumberStyles.Float, CultureInfo.InvariantCulture, out var value)
            ? value : ParseSingle(s.ToStringDecoded());

    public static double ParseDoubleUtf8(Utf8String s) =>
        double.TryParse(s.Span, NumberStyles.Float, CultureInfo.InvariantCulture, out var value)
            ? value : ParseDouble(s.ToStringDecoded());

    /// <summary>CAST(varchar AS DECIMAL) straight from the UTF-8 bytes. Since Clast.DatabaseDecimal 0.4.0
    /// the library's UTF-8 overload decodes (not byte-widens) into a bounded buffer, which is what this
    /// method used to do by hand.
    /// The library reports a number too large for the type as a <see cref="FormatException"/>; a
    /// well-formed number that fails is rethrown as the <see cref="OverflowException"/> it is. Well-formed
    /// is the library's own grammar (<see cref="IsPlainDecimalText"/>), decided without DOUBLE, whose
    /// range would call a long run of digits malformed. Exponents (<c>1e1</c>) are not in that grammar:
    /// a format error, where Feldera parses them (docs/skipped.md).</summary>
    public static Clast.DatabaseDecimal.Values.Decimal128 ParseDecimal128Utf8(
        Utf8String s, Clast.DatabaseDecimal.DecimalType type, Clast.DatabaseDecimal.DecimalRounding rounding)
    {
        try
        {
            return Clast.DatabaseDecimal.Text.DecimalText.ParseDecimal128(s.Span, type, rounding);
        }
        catch (FormatException e) when (IsPlainDecimalText(s.Span))
        {
            throw new OverflowException(
                $"The value does not fit NUMERIC({type.Precision},{type.Scale}).", e);
        }
    }

    /// <summary>[ws] [+|-] digits [. [digits]] [ws], or [+|-] . digits: a number in plain decimal notation,
    /// of any length. The whitespace is the library's own (any Unicode white space, NBSP too). Only
    /// called on the error path.</summary>
    internal static bool IsPlainDecimalText(ReadOnlySpan<byte> utf8)
    {
        var text = System.Text.Encoding.UTF8.GetString(utf8).AsSpan().Trim();
        if (text.Length > 0 && (text[0] == '+' || text[0] == '-'))
        {
            text = text[1..];
        }

        var digits = 0;
        var point = false;
        foreach (var b in text)
        {
            if (b is >= '0' and <= '9')
            {
                digits++;
            }
            else if (b == '.' && !point)
            {
                point = true;
            }
            else
            {
                return false;
            }
        }

        return digits > 0;
    }

    // Number / boolean -> VARCHAR, formatted straight to UTF-8 bytes. The invariant-culture default
    // format is the same text NumericToString produces; the string path stays as the fallback.
    public static Utf8String NumericToUtf8(int v)
    {
        Span<byte> buf = stackalloc byte[16];
        return v.TryFormat(buf, out var n, default, CultureInfo.InvariantCulture)
            ? Utf8String.FromBytes(buf[..n].ToArray()) : Utf8String.Of(NumericToString(v));
    }

    public static Utf8String NumericToUtf8(long v)
    {
        Span<byte> buf = stackalloc byte[24];
        return v.TryFormat(buf, out var n, default, CultureInfo.InvariantCulture)
            ? Utf8String.FromBytes(buf[..n].ToArray()) : Utf8String.Of(NumericToString(v));
    }

    /// <summary>REAL → VARCHAR as Feldera writes it (<see cref="FloatText"/>).</summary>
    public static Utf8String NumericToUtf8(float v)
    {
        Span<byte> buf = stackalloc byte[FloatText.MaxLength];
        return Utf8String.FromBytes(buf[..FloatText.Format(v, buf)].ToArray());
    }

    /// <summary>DOUBLE → VARCHAR as Feldera writes it (<see cref="FloatText"/>).</summary>
    public static Utf8String NumericToUtf8(double v)
    {
        Span<byte> buf = stackalloc byte[FloatText.MaxLength];
        return Utf8String.FromBytes(buf[..FloatText.Format(v, buf)].ToArray());
    }

    /// <summary>CAST(boolean AS VARCHAR): <c>TRUE</c> / <c>FALSE</c>, as Calcite and Feldera spell them
    /// (Feldera's <c>cast_to_s_b</c>), not .NET's <c>True</c>.</summary>
    public static Utf8String BoolToUtf8(bool v) => Utf8String.FromBytes(v ? "TRUE"u8.ToArray() : "FALSE"u8.ToArray());

    /// <summary>CAST(varchar AS DATE): the strict <c>yyyy-MM-dd</c> form read from the bytes; anything
    /// else (or an impossible date) goes to <see cref="Date32.Parse"/>, which decides.</summary>
    public static Date32 ParseDateUtf8(Utf8String s)
    {
        var b = s.Span;
        if (b.Length == 10 && b[4] == (byte)'-' && b[7] == (byte)'-'
            && TryDigits(b[..4], out var year) && TryDigits(b.Slice(5, 2), out var month) && TryDigits(b.Slice(8, 2), out var day)
            && year >= 1 && month is >= 1 and <= 12 && day >= 1 && day <= DateTime.DaysInMonth(year, month))
        {
            return Date32.FromDateOnly(new DateOnly(year, month, day));
        }

        return Date32.Parse(s.ToStringDecoded());

        static bool TryDigits(ReadOnlySpan<byte> digits, out int value)
        {
            value = 0;
            foreach (var d in digits)
            {
                if (d is < (byte)'0' or > (byte)'9')
                {
                    return false;
                }

                value = (value * 10) + (d - '0');
            }

            return true;
        }
    }

    public static double ParseDouble(string s) => double.Parse(s, NumberStyles.Float, CultureInfo.InvariantCulture);

    public static decimal ParseDecimal(string s) => decimal.Parse(s, CultureInfo.InvariantCulture);

    public static string NumericToString(int v) => v.ToString(CultureInfo.InvariantCulture);

    public static string NumericToString(long v) => v.ToString(CultureInfo.InvariantCulture);

    public static string NumericToString(float v) => FloatText.ToText(v);

    public static string NumericToString(double v) => FloatText.ToText(v);

    /// <summary>
    /// -0.0 as 0.0 for text. Row equality makes -0.0 and 0.0 one value (StructuralRowHash.Canonical,
    /// as Feldera's F64), and a Z-set keeps whichever representative it saw first, so text that
    /// told them apart would depend on arrival order: incremental ≠ batch, W=1 ≠ W=N. Equal values
    /// must render equally.
    /// </summary>
    public static double CanonicalZero(double v) => v == 0.0 ? 0.0 : v;

    /// <inheritdoc cref="CanonicalZero(double)"/>
    public static float CanonicalZero(float v) => v == 0f ? 0f : v;

    /// <summary>
    /// <c>SIGN</c> of a DOUBLE: -1.0, 0.0 or 1.0, and NaN for NaN (Feldera's <c>sign_d</c>;
    /// <see cref="Math.Sign(double)"/> throws on NaN). Both zeros give 0.0: they are one
    /// value under row equality, so their results must be equal too.
    /// </summary>
    public static double Sign(double v) => v > 0.0 ? 1.0 : v < 0.0 ? -1.0 : v == 0.0 ? 0.0 : v;

    /// <inheritdoc cref="Sign(double)"/>
    public static float Sign(float v) => v > 0f ? 1f : v < 0f ? -1f : v == 0f ? 0f : v;

    /// <summary><c>SIGN</c> of an INTEGER, in its own type.</summary>
    public static int Sign(int v) => Math.Sign(v);

    /// <summary><c>SIGN</c> of a BIGINT, in its own type.</summary>
    public static long Sign(long v) => Math.Sign(v);

    public static string NumericToString(decimal v) => v.ToString(CultureInfo.InvariantCulture);
}

/// <summary>
/// Runtime helper for <c>probe [NOT] IN (v1, ..., vN)</c>. Compiles to a
/// single call from the expression tree — the iteration is here, not in the
/// generated Linq.Expression, so the tree depth stays constant in the list
/// size.
/// </summary>
/// <remarks>
/// SQL three-valued NULL semantics:
/// <list type="bullet">
///   <item>Probe is NULL → result is NULL.</item>
///   <item>Match found on a non-NULL value → TRUE (or FALSE if negated).</item>
///   <item>No match and at least one value is NULL → NULL.</item>
///   <item>No match and no NULL values → FALSE (or TRUE if negated).</item>
/// </list>
/// The resolver has cast probe and every value to the same comparable CLR
/// type, so <see cref="object.Equals(object)"/> performs value equality.
/// </remarks>
internal static class CaseRuntime
{
    /// <summary>
    /// A CASE WHEN arm is taken iff its condition evaluates to a definite
    /// TRUE. A NULL (SQL UNKNOWN) or FALSE condition falls through to the
    /// next arm / ELSE — matching SQL three-valued semantics.
    /// </summary>
    public static bool ConditionIsTrue(object? condition) => condition is bool b && b;
}

internal static class InListRuntime
{
    public static object? Evaluate(object? probe, object?[] values, bool isNegated)
    {
        if (probe is null)
        {
            return null;
        }

        var hasNull = false;
        for (var i = 0; i < values.Length; i++)
        {
            var v = values[i];
            if (v is null)
            {
                hasNull = true;
                continue;
            }

            if (probe.Equals(v))
            {
                return !isNegated;
            }
        }

        return hasNull ? null : (object?)isNegated;
    }
}
