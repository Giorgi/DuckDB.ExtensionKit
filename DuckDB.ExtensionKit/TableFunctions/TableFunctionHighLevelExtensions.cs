using DuckDB.NET.Data.DataChunk.Writer;
using DuckDB.NET.Data.Functions;
using DuckDB.ExtensionKit.Native;
using System.Linq.Expressions;
using System.Numerics;

namespace DuckDB.ExtensionKit.TableFunctions;

public static class TableFunctionHighLevelExtensions
{
    /// <summary>
    /// Makes the Native AOT compiler generate the code that the typed table functions ask for through reflection:
    /// TypedTableFunctions calls MakeGenericMethod on <see cref="IDuckDBValueReader.GetValue{T}"/> for a nullable
    /// argument, and on VectorDataWriterBase.WriteValue for a column. The value types that TypeExtensions maps to a
    /// DuckDB type by name are listed here; reference types share code and need no entry. A value type that it maps
    /// to a LIST because it is an IList, such as ImmutableArray&lt;int&gt;, is not listed: a column of it registers,
    /// and fails under Native AOT when it is queried. Use List&lt;T&gt; for such a column.
    /// </summary>
    static TableFunctionHighLevelExtensions()
    {
        KeepNativeCode<bool>();
        KeepNativeCode<sbyte>();
        KeepNativeCode<byte>();
        KeepNativeCode<short>();
        KeepNativeCode<ushort>();
        KeepNativeCode<int>();
        KeepNativeCode<uint>();
        KeepNativeCode<long>();
        KeepNativeCode<ulong>();
        KeepNativeCode<float>();
        KeepNativeCode<double>();
        KeepNativeCode<decimal>();
        KeepNativeCode<Int128>();
        KeepNativeCode<UInt128>();
        KeepNativeCode<BigInteger>();
        KeepNativeCode<DateTime>();
        KeepNativeCode<DateOnly>();
        KeepNativeCode<TimeOnly>();
        KeepNativeCode<DateTimeOffset>();
        KeepNativeCode<TimeSpan>();
        KeepNativeCode<Guid>();
        KeepNativeCode<DuckDBDateOnly>();
        KeepNativeCode<DuckDBTimeOnly>();
    }

    // An expression tree refers to the method it calls by its metadata token, and for that the compiler must make
    // exactly this instantiation available to reflection. An ordinary call does not promise it: through an interface
    // it did so in .NET 10 only as a side effect, and no longer does in .NET 11.
    private static void KeepNativeCode<T>() where T : struct
    {
        Keep<Func<IDuckDBValueReader, T>>(reader => reader.GetValue<T>());
        // A precaution: columns work without these two today, but nothing promises it.
        Keep<Action<VectorDataWriterBase>>(writer => writer.WriteValue(default(T), 0));
        Keep<Action<VectorDataWriterBase>>(writer => writer.WriteValue(default(T?), 0));

        static void Keep<TCall>(Expression<TCall> call) { }
    }

    // The typed functions themselves are DuckDB.NET's (external/DuckDB.NET/DuckDB.NET.Data/Functions/TypedTableFunctions.cs),
    // compiled into this project. These overloads are the same as DuckDB.NET's DuckDBConnectionTableFunctionExtensions.
    extension(DuckDBConnection connection)
    {
        public void RegisterTableFunction<TData, TProjection>(
            string name,
            Func<IEnumerable<TData>> dataFunc,
            Expression<Func<TData, TProjection>> projection)
            => TypedTableFunctions.Register(connection.NativeConnection, name, dataFunc, projection);

        public void RegisterTableFunction<T1, TData, TProjection>(
            string name,
            Func<T1, IEnumerable<TData>> dataFunc,
            Expression<Func<TData, TProjection>> projection)
            => TypedTableFunctions.Register(connection.NativeConnection, name, dataFunc, projection);

        public void RegisterTableFunction<T1, T2, TData, TProjection>(
            string name,
            Func<T1, T2, IEnumerable<TData>> dataFunc,
            Expression<Func<TData, TProjection>> projection)
            => TypedTableFunctions.Register(connection.NativeConnection, name, dataFunc, projection);

        public void RegisterTableFunction<T1, T2, T3, TData, TProjection>(
            string name,
            Func<T1, T2, T3, IEnumerable<TData>> dataFunc,
            Expression<Func<TData, TProjection>> projection)
            => TypedTableFunctions.Register(connection.NativeConnection, name, dataFunc, projection);

        public void RegisterTableFunction<T1, T2, T3, T4, TData, TProjection>(
            string name,
            Func<T1, T2, T3, T4, IEnumerable<TData>> dataFunc,
            Expression<Func<TData, TProjection>> projection)
            => TypedTableFunctions.Register(connection.NativeConnection, name, dataFunc, projection);
    }
}
