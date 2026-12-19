using DuckDB.ExtensionKit;
using DuckDB.ExtensionKit.Native;
using DuckDB.ExtensionKit.ScalarFunctions;
using DuckDB.ExtensionKit.TableFunctions;
using DuckDB.NET.Native;
using System.Numerics;
using System.Text;

namespace DuckDB.ExtensionKit.TestExtension;

// The functions that DuckDB.ExtensionKit.Tests calls. Each kind of value and of registration has one, so that the
// tests run every path of the readers, the writers and the registration code in an extension built with Native AOT,
// where reflection and code built at run time can fail although they work with the JIT.
[DuckDBExtension]
public static partial class TestExtension
{
    private static void RegisterFunctions(DuckDBConnection connection)
    {
        // The version of .NET that the extension was built with: Native AOT compiles the runtime into it.
        connection.RegisterScalarFunction<string>("dotnet_version", () => Environment.Version.ToString());

        RegisterEchoFunctions(connection);
        RegisterNullHandlingFunctions(connection);
        RegisterTableFunctions(connection);
        RegisterValueTypeFunctions(connection);
    }

    // echo_<type>(x) returns x: a value read as the .NET type and written back as it.
    private static void RegisterEchoFunctions(DuckDBConnection connection)
    {
        connection.RegisterScalarFunction<bool, bool>("echo_bool", (bool v) => v);
        connection.RegisterScalarFunction<sbyte, sbyte>("echo_sbyte", (sbyte v) => v);
        connection.RegisterScalarFunction<short, short>("echo_short", (short v) => v);
        connection.RegisterScalarFunction<int, int>("echo_int", (int v) => v);
        connection.RegisterScalarFunction<long, long>("echo_long", (long v) => v);
        connection.RegisterScalarFunction<byte, byte>("echo_byte", (byte v) => v);
        connection.RegisterScalarFunction<ushort, ushort>("echo_ushort", (ushort v) => v);
        connection.RegisterScalarFunction<uint, uint>("echo_uint", (uint v) => v);
        connection.RegisterScalarFunction<ulong, ulong>("echo_ulong", (ulong v) => v);
        connection.RegisterScalarFunction<float, float>("echo_float", (float v) => v);
        connection.RegisterScalarFunction<double, double>("echo_double", (double v) => v);
        connection.RegisterScalarFunction<decimal, decimal>("echo_decimal", (decimal v) => v);
        connection.RegisterScalarFunction<Int128, Int128>("echo_int128", (Int128 v) => v);
        connection.RegisterScalarFunction<UInt128, UInt128>("echo_uint128", (UInt128 v) => v);
        connection.RegisterScalarFunction<BigInteger, BigInteger>("echo_biginteger", (BigInteger v) => v);
        connection.RegisterScalarFunction<string, string>("echo_string", (string v) => v);
        connection.RegisterScalarFunction<Guid, Guid>("echo_guid", (Guid v) => v);
        connection.RegisterScalarFunction<DateOnly, DateOnly>("echo_dateonly", (DateOnly v) => v);
        connection.RegisterScalarFunction<TimeOnly, TimeOnly>("echo_timeonly", (TimeOnly v) => v);
        connection.RegisterScalarFunction<DuckDBDateOnly, DuckDBDateOnly>("echo_duckdbdateonly", (DuckDBDateOnly v) => v);
        connection.RegisterScalarFunction<DuckDBTimeOnly, DuckDBTimeOnly>("echo_duckdbtimeonly", (DuckDBTimeOnly v) => v);
        connection.RegisterScalarFunction<DateTime, DateTime>("echo_datetime", (DateTime v) => v);
        connection.RegisterScalarFunction<DateTimeOffset, DateTimeOffset>("echo_datetimeoffset", (DateTimeOffset v) => v);
        connection.RegisterScalarFunction<TimeSpan, TimeSpan>("echo_timespan", (TimeSpan v) => v);
        connection.RegisterScalarFunction<byte[], byte[]>("echo_bytes", (byte[] v) => v);

        connection.RegisterScalarFunction<List<int>, List<int>>("echo_list_int", (List<int> v) => v);
        connection.RegisterScalarFunction<List<string?>, List<string?>>("echo_list_string", (List<string?> v) => v);
        connection.RegisterScalarFunction<List<int?>, List<int?>>("echo_list_nullable_int", (List<int?> v) => v);
        connection.RegisterScalarFunction<List<DateTime?>, List<DateTime?>>("echo_list_nullable_datetime", (List<DateTime?> v) => v);
        connection.RegisterScalarFunction<List<decimal>, List<decimal>>("echo_list_decimal", (List<decimal> v) => v);
        connection.RegisterScalarFunction<List<Guid>, List<Guid>>("echo_list_guid", (List<Guid> v) => v);

        connection.RegisterScalarFunction<int?, int?>("echo_nullable_int", (int? v) => v);
        connection.RegisterScalarFunction<DateTime?, DateTime?>("echo_nullable_datetime", (DateTime? v) => v);
        connection.RegisterScalarFunction<Int128?, Int128?>("echo_nullable_int128", (Int128? v) => v);
        connection.RegisterScalarFunction<Guid?, Guid?>("echo_nullable_guid", (Guid? v) => v);

        // A BLOB result from a string: "none" gives NULL, "" an empty BLOB.
        connection.RegisterScalarFunction<string, byte[]?>("blob_of", (string s) => s == "none" ? null : Encoding.UTF8.GetBytes(s));

        // object: the value as the .NET type of its column.
        connection.RegisterScalarFunction<object, string>("clr_type", (object v) => v.GetType().Name);
    }

    private static void RegisterNullHandlingFunctions(DuckDBConnection connection)
    {
        // No nullable parameter: a row with a NULL argument gets NULL, and the function is not called for it.
        connection.RegisterScalarFunction<int, int, string>("describe_sum", (int a, int b) => $"sum {a + b}");

        // A nullable parameter: the function is called for NULL too.
        connection.RegisterScalarFunction<int?, string>("describe_nullable", (int? v) => v.HasValue ? $"value {v}" : "no value");

        // params: one argument per row of a list.
        connection.RegisterScalarFunction<int, int>("sum_all", (int[] values) => values.Sum());
    }

    public record Row(int Id, bool Even, long Big, decimal Price, Guid Key, DateTime At, DateTimeOffset AtUtc, TimeSpan Span,
                      DateOnly Day, TimeOnly Time, Int128 Huge, string Name, byte[] Bytes, int? Maybe);

    private static Row MakeRow(int i) => new(i, i % 2 == 0, i * 1_000_000_000L, 1.5m + i, new Guid(i, 0, 0, new byte[8]),
        new DateTime(2024, 2, 29, 13, 45, 30).AddDays(i), new DateTimeOffset(2024, 2, 29, 13, 45, 30, TimeSpan.Zero).AddHours(i),
        TimeSpan.FromMinutes(i), new DateOnly(2024, 2, 29).AddDays(i), new TimeOnly(13, 45, 30).Add(TimeSpan.FromSeconds(i)),
        (Int128)i * long.MaxValue, "row " + i, [1, 2, (byte)i], i % 3 == 0 ? null : i);

    private static void RegisterTableFunctions(DuckDBConnection connection)
    {
        // A column of every supported type, over more rows than one vector holds (2048).
        connection.RegisterTableFunction("rows_of", (int count) => Enumerable.Range(0, count).Select(MakeRow),
            (Row r) => new
            {
                id = r.Id, even = r.Even, big = r.Big, price = r.Price, key = r.Key, ts = r.At, ts_utc = r.AtUtc, span = r.Span,
                day = r.Day, time = r.Time, huge = r.Huge, name = r.Name, bytes = r.Bytes, maybe = r.Maybe
            });

        // Decimal arithmetic and a comparison in the projection, which Native AOT trimming broke.
        connection.RegisterTableFunction("decimal_projection", (int count) => Enumerable.Range(0, count).Select(MakeRow),
            (Row r) => new { id = r.Id, total = r.Price * 2m + 0.25m, discounted = r.Price - 1m, expensive = r.Price > 100m });

        // Date and time arguments, which the old value reader could not read.
        connection.RegisterTableFunction("days_from", (DateTime start, int count) => Enumerable.Range(0, count).Select(i => start.AddDays(i)),
            (DateTime d) => new { day = d });

        connection.RegisterTableFunction("temporal_args", (DateOnly day, TimeOnly time, TimeSpan span, DateTimeOffset at) => new[] { (day, time, span, at) },
            ((DateOnly Day, TimeOnly Time, TimeSpan Span, DateTimeOffset At) t) => new { day = t.Day, time = t.Time, span = t.Span, ts = t.At });

        // A nullable DateTimeOffset argument: the instant at UTC, or "none" for NULL.
        connection.RegisterTableFunction("instant_of", (DateTimeOffset? at) => new[] { at?.ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss zzz") ?? "none" },
            (string s) => new { value = s });

        // Named parameters; an omitted one is null.
        connection.RegisterTableFunction("named_args", (int count, [Named("prefix")] string? prefix, [Named] int? step) =>
                Enumerable.Range(0, count).Select(i => (prefix ?? "item") + " " + i * (step ?? 1)),
            (string s) => new { value = s });

        // The data callback is told which columns the query reads.
        connection.RegisterTableFunction("projected_columns", (IReadOnlyList<ProjectedColumn> columns) =>
                new[] { string.Join(",", columns.Select(c => c.Name)) },
            (string s) => new { a = s, b = s, c = s });

        // The low-level registration with the parameter types given as DuckDB types.
        connection.RegisterTableFunction("repeat_text", parameters =>
            {
                var text = parameters[0].GetValue<string>();
                var count = parameters[1].GetValue<int>();
                return new TableFunction([new ColumnInfo("text", typeof(string)), new ColumnInfo("n", typeof(int))],
                    Enumerable.Range(1, count).Select(n => (text, n)).ToList());
            },
            (item, writers, rowIndex) =>
            {
                var (text, n) = ((string, int))item!;
                writers[0].WriteValue(text, rowIndex);
                writers[1].WriteValue(n, rowIndex);
            },
            DuckDBType.Varchar, DuckDBType.Integer);
    }

    // column_<type>() has one row with a fixed value, and nullable_arg_<type>(x) one row with x. The shared code finds
    // GetValue<T> for a nullable argument by reflection, and ExtensionKit has to keep its native code for every type.
    // column_<type> takes no argument on purpose: reading one calls GetValue<T>, which on .NET 10 keeps that code too.
    private static void RegisterValueTypeFunctions(DuckDBConnection connection)
    {
        connection.RegisterTableFunction("column_bool", () => new bool[] { true }, (bool v) => new { value = v });
        connection.RegisterTableFunction("column_sbyte", () => new sbyte[] { -5 }, (sbyte v) => new { value = v });
        connection.RegisterTableFunction("column_short", () => new short[] { -300 }, (short v) => new { value = v });
        connection.RegisterTableFunction("column_int", () => new int[] { -70000 }, (int v) => new { value = v });
        connection.RegisterTableFunction("column_long", () => new long[] { -5000000000 }, (long v) => new { value = v });
        connection.RegisterTableFunction("column_byte", () => new byte[] { 200 }, (byte v) => new { value = v });
        connection.RegisterTableFunction("column_ushort", () => new ushort[] { 60000 }, (ushort v) => new { value = v });
        connection.RegisterTableFunction("column_uint", () => new uint[] { 4000000000 }, (uint v) => new { value = v });
        connection.RegisterTableFunction("column_ulong", () => new ulong[] { 18000000000000000000 }, (ulong v) => new { value = v });
        connection.RegisterTableFunction("column_float", () => new float[] { 1.5f }, (float v) => new { value = v });
        connection.RegisterTableFunction("column_double", () => new double[] { 2.25 }, (double v) => new { value = v });
        connection.RegisterTableFunction("column_decimal", () => new decimal[] { 12345.6789m }, (decimal v) => new { value = v });
        connection.RegisterTableFunction("column_int128", () => new Int128[] { -5 }, (Int128 v) => new { value = v });
        connection.RegisterTableFunction("column_uint128", () => new UInt128[] { 5 }, (UInt128 v) => new { value = v });
        connection.RegisterTableFunction("column_biginteger", () => new BigInteger[] { (BigInteger)Int128.MaxValue }, (BigInteger v) => new { value = v });
        connection.RegisterTableFunction("column_guid", () => new Guid[] { new Guid("6ba7b810-9dad-11d1-80b4-00c04fd430c8") }, (Guid v) => new { value = v });
        connection.RegisterTableFunction("column_dateonly", () => new DateOnly[] { new DateOnly(2024, 2, 29) }, (DateOnly v) => new { value = v });
        connection.RegisterTableFunction("column_timeonly", () => new TimeOnly[] { new TimeOnly(13, 45, 30, 500) }, (TimeOnly v) => new { value = v });
        connection.RegisterTableFunction("column_duckdbdateonly", () => new DuckDBDateOnly[] { (DuckDBDateOnly)new DateOnly(2024, 2, 29) }, (DuckDBDateOnly v) => new { value = v });
        connection.RegisterTableFunction("column_duckdbtimeonly", () => new DuckDBTimeOnly[] { (DuckDBTimeOnly)new TimeOnly(13, 45, 30, 500) }, (DuckDBTimeOnly v) => new { value = v });
        connection.RegisterTableFunction("column_datetime", () => new DateTime[] { new DateTime(2024, 2, 29, 13, 45, 30, 500) }, (DateTime v) => new { value = v });
        connection.RegisterTableFunction("column_datetimeoffset", () => new DateTimeOffset[] { new DateTimeOffset(2024, 2, 29, 13, 45, 30, 500, TimeSpan.Zero) }, (DateTimeOffset v) => new { value = v });
        connection.RegisterTableFunction("column_timespan", () => new TimeSpan[] { TimeSpan.FromMinutes(90) }, (TimeSpan v) => new { value = v });

        connection.RegisterTableFunction("nullable_arg_bool", (bool? v) => new[] { v }, (bool? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_sbyte", (sbyte? v) => new[] { v }, (sbyte? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_short", (short? v) => new[] { v }, (short? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_int", (int? v) => new[] { v }, (int? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_long", (long? v) => new[] { v }, (long? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_byte", (byte? v) => new[] { v }, (byte? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_ushort", (ushort? v) => new[] { v }, (ushort? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_uint", (uint? v) => new[] { v }, (uint? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_ulong", (ulong? v) => new[] { v }, (ulong? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_float", (float? v) => new[] { v }, (float? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_double", (double? v) => new[] { v }, (double? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_decimal", (decimal? v) => new[] { v }, (decimal? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_int128", (Int128? v) => new[] { v }, (Int128? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_uint128", (UInt128? v) => new[] { v }, (UInt128? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_biginteger", (BigInteger? v) => new[] { v }, (BigInteger? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_guid", (Guid? v) => new[] { v }, (Guid? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_dateonly", (DateOnly? v) => new[] { v }, (DateOnly? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_timeonly", (TimeOnly? v) => new[] { v }, (TimeOnly? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_duckdbdateonly", (DuckDBDateOnly? v) => new[] { v }, (DuckDBDateOnly? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_duckdbtimeonly", (DuckDBTimeOnly? v) => new[] { v }, (DuckDBTimeOnly? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_datetime", (DateTime? v) => new[] { v }, (DateTime? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_datetimeoffset", (DateTimeOffset? v) => new[] { v }, (DateTimeOffset? v) => new { value = v });
        connection.RegisterTableFunction("nullable_arg_timespan", (TimeSpan? v) => new[] { v }, (TimeSpan? v) => new { value = v });
    }
}
