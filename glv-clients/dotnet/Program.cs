using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Gremlin.Net.Driver;
using Gremlin.Net.Driver.Remote;
using Gremlin.Net.Process.Traversal;
using static Gremlin.Net.Process.Traversal.AnonymousTraversalSource;

string paramsPath = args.Length > 0 ? args[0] : "target/glv_params.json";
using var doc = JsonDocument.Parse(File.ReadAllText(paramsPath));
var root = doc.RootElement;

int port = root.GetProperty("port").GetInt32();
long refStart = root.GetProperty("refStart").GetInt64();
long refEnd = root.GetProperty("refEnd").GetInt64();
long winStart = root.GetProperty("winStart").GetInt64();
long winEnd = root.GetProperty("winEnd").GetInt64();
string hubCode = root.GetProperty("hubCode").GetString()!;
long t0 = root.GetProperty("t0").GetInt64();
int warmup = root.GetProperty("warmup").GetInt32();
int iters = root.GetProperty("iters").GetInt32();
var exp = root.GetProperty("expected");

var server = new GremlinServer("127.0.0.1", port);
using var client = new GremlinClient(server);
var g = Traversal().WithRemote(new DriverRemoteConnection(client, "g"));
var gIdx = Traversal().WithRemote(new DriverRemoteConnection(client, "gIdx"));

var refLt = Lifetime.From(refStart, refEnd);

var queries = new (string Name, long Expected, Func<long> Fn)[]
{
    ("Q1_Before", exp.GetProperty("Q1").GetInt64(),
        () => g.E().HasLabel("flight").TemporalBefore(refLt).With("ANY").Count().Next()),
    ("Q2_IdxOverlaps", exp.GetProperty("Q2").GetInt64(),
        () => gIdx.E().HasLabel("flight").TemporalOverlaps(refLt).With("ANY").Count().Next()),
    ("Q3_LigozatBetween", exp.GetProperty("Q3").GetInt64(),
        () => g.E().HasLabel("flight").Has("temporalIntervals",
            TemporalP.Between(Temporal.Precedes, Temporal.Overlaps, refLt).Any()).Count().Next()),
    ("Q4_Window", exp.GetProperty("Q4").GetInt64(),
        () => g.V().Window(winStart, winEnd).Out("flight").Count().Next()),
    ("Q5_SeqPath", exp.GetProperty("Q5").GetInt64(),
        () => g.V().Has("Airport", "code", hubCode).Repeat(__.SequentialPath("flight")).Times(2).Limit<object>(1000).Path().Count().Next()),
    ("Q6_tBFS", exp.GetProperty("Q6").GetInt64(),
        () => {
            var map = g.V().Has("Airport", "code", hubCode).Tbfs(TemporalPathTarget.EarliestArrival, t0).Next();
            return map!.Count;
        })
};

var sw = new Stopwatch();
foreach (var (name, expVal, fn) in queries)
{
    long actual = fn();
    if (actual != expVal)
        throw new InvalidOperationException($"DotNet-GLV parity mismatch on {name}: got {actual}, expected {expVal}");

    for (int w = 0; w < warmup; w++)
        _ = fn();

    var samples = new double[iters];
    for (int i = 0; i < iters; i++)
    {
        sw.Restart();
        _ = fn();
        sw.Stop();
        samples[i] = sw.Elapsed.TotalMilliseconds;
    }
    Array.Sort(samples);
    double med = samples[iters / 2];
    double relIqr = (samples[(3 * iters) / 4] - samples[iters / 4]) / Math.Max(med, 1e-6) * 100.0;
    Console.WriteLine(string.Format(CultureInfo.InvariantCulture,
        "GLV|DotNet-GLV|{0}|count={1}|median={2:F2} ms|relIQR={3:F1}%", name, actual, med, relIqr));
}
