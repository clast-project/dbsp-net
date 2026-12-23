// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Server;

// `verify <checkpoint-dir> [--quick]`: check a checkpoint offline and exit (docs/persistence.md).
if (args is ["verify", ..])
{
    return await VerifyCommand.RunAsync(args[1..], Console.Out);
}

// `migrate <program.json> <old-dir> <new-dir> [--check]`: move the previous release's checkpoint to this one.
if (args is ["migrate", ..])
{
    return await MigrateCommand.RunAsync(args[1..], Console.Out);
}

// Fail at startup, naming every problem, on an unknown DBSPNET_* name, a bad value or a combination
// that cannot work (docs/settings.md) — not at the first deploy.
DbspNet.Core.Configuration.DbspNetSettings.Validate();

// docs/design-memory-limits.md, D2: warn (not fail) when an explicit heap limit is above 85% of the container's
// memory limit, where the kernel kills before a managed out-of-memory can be reported. /stats repeats it.
// A warning only: a stderr that is closed or full must not stop the server starting.
if (DbspNet.Core.Configuration.CgroupMemory.StartupWarning is { } memoryWarning)
{
    try
    {
        Console.Error.WriteLine("dbspnet: " + memoryWarning);
    }
    catch (Exception e) when (e is IOException or ObjectDisposedException or UnauthorizedAccessException or NotSupportedException)
    {
    }
}

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<DbspNetEngine>();

var app = builder.Build();

// Surface the failure in the response body (not just a bare 500). The framework still
// logs the exception, but returning the message + stack means a caller (dbt-server /
// benchmark harness) and its captured logs carry the reason — an opaque 500 from /deploy
// otherwise costs a full debugging round-trip in a torn-down container.
app.UseExceptionHandler(errApp => errApp.Run(async ctx =>
{
    var ex = ctx.Features.Get<Microsoft.AspNetCore.Diagnostics.IExceptionHandlerFeature>()?.Error;

    // A poisoned engine (a failed step, docs/design-robustness.md Phase 3) is a state, not a server
    // error: 409 until POST /recover.
    ctx.Response.StatusCode = ex is DbspNet.Core.Circuit.DbspPoisonedException
        ? StatusCodes.Status409Conflict
        : StatusCodes.Status500InternalServerError;
    await ctx.Response.WriteAsJsonAsync(new { error = ex?.Message, detail = ex?.ToString() });
}));

// Health — the compose healthcheck / dbt-server depends_on polls this.
app.MapGet("/healthz", () => Results.Ok(new { status = "ok" }));

// Dry-run compile check (no connectors) — validate the model DAG compiles as one circuit.
app.MapPost("/compile", (CompileSpec spec) => Results.Ok(DbspNetEngine.Compile(spec)));

// Deploy a program (SQL DAG + Delta input/output bindings). Compiles + wires connectors.
app.MapPost("/deploy", async (ProgramSpec spec, DbspNetEngine engine, CancellationToken ct) =>
    Results.Ok(await engine.DeployAsync(spec, ct)));

// Start ingesting the current batch (timer start).
app.MapPost("/resume", (DbspNetEngine engine) => Results.Ok(engine.Resume()));

// Block until the batch has drained and its outputs are written (timer stop).
app.MapPost("/wait", async (DbspNetEngine engine, CancellationToken ct) =>
    Results.Ok(await engine.WaitAsync(ct)));

// After a failed batch: compile the program again and restore it from the last checkpoint (journal
// replayed), so the next /resume runs. Until then /resume answers 409.
app.MapPost("/recover", async (DbspNetEngine engine, CancellationToken ct) =>
    Results.Ok(await engine.RecoverAsync(ct)));

// Take a checkpoint now, between batches: before stopping this server to migrate its state to the next release.
app.MapPost("/checkpoint", async (DbspNetEngine engine, CancellationToken ct) =>
    Results.Ok(await engine.CheckpointAsync(ct)));

// Pause is a no-op: a DbspNet batch drains to completion, so there is nothing to stop.
app.MapPost("/pause", () => Results.Ok(new { status = "ok" }));

// Point-in-time stats (for polling / debugging).
app.MapGet("/stats", (DbspNetEngine engine) => Results.Ok(engine.GetStats()));

app.Run();
return 0;
