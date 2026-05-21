using System;
using System.IO;
using ActualDistance.Job;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

var logFile = Path.Combine(AppContext.BaseDirectory, "run.log");
using var logWriter = new StreamWriter(logFile, append: false);

void Log(string msg)
{
    Console.WriteLine(msg);
    Console.Out.Flush();
    logWriter.WriteLine($"{DateTime.Now:HH:mm:ss} {msg}");
    logWriter.Flush();
}

try
{
    Log("=== ActualDistance Job Starting ===");

    var config = new ConfigurationBuilder()
        .SetBasePath(AppContext.BaseDirectory)
        .AddJsonFile("appsettings.json", optional: false)
        .AddEnvironmentVariables()
        .Build();

    Log("Config loaded.");

    var tz = GetSaTimeZone();
    var nowSa = TimeZoneInfo.ConvertTime(DateTimeOffset.UtcNow, tz).DateTime;
    var routeDate = nowSa.Date.AddDays(-5);

    Log($"RouteDate (SA): {routeDate:yyyy-MM-dd}");
    Log($"Window: {routeDate:yyyy-MM-dd} 00:00 -> {routeDate.AddDays(1):yyyy-MM-dd} 00:00");
    Log("");

    var services = new ServiceCollection()
        .AddSingleton<IConfiguration>(config)
        .AddTransient<CompanyAllocationDistanceJob>()
        .BuildServiceProvider();

    var job = services.GetRequiredService<CompanyAllocationDistanceJob>();

    Log("Connecting to database...");

    using var platformConn = new SqlConnection(config.GetConnectionString("TenantDbContext"));
    await platformConn.OpenAsync();

    Log("Connected. Fetching companies...");

    var companyIds = await job.FetchAllActiveCompanyIdsAsync(platformConn);

    if (companyIds.Count == 0)
    {
        Log("ERROR: No active companies found");
        Environment.ExitCode = 1;
        return;
    }

    Log($"Found {companyIds.Count} active companies.");

    int totalDevices = 0;
    int totalComputed = 0;
    int totalUpdated = 0;
    int totalNoPoints = 0;
    int totalFailed = 0;
    int totalCostingUpserts = 0;
    int companiesFailed = 0;

    foreach (var companyId in companyIds)
    {
        try
        {
            var stats = await job.RunAsync(companyId, routeDate, true);

            totalDevices += stats.devices;
            totalComputed += stats.computed;
            totalUpdated += stats.updated;
            totalNoPoints += stats.noPoints;
            totalFailed += stats.failed;
            totalCostingUpserts += stats.costingUpdated;

            Log($"{companyId} Devices={stats.devices} Computed={stats.computed} Updated={stats.updated} NoPoints={stats.noPoints} Failed={stats.failed} CostingUpserts={stats.costingUpdated}");
        }
        catch (Exception ex)
        {
            companiesFailed++;
            totalFailed++;
            Log($"{companyId} ERROR {ex.Message}");
        }
    }

    Log("");
    Log("DONE");
    Log($"Total Devices={totalDevices} Computed={totalComputed} Updated={totalUpdated} NoPoints={totalNoPoints} Failed={totalFailed} CostingUpserts={totalCostingUpserts}");

    var ok = companiesFailed == 0 && totalFailed == 0 && totalComputed > 0;
    Log("");
    Log(ok ? "RESULT: SUCCESS" : "RESULT: FAILED");
    Environment.ExitCode = ok ? 0 : 1;
}
catch (Exception ex)
{
    Log($"FATAL ERROR: {ex}");
    Environment.ExitCode = 1;
}

static TimeZoneInfo GetSaTimeZone()
{
    try { return TimeZoneInfo.FindSystemTimeZoneById("South Africa Standard Time"); }
    catch { return TimeZoneInfo.FindSystemTimeZoneById("Africa/Johannesburg"); }
}