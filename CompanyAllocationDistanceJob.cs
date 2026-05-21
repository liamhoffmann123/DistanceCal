using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Dapper;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;

namespace ActualDistance.Job;

public class CompanyAllocationDistanceJob
{
    private readonly IConfiguration _config;

    public CompanyAllocationDistanceJob(IConfiguration config)
    {
        _config = config;
    }

    public async Task<(int devices, int computed, int updated, int noPoints, int failed, int costingUpdated)>
        RunAsync(Guid companyId, DateTime routeDate, bool doInsert)
    {
        var tenantCs = _config.GetConnectionString("TenantDbContext");
        var costingCs = _config.GetConnectionString("DriverCostingDbContext");
        var apiKey = _config["Here:ApiKey"];

        if (string.IsNullOrWhiteSpace(apiKey))
            throw new Exception("HERE API key missing");

        using var tenantConn = new SqlConnection(tenantCs);
        using var costingConn = new SqlConnection(costingCs);

        await tenantConn.OpenAsync();
        await costingConn.OpenAsync();

        var deviceIds = await FetchCompanyDevicesFromAllocationAsync(tenantConn, companyId, routeDate);
        if (deviceIds.Count == 0)
            return (0, 0, 0, 0, 0, 0);

        int updated = 0;
        int computed = 0;
        int noPoints = 0;
        int failed = 0;
        int costingUpdated = 0;

        foreach (var deviceId in deviceIds)
        {
            try
            {
                var result = await ComputeForSingleDeviceAsync(tenantConn, apiKey, deviceId, routeDate);

                if (result is null)
                {
                    noPoints++;
                    continue;
                }

                computed++;

                if (!doInsert)
                    continue;

                var isOutlier = result.DistanceKm > 1000 ? 1 : 0;

                var rows = await UpdateTenantDeviceDistanceAsync(
                    tenantConn, deviceId, routeDate.Date, result.DistanceKm, isOutlier);

                if (rows > 0)
                    updated++;
            }
            catch
            {
                failed++;
            }
        }

        if (doInsert)
        {
            var rowsToCopy = await FetchTenantDeviceDistanceRowsAsync(tenantConn, companyId, routeDate.Date);
            costingUpdated = await InsertIntoDriverCostingAsync(costingConn, rowsToCopy);
        }

        return (deviceIds.Count, computed, updated, noPoints, failed, costingUpdated);
    }

    private async Task<List<Guid>> FetchCompanyDevicesFromAllocationAsync(
        SqlConnection conn, Guid companyId, DateTime routeDate)
    {
        var start = routeDate.Date;
        var end = start.AddDays(1);

        const string sql = @"
            SELECT DISTINCT aeo.DeviceId
            FROM   [Mobitech.CourierIT].[Analytics].[AllocationEngineOutput] aeo WITH (NOLOCK)
            INNER JOIN [Mobitech.Platform].[Platform].[Device] d            WITH (NOLOCK)
                ON aeo.DeviceId = d.DeviceId
            WHERE  d.CompanyId          = @CompanyId
              AND  aeo.CustomerDateTime >= @Start
              AND  aeo.CustomerDateTime <  @End;";

        var rows = await conn.QueryAsync<Guid>(
            new CommandDefinition(sql, new { CompanyId = companyId, Start = start, End = end },
                commandTimeout: 0));

        return rows.ToList();
    }

    private async Task<List<(double lat, double lon)>> FetchAllocationPointsForDeviceAsync(
        SqlConnection conn, Guid deviceId, DateTime routeDate)
    {
        var start = routeDate.Date;
        var end = start.AddDays(1);

        const string sql = @"
            SELECT Latitude  = LATITUDE,
                   Longitude
            FROM   [Mobitech.CourierIT].[Analytics].[AllocationEngineOutput] WITH (NOLOCK)
            WHERE  DEVICEID          = @DeviceId
              AND  CustomerDateTime >= @Start
              AND  CustomerDateTime <  @End
              AND  LATITUDE  BETWEEN -90  AND  90
              AND  Longitude BETWEEN -180 AND 180
            ORDER BY CustomerDateTime;";

        var rows = await conn.QueryAsync<(double lat, double lon)>(
            new CommandDefinition(sql, new { DeviceId = deviceId, Start = start, End = end },
                commandTimeout: 0));

        return rows.ToList();
    }

    private async Task<int> UpdateTenantDeviceDistanceAsync(
        SqlConnection conn, Guid deviceId, DateTime routeDate, double actualDistanceKm, int isHereOutlier)
    {
        const string sql = @"
            UPDATE d
            SET    d.ActualDistance = @ActualDistance,
                   d.IsHereOutlier  = @IsHereOutlier,
                   d.DateModified   = GETUTCDATE()
            FROM   [Mobitech.CourierIT].[dbo].[DeviceDistance] d WITH (NOLOCK)
            WHERE  d.DeviceId                  = @DeviceId
              AND  CAST(d.DistanceDate AS date) = @RouteDate
              AND  d.IsDeleted                  = 0;";

        return await conn.ExecuteAsync(
            new CommandDefinition(sql,
                new
                {
                    DeviceId = deviceId,
                    RouteDate = routeDate.Date,
                    ActualDistance = actualDistanceKm,
                    IsHereOutlier = isHereOutlier
                },
                commandTimeout: 0));
    }

    private async Task<List<DeviceDistanceRow>> FetchTenantDeviceDistanceRowsAsync(
        SqlConnection tenantConn, Guid companyId, DateTime routeDate)
    {
        const string sql = @"
            SELECT DevicedistanceId,
                   DeviceId,
                   DistanceDate,
                   OdoStart,
                   OdoEnd,
                   OdoDistance,
                   CalculatedDistance,
                   ActualDistance,
                   IsHereOutlier,
                   DateCreated,
                   DateModified,
                   IsDeleted,
                   IsSent,
                   CompanyId
            FROM   [Mobitech.CourierIT].[dbo].[DeviceDistance] WITH (NOLOCK)
            WHERE  CompanyId     =  @CompanyId
              AND  DistanceDate  >= @RouteDate
              AND  DistanceDate  <  DATEADD(DAY, 1, @RouteDate)
              AND  IsDeleted     =  0;";

        var rows = await tenantConn.QueryAsync<DeviceDistanceRow>(
            new CommandDefinition(sql, new { CompanyId = companyId, RouteDate = routeDate.Date },
                commandTimeout: 0));

        return rows.ToList();
    }

    private async Task<int> InsertIntoDriverCostingAsync(
        SqlConnection costingConn, List<DeviceDistanceRow> rows)
    {
        if (rows.Count == 0)
            return 0;

        const string sql = @"
    IF EXISTS (SELECT 1 FROM [dbo].[DeviceDistance] WITH (NOLOCK) WHERE DevicedistanceId = @DevicedistanceId)
        UPDATE [dbo].[DeviceDistance]
        SET    ActualDistance = @ActualDistance,
               IsHereOutlier  = @IsHereOutlier,
               DateModified   = @DateModified
        WHERE  DevicedistanceId = @DevicedistanceId;
    ELSE
        INSERT INTO [dbo].[DeviceDistance] (
            DevicedistanceId, DeviceId,      DistanceDate,
            OdoStart,         OdoEnd,         OdoDistance,
            CalculatedDistance, ActualDistance, IsHereOutlier,
            DateCreated,      DateModified,   IsDeleted,
            IsSent,           IsApproved,     ApprovedBy,   ApproveDate
        ) VALUES (
            @DevicedistanceId, @DeviceId,      @DistanceDate,
            @OdoStart,         @OdoEnd,         @OdoDistance,
            @CalculatedDistance, @ActualDistance, @IsHereOutlier,
            @DateCreated,      @DateModified,   @IsDeleted,
            @IsSent,           CAST(0 AS bit),  NULL,         NULL
        );";

        var inserted = 0;

        foreach (var row in rows)
        {
            inserted += await costingConn.ExecuteAsync(
                new CommandDefinition(sql,
                    new
                    {
                        row.DevicedistanceId,
                        row.DeviceId,
                        row.DistanceDate,
                        row.OdoStart,
                        row.OdoEnd,
                        row.OdoDistance,
                        row.CalculatedDistance,
                        row.ActualDistance,
                        row.IsHereOutlier,
                        row.DateCreated,
                        row.DateModified,
                        row.IsDeleted,
                        row.IsSent,
                    },
                    commandTimeout: 0));
        }

        return inserted;
    }

    private async Task<ActualRouteResult?> ComputeForSingleDeviceAsync(
        SqlConnection conn, string apiKey, Guid deviceId, DateTime routeDate)
    {
        var rawPoints = await FetchAllocationPointsForDeviceAsync(conn, deviceId, routeDate);

        var coordStrings = rawPoints
            .Select(p => string.Create(CultureInfo.InvariantCulture,
                $"{p.lat:0.######},{p.lon:0.######}"))
            .ToList();

        if (coordStrings.Count < 2)
            return null;

        var parsed = ParsePoints(coordStrings);

        var simplified = Rdp(parsed, epsilonMeters: 150);
        var working = simplified.Count > 100 ? parsed : simplified;

        int totalLen = 0;
        int totalDur = 0;
        string poly = "";

        if (working.Count > 100)
        {
            foreach (var chunk in ChunkWithOverlap(working, maxSize: 100))
            {
                var (len, dur, chunkPoly) = await CallHereGetAsync(apiKey, chunk);
                totalLen += len;
                totalDur += dur;
                if (poly.Length == 0)
                    poly = chunkPoly;
            }
        }
        else
        {
            (totalLen, totalDur, poly) = await CallHereGetAsync(apiKey, working);
        }

        return new ActualRouteResult(totalLen, totalDur, poly);
    }

    private static async Task<(int len, int dur, string poly)> CallHereGetAsync(
        string apiKey, List<(double lat, double lng)> pts)
    {
        var origin = pts.First();
        var destination = pts.Last();
        var waypoints = pts.Skip(1).Take(pts.Count - 2);

        var sb = new StringBuilder();
        sb.Append("https://router.hereapi.com/v8/routes")
          .Append("?transportMode=car")
          .Append("&return=polyline,summary")
          .Append("&origin=")
          .Append(origin.lat.ToString(CultureInfo.InvariantCulture))
          .Append(',')
          .Append(origin.lng.ToString(CultureInfo.InvariantCulture))
          .Append("&destination=")
          .Append(destination.lat.ToString(CultureInfo.InvariantCulture))
          .Append(',')
          .Append(destination.lng.ToString(CultureInfo.InvariantCulture));

        foreach (var v in waypoints)
        {
            sb.Append("&via=")
              .Append(v.lat.ToString(CultureInfo.InvariantCulture))
              .Append(',')
              .Append(v.lng.ToString(CultureInfo.InvariantCulture));
        }

        sb.Append("&apikey=").Append(apiKey);

        using var http = new System.Net.Http.HttpClient { Timeout = System.Threading.Timeout.InfiniteTimeSpan };
        var response = await http.GetAsync(sb.ToString());
        var payload = await response.Content.ReadAsStringAsync();

        if (!response.IsSuccessStatusCode)
            throw new Exception($"HERE {(int)response.StatusCode} {response.ReasonPhrase}: {payload}");

        using var doc = JsonDocument.Parse(payload);
        var routes = doc.RootElement.GetProperty("routes");

        if (routes.GetArrayLength() == 0)
            throw new Exception("No route returned");

        var sections = routes[0].GetProperty("sections");
        int totalLen = 0;
        int totalDur = 0;
        string poly = "";

        for (int i = 0; i < sections.GetArrayLength(); i++)
        {
            var summary = sections[i].GetProperty("summary");
            totalLen += summary.GetProperty("length").GetInt32();
            totalDur += summary.GetProperty("duration").GetInt32();

            if (poly.Length == 0)
                poly = sections[i].GetProperty("polyline").GetString() ?? "";
        }

        return (totalLen, totalDur, poly);
    }

    private static List<(double lat, double lng)> ParsePoints(List<string> pts)
    {
        var result = new List<(double, double)>(pts.Count);

        foreach (var s in pts)
        {
            var parts = s.Split(',');
            result.Add((
                double.Parse(parts[0], CultureInfo.InvariantCulture),
                double.Parse(parts[1], CultureInfo.InvariantCulture)));
        }

        return result;
    }

    private static double Haversine((double lat, double lng) a, (double lat, double lng) b)
    {
        const double R = 6_371_000;

        double dLat = (b.lat - a.lat) * Math.PI / 180.0;
        double dLng = (b.lng - a.lng) * Math.PI / 180.0;
        double la = a.lat * Math.PI / 180.0;
        double lb = b.lat * Math.PI / 180.0;

        double h = Math.Sin(dLat / 2) * Math.Sin(dLat / 2)
                 + Math.Cos(la) * Math.Cos(lb)
                 * Math.Sin(dLng / 2) * Math.Sin(dLng / 2);

        return 2 * R * Math.Asin(Math.Min(1, Math.Sqrt(h)));
    }

    private static double Perp(
        (double lat, double lng) p,
        (double lat, double lng) a,
        (double lat, double lng) b)
    {
        if (a.Equals(b))
            return Haversine(p, a);

        double t = ((p.lat - a.lat) * (b.lat - a.lat) + (p.lng - a.lng) * (b.lng - a.lng))
                 / (Math.Pow(b.lat - a.lat, 2) + Math.Pow(b.lng - a.lng, 2));

        t = Math.Clamp(t, 0, 1);

        var projection = (a.lat + t * (b.lat - a.lat), a.lng + t * (b.lng - a.lng));
        return Haversine(p, projection);
    }

    private static List<(double lat, double lng)> Rdp(
        List<(double lat, double lng)> pts, double epsilonMeters)
    {
        if (pts.Count < 3)
            return pts;

        int maxIndex = -1;
        double maxDist = 0;

        for (int i = 1; i < pts.Count - 1; i++)
        {
            double d = Perp(pts[i], pts[0], pts[^1]);
            if (d > maxDist)
            {
                maxIndex = i;
                maxDist = d;
            }
        }

        if (maxDist > epsilonMeters)
        {
            var left = Rdp(pts.GetRange(0, maxIndex + 1), epsilonMeters);
            var right = Rdp(pts.GetRange(maxIndex, pts.Count - maxIndex), epsilonMeters);

            left.RemoveAt(left.Count - 1);
            left.AddRange(right);
            return left;
        }

        return new List<(double, double)> { pts[0], pts[^1] };
    }

    private static IEnumerable<List<(double lat, double lng)>> ChunkWithOverlap(
        List<(double lat, double lng)> pts, int maxSize)
    {
        if (pts.Count <= maxSize)
        {
            yield return pts;
            yield break;
        }

        int step = maxSize - 1;
        int i = 0;

        while (i < pts.Count - 1)
        {
            int take = Math.Min(maxSize, pts.Count - i);
            var seg = pts.GetRange(i, take);

            if (i > 0)
                seg.Insert(0, pts[i]);

            yield return seg;

            if (i + take >= pts.Count)
                break;

            i += step;
        }
    }

    public async Task<List<Guid>> FetchAllActiveCompanyIdsAsync(SqlConnection conn)
    {
        var sql = @"
        SELECT CompanyId
        FROM [Mobitech.Platform].[Platform].[Company] WITH (NOLOCK)
        WHERE IsDeleted = 0
          ";
        var rows = await conn.QueryAsync<Guid>(new CommandDefinition(sql, commandTimeout: 0));
        return rows.ToList();
    }

    public record ActualRouteResult(int DistanceMeters, int DurationSeconds, string Polyline)
    {
        public double DistanceKm => Math.Round(DistanceMeters / 1000.0, 2);
    }
}

public sealed record DeviceDistanceRow(
    Guid DevicedistanceId,
    Guid DeviceId,
    DateTime DistanceDate,
    double? OdoStart,
    double? OdoEnd,
    double? OdoDistance,
    double? CalculatedDistance,
    double? ActualDistance,
    bool IsHereOutlier,
    DateTime DateCreated,
    DateTime? DateModified,
    bool IsDeleted,
    bool IsSent,
    Guid CompanyId);