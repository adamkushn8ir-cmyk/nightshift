namespace Nightshift.Scheduling;

/// <summary>
/// The usual five-field cron: minute, hour, day of month, month, day of week.
/// Each field takes <c>*</c>, a number, a range (<c>1-5</c>), a list (<c>0,30</c>) or a step (<c>*/15</c>, <c>9-17/2</c>).
/// Days of the week run 0 to 6 from Sunday, and 7 also means Sunday.
/// </summary>
public sealed class CronExpression
{
    private readonly bool[] _minutes;
    private readonly bool[] _hours;
    private readonly bool[] _days;
    private readonly bool[] _months;
    private readonly bool[] _weekdays;
    private readonly bool _anyDay;
    private readonly bool _anyWeekday;

    private CronExpression(string text, bool[] minutes, bool[] hours, bool[] days, bool[] months, bool[] weekdays, bool anyDay, bool anyWeekday)
    {
        Text = text;
        (_minutes, _hours, _days, _months, _weekdays, _anyDay, _anyWeekday) = (minutes, hours, days, months, weekdays, anyDay, anyWeekday);
    }

    public string Text { get; }

    public static CronExpression Parse(string text)
    {
        var fields = text.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (fields.Length != 5) throw new FormatException($"'{text}' should have five parts: minute, hour, day of month, month, day of week.");

        var weekdays = Field(fields[4], 0, 7, "day of week");
        weekdays[0] |= weekdays[7];
        return new CronExpression(
            string.Join(' ', fields),
            Field(fields[0], 0, 59, "minute"), Field(fields[1], 0, 23, "hour"), Field(fields[2], 1, 31, "day of month"), Field(fields[3], 1, 12, "month"),
            weekdays, anyDay: fields[2] == "*", anyWeekday: fields[4] == "*");
    }

    public static bool TryParse(string text, out CronExpression? expression, out string? error)
    {
        try
        {
            expression = Parse(text);
            error = null;
            return true;
        }
        catch (FormatException exception)
        {
            expression = null;
            error = exception.Message;
            return false;
        }
    }

    private static bool[] Field(string field, int low, int high, string name)
    {
        var allowed = new bool[high + 1];
        foreach (var part in field.Split(','))
        {
            var pieces = part.Split('/');
            if (pieces.Length > 2 || part.Length == 0) throw Bad();
            var step = 1;
            if (pieces.Length == 2 && (!int.TryParse(pieces[1], out step) || step < 1)) throw Bad();

            int from, to;
            if (pieces[0] == "*")
            {
                (from, to) = (low, name == "day of week" ? 6 : high);
            }
            else
            {
                var range = pieces[0].Split('-');
                if (range.Length > 2 || !int.TryParse(range[0], out from)) throw Bad();
                // "5/15" means "from 5, every 15": a step with a single start runs to the end.
                to = range.Length == 2 ? int.TryParse(range[1], out var end) ? end : throw Bad() : pieces.Length == 2 ? high : from;
            }
            if (from < low || to > high || from > to) throw new FormatException($"The {name} part '{field}' should stay between {low} and {high}.");
            for (var value = from; value <= to; value += step) allowed[value] = true;
        }
        return allowed;

        FormatException Bad() => new($"The {name} part '{field}' is not valid.");
    }

    /// <summary>
    /// The first moment after <paramref name="after"/> that matches, reading the clock in
    /// <paramref name="zone"/>. Null if there is none in the next five years (30 February, say).
    /// </summary>
    public DateTimeOffset? Next(DateTimeOffset after, TimeZoneInfo zone)
    {
        var local = TimeZoneInfo.ConvertTime(after, zone).DateTime;
        var candidate = new DateTime(local.Year, local.Month, local.Day, local.Hour, local.Minute, 0, DateTimeKind.Unspecified).AddMinutes(1);
        var limit = candidate.AddYears(5);

        while (candidate < limit)
        {
            // Skip whole months, days and hours that cannot match, rather than testing every minute of them.
            if (!_months[candidate.Month])
            {
                candidate = new DateTime(candidate.Year, candidate.Month, 1).AddMonths(1);
                continue;
            }
            if (!DayMatches(candidate))
            {
                candidate = candidate.Date.AddDays(1);
                continue;
            }
            if (!_hours[candidate.Hour])
            {
                candidate = candidate.Date.AddHours(candidate.Hour + 1);
                continue;
            }
            if (!_minutes[candidate.Minute])
            {
                candidate = candidate.AddMinutes(1);
                continue;
            }

            // When clocks go forward an hour, the times in the gap never happen: skip them.
            if (zone.IsInvalidTime(candidate))
            {
                candidate = candidate.AddMinutes(1);
                continue;
            }
            // When clocks go back, an hour happens twice. The first time round is the one that counts.
            var offset = zone.IsAmbiguousTime(candidate) ? zone.GetAmbiguousTimeOffsets(candidate).Max() : zone.GetUtcOffset(candidate);
            var moment = new DateTimeOffset(candidate, offset);
            if (moment > after) return moment.ToUniversalTime();
            candidate = candidate.AddMinutes(1);
        }
        return null;
    }

    /// <summary>As in standard cron: when both the day of the month and the day of the week are restricted, either one matching is enough.</summary>
    private bool DayMatches(DateTime date)
    {
        var day = _days[date.Day];
        var weekday = _weekdays[(int)date.DayOfWeek];
        if (_anyDay) return weekday;
        if (_anyWeekday) return day;
        return day || weekday;
    }
}
