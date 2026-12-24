using System.Globalization;
using Nightshift.Scheduling;

namespace Nightshift.Tests;

public sealed class CronTests
{
    private static DateTimeOffset Utc(string text) => DateTimeOffset.Parse(text, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal);

    [Theory]
    // every quarter hour
    [InlineData("*/15 * * * *", "2026-12-24T10:07:30Z", "UTC", "2026-12-24T10:15:00Z")]
    [InlineData("*/15 * * * *", "2026-12-24T10:45:00Z", "UTC", "2026-12-24T11:00:00Z")]
    // nine o'clock on weekdays: Thursday to Friday, then over the weekend to Monday
    [InlineData("0 9 * * 1-5", "2026-12-24T09:00:00Z", "UTC", "2026-12-25T09:00:00Z")]
    [InlineData("0 9 * * 1-5", "2026-12-25T09:00:00Z", "UTC", "2026-12-28T09:00:00Z")]
    // the first of the month, across a year end
    [InlineData("30 6 1 * *", "2026-12-24T00:00:00Z", "UTC", "2027-01-01T06:30:00Z")]
    // lists, ranges with steps, and a step from a single start
    [InlineData("0 8,20 * * *", "2026-12-24T08:00:00Z", "UTC", "2026-12-24T20:00:00Z")]
    [InlineData("0 9-17/4 * * *", "2026-12-24T09:30:00Z", "UTC", "2026-12-24T13:00:00Z")]
    [InlineData("5/20 * * * *", "2026-12-24T10:26:00Z", "UTC", "2026-12-24T10:45:00Z")]
    // Sunday can be written 0 or 7
    [InlineData("0 12 * * 7", "2026-12-24T00:00:00Z", "UTC", "2026-12-27T12:00:00Z")]
    [InlineData("0 12 * * 0", "2026-12-24T00:00:00Z", "UTC", "2026-12-27T12:00:00Z")]
    // a day of the month and a day of the week together mean either: the 13th, or any Friday
    [InlineData("0 0 13 * 5", "2026-12-24T12:00:00Z", "UTC", "2026-12-25T00:00:00Z")]
    [InlineData("0 0 13 * 5", "2027-01-08T12:00:00Z", "UTC", "2027-01-13T00:00:00Z")]
    // 29 February waits for a leap year
    [InlineData("0 0 29 2 *", "2026-12-24T00:00:00Z", "UTC", "2028-02-29T00:00:00Z")]
    // nine in the morning in London is 09:00 UTC in winter and 08:00 UTC in summer
    [InlineData("0 9 * * *", "2026-01-15T12:00:00Z", "Europe/London", "2026-01-16T09:00:00Z")]
    [InlineData("0 9 * * *", "2026-07-15T12:00:00Z", "Europe/London", "2026-07-16T08:00:00Z")]
    // clocks go forward on 29 March 2026: 01:30 does not happen that day, so the next one is the day after
    [InlineData("30 1 * * *", "2026-03-28T12:00:00Z", "Europe/London", "2026-03-30T00:30:00Z")]
    // clocks go back on 25 October 2026: 01:30 happens twice, and only the first counts
    [InlineData("30 1 * * *", "2026-10-24T12:00:00Z", "Europe/London", "2026-10-25T00:30:00Z")]
    [InlineData("30 1 * * *", "2026-10-25T00:30:00Z", "Europe/London", "2026-10-26T01:30:00Z")]
    public void TheNextTime_IsWorkedOutCorrectly(string cron, string after, string zone, string expected)
    {
        var next = CronExpression.Parse(cron).Next(Utc(after), TimeZoneInfo.FindSystemTimeZoneById(zone));

        Assert.Equal(Utc(expected), next);
    }

    [Fact]
    public void ADateThatNeverComes_HasNoNextTime()
    {
        Assert.Null(CronExpression.Parse("0 0 30 2 *").Next(Utc("2026-12-24T00:00:00Z"), TimeZoneInfo.Utc));
    }

    [Theory]
    [InlineData("* * * *", "should have five parts")]
    [InlineData("60 * * * *", "minute part '60' should stay between 0 and 59")]
    [InlineData("* 24 * * *", "hour part '24' should stay between 0 and 23")]
    [InlineData("* * 0 * *", "day of month part '0' should stay between 1 and 31")]
    [InlineData("* * * 13 *", "month part '13' should stay between 1 and 12")]
    [InlineData("*/0 * * * *", "minute part '*/0' is not valid")]
    [InlineData("a * * * *", "minute part 'a' is not valid")]
    [InlineData("5-1 * * * *", "minute part '5-1' should stay between")]
    [InlineData("1,,2 * * * *", "minute part '1,,2' is not valid")]
    public void ABadExpression_IsRefusedWithWhatIsWrong(string cron, string expected)
    {
        Assert.False(CronExpression.TryParse(cron, out _, out var error));
        Assert.Contains(expected, error);
    }
}
