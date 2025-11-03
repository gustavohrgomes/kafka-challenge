namespace TallerChallenge.WebAPI.Models;

public record UserActivity(string EventName, Guid userId, DateTime OccuredAt);

public record UserActivityEvent(Guid EventId, UserActivity Activity);