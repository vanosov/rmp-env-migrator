namespace RmpMigrator;

internal record PortalApplication(int Id, byte Type, string? Title)
{
    public static T? Match<T>(T source, IReadOnlyList<T> sources, IReadOnlyList<T> targets)
        where T : PortalApplication
    {
        T[] sameType = targets.Where(target => target.Type == source.Type).ToArray();
        if (sameType.Length == 1 && sources.Count(application => application.Type == source.Type) == 1)
        {
            return sameType[0];
        }

        // IDs and hostnames can differ between environments. Within a repeated type, match a unique title.
        T[] sameTitle = sameType.Where(target =>
            StringComparer.OrdinalIgnoreCase.Equals(target.Title, source.Title)).ToArray();
        return sameTitle.Length == 1 && !string.IsNullOrWhiteSpace(source.Title)
            && sources.Count(application => application.Type == source.Type
                && StringComparer.OrdinalIgnoreCase.Equals(application.Title, source.Title)) == 1
            ? sameTitle[0]
            : null;
    }
}
