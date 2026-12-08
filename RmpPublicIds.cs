using HashidsNet;

namespace RmpMigrator;

internal static class RmpPublicIds
{
    // Match RMP's IdCryptographerSettings and index document IDs.
    public static Hashids Media(int customerId) => new($"{customerId}-media", minHashLength: 6);

    public static Hashids Default(int customerId) => new($"{customerId}-default", minHashLength: 6);

    public static Hashids Application() => new("Z0aGbk", minHashLength: 6);
}
