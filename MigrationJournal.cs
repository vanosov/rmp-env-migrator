using System.Text.Json;

namespace RmpMigrator;

internal sealed class MigrationJournal : IDisposable
{
    private readonly FileStream _lock;
    private readonly string _path;
    private readonly string _fingerprint;
    private readonly HashSet<string> _completed = new(StringComparer.Ordinal);

    private MigrationJournal(FileStream fileLock, string path, string fingerprint)
    {
        _lock = fileLock;
        _path = path;
        _fingerprint = fingerprint;
    }

    public static MigrationJournal Open(string directory, string fingerprint)
    {
        string path = Path.Combine(directory, "migration-journal.json");
        FileStream fileLock;
        try
        {
            // A second application instance could otherwise run a step before its checkpoint is saved.
            fileLock = new FileStream(path + ".lock", FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None,
                bufferSize: 1, FileOptions.DeleteOnClose);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            throw new PlanException("Cannot lock migration-journal.json. Close other migrator windows and check that the application folder is writable.");
        }

        var journal = new MigrationJournal(fileLock, path, fingerprint);
        try
        {
            journal.Load();
            return journal;
        }
        catch
        {
            journal.Dispose();
            throw;
        }
    }

    public bool IsComplete(string stepId) => _completed.Contains(stepId);

    public void Complete(string stepId)
    {
        if (_completed.Contains(stepId))
        {
            return;
        }

        Save([.. _completed, stepId]);
        _completed.Add(stepId);
    }

    public void Invalidate(string stepId)
    {
        if (_completed.Contains(stepId))
        {
            Save(_completed.Where(id => id != stepId).ToArray());
            _completed.Remove(stepId);
        }
    }

    private void Load()
    {
        Entry? entry;
        try
        {
            entry = JsonSerializer.Deserialize<Entry>(File.ReadAllBytes(_path));
            if (entry?.CompletedSteps is null || string.IsNullOrWhiteSpace(entry.ConfigurationFingerprint))
            {
                throw new JsonException();
            }
        }
        catch (FileNotFoundException)
        {
            Save([]);
            return;
        }
        catch (JsonException)
        {
            throw new PlanException("migration-journal.json is invalid. Rename it to keep a copy, then reopen the migrator to start a fresh journal.");
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            throw new PlanException("Cannot read migration-journal.json. Check access to the application folder.");
        }

        if (StringComparer.Ordinal.Equals(entry.ConfigurationFingerprint, _fingerprint))
        {
            _completed.UnionWith(entry.CompletedSteps);
            return;
        }

        Save([]);
        Console.WriteLine("migration.json changed. The migration journal was reset.");
    }

    private void Save(string[] steps)
    {
        string temporary = _path + "." + Guid.NewGuid().ToString("N") + ".tmp";
        try
        {
            // Write the checkpoint to the same directory, then replace the last complete file.
            using (var file = new FileStream(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                JsonSerializer.Serialize(file, new Entry(_fingerprint, steps));
                file.Flush(flushToDisk: true);
            }

            File.Move(temporary, _path, overwrite: true);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            throw new PlanException("Cannot save migration-journal.json. Check access and free space in the application folder.");
        }
        finally
        {
            try
            {
                File.Delete(temporary);
            }
            catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
            {
                // A stale temporary file is never used as a checkpoint.
            }
        }
    }

    public void Dispose() => _lock.Dispose();

    private sealed record Entry(string ConfigurationFingerprint, string[] CompletedSteps);
}
