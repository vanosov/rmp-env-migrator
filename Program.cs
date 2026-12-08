using System.Text.Json;

namespace RmpMigrator;

internal static class Program
{
    private sealed record Operation(string Id, string Label, Func<MigrationConfiguration, CancellationToken, Task> Run);

    private sealed record MenuStep(string Label, Operation[] Operations, bool Repeatable = false);

    private static readonly MenuStep[] _steps =
    [
        Single("plan", "Preview and validate migration (plan)",
            (config, token) => new MigrationPlanner(Console.Out).InspectAsync(config, token), repeatable: true),
        Single("rms", "Migrate RMS assets and live events", TransferRmsAsync),
        Single("rmp-config", "Migrate RMP portal configuration", (config, token) =>
            new RmpConfigurationTransfer(new MigrationPlanner(Console.Out), Console.Out).ApplyAsync(config, token)),
        Single("rmp-users", "Migrate RMP users", (config, token) => new RmpUserTransfer(Console.Out).ApplyAsync(config, token)),
        new("Migrate content & metadata",
        [
            new("rmp-structure", "Migrate RMP groups, categories and folders", (config, token) =>
                new RmpStructureTransfer(Console.Out).ApplyAsync(config, token)),
            new("rmp-media", "Migrate RMP media", (config, token) =>
                new RmpMediaTransfer(new MigrationPlanner(Console.Out), Console.Out).ApplyAsync(config, token)),
            new("rmp-media-details", "Migrate RMP media details", (config, token) =>
                new RmpMediaDependentsTransfer(Console.Out).ApplyAsync(config, true, token)),
            new("rmp-media-links", "Migrate RMP media relationships and aliases", (config, token) =>
                new RmpMediaDependentsTransfer(Console.Out).ApplyAsync(config, false, token)),
            new("rmp-portal-data", "Migrate RMP portal data", (config, token) =>
                new RmpPortalDataTransfer(Console.Out).ApplyAsync(config, token)),
        ]),
        new("Migrate Broadcast data",
        [
            new("broadcast", "Migrate Broadcast", (config, token) =>
                new BroadcastTransfer(new MigrationPlanner(Console.Out), Console.Out).ApplyAsync(config, token)),
            new("rmp-live-channels", "Migrate RMP live channel participants and playlists", (config, token) =>
                new RmpLiveChannelTransfer(Console.Out).ApplyAsync(config, token)),
        ]),
    ];

    private static MenuStep Single(
        string id, string label, Func<MigrationConfiguration, CancellationToken, Task> run, bool repeatable = false) =>
        new(label, [new Operation(id, label, run)], repeatable);

    private static async Task<int> Main()
    {
        string path = Path.Combine(AppContext.BaseDirectory, "migration.json");
        using var cancellation = new CancellationTokenSource();

        void Cancel(object? sender, ConsoleCancelEventArgs args)
        {
            args.Cancel = true;
            cancellation.Cancel();
        }

        Console.CancelKeyPress += Cancel;
        try
        {
            var (configuration, fingerprint) = await MigrationConfiguration.LoadAsync(path, cancellation.Token);
            using var journal = MigrationJournal.Open(AppContext.BaseDirectory, fingerprint);
            return await RunMenuAsync(configuration, journal, cancellation.Token);
        }
        catch (PlanException exception)
        {
            return StartupError(exception.Message);
        }
        catch (JsonException exception)
        {
            return StartupError($"Invalid migration.json at line {(exception.LineNumber ?? 0) + 1}. Check field names, value types and JSON syntax.");
        }
        catch (Exception exception) when (exception is FileNotFoundException or DirectoryNotFoundException)
        {
            return StartupError($"migration.json was not found. Place it beside RmpMigrator.exe at:{Environment.NewLine}{path}");
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            return StartupError($"Cannot read migration.json at:{Environment.NewLine}{path}");
        }
        catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
        {
            Console.Error.WriteLine("Operation cancelled.");
            return 130;
        }
        finally
        {
            Console.CancelKeyPress -= Cancel;
        }
    }

    private static async Task<int> RunMenuAsync(MigrationConfiguration configuration, MigrationJournal journal, CancellationToken cancellationToken)
    {
        Console.WriteLine($"RMP Migrator | Source customer {configuration.Source.CustomerId} | Target customer {configuration.Target.CustomerId}");
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Console.WriteLine();
            for (int i = 0; i < _steps.Length; i++)
            {
                MenuStep item = _steps[i];
                int completed = item.Operations.Count(operation => journal.IsComplete(operation.Id));
                string status = completed == item.Operations.Length ? " [Completed]"
                    : completed > 0 ? $" [{completed}/{item.Operations.Length} completed]" : string.Empty;
                Console.WriteLine($" {i + 1,2}. {item.Label}{status}");
            }

            Console.WriteLine("  0. Exit");
            Console.Write("Select a step: ");
            string? selection = await Console.In.ReadLineAsync(cancellationToken);
            if (selection is null || selection.Trim() == "0")
            {
                return 0;
            }

            if (!int.TryParse(selection, out int number) || number < 1 || number > _steps.Length)
            {
                Console.Error.WriteLine("Select a number from the menu.");
                continue;
            }

            MenuStep step = _steps[number - 1];
            try
            {
                Operation[] pending = step.Operations.Where(operation => step.Repeatable || !journal.IsComplete(operation.Id)).ToArray();
                if (pending.Length == 0)
                {
                    Console.WriteLine($"Already completed: {step.Label}");
                    continue;
                }

                foreach (Operation operation in pending)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (step.Operations.Length > 1)
                    {
                        Console.WriteLine($"Running: {operation.Label}");
                    }

                    if (step.Repeatable)
                    {
                        journal.Invalidate(operation.Id);
                    }

                    await operation.Run(configuration, cancellationToken);
                    journal.Complete(operation.Id);
                }

                Console.WriteLine($"Completed: {step.Label}");
            }
            catch (PlanException exception)
            {
                WriteError($"Step failed: {exception.Message}");
            }
        }
    }

    private static async Task TransferRmsAsync(MigrationConfiguration configuration, CancellationToken cancellationToken)
    {
        var planner = new MigrationPlanner(Console.Out);
        var source = await planner.ResolveRmsAccountAsync("Source", configuration.Source, cancellationToken);
        var target = await planner.ResolveRmsAccountAsync("Target", configuration.Target, cancellationToken);
        await new RmsTransfer(Console.Out).ApplyAsync(configuration, source.Id, target.Id, cancellationToken);
    }

    private static void WriteError(string message)
    {
        if (Console.IsErrorRedirected)
        {
            Console.Error.WriteLine(message);
            return;
        }

        ConsoleColor previous = Console.ForegroundColor;
        try
        {
            Console.ForegroundColor = ConsoleColor.Red;
            Console.Error.WriteLine(message);
        }
        finally
        {
            Console.ForegroundColor = previous;
        }
    }

    private static int StartupError(string message)
    {
        Console.Error.WriteLine(message);
        if (!Console.IsInputRedirected)
        {
            Console.WriteLine("Press Enter to close.");
            Console.ReadLine();
        }

        return 2;
    }
}
