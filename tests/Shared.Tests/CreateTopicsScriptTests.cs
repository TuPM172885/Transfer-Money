using System.Text.RegularExpressions;
using TransferMoney.Shared.Contracts;

namespace TransferMoney.Shared.Tests;

/// <summary>Guards against drift between scripts/create-topics.sh and Topics.All.</summary>
public class CreateTopicsScriptTests
{
    private static string FindRepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "TransferMoney.slnx"))) dir = dir.Parent;
        return dir?.FullName ?? throw new InvalidOperationException("Repo root (TransferMoney.slnx) not found.");
    }

    private static Dictionary<string, int> ParseScript()
    {
        var text = File.ReadAllText(Path.Combine(FindRepoRoot(), "scripts", "create-topics.sh"));
        var block = Regex.Match(text, @"TOPICS=\((.*?)\)", RegexOptions.Singleline);
        Assert.True(block.Success, "TOPICS array not found in create-topics.sh");

        var result = new Dictionary<string, int>();
        foreach (Match m in Regex.Matches(block.Groups[1].Value, @"^\s*""([^"":]+):(\d+)""", RegexOptions.Multiline))
        {
            Assert.True(result.TryAdd(m.Groups[1].Value, int.Parse(m.Groups[2].Value)), $"duplicate topic {m.Groups[1].Value}");
        }
        return result;
    }

    [Fact]
    public void Script_topics_and_partitions_equal_Topics_All()
    {
        var script = ParseScript();
        var code = Topics.All.ToDictionary(t => t.Name, t => t.Partitions);

        Assert.Empty(code.Keys.Except(script.Keys));   // in code, missing from script
        Assert.Empty(script.Keys.Except(code.Keys));   // in script, missing from code
        Assert.Equal(code.OrderBy(k => k.Key), script.OrderBy(k => k.Key));
    }
}
