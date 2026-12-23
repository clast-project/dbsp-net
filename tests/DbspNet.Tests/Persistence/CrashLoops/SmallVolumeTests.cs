// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Xunit;

namespace DbspNet.Tests.Persistence.CrashLoops;

/// <summary>
/// The full-disk test's volume cleanup, on plain directories (no image or mount needed): disposal deletes a volume's
/// directory, and making a volume sweeps the directories earlier runs left behind once they are stale, keeping
/// recent ones (another test host may be using them).
/// </summary>
public sealed class SmallVolumeTests : IDisposable
{
    private readonly string _temp = Path.Combine(Path.GetTempPath(), "dbspnet-smallvolume-" + Guid.NewGuid().ToString("N"));

    public SmallVolumeTests() => Directory.CreateDirectory(_temp);

    public void Dispose()
    {
        if (Directory.Exists(_temp))
        {
            Directory.Delete(_temp, recursive: true);
        }
    }

    [Fact]
    public void Release_DeletesAnUnmountedVolumesDirectory()
    {
        var dir = Leftover("dbspnet-vol-aaaaaaaaaaaa", DateTime.UtcNow);
        Assert.True(SmallVolume.Release(dir, out var why), why);
        Assert.False(Directory.Exists(dir));
    }

    [Fact]
    public void SweepStale_ReleasesOldLeftovers_AndKeepsRecentOnes()
    {
        var now = DateTime.UtcNow;
        var old = Leftover("dbspnet-vol-bbbbbbbbbbbb", now.AddHours(-13));
        var recent = Leftover("dbspnet-vol-cccccccccccc", now.AddHours(-1));
        var other = Leftover("someone-else-dddddddddddd", now.AddHours(-48));

        Assert.Equal(1, SmallVolume.SweepStale(_temp, now));
        Assert.False(Directory.Exists(old));
        Assert.True(Directory.Exists(recent));
        Assert.True(Directory.Exists(other));
    }

    // A volume's directory as a run leaves it after a detach that worked and a delete that did not: an empty mount
    // point and the image file.
    private string Leftover(string name, DateTime created)
    {
        var dir = Path.Combine(_temp, name);
        Directory.CreateDirectory(Path.Combine(dir, "mnt"));
        File.WriteAllBytes(Path.Combine(dir, "vol.dmg"), new byte[16]);
        Directory.SetLastWriteTimeUtc(dir, created); // entries added or removed set it: about when the volume was made
        return dir;
    }
}
