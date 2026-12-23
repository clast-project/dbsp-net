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

    // The temp folder can be shared (Linux /tmp): a volume another user made, or one with no owner file, is not
    // released, however old.
    [Fact]
    public void SweepStale_ReleasesOnlyThisUsersVolumes()
    {
        var now = DateTime.UtcNow;
        var theirs = Leftover("dbspnet-vol-111111111111", now.AddHours(-48), owner: SmallVolume.Owner + "-not");
        var unmarked = Leftover("dbspnet-vol-222222222222", now.AddHours(-48), owner: null);
        var ours = Leftover("dbspnet-vol-333333333333", now.AddHours(-48));

        Assert.Equal(1, SmallVolume.SweepStale(_temp, now));
        Assert.True(Directory.Exists(theirs));
        Assert.True(Directory.Exists(unmarked));
        Assert.False(Directory.Exists(ours));
    }

    // A candidate that fails (here an owner "file" that is a directory, unreadable as text) is passed over: the
    // sweep goes on to the ones after it (in name order).
    [Fact]
    public void SweepStale_GoesOnPastACandidateThatFails()
    {
        var now = DateTime.UtcNow;
        var broken = Leftover("dbspnet-vol-000000000000", now.AddHours(-48), owner: null);
        Directory.CreateDirectory(Path.Combine(broken, SmallVolume.OwnerFile));
        Directory.SetLastWriteTimeUtc(broken, now.AddHours(-48));
        var later = Leftover("dbspnet-vol-999999999999", now.AddHours(-48));

        Assert.Equal(1, SmallVolume.SweepStale(_temp, now));
        Assert.True(Directory.Exists(broken));
        Assert.False(Directory.Exists(later));
    }

    // A mount query that fails (hdiutil info cannot run, /proc/mounts unreadable) counts as mounted: nothing is
    // deleted through a mount whose state was not established.
    [Fact]
    public void Release_WhenTheMountStateIsUnknown_DeletesNothing()
    {
        var dir = Leftover("dbspnet-vol-eeeeeeeeeeee", DateTime.UtcNow);
        var waits = 0;
        Assert.False(SmallVolume.Release(dir, out var why, mounted: (_, _) => null, wait: _ => waits++));
        Assert.Contains("unknown", why, StringComparison.Ordinal);
        Assert.True(File.Exists(Path.Combine(dir, "vol.dmg")));
        Assert.Equal(4, waits);
    }

    // Still mounted after the first detaches: the directory goes once the volume is known unmounted.
    [Fact]
    public void Release_DeletesOnceTheVolumeIsKnownUnmounted()
    {
        var dir = Leftover("dbspnet-vol-ffffffffffff", DateTime.UtcNow);
        var queries = 0;
        Assert.True(SmallVolume.Release(dir, out var why, mounted: (_, _) => ++queries <= 2 ? true : false, wait: _ => { }), why);
        Assert.Equal(3, queries);
        Assert.False(Directory.Exists(dir));
    }

    [Theory]
    [InlineData("/tmp/plain/mnt", "/tmp/plain/mnt")]
    [InlineData(@"/tmp/with\040space/mnt", "/tmp/with space/mnt")]
    [InlineData(@"/tmp/tab\011and\012newline", "/tmp/tab\tand\nnewline")]
    [InlineData(@"/tmp/back\134slash", @"/tmp/back\slash")]
    [InlineData(@"/tmp/not\08octal\", @"/tmp/not\08octal\")]
    public void MountTableFields_AreUnescaped(string field, string path) =>
        Assert.Equal(path, SmallVolume.UnescapeMountField(field));

    // A volume's directory as a run leaves it after a detach that worked and a delete that did not: an empty mount
    // point, the image file and the owner file (this user's by default; null: none).
    private string Leftover(string name, DateTime created, string? owner = "")
    {
        var dir = Path.Combine(_temp, name);
        Directory.CreateDirectory(Path.Combine(dir, "mnt"));
        File.WriteAllBytes(Path.Combine(dir, "vol.dmg"), new byte[16]);
        if (owner is not null)
        {
            File.WriteAllText(Path.Combine(dir, SmallVolume.OwnerFile), owner.Length == 0 ? SmallVolume.Owner : owner);
        }

        Directory.SetLastWriteTimeUtc(dir, created); // entries added or removed set it: about when the volume was made
        return dir;
    }
}
