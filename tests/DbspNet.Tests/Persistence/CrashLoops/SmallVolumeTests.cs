// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Xunit;

namespace DbspNet.Tests.Persistence.CrashLoops;

/// <summary>
/// The full-disk test's volume cleanup, on plain directories (no image or mount needed): disposal deletes a volume's
/// directory, and making a volume sweeps the directories earlier runs left behind in this user's private root once
/// they are stale, keeping recent ones (another test host may be using them).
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

    // The temp folder can be shared (Linux /tmp): volumes go in this user's own directory, made owner-only, and the
    // sweep runs only there. One that is open to others, or is a link, is not trusted.
    [Fact]
    public void PrivateRoot_IsOwnerOnly_AndReused()
    {
        if (OperatingSystem.IsWindows())
        {
            return; // no volumes there
        }

        var root = SmallVolume.PrivateRoot(_temp);
        Assert.NotNull(root);
        Assert.StartsWith(Path.Combine(_temp, "dbspnet-vols-"), root, StringComparison.Ordinal);
        Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute, new DirectoryInfo(root).UnixFileMode);
        Assert.Empty(Directory.EnumerateFileSystemEntries(root)); // the write probe is gone
        Assert.Equal(root, SmallVolume.PrivateRoot(_temp));
    }

    [Theory]
    [InlineData("open")]
    [InlineData("link")]
    [InlineData("file")]
    public void PrivateRoot_TrustsNoDirectoryOthersCouldHaveMade(string kind)
    {
        if (OperatingSystem.IsWindows())
        {
            return;
        }

        var root = SmallVolume.PrivateRoot(_temp)!;
        Directory.Delete(root);
        switch (kind)
        {
            case "open":
                Directory.CreateDirectory(root);
                File.SetUnixFileMode(root, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute | UnixFileMode.OtherWrite | UnixFileMode.OtherExecute | UnixFileMode.OtherRead);
                break;
            case "link":
                var target = Directory.CreateDirectory(Path.Combine(_temp, "elsewhere")).FullName;
                File.SetUnixFileMode(target, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
                Directory.CreateSymbolicLink(root, target);
                break;
            default:
                File.WriteAllText(root, "not a directory");
                break;
        }

        Assert.Null(SmallVolume.PrivateRoot(_temp));
    }

    // A candidate that cannot be released (here a directory whose contents cannot be deleted) is passed over: the
    // sweep goes on to the ones after it (in name order).
    // A 0700 directory this process can write may still be another user's when it runs as root: one whose owner is
    // not this process's effective user, or whose owner cannot be told, is not trusted.
    [Theory]
    [InlineData(false)]
    [InlineData(null)]
    public void PrivateRoot_TrustsNoDirectoryOwnedByAnother(bool? owned)
    {
        if (OperatingSystem.IsWindows())
        {
            return;
        }

        Assert.Null(SmallVolume.PrivateRoot(_temp, ownedByMe: _ => owned));
        Assert.NotNull(SmallVolume.PrivateRoot(_temp)); // the real owner check passes on the directory just made
    }

    [Fact]
    public void SweepStale_GoesOnPastACandidateItCannotRelease()
    {
        if (OperatingSystem.IsWindows())
        {
            return;
        }

        var now = DateTime.UtcNow;
        var stuck = Leftover("dbspnet-vol-000000000000", now.AddHours(-48));
        var locked = Path.Combine(stuck, "mnt");
        File.WriteAllText(Path.Combine(locked, "kept"), "x");
        File.SetUnixFileMode(locked, UnixFileMode.UserRead | UnixFileMode.UserExecute); // its entries cannot be removed
        Directory.SetLastWriteTimeUtc(stuck, now.AddHours(-48));
        var later = Leftover("dbspnet-vol-999999999999", now.AddHours(-48));
        try
        {
            Assert.Equal(1, SmallVolume.SweepStale(_temp, now, wait: _ => { }));
            Assert.True(Directory.Exists(stuck));
            Assert.False(Directory.Exists(later));
        }
        finally
        {
            File.SetUnixFileMode(locked, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        }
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

    // A mount point that cannot be inspected is in an unknown state, not an absent one; only an absent one is known
    // to be unmounted.
    [Fact]
    public void AMountPointThatCannotBeInspected_IsInAnUnknownState()
    {
        if (OperatingSystem.IsWindows())
        {
            return;
        }

        var dir = Leftover("dbspnet-vol-cccccccccccc", DateTime.UtcNow);
        Assert.False(SmallVolume.Mounted(Path.Combine(_temp, "absent", "mnt"), Path.Combine(_temp, "absent", "vol.dmg")));
        File.SetUnixFileMode(dir, UnixFileMode.None); // its entries cannot be looked up
        try
        {
            Assert.Null(SmallVolume.Mounted(Path.Combine(dir, "mnt"), Path.Combine(dir, "vol.dmg")));
            Assert.False(SmallVolume.Release(dir, out var why, wait: _ => { }));
            Assert.Contains("unknown", why, StringComparison.Ordinal);
        }
        finally
        {
            File.SetUnixFileMode(dir, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        }

        Assert.True(File.Exists(Path.Combine(dir, "vol.dmg")));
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
