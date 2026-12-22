"""scripts/source-commit.sh: the commit, "-dirty" for any change to what the engine is built from."""

import os
import re
import shutil
import subprocess
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


class SourceCommitTests(unittest.TestCase):
    def setUp(self):
        self.repo = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.repo)
        for path in ("src/A.cs", "Directory.Build.props", "docs/a.md"):
            self.write(path, "one")
        os.makedirs(os.path.join(self.repo, "scripts"))
        shutil.copy(os.path.join(ROOT, "scripts", "source-commit.sh"), os.path.join(self.repo, "scripts"))
        self.git("init", "-q")
        self.git("add", "-A")
        self.git("-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", "commit", "-qm", "one")
        self.head = self.git("rev-parse", "HEAD").strip()

    def write(self, path, text):
        full = os.path.join(self.repo, path)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w", encoding="utf-8") as f:
            f.write(text)

    def git(self, *args):
        return subprocess.run(["git", *args], cwd=self.repo, check=True, capture_output=True, text=True).stdout

    def commit(self):
        script = os.path.join(self.repo, "scripts", "source-commit.sh")
        return subprocess.run([script], cwd="/", check=True, capture_output=True, text=True).stdout.strip()

    def test_clean(self):
        self.assertEqual(self.commit(), self.head)

    def test_an_untracked_engine_file_is_dirty(self):
        self.write("src/New.cs", "new")
        self.assertEqual(self.commit(), self.head + "-dirty")

    def test_a_changed_and_a_staged_engine_file_are_dirty(self):
        self.write("src/A.cs", "two")
        self.assertEqual(self.commit(), self.head + "-dirty")
        self.git("add", "-A")
        self.assertEqual(self.commit(), self.head + "-dirty")

    def test_a_changed_build_file_is_dirty(self):
        self.write("Directory.Build.props", "two")
        self.assertEqual(self.commit(), self.head + "-dirty")

    def test_a_new_root_file_the_build_picks_up_is_dirty(self):
        for path in ("Directory.Build.targets", "Directory.Build.rsp", "Directory.Packages.props", "global.json", "NuGet.Config"):
            with self.subTest(path):
                self.write(path, "new")
                self.assertEqual(self.commit(), self.head + "-dirty")
                os.remove(os.path.join(self.repo, path))
                self.assertEqual(self.commit(), self.head)

    def test_a_file_the_engine_is_not_built_from_does_not_count(self):
        self.write("docs/a.md", "two")
        self.write("notes.txt", "new")
        self.assertEqual(self.commit(), self.head)

    def test_the_build_checks_the_same_paths(self):
        with open(os.path.join(ROOT, "scripts", "source-commit.sh"), encoding="utf-8") as f:
            script = re.search(r"--untracked-files=all -- \\\n\s*(.*?)\)\n", f.read()).group(1)
        with open(os.path.join(ROOT, "src", "DbspNet.Persistence", "DbspNet.Persistence.csproj"), encoding="utf-8") as f:
            target = re.search(r'--untracked-files=all -- (.*?)"', f.read()).group(1)
        self.assertEqual(script.replace('"', "&quot;"), target)


if __name__ == "__main__":
    unittest.main()
