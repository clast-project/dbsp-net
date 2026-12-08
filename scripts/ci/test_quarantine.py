# Copyright (c) clast-project. All rights reserved.
# Licensed under the MIT License. See LICENSE in the project root for license information.
"""Tests for quarantine.py: python3 -m unittest discover -s scripts/ci"""
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import quarantine as q  # noqa: E402

SOURCE = '''namespace N.Tests;

public class Plain
{
    [Fact]
    [Trait("Flaky", "#1")]
    public void Stacked() { }

    [Fact, Trait("Flaky", "#2")]
    public void Grouped() { }

    [Trait(
        "Flaky",
        "#3")]
    [Fact]
    public void Multiline() { }

    [Fact][Trait("Flaky", "#4")] public void SameLine() { }
    [Fact] public void AfterSameLine() { }

    // [Trait("Flaky", "#5")]
    /* [Trait("Flaky", "nope")] */
    [Fact]
    public void CommentedOut() { }

    private const string Sql = """
        SELECT '}' -- [Trait("Flaky", "#6")] { class Fake
        """;
    private const string Path = @"c:\\{dir}\\";

    [Theory]
    [InlineData("a//b")]
    [Trait("Flaky", "#7")]
    public async Task AfterStrings(string s) { }

    public class Inner
    {
        [Fact]
        [Trait("Flaky", "#8")]
        public void Nested() { }
    }

    [Fact]
    public void AfterInner() { }
}

[Trait("Flaky", "#9")]
public sealed class WholeClass
{
    [Fact]
    public void A() { }
}
'''


def run(source):
    with tempfile.TemporaryDirectory() as tmp:
        root = os.path.join(tmp, "tests")
        os.makedirs(root)
        with open(os.path.join(root, "T.cs"), "w") as f:
            f.write(source)
        old, q.ROOT = q.ROOT, root
        try:
            return list(q.scan())
        finally:
            q.ROOT = old


def names(entries):
    # A sorted list, not a dict: two entries for one test must both show.
    return sorted((".".join(p for p in (e[2], e[3], e[4]) if p), e[5]) for e in entries)


class QuarantineTests(unittest.TestCase):
    def test_every_attribute_form_maps_to_its_own_test(self):
        self.assertEqual(names(run(SOURCE)), sorted([
            ("N.Tests.Plain.Stacked", "#1"),
            ("N.Tests.Plain.Grouped", "#2"),
            ("N.Tests.Plain.Multiline", "#3"),
            ("N.Tests.Plain.SameLine", "#4"),
            ("N.Tests.Plain.AfterStrings", "#7"),
            ("N.Tests.Plain+Inner.Nested", "#8"),
            ("N.Tests.WholeClass", "#9"),
        ]))

    def test_trait_text_inside_string_literals_is_not_a_trait(self):
        src = ('public class C\n{\n'
               '    const string A = "[Trait(\\"Flaky\\", \\"#6\\")]";\n'
               '    const string B = @"Trait(""Flaky"", ""#7"")";\n'
               '    const string R = """\n        Trait("Flaky", "#8")\n        """;\n'
               '    [Fact] public void T() { }\n}\n')
        self.assertEqual(run(src), [])

    def test_line_numbers_point_at_the_trait(self):
        lines = {e[4] or e[3]: e[1] for e in run(SOURCE)}
        self.assertEqual(lines["Grouped"], 9)
        self.assertEqual(lines["Multiline"], 12)
        self.assertEqual(lines["SameLine"], 18)

    def test_a_flaky_literal_outside_the_trait_form_is_reported_unsupported(self):
        entries = run('public class C\n{\n    private const string F = "Flaky";\n    [Trait(F, "#1")] public void T() { }\n}\n')
        self.assertEqual([(e[1], e[5]) for e in entries], [(3, None)])

    def test_main_fails_on_malformed_and_unsupported(self):
        for src in ('public class C { [Trait("Flaky", "flaky")] public void T() { } }',
                    'public class C { [Trait("Flaky", Issue)] public void T() { } }'):
            with tempfile.TemporaryDirectory() as tmp:
                root = os.path.join(tmp, "tests")
                os.makedirs(root)
                with open(os.path.join(root, "T.cs"), "w") as f:
                    f.write(src)
                old, q.ROOT, argv = q.ROOT, root, sys.argv
                sys.argv = ["quarantine.py", "--count"]
                try:
                    with open(os.devnull, "w") as null:
                        stdout, stderr, sys.stdout, sys.stderr = sys.stdout, sys.stderr, null, null
                        try:
                            self.assertEqual(q.main(), 1, src)
                        finally:
                            sys.stdout, sys.stderr = stdout, stderr
                finally:
                    q.ROOT, sys.argv = old, argv


if __name__ == "__main__":
    unittest.main()
