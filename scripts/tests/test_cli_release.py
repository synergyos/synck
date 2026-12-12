import contextlib
import importlib.util
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import zipfile


SPEC = importlib.util.spec_from_file_location(
    "cli_release", Path(__file__).resolve().parents[1] / "cli_release.py",
)
release = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(release)


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def environment(self):
        return {
            "deployment_branch_policy": {
                "protected_branches": False, "custom_branch_policies": True,
            },
        }

    def test_environment_allows_only_main_branch(self):
        policies = [{"name": "main", "type": "branch"}]
        release.check_environment(self.environment(), policies)
        with self.assertRaises(ValueError):
            release.check_environment({"deployment_branch_policy": None}, policies)
        for denied in ([], [{"name": "main", "type": "tag"}],
                       policies + [{"name": "*", "type": "branch"}]):
            with self.subTest(policies=denied), self.assertRaises(ValueError):
                release.check_environment(self.environment(), denied)

    def test_invalid_tags_and_untrusted_dispatches_fail_before_commands(self):
        for tag in ("main", "v1.2.3;echo unsafe", "v01.2.3", "v1.2", "v1.2.3/other"):
            with self.subTest(tag=tag), patch.object(release, "command") as command:
                with self.assertRaises(ValueError):
                    release.validate_tag(tag)
                command.assert_not_called()
        for repository, ref in (("fork/synck", "refs/heads/main"),
                                (release.REPOSITORY, "refs/heads/other"),
                                (release.REPOSITORY, "refs/tags/v1.2.3")):
            with self.subTest(repository=repository, ref=ref), patch.dict(os.environ, {
                "GITHUB_REPOSITORY": repository, "GITHUB_REF": ref,
            }), patch.object(release, "command") as command:
                with self.assertRaises(ValueError):
                    release.validate_tag("v1.2.3")
                command.assert_not_called()

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.root), *args], text=True).strip()

    def test_tagged_version_and_main_ancestry_are_checked(self):
        self.git("init", "-q", "--initial-branch=main")
        self.git("config", "user.name", "Release test")
        self.git("config", "user.email", "test@example.invalid")
        manifest = self.root / "Cargo.toml"
        manifest.write_text('[workspace.package]\nversion = "1.2.3"\n')
        (self.root / "CHANGELOG.md").write_text("# Changelog\n\n## 1.2.3\n\nFirst.\n")
        (self.root / "docs" / "releases").mkdir(parents=True)
        (self.root / "docs" / "releases" / "1.2.3.md").write_text("What 1.2.3 is.\n")
        self.git("add", "Cargo.toml", "CHANGELOG.md", "docs")
        self.git("commit", "-qm", "Initial")
        main = self.git("rev-parse", "HEAD")
        self.git("tag", "v1.2.3")
        self.git("tag", "v9.9.9")
        with patch.dict(os.environ, {
            "GITHUB_REPOSITORY": release.REPOSITORY,
            "GITHUB_REF": "refs/heads/main", "GITHUB_SHA": main,
            "GITHUB_OUTPUT": str(self.root / "output"),
            "GITHUB_STEP_SUMMARY": str(self.root / "summary"),
        }), contextlib.chdir(self.root):
            with self.assertRaisesRegex(ValueError, "workspace version"):
                release.validate_tag("v9.9.9")
            original_command = release.command

            def command(*args):
                if args[0] != "gh":
                    return original_command(*args)
                import json
                response = self.environment()
                if args[2].endswith("deployment-branch-policies"):
                    response = {"branch_policies": [{"name": "main", "type": "branch"}]}
                return json.dumps(response)

            with patch.object(release, "command", side_effect=command), patch.object(
                release, "check_release_absent",
            ):
                release.validate_tag("v1.2.3")
            self.assertEqual((self.root / "output").read_text(), f"commit={main}\nversion=1.2.3\n")
            # This tag points at a descendant, not a commit contained in dispatch main.
            manifest.write_text('[workspace.package]\nversion = "1.2.4"\n')
            self.git("add", "Cargo.toml")
            self.git("commit", "-qm", "Later")
            self.git("tag", "v1.2.4")
            with self.assertRaises(subprocess.CalledProcessError):
                release.validate_tag("v1.2.4")

    def test_release_lookup_includes_drafts_and_fails_on_network_errors(self):
        with patch.object(release, "command") as command:
            command.return_value = '[[]]'
            release.check_release_absent("v1.2.3")
            for draft in (False, True):
                import json
                command.return_value = json.dumps([[], [{"tag_name": "v1.2.3", "draft": draft}]])
                with self.subTest(draft=draft), self.assertRaisesRegex(ValueError, "already exists"):
                    release.check_release_absent("v1.2.3")
            command.side_effect = subprocess.CalledProcessError(1, "gh")
            with self.assertRaises(subprocess.CalledProcessError):
                release.check_release_absent("v1.2.3")

    def test_build_validation_does_not_access_an_environment(self):
        with patch.object(release, "validate_source_tag", return_value=("abc123", "1.2.3")), \
             patch.object(release, "tagged_release_notes"), \
             patch.object(release, "check_release_absent") as absent, \
             patch.object(release, "write_release_output") as output, \
             patch.object(release, "check_environment") as environment:
            release.validate_build("v1.2.3")
            absent.assert_called_once_with("v1.2.3")
            output.assert_called_once_with("v1.2.3", "abc123", "1.2.3")
            environment.assert_not_called()

    def test_build_assembly_requires_all_targets_and_checksums_final_assets(self):
        directory = self.root / "binaries"
        directory.mkdir()
        for target in release.TARGETS:
            suffix = ".exe" if target.endswith("windows-msvc") else ""
            (directory / f"synck-{target}{suffix}").write_bytes(target.encode())
        for target in release.SERVER_TARGETS:
            (directory / f"synck-server-{target}").write_bytes(b"server " + target.encode())
        output = self.root / "release"
        release.assemble_build(directory, output, "1.2.3")
        import hashlib
        for target in release.TARGETS:
            name = release.executable_name("1.2.3", target)
            self.assertEqual((output / name).read_bytes(), target.encode())
        for target in release.SERVER_TARGETS:
            name = release.executable_name("1.2.3", target, "synck-server")
            self.assertEqual((output / name).read_bytes(), b"server " + target.encode())
        self.assertTrue((output / "LICENSE-AGPL").read_text().startswith(
            "                    GNU AFFERO GENERAL PUBLIC LICENSE"))
        manifest = (output / "SHA256SUMS.txt").read_text()
        for asset in output.iterdir():
            if asset.name != "SHA256SUMS.txt":
                self.assertIn(f"{hashlib.sha256(asset.read_bytes()).hexdigest()}  {asset.name}\n", manifest)
        (directory / "unexpected").write_bytes(b"must not ship")
        with self.assertRaises(ValueError):
            release.assemble_build(directory, self.root / "extra", "1.2.3")
        (directory / "unexpected").unlink()
        for asset in directory.iterdir():
            asset.unlink()
            break
        with self.assertRaises(ValueError):
            release.assemble_build(directory, self.root / "missing", "1.2.3")

    def input_files(self, target, program="synck"):
        directory = self.root / program / target
        directory.mkdir(parents=True)
        binary = f"{program}.exe" if "windows" in target else program
        (directory / binary).write_bytes(b"signed final CLI bytes")
        for name in release.PACKAGE_FILES[program]:
            (directory / name).write_text(name)
        return directory

    def test_archives_preserve_executable_mode_and_checksums_use_final_bytes(self):
        output = self.root / "release"
        for target in release.TARGETS:
            release.package(self.input_files(target), output, "1.2.3", target)
        # Every release target must be listed, the server's included.
        with self.assertRaises(ValueError):
            release.checksums(output, "1.2.3")
        for target in release.SERVER_TARGETS:
            server = self.input_files(target, "synck-server")
            release.package(server, output, "1.2.3", target, "synck-server")
        with zipfile.ZipFile(output / "synck-server-1.2.3-x86_64-unknown-linux-gnu.zip") as bundle:
            self.assertEqual(
                sorted(bundle.namelist()),
                ["LICENSE-AGPL", "LICENSE-APACHE", "NOTICE", "synck-server"],
            )
        archive = output / "synck-1.2.3-aarch64-apple-darwin.zip"
        with zipfile.ZipFile(archive) as bundle:
            self.assertEqual(bundle.read("synck"), b"signed final CLI bytes")
            self.assertEqual(bundle.getinfo("synck").external_attr >> 16 & 0o777, 0o755)
        executable = output / release.executable_name("1.2.3", "aarch64-apple-darwin")
        self.assertEqual(executable.read_bytes(), b"signed final CLI bytes")
        release.checksums(output, "1.2.3")
        import hashlib
        self.assertIn(
            f"{hashlib.sha256(archive.read_bytes()).hexdigest()}  {archive.name}\n",
            (output / "SHA256SUMS.txt").read_text(),
        )
        # Extra assets, including an accidentally staged credential, must fail closed.
        with self.assertRaises(ValueError):
            release.checksums(output, "1.2.3")

    def test_packaging_rejects_extra_files_symlinks_and_overwrites(self):
        target = release.TARGETS[0]
        directory = self.input_files(target)
        extra = directory / "certificate.p12"
        extra.write_bytes(b"must not ship")
        with self.assertRaises(ValueError):
            release.package(directory, self.root / "out", "1.2.3", target)
        extra.unlink()
        binary = directory / "synck"
        binary.unlink()
        binary.symlink_to(directory / "NOTICE")
        with self.assertRaises(ValueError):
            release.package(directory, self.root / "out", "1.2.3", target)
        binary.unlink()
        binary.write_bytes(b"CLI")
        release.package(directory, self.root / "out", "1.2.3", target)
        with self.assertRaises(FileExistsError):
            release.package(directory, self.root / "out", "1.2.3", target)

    def test_release_notes_open_with_the_summary_then_the_changelog(self):
        changelog = (
            "# Changelog\n\nIntro.\n\n## 1.3.0\n\nFormat 9.\n\n### CLI\n\n- New.\n\n"
            "## 1.2.3\n\nOld.\n"
        )
        summary = (
            "What 1.3.0 is. See [rules](docs/rules.md)\nand [site](https://example.org).\n\n"
            "- One wrapped\n  item.\n- Two.\n\n```sh\nsynck a\nsynck b\n```\n"
        )
        notes = release.release_notes(summary, changelog, "1.3.0", "abc123", signed=False)
        self.assertTrue(notes.startswith("What 1.3.0 is."))
        # GitHub shows each newline: wrapped lines join, blocks and code stay.
        self.assertIn("docs/rules.md) and [site]", notes)
        self.assertIn("\n\n- One wrapped item.\n- Two.\n\n```sh\nsynck a\nsynck b\n```", notes)
        self.assertNotIn("put it\non `PATH`", notes)
        self.assertIn("\n\n## Changes\n\nFormat 9.\n\n### CLI\n\n- New.\n\n## Install\n", notes)
        self.assertNotIn("Old.", notes)
        self.assertIn(
            "[rules](https://github.com/synergyos/synck/blob/abc123/docs/rules.md)", notes,
        )
        self.assertIn("[site](https://example.org)", notes)
        self.assertNotIn("signed", notes)
        self.assertTrue(notes.endswith("Built from abc123.\n"))
        self.assertIn(
            "notarized", release.release_notes(summary, changelog, "1.3.0", "abc", signed=True),
        )
        for bad, message in (("", "empty"), ("# Synck 1.3.0\n", "title")):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, message):
                release.release_notes(bad, changelog, "1.3.0", "abc", signed=False)
        with self.assertRaisesRegex(ValueError, "no '## 1.4.0' section"):
            release.release_notes(summary, changelog, "1.4.0", "abc", signed=False)
        with self.assertRaisesRegex(ValueError, "section '## 1.4.0' is empty"):
            release.release_notes(summary, "## 1.4.0\n\n## 1.3.0\nx\n", "1.4.0", "abc", signed=False)

    def test_size_limit_rejects_empty_and_exactly_two_gib(self):
        asset = self.root / "asset.zip"
        asset.touch()
        with self.assertRaises(ValueError):
            release.check_asset(asset)
        with asset.open("wb") as output:
            output.truncate(release.ASSET_LIMIT)
        with self.assertRaises(ValueError):
            release.check_asset(asset)
        with asset.open("wb") as output:
            output.truncate(release.ASSET_LIMIT - 1)
        release.check_asset(asset)


if __name__ == "__main__":
    unittest.main()
