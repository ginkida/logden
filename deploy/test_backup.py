"""Exercise backup decisions with a fake Docker command; no live data is touched."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


class BackupTests(unittest.TestCase):
    def run_backup(self, **settings):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            docker = root / "docker"
            docker.write_text("""#!/usr/bin/env python3
import json, os, sys
with open(os.environ['BACKUP_TEST_CALLS'], 'a') as f:
    f.write(json.dumps(sys.argv[1:]) + '\\n')
args = sys.argv[1:]
if 'find' in args:
    sys.exit(int(os.environ.get('BACKUP_TEST_ROTATE_EXIT', '0')))
if 'df' in args:
    print('Filesystem 1024-blocks Used Available Capacity Mounted on')
    print('/dev/test 99999999 1000 ' + os.environ['BACKUP_TEST_FREE_KIB'] + ' 1% /data')
elif any('SELECT ' in a for a in args):
    print(os.environ['BACKUP_TEST_TABLE_BYTES'])
elif any('BACKUP TABLE' in a for a in args):
    sys.exit(int(os.environ.get('BACKUP_TEST_EXIT', '0')))
else:
    sys.exit(99)
""")
            docker.chmod(0o755)
            calls = root / "calls"
            env = {**os.environ, "PATH": directory + os.pathsep + os.environ["PATH"],
                   "BACKUP_TEST_CALLS": str(calls), "BACKUP_TEST_FREE_KIB": "10485760",
                   "BACKUP_TEST_TABLE_BYTES": "1073741824", "RETAIN_DAYS": "7",
                   "MIN_FREE_BYTES": "2147483648", **settings}
            script = Path(__file__).resolve().with_name("backup.sh")
            result = subprocess.run(["bash", str(script)], env=env, capture_output=True,
                                    text=True, timeout=10)
            commands = [json.loads(line) for line in calls.read_text().splitlines()] if calls.exists() else []
            return result, commands

    def test_ten_gib_free_allows_backup(self):
        result, commands = self.run_backup()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("10737418240 free", result.stdout)
        (statement,) = [arg for cmd in commands for arg in cmd if "BACKUP TABLE" in arg]
        self.assertRegex(statement, r"^BACKUP TABLE logs\.logs TO Disk\('backups', 'logs-[0-9-]+\.zip'\)$")
        name = statement.split("'")[3]
        # Asserted whole: a lost -mtime or name exclusion deletes good archives.
        (rotation,) = [cmd for cmd in commands if "find" in cmd]
        self.assertEqual(rotation[rotation.index("find"):], [
            "find", "/var/lib/clickhouse/backups", "-maxdepth", "1", "-type", "f",
            "-name", "logs-*.zip", "!", "-name", name, "-mtime", "+7", "-delete"])

        backup_index = next(i for i, cmd in enumerate(commands) if any("BACKUP TABLE" in arg for arg in cmd))
        rotation_index = next(i for i, cmd in enumerate(commands) if "find" in cmd)
        self.assertLess(backup_index, rotation_index)

    def test_insufficient_space_refuses_backup(self):
        # 1 GiB is below the reserve alone; 2.5 GiB covers the reserve but not a
        # copy of the 1 GiB table on top of it.
        for free_kib in ("1048576", "2621440"):
            with self.subTest(free_kib=free_kib):
                result, commands = self.run_backup(BACKUP_TEST_FREE_KIB=free_kib)
                self.assertEqual(result.returncode, 1)
                self.assertIn("SKIPPED", result.stderr)
                self.assertFalse(any("BACKUP TABLE" in arg for cmd in commands for arg in cmd))
                self.assertFalse(any("find" in cmd for cmd in commands))

    def test_invalid_settings_never_rotate(self):
        for key in ("RETAIN_DAYS", "MIN_FREE_BYTES"):
            for value in ("-1", "1+2", "07", "abc", "9" * 19):
                with self.subTest(key=key, value=value):
                    result, commands = self.run_backup(**{key: value})
                    self.assertEqual(result.returncode, 2)
                    self.assertIn(key, result.stderr)
                    self.assertEqual(commands, [])

    def test_malformed_observations_refuse_backup(self):
        for settings in ({"BACKUP_TEST_TABLE_BYTES": "1 warning 2"},
                         {"BACKUP_TEST_TABLE_BYTES": ""},
                         {"BACKUP_TEST_FREE_KIB": "unknown"}):
            with self.subTest(settings=settings):
                result, commands = self.run_backup(**settings)
                self.assertEqual(result.returncode, 2)
                self.assertFalse(any("BACKUP TABLE" in arg for cmd in commands for arg in cmd))
                self.assertFalse(any("find" in cmd for cmd in commands))

    def test_backup_failure_does_not_report_done(self):
        result, commands = self.run_backup(BACKUP_TEST_EXIT="42")
        self.assertEqual(result.returncode, 42)
        self.assertNotIn("] done", result.stdout)
        self.assertFalse(any("find" in cmd for cmd in commands))

    def test_rotation_failure_preserves_successful_backup_status(self):
        result, _ = self.run_backup(BACKUP_TEST_ROTATE_EXIT="1")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("WARNING: rotation failed", result.stderr)
        self.assertIn("] done", result.stdout)


if __name__ == "__main__":
    unittest.main()
