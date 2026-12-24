"""Test shell smoke checks without contacting a gateway."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


class SmokeTests(unittest.TestCase):
    def run_smoke(self, status="204", exit_code="0"):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            curl = root / "curl"
            curl.write_text("""#!/usr/bin/env python3
import gzip, json, os, sys
args = sys.argv[1:]
if '@-' in args:
    body = sys.stdin.buffer.read()
    if 'Content-Encoding: gzip' in args:
        body = gzip.decompress(body)
    body = body.decode()
else:
    body = args[args.index('-d') + 1]
with open(os.environ['SMOKE_CALLS'], 'a') as f:
    f.write(json.dumps({'args': args, 'body': body}) + '\\n')
print(os.environ['SMOKE_STATUS'], end='')
sys.exit(int(os.environ['SMOKE_EXIT']))
""")
            curl.chmod(0o755)
            calls = root / "calls"
            env = {**os.environ, "PATH": directory + os.pathsep + os.environ["PATH"],
                   "LOG_TOKEN": "test-token", "ENDPOINT": "http://example.invalid/",
                   "SMOKE_CALLS": str(calls), "SMOKE_STATUS": status, "SMOKE_EXIT": exit_code}
            script = Path(__file__).resolve().parents[1] / "examples" / "curl.sh"
            result = subprocess.run(["bash", str(script)], env=env, capture_output=True,
                                    text=True, timeout=10)
            records = [json.loads(line) for line in calls.read_text().splitlines()]
            return result, records

    def test_success_confirms_all_payload_formats(self):
        result, records = self.run_smoke()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("sent.", result.stdout)
        self.assertEqual(len(records), 4)
        self.assertEqual(json.loads(records[0]["body"])["project"], "billing-api")
        self.assertEqual(len(json.loads(records[1]["body"])), 2)
        self.assertEqual(len([json.loads(line) for line in records[2]["body"].splitlines()]), 2)
        self.assertEqual(json.loads(records[3]["body"])["project"], "cron")
        for record in records:
            self.assertIn("http://example.invalid/logs", record["args"])
            self.assertIn("--connect-timeout", record["args"])
            self.assertIn("--max-time", record["args"])

    def test_unexpected_status_stops_at_first_request(self):
        for status in ("200", "202", "301", "307", "401", "503"):
            with self.subTest(status=status):
                result, records = self.run_smoke(status)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("received " + status, result.stderr)
                self.assertNotIn("sent.", result.stdout)
                self.assertEqual(len(records), 1)

    def test_transport_failure_stops_at_first_request(self):
        result, records = self.run_smoke("000", "7")
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("sent.", result.stdout)
        self.assertEqual(len(records), 1)


if __name__ == "__main__":
    unittest.main()
