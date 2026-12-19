"""Status propagation tests for the non-pending subordinate guard (patch #8).

stdlib unittest only; _seerr_req and _fetch_subordinate_requests are mocked,
no network. Run: python3 -m unittest discover -s tests -v
"""

import io
import json
import logging
import os
import sys
import tempfile
import unittest
import urllib.error
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import seerr_sync as ss  # noqa: E402

PRIMARY = "http://primary.test"
SUB = "http://sub.test"
SUB_LABEL = SUB
PRIMARY_ID = 385
SUB_ID = 20106
TMDB = 40934
FP = f"movie:{TMDB}:True"

CFG = {
    "enabled": True,
    "primary": {"url": PRIMARY, "api_key": "primary-dummy-key"},
    "subordinates": [{"url": SUB, "api_key": "sub-dummy-key"}],
    "options": {
        "sync_pending": True,
        "sync_approved": True,
        "sync_declined": True,
        "strip_4k_flag": True,
    },
}


def _http_error(url, code, body=b""):
    return urllib.error.HTTPError(url, code, "err", {}, io.BytesIO(body))


class FakeSeerr:
    """Routes _seerr_req calls; records every POST."""

    def __init__(self, primary_status, post_error=None):
        self.primary_status = primary_status
        self.post_error = post_error  # (code, body) or None
        self.posts = []

    def __call__(self, url, api_key, method="GET", data=None, timeout=30):
        if url.endswith("/api/v1/status"):
            return {"version": "test"}
        if method == "GET" and url.startswith(PRIMARY + "/api/v1/request?"):
            return {
                "pageInfo": {"results": 1},
                "results": [
                    {
                        "id": PRIMARY_ID,
                        "status": self.primary_status,
                        "is4k": True,
                        "media": {"mediaType": "movie", "tmdbId": TMDB},
                    }
                ],
            }
        if method == "POST":
            self.posts.append(url)
            if self.post_error:
                code, body = self.post_error
                raise _http_error(url, code, body)
            return None
        raise AssertionError(f"unexpected request {method} {url}")


class StatusPropagationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_path = os.path.join(self.tmp.name, "state.json")
        p = mock.patch.object(ss, "_SYNC_STATE_FILE", self.state_path)
        p.start()
        self.addCleanup(p.stop)
        self.addCleanup(self.tmp.cleanup)

    def write_state(self, sub_status):
        state = {
            "last_poll_ts": None,
            "requests": {
                FP: {
                    "primary_id": PRIMARY_ID,
                    "subordinates": {
                        SUB_LABEL: {
                            "id": SUB_ID,
                            "status": sub_status,
                            "synced_at": "2026-11-26T17:49:38Z",
                        }
                    },
                }
            },
            "failed": {},
        }
        with open(self.state_path, "w") as f:
            json.dump(state, f)

    def sub_entry(self):
        with open(self.state_path) as f:
            return json.load(f)["requests"][FP]["subordinates"][SUB_LABEL]

    def run_cycle(self, fake, live_status_by_id):
        """Run one cycle; return the captured log records."""
        with mock.patch.object(ss, "_seerr_req", fake), mock.patch.object(
            ss,
            "_fetch_subordinate_requests",
            return_value=({}, dict(live_status_by_id)),
        ):
            with self.assertLogs("seerr-sync", level="DEBUG") as cm:
                # Guarantee at least one record so assertLogs never fails.
                ss.logger.debug("test: cycle start")
                ss.run_sync_cycle(CFG)
        return cm.records

    @staticmethod
    def messages(records, level=None):
        return [
            r.getMessage()
            for r in records
            if level is None or r.levelno == level
        ]

    def assert_already_synced(self, records, n):
        msgs = self.messages(records, logging.DEBUG)
        self.assertTrue(
            any(f"no changes ({n} already synced" in m for m in msgs), msgs
        )

    def assert_skip_cycle_then_idempotent(self, primary_status, action):
        self.write_state(5)
        fake = FakeSeerr(primary_status)
        records = self.run_cycle(fake, {SUB_ID: 5})
        self.assertEqual(fake.posts, [])
        entry = self.sub_entry()
        self.assertEqual(entry["status"], primary_status)
        self.assertEqual(entry["id"], SUB_ID)
        self.assertEqual(entry["note"], "subordinate_not_pending:5")
        self.assertIn("synced_at", entry)
        infos = [
            m for m in self.messages(records, logging.INFO) if "Skipped" in m
        ]
        self.assertEqual(
            infos,
            [
                f"Seerr sync: Skipped {action} on {SUB_LABEL} request {SUB_ID} "
                f"(primary {PRIMARY_ID}, tmdb={TMDB}): subordinate status 5 "
                "is not pending"
            ],
        )
        self.assertEqual(self.messages(records, logging.WARNING), [])

        # Second cycle: nothing to do, counted as already synced.
        fake2 = FakeSeerr(primary_status)
        records2 = self.run_cycle(fake2, {SUB_ID: 5})
        self.assertEqual(fake2.posts, [])
        self.assert_already_synced(records2, 1)
        self.assertFalse(
            any("Skipped" in m for m in self.messages(records2, logging.INFO))
        )

    # (a)
    def test_a_approve_skipped_when_subordinate_not_pending(self):
        self.assert_skip_cycle_then_idempotent(ss.REQUEST_STATUS_APPROVED, "approve")

    # (b)
    def test_b_pending_subordinate_is_approved(self):
        self.write_state(1)
        fake = FakeSeerr(ss.REQUEST_STATUS_APPROVED)
        records = self.run_cycle(fake, {SUB_ID: 1})
        self.assertEqual(fake.posts, [f"{SUB}/api/v1/request/{SUB_ID}/approve"])
        entry = self.sub_entry()
        self.assertEqual(entry["status"], ss.REQUEST_STATUS_APPROVED)
        self.assertNotIn("note", entry)
        self.assertTrue(
            any(
                "Status changed to approved" in m
                for m in self.messages(records, logging.INFO)
            )
        )

    # (c)
    def test_c_409_with_empty_live_map_is_terminal(self):
        self.write_state(5)
        fake = FakeSeerr(
            ss.REQUEST_STATUS_APPROVED,
            post_error=(409, b'{"message":"Request is not pending"}'),
        )
        records = self.run_cycle(fake, {})
        self.assertEqual(fake.posts, [f"{SUB}/api/v1/request/{SUB_ID}/approve"])
        entry = self.sub_entry()
        self.assertEqual(entry["status"], ss.REQUEST_STATUS_APPROVED)
        self.assertTrue(entry["note"].startswith("subordinate_not_pending:"))
        self.assertEqual(self.messages(records, logging.WARNING), [])
        self.assertTrue(
            any(
                f"Skipped approve on {SUB_LABEL} request {SUB_ID}" in m
                for m in self.messages(records, logging.INFO)
            )
        )

        fake2 = FakeSeerr(ss.REQUEST_STATUS_APPROVED, post_error=(409, b""))
        self.run_cycle(fake2, {})
        self.assertEqual(fake2.posts, [])

    # (d)
    def test_d_500_leaves_state_and_warns_with_ids(self):
        self.write_state(1)
        fake = FakeSeerr(
            ss.REQUEST_STATUS_APPROVED,
            post_error=(500, b"Internal Server Error " + b"x" * 400),
        )
        records = self.run_cycle(fake, {SUB_ID: 1})
        self.assertEqual(len(fake.posts), 1)
        entry = self.sub_entry()
        self.assertEqual(entry["status"], 1)
        self.assertNotIn("note", entry)
        warnings = [
            m
            for m in self.messages(records, logging.WARNING)
            if "Failed to update request status" in m
        ]
        self.assertEqual(len(warnings), 1, warnings)
        w = warnings[0]
        for needle in (str(SUB_ID), str(PRIMARY_ID), "500", "approve", SUB_LABEL,
                       "Internal Server Error"):
            self.assertIn(needle, w)
        # Body is truncated to 200 characters.
        self.assertNotIn("x" * 200, w)

        # Still retryable: the next cycle POSTs again.
        fake2 = FakeSeerr(ss.REQUEST_STATUS_APPROVED)
        self.run_cycle(fake2, {SUB_ID: 1})
        self.assertEqual(len(fake2.posts), 1)

    # (e)
    def test_e_decline_skipped_when_subordinate_not_pending(self):
        self.assert_skip_cycle_then_idempotent(ss.REQUEST_STATUS_DECLINED, "decline")


class UpdateRequestStatusTest(unittest.TestCase):
    def test_return_values(self):
        with mock.patch.object(ss, "_seerr_req", return_value=None):
            self.assertEqual(ss._update_request_status(SUB, "k", 1, 2), "ok")
        with mock.patch.object(
            ss, "_seerr_req", side_effect=_http_error("u", 409)
        ):
            self.assertEqual(ss._update_request_status(SUB, "k", 1, 3), "conflict")
        with mock.patch.object(
            ss, "_seerr_req", side_effect=_http_error("u", 503, b"down")
        ), self.assertLogs("seerr-sync", level="WARNING"):
            self.assertEqual(ss._update_request_status(SUB, "k", 1, 2), "error")
        with mock.patch.object(
            ss, "_seerr_req", side_effect=OSError("connection refused")
        ), self.assertLogs("seerr-sync", level="WARNING"):
            self.assertEqual(ss._update_request_status(SUB, "k", 1, 2), "error")


if __name__ == "__main__":
    unittest.main()
