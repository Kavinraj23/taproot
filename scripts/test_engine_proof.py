"""Unit tests for the M6 proof's verdict (python -m unittest scripts/test_engine_proof.py)."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))

from engine_proof import blind_seconds, quiet, stamp_s, verdict  # noqa: E402

FLAG_ON = 1000.0


def inc(id_, cause, opened, since=None, confidence="medium", explains=()):
    return {"id": id_, "cause": cause, "created_at": FLAG_ON + opened,
            "started_at": FLAG_ON + (opened if since is None else since),
            "confidence": confidence, "explains": list(explains)}


class VerdictTest(unittest.TestCase):
    # V1: the expected cause is named; times are measured from the flag.
    def test_named(self):
        v = verdict("kafka", FLAG_ON, [inc(6, "kafka", 75, since=20, explains=["fraud-detection", "order-auditor"])])
        self.assertTrue(v["ok"])
        self.assertEqual(v["incident"], 6)
        self.assertEqual(v["opened_after_s"], 75)
        self.assertEqual(v["sick_after_s"], 20)
        self.assertEqual(v["confidence"], "medium")
        self.assertEqual(v["explains"], ["fraud-detection", "order-auditor"])
        self.assertEqual(v["problems"], [])
        self.assertEqual(v["notes"], [])

    # V2: nothing names the expected cause.
    def test_not_named(self):
        v = verdict("email", FLAG_ON, [])
        self.assertFalse(v["ok"])
        self.assertIn("not named", v["problems"][0])
        v = verdict("ad", FLAG_ON, [inc(7, "frontend", 60)])
        self.assertFalse(v["ok"])
        self.assertIn("not named", v["problems"][0])

    # V3: another incident blames a component the expected cause explains: a symptom named as a cause.
    def test_symptom_blamed(self):
        v = verdict("kafka", FLAG_ON, [inc(6, "kafka", 75, explains=["fraud-detection"]),
                                       inc(7, "fraud-detection", 90)])
        self.assertFalse(v["ok"])
        self.assertTrue(any("symptom" in p and "fraud-detection" in p for p in v["problems"]), v["problems"])

    # V4: an unrelated incident (off the expected path) is reported, not failed.
    def test_unrelated_is_a_note(self):
        v = verdict("kafka", FLAG_ON, [inc(6, "kafka", 75, explains=["fraud-detection"]),
                                       inc(8, "recommendation", 400)])
        self.assertTrue(v["ok"])
        self.assertEqual(len(v["notes"]), 1)
        self.assertIn("recommendation", v["notes"][0])

    # The earliest incident for the expected cause is the one judged, if there are two.
    def test_first_of_two(self):
        v = verdict("ad", FLAG_ON, [inc(9, "ad", 300), inc(6, "ad", 80)])
        self.assertEqual(v["incident"], 6)


class QuietTest(unittest.TestCase):
    # Q1: the control drill (a restart, no flag) passes when nothing blames email.
    def test_quiet(self):
        v = quiet("email", [])
        self.assertTrue(v["ok"])
        self.assertEqual(v["problems"], [])

    # Q2: an email incident with no fault injected is a false alarm.
    def test_false_alarm(self):
        v = quiet("email", [inc(10, "email", 600)])
        self.assertFalse(v["ok"])
        self.assertIn("no fault injected", v["problems"][0])
        self.assertEqual(v["incident"], 10)

    # Q3: other incidents are notes, as in a drill.
    def test_others_are_notes(self):
        v = quiet("email", [inc(11, "recommendation", 300)])
        self.assertTrue(v["ok"])
        self.assertIn("recommendation", v["notes"][0])


class BlindSeconds(unittest.TestCase):
    LOG = "\n".join([
        "2026-12-25T19:13:59.1Z x engine: checking every 30s over the last 15m0s",
        "2026-12-25T19:14:00.1Z x engine: check failed, nothing stored, will retry: group is Empty",
        "2026-12-25T19:14:30.1Z x engine: check failed, nothing stored, will retry: waiting for stragglers",
        "2026-12-25T19:15:00.1Z x engine: checks working again",
        "2026-12-25T19:20:00.1Z x engine: check failed, nothing stored, will retry: no such host",
    ])

    def at(self, hms):
        return stamp_s("2026-12-25T%s.0Z" % hms)

    def test_counts_only_failing_time_in_the_window(self):
        self.assertEqual(blind_seconds(self.LOG, self.at("19:13:00"), self.at("19:19:00")), 60)
        self.assertEqual(blind_seconds(self.LOG, self.at("19:14:40"), self.at("19:19:00")), 20)
        self.assertEqual(blind_seconds(self.LOG, self.at("19:16:00"), self.at("19:19:00")), 0)

    def test_still_failing_counts_to_the_end(self):
        self.assertEqual(blind_seconds(self.LOG, self.at("19:19:00"), self.at("19:50:00")), 1800)


if __name__ == "__main__":
    unittest.main()
