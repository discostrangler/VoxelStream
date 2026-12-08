"""Exercise the worker's batching deadline with a deterministic Kafka arrival schedule."""

from collections import deque
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from batch_window import collect_subject_batch  # noqa: E402


class Arrivals:
    def __init__(self, *messages):
        self.pending = deque(messages)
        self.now = 0

    def poll(self, size, timeout):
        deadline = self.now + timeout
        received = []
        while len(received) < size and self.pending and self.pending[0][0] <= deadline:
            arrival, message = self.pending.popleft()
            self.now = max(self.now, arrival)
            received.append(message)
        if len(received) < size:
            self.now = deadline
        return received

    def collect(self, poll_size=8, wait_s=0.025):
        def prepare(message):
            if message is None:
                return None
            return {"payload": {"subject": message}}, "offset", "scan"

        received, work = collect_subject_batch(self.poll, prepare, poll_size=poll_size, batch_size=2,
                                               wait_s=wait_s, idle_wait_s=0.05, clock=lambda: self.now)
        return received, [job["payload"]["subject"] for job, _, _ in work]


class BatchWindowTests(unittest.TestCase):
    def test_dispatches_when_a_subject_is_full(self):
        arrivals = Arrivals((0, 1), (0, 2), (0.014, 1), (0.018, 2))
        self.assertEqual(arrivals.collect(), (3, [1, 2, 1]))
        self.assertAlmostEqual(arrivals.now, 0.014)
        self.assertEqual(arrivals.pending[0], (0.018, 2))

    def test_deadline_starts_at_first_message_and_does_not_slide(self):
        arrivals = Arrivals((0.040, 1), (0.060, 2), (0.066, 1))
        self.assertEqual(arrivals.collect(), (2, [1, 2]))
        self.assertAlmostEqual(arrivals.now, 0.065)
        self.assertEqual(arrivals.collect(), (1, [1]))

    def test_drains_ready_jobs_and_respects_poll_limit(self):
        arrivals = Arrivals((0, 1), (0, 2), (0, 3), (0, 4), (0, 5))
        self.assertEqual(arrivals.collect(poll_size=4), (4, [1, 2, 3, 4]))
        self.assertEqual(arrivals.now, 0)
        self.assertEqual(len(arrivals.pending), 1)

    def test_skipped_messages_count_toward_poll_limit_but_not_batch_size(self):
        arrivals = Arrivals((0, 1), (0, None), (0.014, 1), (0.018, 2))
        self.assertEqual(arrivals.collect(poll_size=3), (3, [1, 1]))
        self.assertAlmostEqual(arrivals.now, 0.014)

    def test_zero_wait_and_empty_polls(self):
        arrivals = Arrivals((0, 1), (0, 2), (0.002, 1))
        self.assertEqual(arrivals.collect(wait_s=0), (2, [1, 2]))
        self.assertEqual(arrivals.now, 0)
        self.assertEqual(Arrivals().collect(), (0, []))


if __name__ == "__main__":
    unittest.main()
