"""Collect jobs until a subject can fill a GPU pass or the wait expires."""

from collections import Counter
from time import monotonic


def collect_subject_batch(poll, prepare, *, poll_size, batch_size, wait_s, idle_wait_s, clock=monotonic):
    incoming = poll(1, idle_wait_s)
    if not incoming:
        return 0, []

    deadline = clock() + wait_s
    if poll_size > 1:  # Take work Kafka already has before deciding whether to wait.
        incoming.extend(poll(poll_size - 1, 0))

    work = []
    received = 0
    subject_counts = Counter()
    while incoming:
        received += len(incoming)
        for message in incoming:
            item = prepare(message)
            if item is not None:
                job, _, _ = item
                subject_counts[int(job["payload"]["subject"])] += 1
                work.append(item)

        remaining = deadline - clock()
        if received >= poll_size or remaining <= 0 or max(subject_counts.values(), default=0) >= batch_size:
            break
        incoming = poll(1, remaining)

    return received, work
