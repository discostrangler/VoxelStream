"""Inject forged / broken events into study.events, for the illegal-events failure test.

    unknown_study         a well-formed DraftGenerated for a request nobody uploaded
    validated_no_upload   a StudyValidated for a request with no StudyUploaded
    bad_payload           a DraftGenerated whose payload misses required fields
    unparseable           bytes that are not JSON at all
Prints the request ids it used, as JSON.
"""
import json
import os
import sys
import uuid

from confluent_kafka import Producer

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "pipeline")]
import envelope as E  # noqa: E402
from common import PRODUCER_CONF, bootstrap  # noqa: E402

p = Producer({**PRODUCER_CONF, "bootstrap.servers": bootstrap()})
ids = {k: f"forged-{k}-{uuid.uuid4().hex[:6]}" for k in ["unknown_study", "validated_no_upload", "bad_payload", "unparseable"]}
gen = {"worker": "intruder", "gpu": "none", "draft": "forged", "gpu_seconds": 0.0, "batch_size": 1, "model_version": "mindllm-base"}
p.produce(E.TOPIC_EVENTS, key=ids["unknown_study"],
          value=E.dumps(E.make("DraftGenerated", ids["unknown_study"], gen, causation_id="nothing", producer="intruder")))
p.produce(E.TOPIC_EVENTS, key=ids["validated_no_upload"],
          value=E.dumps(E.make("StudyValidated", ids["validated_no_upload"], {"checks": []}, causation_id="nothing", producer="intruder")))
bad = E.make("DraftGenerated", ids["bad_payload"], gen, causation_id="nothing", producer="intruder")
bad["payload"] = {"worker": "intruder"}
p.produce(E.TOPIC_EVENTS, key=ids["bad_payload"], value=E.dumps(bad))
p.produce(E.TOPIC_EVENTS, key=ids["unparseable"], value=b"{this is not json")
p.flush(30)
print(json.dumps(ids))
