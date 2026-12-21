"""Fault injection for the isolated 6.1 run, at the checkpoint boundary used by Kafka tests."""

from quixstreams.internal_producer import InternalProducer

from src.processor.__main__ import main

commit = InternalProducer.commit_transaction


def abort(self, positions, *args, **kwargs):
    if any(tp.topic == "metar.raw" for tp in positions):
        assert self.flush(timeout=10) == 0
        self.abort_transaction(timeout=15)
        print(f"Aborted processor checkpoint for {positions}", flush=True)
        raise SystemExit(42)
    return commit(self, positions, *args, **kwargs)


InternalProducer.commit_transaction = abort
main()
