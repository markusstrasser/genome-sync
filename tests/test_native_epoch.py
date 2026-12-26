"""Keep signed withdrawal epochs across reservations, retirement and collection."""

from copy import deepcopy
from typing import Any

import pytest
from test_native_activation import (
    ASSAY,
    SAMPLE,
    held,
    make_delivery,
    package,
    plan,
    sync,
)
from test_sync_integration import _manifest, _write_results_withdrawal

from genome_sync.activation import claims_for, open_store, target
from genome_sync.controls import apply_control, enroll, initialize
from genome_sync.journal import Journal, epoch_floor, retired, stream, veto
from genome_sync.reader import Reader, verify
from genome_sync.storage import Refused, SnapshotStaleWithdrawn, sha


@pytest.mark.parametrize("restriction", ["claim", "minimum", "notice"])
def test_provisional_sample_can_only_change_before_denials(tmp_path, restriction):
    root = tmp_path.resolve()
    initialize(root, "tester", dry=False)
    store = Journal(root, "tester")
    with store.writer(), store.visibility(True):
        chain = store.replay()
        state = deepcopy(next(reversed(chain.values())))
        enroll(state, ASSAY, "typo")
        store.record(chain, state)
        corrected = enroll(state, ASSAY, SAMPLE)
        store.record(chain, state)
        assert next(reversed(store.replay().values()))["streams"][ASSAY]["sample_id"] == SAMPLE

        # A sample change and its first reservation cannot share one journal entry.
        forged = deepcopy(state)
        forged["streams"][ASSAY].update(
            sample_id="other",
            generation_floor=1,
            binding_sha256=sha(b"binding"),
            reserved={
                "sample_id": "other",
                "generation": 1,
                "authorized_at": "2026-01-01T00:00:00Z",
                "plan_sha256": plan(1),
                "completion_sha256": sha(b"completion"),
                "manifest_sha256": sha(b"manifest"),
            },
        )
        with pytest.raises(Refused, match="sample mismatch"):
            store.record(chain, forged)

        if restriction == "claim":
            corrected["withdrawals"]["entries"] = {"risk@1": "recalled"}
        elif restriction == "minimum":
            corrected["minimum_generation"] = 1
        else:
            notice = {
                "schema_version": "donor-results-withdrawal/v1",
                "donor_id": "tester",
                "assay_id": ASSAY,
                "sample_id": SAMPLE,
                "plan_sha256": plan(1),
                "status": "withdrawn",
                "reason": "recalled",
                "withdrawn_at": "2026-01-01T00:00:00Z",
                "replacement_plan_sha256": "",
            }
            apply_control(state, "tester", ASSAY, "_WITHDRAWN.json", notice, [])
        store.record(chain, state)
        with pytest.raises(Refused, match="sample mismatch"):
            enroll(state, ASSAY, "other")
        forged = deepcopy(state)
        forged["streams"][ASSAY]["sample_id"] = "other"
        with pytest.raises(Refused, match="sample mismatch"):
            store.record(chain, forged)
        replayed = next(reversed(store.replay().values()))
        assert replayed["streams"][ASSAY]["sample_id"] == SAMPLE
        if restriction == "claim":
            assert claims_for(replayed, SAMPLE)["entries"] == {"risk@1": "recalled"}
        elif restriction == "minimum":
            assert replayed["streams"][ASSAY]["minimum_generation"] == 1
        else:
            with pytest.raises(SnapshotStaleWithdrawn):
                veto(replayed, ASSAY, plan(1))


def test_signed_epoch_cannot_roll_back_after_retirement(fake_genome_sync, tmp_path):
    client, root = fake_genome_sync, fake_genome_sync.destination
    objects, doc, claim = make_delivery(tmp_path / "first")
    package(client, (objects, dict(doc, epoch=8), claim), 1)
    sync(client)
    original = _manifest(client)
    installed = target(root, ASSAY, original["active_results"][ASSAY])

    package(client, (objects, dict(doc, epoch=7), claim), 2)
    sync(client, fail="withdrawal epoch rollback")
    assert _manifest(client) == original
    assert held(root) == 1

    package(client, (objects, dict(doc, epoch=8), claim), 1)
    _write_results_withdrawal(client)
    other, second, item = make_delivery(tmp_path / "next", "other")
    package(client, (other, dict(second, epoch=7), item), 1, assay="other")
    sync(client, fail="withdrawal epoch rollback")
    latest = next(reversed(open_store(root).replay().values()))
    assert retired(latest) == {ASSAY}
    assert epoch_floor(latest, SAMPLE) == 8

    package(client, (other, dict(second, epoch=8), item), 1, assay="other")
    sync(client)
    assert not installed.exists()
    assert next(reversed(open_store(root).replay().values()))["streams"][ASSAY]["withdrawal_epoch"] == 8
    with Reader(root, "other") as pinned:
        package(client, (other, dict(second, epoch=9), item), 2, assay="other")
        sync(client)
        with pytest.raises(SnapshotStaleWithdrawn, match="withdrawal epoch"):
            pinned._check()
        # The old pin still fails. Querying reopens the verified replacement.
        assert pinned.query("SELECT 1 AS ok") == [{"ok": 1}]
        assert pinned._pins["other"].manifest["e_kernel"]["install"]["withdrawal_epoch"] == 9
    assert verify(root, "other")["generation"] == 2


def test_epochless_reservations_keep_their_original_anchor_and_denials(tmp_path):
    root = tmp_path.resolve()
    initialize(root, "tester", dry=False)
    store = Journal(root, "tester")
    with store.writer(), store.visibility(True):
        chain = store.replay()
        old = deepcopy(next(reversed(chain.values())))
        identity = {
            "sample_id": SAMPLE,
            "generation": 1,
            "authorized_at": "2026-01-01T00:00:00Z",
            "plan_sha256": plan(1),
            "completion_sha256": sha(b"old completion"),
            "manifest_sha256": sha(b"old manifest"),
        }
        prior: dict[str, Any] = {
            **stream(SAMPLE),
            "reserved": identity,
            "binding_sha256": sha(b"binding"),
            "generation_floor": 1,
        }
        prior["withdrawals"]["entries"] = {"risk@1": "withdrawn by publisher"}
        old["streams"][ASSAY] = prior
        anchor = store.record(chain, old)
        before = store.path.read_bytes()

        replacement = deepcopy(old)
        newer = replacement["streams"][ASSAY]
        newer.update(generation_floor=2, withdrawal_epoch=0)
        newer["reserved"].update(generation=2, plan_sha256=plan(2), authorized_at="2026-01-02T00:00:00Z")
        store.record(chain, replacement)
        replay = store.replay()
        assert store.path.read_bytes().startswith(before)
        assert "withdrawal_epoch" not in replay[anchor]["streams"][ASSAY]
        assert epoch_floor(next(reversed(replay.values())), SAMPLE) == 0
        assert next(reversed(replay.values()))["streams"][ASSAY]["withdrawals"] == prior["withdrawals"]
        del newer["withdrawal_epoch"]
        with pytest.raises(Refused, match="withdrawal epoch"):
            store.record(replay, replacement)
