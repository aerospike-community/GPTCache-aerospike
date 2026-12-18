from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import Mock

import pytest

from test_aerospike_storage import (
    Record, Row, model, no_network_or_installs, queue, record_row, sdk, slots_row,
)


@pytest.fixture
def transactional(model):
    storage, session, module = model
    storage._sc = True
    events = []
    session.abort = Mock(return_value=storage._transport.AbortStatus.OK)
    session.commit = Mock(return_value=storage._transport.CommitStatus.OK)

    @contextmanager
    def transaction():
        events.append("begin")
        try:
            yield session
        except BaseException:
            events.append("abort")
            raise
        else:
            events.append("commit")

    session.transaction = Mock(side_effect=transaction)
    return storage, session, module, events


def test_sc_batch_is_one_transaction_including_initial_session(transactional):
    storage, session, module, events = transactional
    queue(session, slots_row(storage, "qid", None, None, 1),
          Row(storage._key("q", 1)),
          slots_row(storage, "sid", None, None, 1),
          Row(storage._key("q", 1)), Row(storage._key("s", 1)))
    assert storage.batch_insert([module.CacheData("q", "a", session_id="chat")]) == [1]
    assert events == ["begin", "commit"]
    assert all(name != "with_txn" for b in session.executed for name, _ in b.calls)
    assert not any(name == "add" and args[0] == "adm"
                   for b in session.executed for name, args in b.calls)


@pytest.mark.parametrize("vector_failure", [False, True])
def test_sc_initialization_refuses_nonempty_or_failed_vector_inventory(transactional, vector_failure):
    storage, session, module, events = transactional
    storage._boot = None
    storage._active = False
    item = storage._sdk.DataSet.of(storage.namespace, "gptc_v").id(
        module._json(["gptc", 1, storage.cache_scope, "v", 1]))
    row = (Row(item, result_code=module_code("PARAMETER_ERROR")) if vector_failure
           else Row(item, Record({"scope": storage.cache_scope})))
    queue(session, Row(storage._key("root"), result_code=module_code("KEY_NOT_FOUND_ERROR")),
          [], [], [], row)
    with pytest.raises(module.AerospikeStorageError) as error:
        storage._create_sc_scope()
    assert error.value.phase == "ABORTED_TRANSACTION"
    assert "existing vectors" in str(error.value.__cause__)
    assert events == ["begin", "abort"]
    assert storage._boot is None and not storage._active
    vector_query = session.executed[-1]
    assert vector_query.target.set_name == "gptc_v"
    assert ("with_txn", (None,)) in vector_query.calls
    assert ("where", (storage._eq("scope", storage.cache_scope),)) in vector_query.calls
    assert not any(name == "insert" for b in session.executed for name, _ in b.calls)


def test_sc_batch_aborts_on_later_record_failure(transactional):
    storage, session, module, events = transactional
    queue(session, slots_row(storage, "qid", None, None, 2),
          [Row(storage._key("q", 1), index=0),
           Row(storage._key("q", 2), index=1, result_code=module_code("RECORD_TOO_BIG"))])
    with pytest.raises(module.AerospikeStorageError):
        storage.batch_insert([module.CacheData("q", "a"), module.CacheData("q2", "a2")])
    assert events == ["begin", "abort"]


@pytest.mark.parametrize("code", ["MRT_BLOCKED", "MRT_VERSION_MISMATCH"])
def test_sc_allocator_conflict_retries_a_fresh_transaction(transactional, monkeypatch, code):
    storage, session, module, events = transactional
    monkeypatch.setattr(module.time, "sleep", Mock())
    queue(session, Row(storage._key("qid"), result_code=module_code(code)),
          slots_row(storage, "qid", None, None, 1), Row(storage._key("q", 1)))
    assert storage.batch_insert(iter([module.CacheData("q", "a")])) == [1]
    assert events == ["begin", "abort", "begin", "commit"]
    assert storage._transaction_session.get() is None


def test_sc_direct_sdk_conflict_is_retryable_only_after_confirmed_abort(transactional, monkeypatch):
    from test_aerospike_storage import SDKError

    storage, session, module, events = transactional
    monkeypatch.setattr(module.time, "sleep", Mock())
    session.results.append(SDKError(module_code("MRT_BLOCKED")))
    queue(session, slots_row(storage, "qid", None, None, 1), Row(storage._key("q", 1)))
    assert storage.batch_insert([module.CacheData("q", "a")]) == [1]
    assert events == ["begin", "abort", "begin", "commit"]


def test_sc_batch_conflict_after_acknowledgment_retries_all_inputs(transactional, monkeypatch):
    storage, session, module, events = transactional
    monkeypatch.setattr(module.time, "sleep", Mock())
    queue(session, slots_row(storage, "qid", None, None, 2),
          [Row(storage._key("q", 1), index=0),
           Row(storage._key("q", 2), index=1, result_code=module_code("MRT_BLOCKED"))],
          slots_row(storage, "qid", None, None, 2),
          [Row(storage._key("q", 1), index=0), Row(storage._key("q", 2), index=1)])
    assert storage.batch_insert(all_data=iter([
        module.CacheData("q", "a"), module.CacheData("q2", "a2")])) == [1, 2]
    assert events == ["begin", "abort", "begin", "commit"]


def test_sc_conflict_retry_is_bounded(transactional, monkeypatch):
    storage, session, module, events = transactional
    monkeypatch.setattr(module.time, "sleep", Mock())
    for _ in range(32):
        queue(session, Row(storage._key("qid"), result_code=module_code("MRT_BLOCKED")))
    with pytest.raises(module.AerospikeStorageError) as error:
        storage.batch_insert([module.CacheData("q", "a")])
    assert error.value.phase == "ABORTED_TRANSACTION"
    assert error.value.retryable
    assert events == ["begin", "abort"] * 32


def test_sc_conflict_retry_respects_time_budget(transactional, monkeypatch):
    storage, session, module, events = transactional
    monkeypatch.setattr(module.time, "monotonic", Mock(side_effect=[0, 100]))
    monkeypatch.setattr(module.time, "sleep", Mock())
    queue(session, Row(storage._key("qid"), result_code=module_code("MRT_BLOCKED")))
    with pytest.raises(module.AerospikeStorageError):
        storage.batch_insert([module.CacheData("q", "a")])
    assert events == ["begin", "abort"]
    module.time.sleep.assert_not_called()


def test_sc_unconfirmed_abort_is_never_retried(transactional):
    storage, session, module, events = transactional
    session.abort.return_value = storage._transport.AbortStatus.ROLL_BACK_ABANDONED
    queue(session, Row(storage._key("qid"), result_code=module_code("MRT_BLOCKED")))
    with pytest.raises(module.AerospikeStorageError) as error:
        storage.batch_insert([module.CacheData("q", "a")])
    assert error.value.phase == "UNKNOWN_TRANSACTION"
    assert session.transaction.call_count == 1
    assert storage._transaction_session.get() is None


def test_sc_unconfirmed_commit_is_never_retried(transactional):
    storage, session, module, events = transactional
    session.commit.return_value = storage._transport.CommitStatus.ROLL_FORWARD_ABANDONED
    queue(session, slots_row(storage, "qid", None, None, 1), Row(storage._key("q", 1)))
    with pytest.raises(module.AerospikeStorageError) as error:
        storage.batch_insert([module.CacheData("q", "a")])
    assert error.value.phase == "UNKNOWN_TRANSACTION"
    assert session.transaction.call_count == 1
    assert storage._transaction_session.get() is None


@pytest.mark.parametrize("failure", ["uncertain", "mismatched", "terminal"])
def test_sc_conflict_does_not_hide_other_batch_failures(transactional, failure):
    from test_aerospike_storage import SDKError

    storage, session, module, events = transactional
    code = module_code("MRT_BLOCKED")
    other = (Row(storage._key("q", 2), index=1, result_code=code, in_doubt=True)
             if failure == "uncertain" else
             Row(storage._key("q", 2), index=1, result_code=code,
                 exception=SDKError(module_code("PARAMETER_ERROR")))
             if failure == "mismatched" else
             Row(storage._key("q", 2), index=1, result_code=module_code("RECORD_TOO_BIG")))
    queue(session, slots_row(storage, "qid", None, None, 2),
          [Row(storage._key("q", 1), index=0, result_code=code), other])
    with pytest.raises(module.AerospikeStorageError):
        storage.batch_insert([module.CacheData("q", "a"), module.CacheData("q2", "a2")])
    assert events == ["begin", "abort"]


def module_code(name):
    from test_aerospike_storage import Code
    return getattr(Code, name)


def test_sc_session_failure_aborts_without_leaking_admission(transactional):
    storage, session, module, events = transactional
    queue(session, slots_row(storage, "sid", None, None, 1),
          Row(storage._key("q", 1)), RuntimeError("child failed"))
    with pytest.raises(module.AerospikeStorageError):
        storage.add_session(1, "chat", "q")
    assert events == ["begin", "abort"]
    assert len(session.executed) == 3


def test_sc_query_in_transaction_rereads_enumerated_keys(transactional):
    storage, session, module, events = transactional
    queue(session, [record_row(storage, "s", 1)],
          Row(storage._key("s", 1), result_code=module_code("KEY_NOT_FOUND_ERROR")))
    with storage._transaction():
        assert storage.list_sessions(key=1) == []
    assert events == ["begin", "commit"]
    assert len(session.executed) == 2


def test_sc_commit_failure_is_not_retried_or_reported_as_success(transactional):
    storage, session, module, events = transactional

    @contextmanager
    def failed_commit():
        yield session
        raise RuntimeError("commit outcome unknown")

    session.transaction.side_effect = failed_commit
    queue(session, slots_row(storage, "qid", None, None, 1),
          Row(storage._key("q", 1)))
    with pytest.raises(module.AerospikeStorageError) as error:
        storage.batch_insert([module.CacheData("q", "a")])
    assert error.value.phase == "UNKNOWN_TRANSACTION"
    assert session.transaction.call_count == 1
    assert storage._transaction_session.get() is None


def test_sc_validation_errors_remain_value_errors_and_do_not_write(transactional):
    storage, session, module, events = transactional
    with pytest.raises(ValueError):
        storage.batch_insert([module.CacheData("q", module.Answer(object()))])
    assert not session.executed
    assert events == ["begin", "abort"]


def test_sc_successful_abort_is_distinguished_from_uncertain_abort(transactional):
    storage, session, module, events = transactional
    queue(session, slots_row(storage, "sid", None, None, 1),
          Row(storage._key("q", 1)), RuntimeError("child failed"))
    with pytest.raises(module.AerospikeStorageError) as error:
        storage.add_session(1, "chat", "q")
    assert error.value.phase == "ABORTED_TRANSACTION"
    assert error.value.identity == (1, 1)
    assert events == ["begin", "abort"]


def test_sc_abort_failure_is_not_claimed_to_be_rolled_back(transactional):
    storage, session, module, events = transactional

    @contextmanager
    def failed_abort():
        try:
            yield session
        except BaseException:
            raise RuntimeError("abort outcome unknown")

    session.transaction.side_effect = failed_abort
    queue(session, slots_row(storage, "sid", None, None, 1),
          Row(storage._key("q", 1)), RuntimeError("child failed"))
    with pytest.raises(module.AerospikeStorageError) as error:
        storage.add_session(1, "chat", "q")
    assert error.value.phase == "UNKNOWN_TRANSACTION"
    assert session.transaction.call_count == 1
    assert storage._transaction_session.get() is None


@pytest.mark.parametrize("mode", [None, "unknown"])
def test_unverified_consistency_mode_never_silently_disables_mrt(model, mode):
    storage, session, module = model
    command = "get-config:context=namespace;id=explicit-ns"
    body = "default-read-touch-ttl-pct=0"
    if mode is not None:
        body += ";strong-consistency=" + mode
    session.configuration.values[command]["n"][command] = body
    with pytest.raises(module.AerospikeStorageError, match="consistency mode"):
        storage._configuration()
    assert not session.executed


def test_sc_lightweight_enumeration_projects_no_payload_and_closes_stream(transactional):
    from test_aerospike_storage import Record

    storage, session, module, events = transactional
    queue(session, Row(storage._key("q", 1), Record(
        dict(fmt=1, scope=storage.cache_scope, qid=1, state=0))))
    assert storage.get_ids(deleted=False) == [1]
    assert ("bins", (["fmt", "scope", "qid", "state"],)) in session.executed[0].calls
    assert not events


@pytest.mark.parametrize("missing", ["root", "qid", "sid", "rid"])
def test_sc_existing_history_is_never_backfilled(transactional, missing):
    storage, session, module, events = transactional
    command = "get-config:context=namespace;id=explicit-ns"
    session.configuration.values[command]["n"][command] = (
        "default-read-touch-ttl-pct=0;strong-consistency=true")
    if missing == "root":
        queue(session, Row(storage._key("root"), result_code=module_code("KEY_NOT_FOUND_ERROR")))
    else:
        queue(session, record_row(storage, "root"))
        for kind in ("qid", "sid", "rid"):
            if kind == missing:
                queue(session, Row(storage._key(kind), result_code=module_code("KEY_NOT_FOUND_ERROR")))
                break
            queue(session, record_row(storage, kind))
    with pytest.raises(module.AerospikeStorageError):
        storage.create()
    assert events == ["begin", "abort"]
    assert not storage._active
    assert all(name not in ("put", "add", "delete_record")
               for builder in session.executed for name, _ in builder.calls)


def test_sc_absent_root_with_orphan_allocator_refuses_initialization(transactional):
    storage, session, module, events = transactional
    storage._boot = None
    command = "get-config:context=namespace;id=explicit-ns"
    session.configuration.values[command]["n"][command] = (
        "default-read-touch-ttl-pct=0;strong-consistency=true")
    queue(session, Row(storage._key("root"), result_code=module_code("KEY_NOT_FOUND_ERROR")),
          [], [], [], [], Row(storage._key("qid")))
    with pytest.raises(module.AerospikeStorageError):
        storage.create()
    assert storage._boot is None
    assert events == ["begin", "abort"]
    assert all(name not in ("put", "add", "delete_record")
               for builder in session.executed for name, _ in builder.calls)


def test_shared_provider_abort_cannot_reset_another_threads_scope_state(transactional):
    storage, session, module, events = transactional
    storage._boot, storage._active = None, False
    entered, release, second_started, committed = Event(), Event(), Event(), Event()
    boot = "00000000-0000-4000-8000-000000000002"

    def abort():
        storage._boot, storage._active = "uncommitted", True
        entered.set()
        assert release.wait(5)
        raise module.AerospikeStorageError("abort this transaction")

    def activate():
        storage._boot, storage._active = boot, True
        committed.set()

    def concurrent_activation():
        second_started.set()
        storage._run_atomic(activate)

    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(storage._run_atomic, abort)
        try:
            assert entered.wait(5)
            second = executor.submit(concurrent_activation)
            assert second_started.wait(5)
            assert not committed.wait(0.1)
        finally:
            release.set()
        with pytest.raises(module.AerospikeStorageError):
            first.result(timeout=5)
        second.result(timeout=5)
    assert (storage._boot, storage._active) == (boot, True)
    assert events == ["begin", "abort", "begin", "commit"]


@pytest.mark.parametrize("outcome", ["commit", "abort"])
def test_shared_provider_ready_waits_for_scope_transaction_to_settle(transactional, outcome):
    storage, session, module, events = transactional
    storage._active = False
    original_boot = storage._boot
    boot = "00000000-0000-4000-8000-000000000002"
    entered, release, checking, checked = Event(), Event(), Event(), Event()
    finalizer = getattr(session, outcome)
    status = finalizer.return_value

    def settle():
        entered.set()
        assert release.wait(5)
        return status

    finalizer.side_effect = settle

    def activate():
        storage._boot, storage._active = boot, True
        if outcome == "abort":
            raise module.AerospikeStorageError("abort scope activation")

    def check_ready():
        checking.set()
        try:
            storage._ready()
            return storage._boot, storage._active
        finally:
            assert storage._transaction_session.get() is None
            checked.set()

    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(storage._run_atomic, activate)
        try:
            assert entered.wait(5)
            second = executor.submit(check_ready)
            assert checking.wait(5)
            assert not checked.wait(0.1)
        finally:
            release.set()
        if outcome == "commit":
            first.result(timeout=5)
            assert second.result(timeout=5) == (boot, True)
        else:
            with pytest.raises(module.AerospikeStorageError) as error:
                first.result(timeout=5)
            assert error.value.phase == "ABORTED_TRANSACTION"
            with pytest.raises(module.AerospikeStorageError, match="validated ACTIVE metadata"):
                second.result(timeout=5)
            assert (storage._boot, storage._active) == (original_boot, False)
    assert events == ["begin", outcome]
    assert storage._transaction_session.get() is None


@pytest.fixture(params=["offline", "released"])
def public_transactional(request, monkeypatch):
    if request.param == "released":
        from importlib import metadata

        try:
            sdk_version = metadata.version("aerospike-sdk")
        except metadata.PackageNotFoundError:
            pytest.skip("Optional Aerospike SDK wheel is not installed")
        if sdk_version not in ("1.0.0", "1.1.0"):
            pytest.skip("Requires a supported public Aerospike SDK release")
        # Import the wheel enum before the transactional fixture installs its SDK doubles.
        from aerospike_sdk import TxnStatus
    else:
        from enum import Enum

        TxnStatus = Enum("TxnStatus", {
            name: name.lower() for name in (
                "COMMITTED", "ALREADY_COMMITTED", "ROLL_FORWARD_CLOSE_ABANDONED",
                "ABORTED", "ALREADY_ABORTED", "ROLL_BACK_CLOSE_ABANDONED", "ROLL_BACK_ABANDONED",
            )
        })

    storage, session, module, events = request.getfixturevalue("transactional")
    monkeypatch.setattr(storage._sdk, "TxnStatus", TxnStatus, raising=False)
    session.commit.return_value = TxnStatus.COMMITTED
    session.abort.return_value = TxnStatus.ABORTED
    return storage, session, module, events, TxnStatus


@pytest.mark.parametrize("status_name", [
    "COMMITTED", "ALREADY_COMMITTED", "ROLL_FORWARD_CLOSE_ABANDONED",
])
def test_sc_public_commit_confirms_rolled_forward_writes(public_transactional, status_name):
    storage, session, _, events, statuses = public_transactional
    session.commit.return_value = getattr(statuses, status_name)
    operation = Mock(return_value="result")
    assert storage._run_atomic(operation) == "result"
    assert events == ["begin", "commit"]
    operation.assert_called_once_with()
    session.commit.assert_called_once_with()
    session.abort.assert_not_called()
    assert storage._transaction_session.get() is None


@pytest.mark.parametrize("status_name", [
    "ABORTED", "ALREADY_ABORTED", "ROLL_BACK_CLOSE_ABANDONED",
])
def test_sc_public_abort_allows_conflict_retry_after_rollback(public_transactional, monkeypatch, status_name):
    from test_aerospike_storage import SDKError

    storage, session, module, events, statuses = public_transactional
    monkeypatch.setattr(module.time, "sleep", Mock())
    session.abort.return_value = getattr(statuses, status_name)
    operation = Mock(side_effect=[SDKError(module_code("MRT_BLOCKED")), "result"])
    assert storage._run_atomic(operation) == "result"
    assert events == ["begin", "abort", "begin", "commit"]
    assert operation.call_count == 2
    session.abort.assert_called_once_with()
    assert storage._transaction_session.get() is None


def test_sc_public_cleanup_only_abort_preserves_operation_exception(public_transactional):
    storage, session, _, _, statuses = public_transactional
    session.abort.return_value = statuses.ROLL_BACK_CLOSE_ABANDONED
    failure = ValueError("invalid operation")
    operation = Mock(side_effect=failure)
    with pytest.raises(ValueError) as error:
        storage._run_atomic(operation)
    assert error.value is failure
    operation.assert_called_once_with()
    session.abort.assert_called_once_with()
    assert storage._transaction_session.get() is None


@pytest.mark.parametrize("finalizer, outcome", [
    ("commit", "wrong_direction"), ("commit", "string"), ("commit", "native"), ("commit", "exception"),
    ("abort", "deferred_rollback"), ("abort", "wrong_direction"), ("abort", "string"), ("abort", "native"),
    ("abort", "exception"), ("abort", "same_exception"),
])
def test_sc_public_unconfirmed_finalization_is_never_replayed(public_transactional, finalizer, outcome):
    from test_aerospike_storage import SDKError

    storage, session, module, _, statuses = public_transactional
    failure = SDKError(module_code("MRT_BLOCKED")) if finalizer == "abort" else None
    operation = Mock(side_effect=failure)
    finalize = getattr(session, finalizer)
    cause = None
    if outcome in ("exception", "same_exception"):
        cause = failure if outcome == "same_exception" else RuntimeError("finalization failed")
        finalize.side_effect = cause
    else:
        finalize.return_value = {
            "deferred_rollback": statuses.ROLL_BACK_ABANDONED,
            "wrong_direction": statuses.COMMITTED if finalizer == "abort" else statuses.ABORTED,
            "string": statuses.ABORTED.value if finalizer == "abort" else statuses.COMMITTED.value,
            "native": (storage._transport.AbortStatus.OK if finalizer == "abort"
                       else storage._transport.CommitStatus.OK),
        }[outcome]
    with pytest.raises(module.AerospikeStorageError) as error:
        storage._run_atomic(operation)
    assert error.value.phase == "UNKNOWN_TRANSACTION"
    assert not error.value.retryable
    if cause is not None:
        assert error.value.__cause__ is cause
    else:
        assert str(error.value.__cause__) == "Transaction {} was not confirmed".format(finalizer)
    operation.assert_called_once_with()
    session.transaction.assert_called_once_with()
    finalize.assert_called_once_with()
    assert storage._transaction_session.get() is None
