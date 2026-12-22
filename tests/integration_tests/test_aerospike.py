"""Live Aerospike integration tests for explicitly owned deployments."""

from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import os
from pathlib import Path
import time
import uuid

import numpy as np
import pytest


@pytest.fixture
def sc_storage(request):
    path = os.environ.get("GPTCACHE_AEROSPIKE_SC_TEST_CONFIG")
    if not path:
        if request.config.getoption("--aerospike-mandatory-live"):
            pytest.fail("Supply GPTCACHE_AEROSPIKE_SC_TEST_CONFIG for an owned SC test server")
        pytest.skip("No explicitly configured SC test server")
    if importlib.util.find_spec("aerospike_sdk") is None:
        if request.config.getoption("--aerospike-mandatory-live"):
            pytest.fail("Mandatory SC tests require the optional aerospike-sdk")
        pytest.skip("Optional aerospike-sdk is not installed")
    from aerospike_sdk.sync import ClusterDefinition
    from gptcache.manager import CacheBase

    config = json.loads(Path(path).read_text())
    storage = CacheBase(
        "aerospike", cluster_definition=ClusterDefinition(config["host"], config["port"]),
        namespace=config["namespace"], cache_scope="sc_test_" + uuid.uuid4().hex,
    )
    try:
        storage.create()
        assert storage._sc, "This suite requires an SC namespace with MRT"
        yield storage, config, storage._caller
    finally:
        storage.close()


class TestSCVector:
    """Strong-consistency, transaction, and native-vector cases."""

    def test_sc_self_initialization_reopen_and_atomic_initial_sessions(self, sc_storage):
        from aerospike_sdk.sync import ClusterDefinition
        from gptcache.manager import CacheBase
        from gptcache.manager.scalar_data.base import CacheData

        storage, config, behavior = sc_storage
        ids = storage.batch_insert([
            CacheData("first", "a", session_id="chat"),
            CacheData("second", "b", session_id="chat"),
        ])
        assert ids == [1, 2]
        other = CacheBase(
            "aerospike", cluster_definition=ClusterDefinition(config["host"], config["port"]),
            namespace=config["namespace"], cache_scope=storage.cache_scope, behavior=behavior)
        try:
            assert other.count() == 2
            assert other._boot == storage._boot
            assert sorted(row.question_id for row in other.list_sessions("chat")) == ids
            assert other.batch_insert([CacheData("third", "c")]) == [3]
        finally:
            other.close()


    @pytest.mark.parametrize("failure", ["payload", "initial_session"])
    def test_sc_batch_failure_rolls_back_questions_sessions_and_allocators(self, sc_storage, failure):
        from gptcache.manager.scalar_data.aerospike_storage import AerospikeStorageError
        from gptcache.manager.scalar_data.base import CacheData

        storage, _, _ = sc_storage
        oversized = "x" * (9 * 1024 * 1024)
        data = (CacheData(oversized, "a") if failure == "payload" else
                CacheData("second", "a", session_id=oversized))
        with pytest.raises(AerospikeStorageError):
            storage.batch_insert([CacheData("first", "a", session_id="chat"), data])
        assert storage.count(is_all=True) == 0
        assert storage.list_sessions() == []
        assert storage._read("qid")[1]["hi"] == 0
        assert storage._read("sid")[1]["hi"] == 0
        assert storage.batch_insert([CacheData("after abort", "a", session_id="chat")]) == [1]


    def test_sc_touch_rolls_back_if_session_enumeration_fails(self, sc_storage, monkeypatch):
        from gptcache.manager.scalar_data.aerospike_storage import AerospikeStorageError
        from gptcache.manager.scalar_data.base import CacheData

        storage, _, _ = sc_storage
        qid = storage.batch_insert([CacheData("q", "a")])[0]
        accessed = storage._read("q", qid)[1]["last_access"]
        original = storage._scan

        def fail(kind, *predicates):
            if kind == "s":
                raise AerospikeStorageError("injected session query failure")
            return original(kind, *predicates)

        monkeypatch.setattr(storage, "_scan", fail)
        with pytest.raises(AerospikeStorageError):
            storage.get_data_by_id(qid)
        assert storage._read("q", qid)[1]["last_access"] == accessed


    def test_sc_report_failure_rolls_back_report_allocator(self, sc_storage):
        from gptcache.manager.scalar_data.aerospike_storage import AerospikeStorageError

        storage, _, _ = sc_storage
        with pytest.raises(AerospikeStorageError):
            storage.report_cache("q", "cached", 1, "x" * (9 * 1024 * 1024), 0.9, 0.1)
        assert storage._read("rid")[1]["hi"] == 0
        assert storage._scan("r") == []
        storage.report_cache("q", "cached", 1, "answer", 0.9, 0.1)
        assert storage._read("rid")[1]["hi"] == 1
        assert len(storage._scan("r")) == 1


    def test_sc_association_delete_failure_rolls_back_earlier_deletion(self, sc_storage, monkeypatch):
        from gptcache.manager.scalar_data.aerospike_storage import AerospikeStorageError
        from gptcache.manager.scalar_data.base import CacheData

        storage, _, _ = sc_storage
        storage.batch_insert([CacheData("first", "a", session_id="chat"),
                              CacheData("second", "b", session_id="chat")])
        ids = sorted(row.id for row in storage.list_sessions("chat"))
        original = storage._delete_child

        def fail(sid):
            if sid == ids[1]:
                raise AerospikeStorageError("injected second association deletion failure")
            return original(sid)

        monkeypatch.setattr(storage, "_delete_child", fail)
        with pytest.raises(AerospikeStorageError):
            storage.delete_session(ids)
        assert sorted(row.id for row in storage.list_sessions("chat")) == ids


    def test_sc_purge_rolls_back_the_whole_call(self, sc_storage, monkeypatch):
        from gptcache.manager.scalar_data.aerospike_storage import AerospikeStorageError
        from gptcache.manager.scalar_data.base import CacheData

        storage, _, _ = sc_storage
        ids = storage.batch_insert([
            CacheData("first", "a", session_id="chat"),
            CacheData("second", "b", session_id="chat")])
        storage.mark_deleted(ids)
        original = storage._purge_parent
        calls = []

        def fail_second(qid):
            calls.append(qid)
            if len(calls) == 2:
                raise AerospikeStorageError("injected second-parent failure")
            original(qid)

        monkeypatch.setattr(storage, "_purge_parent", fail_second)
        with pytest.raises(AerospikeStorageError):
            storage.clear_deleted_data()
        assert len(calls) == 2
        assert set(storage.get_ids(deleted=True)) == set(ids)
        assert len(storage.list_sessions("chat")) == 2
        monkeypatch.setattr(storage, "_purge_parent", original)
        storage.clear_deleted_data()
        assert storage.count(is_all=True) == 0
        assert storage.list_sessions() == []


    def test_sc_concurrent_append_and_purge_never_leave_orphaned_sessions(self, sc_storage):
        from gptcache.manager.scalar_data.aerospike_storage import AerospikeStorageError
        from gptcache.manager.scalar_data.base import CacheData

        storage, _, _ = sc_storage
        qid = storage.batch_insert([CacheData("q", "a")])[0]

        def append():
            try:
                storage.add_session(qid, "chat", "q")
            except AerospikeStorageError:
                pass

        def purge():
            try:
                storage.mark_deleted([qid])
                storage.clear_deleted_data()
            except AerospikeStorageError:
                pass

        with ThreadPoolExecutor(max_workers=4) as executor:
            list(executor.map(lambda fn: fn(), [append, append, purge, append]))
        storage.mark_deleted([qid])
        storage.clear_deleted_data()
        assert storage._read("q", qid) is None
        assert storage.list_sessions(key=qid) == []
        assert storage._transaction_session.get() is None


    def test_sc_multiple_associations_use_transactional_batch_reads_and_purge(self, sc_storage):
        from gptcache.manager.scalar_data.base import CacheData

        storage, _, _ = sc_storage
        qid = storage.batch_insert([CacheData("q", "a", session_id="initial")])[0]
        storage.add_session(qid, "second", "q")
        storage.add_session(qid, "third", "q")
        assert {row.session_id for row in storage.get_data_by_id(qid).session_id} == {
            "initial", "second", "third"}
        storage.mark_deleted([qid])
        storage.clear_deleted_data()
        assert storage.list_sessions(key=qid) == []
        assert storage.get_data_by_id(qid) is None


    @pytest.mark.parametrize("metric", ["L2", "cosine", "inner_product"])
    def test_native_vector_top_k_matches_numpy_and_supports_lifecycle(self, sc_storage, metric):
        from gptcache.manager import VectorBase
        from gptcache.manager.vector_data.base import VectorData

        storage, _, _ = sc_storage
        vector = VectorBase("aerospike", scalar_storage=storage, dimension=3, top_k=3, metric=metric)
        embeddings = np.array([[1, 2, 3], [2, 1, 0], [-1, 1, 2], [4, 2, 1]], dtype=np.float32)
        query = np.array([1, 2, 3], dtype=np.float32)
        try:
            vector.mul_add([VectorData(i + 1, row) for i, row in enumerate(embeddings)])
            if metric == "L2":
                expected = ((embeddings - query) ** 2).sum(axis=1)
            elif metric == "cosine":
                expected = 1 - embeddings @ query / (np.linalg.norm(embeddings, axis=1) * np.linalg.norm(query))
            else:
                expected = -(embeddings @ query)
            actual = vector.search(query)
            ordered = sorted((float(score), i + 1) for i, score in enumerate(expected))[:3]
            assert [identity for _, identity in actual] == [identity for _, identity in ordered]
            np.testing.assert_allclose([score for score, _ in actual], [score for score, _ in ordered], atol=1e-6)
            returned = vector.get_embeddings(2)
            assert returned.dtype == np.float32 and returned.flags.writeable
            np.testing.assert_array_equal(returned, embeddings[1])
            returned[0] = 42
            np.testing.assert_array_equal(vector.get_embeddings(2), embeddings[1])
            assert vector.get_embeddings(999) is None
            assert vector.delete([2, 999]) is True
            assert vector.delete([2]) is True
            assert vector.get_embeddings(2) is None
            vector.update_embeddings(1, np.array([3, 2, 1], dtype=np.float32))
            np.testing.assert_array_equal(vector.get_embeddings(1), [3, 2, 1])
            assert vector.rebuild() is True
            vector.flush()
        finally:
            vector.close()
        assert not storage._closed


    @pytest.mark.parametrize("metric, expected_score", [("L2", 0.0), ("cosine", 0.0),
                                                         ("inner_product", -1.0)])
    def test_vector_exact_ties_at_native_cutoff_and_in_fallback(self, sc_storage, metric, expected_score):
        from gptcache.manager import VectorBase
        from gptcache.manager.vector_data.base import VectorData

        storage, _, _ = sc_storage
        vector = VectorBase("aerospike", scalar_storage=storage, dimension=3, metric=metric)
        embedding = np.array([1, 0, 0], dtype=np.float32)
        try:
            vector.mul_add([VectorData(qid, embedding) for qid in range(1003, 0, -1)])
            for limit in (1, 1000, 1001):
                assert vector.search(embedding, top_k=limit) == [
                    (expected_score, qid) for qid in range(1, limit + 1)]
        finally:
            vector.close()


    def test_cosine_ranks_by_similarity_when_public_distances_round_equal(self, sc_storage):
        from gptcache.manager import VectorBase
        from gptcache.manager.vector_data.base import VectorData

        storage, _, _ = sc_storage
        vector = VectorBase("aerospike", scalar_storage=storage, dimension=2, metric="cosine")
        query = np.array([1, 0], dtype=np.float32)
        embeddings = np.array([[1e-20, 1], [2e-20, 1]], dtype=np.float32)
        try:
            vector.mul_add([VectorData(1, embeddings[0]), VectorData(2, embeddings[1])])
            # Both distances round to 1.0, but qid 2 has the larger raw similarity.
            expected = [(1.0, 2), (1.0, 1)]
            for limit in (1, 2, 1001):
                assert vector.search(query, top_k=limit) == expected[:limit]
        finally:
            vector.close()


    @pytest.mark.parametrize("corruption", ["not_vector", "element_type", "dimension"])
    def test_vector_search_rejects_returned_unknown_distance(self, sc_storage, corruption):
        from aerospike_sdk import Vector
        from gptcache.manager import VectorBase
        from gptcache.manager.scalar_data.aerospike_storage import AerospikeStorageError
        from gptcache.manager.vector_data.base import VectorData

        storage, _, _ = sc_storage
        vector = VectorBase("aerospike", scalar_storage=storage, dimension=3)
        query = np.ones(3, dtype=np.float32)
        payloads = {
            "not_vector": [1.0, 1.0, 1.0],
            "element_type": Vector(np.ones(3, dtype=np.float64)),
            "dimension": Vector(np.ones(2, dtype=np.float32)),
        }
        try:
            vector.mul_add([VectorData(1, query)])
            key = vector._key(2)
            _, status = storage._point(storage._write("upsert", key).put(
                dict(fmt=1, scope=storage.cache_scope, qid=2, dim=3, vec=payloads[corruption])), key)
            assert status == "ok"
            with pytest.raises(AerospikeStorageError):
                vector.get_embeddings(2)
            # The invalid row ranks last: limit 2 should still return and validate it.
            for limit in (2, 1001):
                with pytest.raises(AerospikeStorageError, match="Invalid vector search projection"):
                    vector.search(query, top_k=limit)
        finally:
            vector.close()


    def test_vector_scope_isolation_dimension_validation_and_standalone_reopen(self, sc_storage):
        from aerospike_sdk.sync import ClusterDefinition
        from gptcache.manager import VectorBase
        from gptcache.manager.scalar_data.aerospike_storage import AerospikeStorageError
        from gptcache.manager.vector_data.base import VectorData

        storage, config, behavior = sc_storage
        params = dict(cluster_definition=ClusterDefinition(config["host"], config["port"]),
                      namespace=config["namespace"], behavior=behavior, dimension=3)
        vector = VectorBase("aerospike", cache_scope=storage.cache_scope, **params)
        vector.mul_add([VectorData(1, np.array([1, 2, 3]))])
        vector.close()
        with pytest.raises(RuntimeError):
            vector.search(np.ones(3))
        reopened = VectorBase("aerospike", scalar_storage=storage, dimension=3)
        isolated = VectorBase("aerospike", cache_scope=storage.cache_scope + "_other", **params)
        mismatch = VectorBase("aerospike", scalar_storage=storage, dimension=2)
        try:
            assert reopened.search(np.array([1, 2, 3])) == [(0.0, 1)]
            assert isolated.search(np.array([1, 2, 3])) == []
            with pytest.raises(AerospikeStorageError):
                mismatch.mul_add([VectorData(1, np.ones(2))])
            np.testing.assert_array_equal(reopened.get_embeddings(1), [1, 2, 3])
        finally:
            reopened.close()
            isolated.close()
            mismatch.close()


    def test_sc_vector_batch_aborts_even_after_write_acknowledgments(self, sc_storage, monkeypatch):
        from gptcache.manager import VectorBase
        from gptcache.manager.scalar_data.aerospike_storage import AerospikeStorageError
        from gptcache.manager.vector_data.base import VectorData

        storage, _, _ = sc_storage
        vector = VectorBase("aerospike", scalar_storage=storage, dimension=3)
        original = storage._batch

        def fail_after_ack(builder, keys):
            result = original(builder, keys)
            if keys[0].set_name == "gptc_v":
                raise AerospikeStorageError("injected failure after vector write acknowledgment")
            return result

        try:
            monkeypatch.setattr(storage, "_batch", fail_after_ack)
            with pytest.raises(AerospikeStorageError) as error:
                vector.mul_add([VectorData(1, np.ones(3)), VectorData(2, np.zeros(3))])
            assert error.value.phase == "ABORTED_TRANSACTION"
            monkeypatch.setattr(storage, "_batch", original)
            assert vector.search(np.ones(3)) == []
            assert vector.get_embeddings(1) is None
            assert vector.get_embeddings(2) is None
        finally:
            vector.close()


    def test_data_manager_roundtrip_uses_both_aerospike_backends(self, sc_storage):
        from gptcache.manager import VectorBase, get_data_manager

        storage, _, _ = sc_storage
        vector = VectorBase("aerospike", scalar_storage=storage, dimension=3)
        try:
            manager = get_data_manager(storage, vector)
            embedding = np.array([1, 2, 3], dtype=np.float32)
            manager.save("question", "answer", embedding)
            result = manager.search(embedding)[0]
            assert result[0] == pytest.approx(0, abs=1e-6)
            assert manager.get_scalar_data(result).answers[0].answer == "answer"
            manager.flush()
        finally:
            vector.close()


    def test_nonpositive_neighbors_are_scalar_misses_through_the_manager(self, sc_storage):
        from gptcache.manager import VectorBase, get_data_manager
        from gptcache.manager.scalar_data.base import CacheData

        storage, _, _ = sc_storage
        vector = VectorBase("aerospike", scalar_storage=storage, dimension=3)
        try:
            manager = get_data_manager(storage, vector)
            qid = storage.batch_insert([CacheData("q", "a")])[0]
            assert manager.get_scalar_data((0.0, qid)).answers[0].answer == "a"
            for identity in (-1, 0, np.int64(-1)):
                assert manager.get_scalar_data((float("inf"), identity)) is None
            assert storage.count() == 1
        finally:
            vector.close()


    @pytest.mark.parametrize("operation", ["insert", "session", "report"])
    def test_sc_concurrent_writes_retry_confirmed_conflicts(self, sc_storage, operation):
        from gptcache.manager.scalar_data.base import CacheData

        storage, _, _ = sc_storage
        qid = storage.batch_insert([CacheData("parent", "a")])[0]

        def write(index):
            if operation == "insert":
                return storage.batch_insert([
                    CacheData("q" + str(index), "a", session_id="chat")])[0]
            if operation == "session":
                return storage.add_session(qid, "chat", "q" + str(index))
            return storage.report_cache("q" + str(index), "parent", qid, "a", 0.9, 0.1)

        with ThreadPoolExecutor(max_workers=16) as executor:
            results = list(executor.map(write, range(64)))
        if operation == "insert":
            assert len(set(results)) == 64
            assert storage.count() == 65
            assert len(storage.list_sessions("chat")) == 64
        elif operation == "session":
            assert len(storage.list_sessions(key=qid)) == 64
            assert storage._read("sid")[1]["hi"] == 64
        else:
            assert len(storage._scan("r")) == 64
            assert storage._read("rid")[1]["hi"] == 64
        assert storage._transaction_session.get() is None


    @pytest.mark.parametrize("metric", ["L2", "cosine", "inner_product"])
    def test_large_top_k_fallback_matches_numpy_without_truncation(self, sc_storage, metric):
        from gptcache.manager import VectorBase
        from gptcache.manager.vector_data.base import VectorData

        storage, _, _ = sc_storage
        vector = VectorBase(
            "aerospike", scalar_storage=storage, dimension=3, top_k=1001, metric=metric)
        embeddings = np.random.default_rng(42).normal(size=(1007, 3)).astype(np.float32)
        query = np.array([1, 2, 3], dtype=np.float32)
        try:
            vector.mul_add([VectorData(i + 1, row) for i, row in enumerate(embeddings)])
            if metric == "L2":
                scores = ((embeddings - query) ** 2).sum(axis=1)
            elif metric == "cosine":
                scores = 1 - embeddings @ query / (
                    np.linalg.norm(embeddings, axis=1) * np.linalg.norm(query))
            else:
                scores = -(embeddings @ query)
            expected = sorted((float(score), i + 1) for i, score in enumerate(scores))
            for limit in (-1, 2000):
                actual = vector.search(query, top_k=limit)
                chosen = expected[:1001] if limit == -1 else expected
                assert [identity for _, identity in actual] == [identity for _, identity in chosen]
                np.testing.assert_allclose([score for score, _ in actual],
                                           [score for score, _ in chosen], atol=1e-5)
        finally:
            vector.close()


    def test_sc_capacity_rejection_aborts_without_partial_publication(self, sc_storage):
        from gptcache.manager.scalar_data.aerospike_storage import AerospikeStorageError
        from gptcache.manager.scalar_data.base import CacheData

        storage, _, _ = sc_storage
        with pytest.raises(AerospikeStorageError) as error:
            storage.batch_insert([CacheData("q", "a") for _ in range(4096)])
        assert error.value.phase == "ABORTED_TRANSACTION"
        assert not error.value.retryable
        assert storage.count(is_all=True) == 0
        assert storage._read("qid")[1]["hi"] == 0


class TestAPOperator:
    """Live operator cases for an explicitly enrolled AP deployment."""

    def test_operator_initializes_two_scopes_on_one_deployment(self, aerospike_initialized):
        config = aerospike_initialized
        status = config["operator"].status()
        for intent in config["scopes"]:
            assert status["intents"][intent["intent_id"]]["status"] == "ACTIVE"
        assert status["state"] == "PUBLIC"
        assert status["launch_blocked"] is False


    def test_registered_child_provider_smoke(self, aerospike_initialized, aerospike_worker):
        for intent in aerospike_initialized["scopes"]:
            result = aerospike_worker(intent["cache_scope"])
            assert len(result["ids"]) == 1 and result["ids"][0] > 0


    def test_all_methods_codec_sessions_reports(self, aerospike_initialized, aerospike_worker):
        scopes = aerospike_initialized["scopes"]
        for index, intent in enumerate(scopes):
            other = scopes[1 - index]["cache_scope"]
            before = aerospike_worker(other, "snapshot")
            result = aerospike_worker(intent["cache_scope"], "contract")
            after = aerospike_worker(other, "snapshot")
            for name in ("active", "deleted", "count", "sessions", "reports", "physical", "metadata"):
                assert before[name] == after[name], (
                    "Unequal scope changed: " + name + " before=" + str(before[name]) +
                    " after=" + str(after[name]))
            for case in result["cases"]:
                print("OBS " + case + " real-provider acknowledged and inspected")


    def test_real_batch_partial_failure_no_truncation(self, aerospike_initialized, aerospike_worker):
        for intent in aerospike_initialized["scopes"]:
            result = aerospike_worker(intent["cache_scope"], "partial_failure")
            for case in result["cases"]:
                print("OBS " + case + " actual oversize rejected, persisted prefix inspected")


    def test_spawn_process_sharing_and_unique_ids(self, aerospike_initialized, aerospike_worker):
        scope, other = [row["cache_scope"] for row in aerospike_initialized["scopes"]]
        start_at = time.monotonic() + 15
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(aerospike_worker, scope, "shared_write", start_at=start_at)
                       for _ in range(2)]
            results = [future.result() for future in futures]
        assert results[0]["pid"] != results[1]["pid"]
        ids = [qid for row in results for qid in row["ids"]]
        assert len(ids) == len(set(ids)) == 16
        assert max(row["started"] for row in results) < min(row["ended"] for row in results)
        for row in results:
            parameters = {"ids": row["ids"], "token": row["token"]}
            read = aerospike_worker(scope, "shared_read", **parameters)
            assert read["pid"] not in [r["pid"] for r in results]
            aerospike_worker(other, "shared_isolation", **parameters)
            aerospike_worker(scope, "shared_cleanup", **parameters)
        print("OBS cross_process_sharing independent spawned clients, unique IDs and unequal-scope isolation")


    def test_concurrent_mutation_admitted_append_mark_get_purge(
            self, aerospike_initialized, aerospike_worker, tmp_path):
        for index, intent in enumerate(aerospike_initialized["scopes"]):
            directory = tmp_path / str(index)
            directory.mkdir()
            scope = intent["cache_scope"]
            seed = aerospike_worker(scope, "mutation_seed", schedule=str(directory))
            qid = seed["ids"][0]
            with ThreadPoolExecutor(max_workers=2) as pool:
                append = pool.submit(aerospike_worker, scope, "mutation_append",
                                     schedule=str(directory), qid=qid)
                close = pool.submit(aerospike_worker, scope, "mutation_close",
                                    schedule=str(directory), qid=qid)
                try:
                    closer = close.result()
                finally:
                    # Release a TEST pause on assertion failure too; never strand
                    # a real admission merely because the observer failed.
                    (directory / "release").write_text("parent schedule settlement")
                    appender = append.result()
            assert closer["pid"] != appender["pid"]
            assert appender["started"] < closer["started"] < closer["ended"] < appender["ended"]
            result = aerospike_worker(
                scope, "mutation_cleanup", schedule=str(directory), qid=qid,
                sids=closer["sids"], sid_before=seed["sid_before"])
            assert result["cases"] == ["concurrent_mutation"]
        print("OBS concurrent_mutation real overlapping registered spawned clients; acknowledged admission "
              "paused, active append unique SID, mark/get/closed rejection/pending purge error; "
              "quiescent release adm0 and complete q/s cleanup, no resurrection")


    def test_finite_default_retention_all_categories(self, aerospike_initialized, aerospike_worker):
        result = aerospike_worker(aerospike_initialized["scopes"][0]["cache_scope"], "retention")
        assert result["categories"] == 8 and result["elapsed"] > 12
        print("OBS finite_default_ttl_all_categories root, three allocators, active/deleted q, s, r "
              "TTLNone beyond12s; finite unread/no-touch expired and +50 survived")


    def test_manager_composition(self, aerospike_initialized, aerospike_worker):
        preserved, scope = [row["cache_scope"] for row in aerospike_initialized["scopes"]]
        before = aerospike_worker(preserved, "snapshot")
        # Eviction is intentionally destructive: keep it away from retained diagnostics.
        result = aerospike_worker(scope, "manager")
        after = aerospike_worker(preserved, "snapshot")
        for name in ("active", "deleted", "count", "sessions", "reports", "physical", "metadata"):
            assert before[name] == after[name], "Manager eviction changed foreign scope: " + name
        assert result["vector"] == "interface-double-not-FAISS"
        print("OBS manager_composition actual scalar registry/factory/SSDataManager/memory eviction; "
              "vector interface DOUBLE, not real FAISS")


    @pytest.mark.aerospike_diagnostic
    def test_quiescent_enum_point_truth_diagnostic(self, aerospike_initialized, aerospike_worker):
        """One registered writer, bounded fixed rounds; stop at first disagreement."""
        scopes = [intent["cache_scope"] for intent in aerospike_initialized["scopes"]]
        result = aerospike_worker(scopes[0], "enum_diagnostic", owned_scopes=scopes)
        assert result["rounds"] == 9 and result["checkpoints"] == 28


    @pytest.mark.aerospike_diagnostic
    def test_quiescent_enum_read_only_diagnostic(self, aerospike_initialized, aerospike_worker):
        """Retain failed-round rows; discriminate query omission without any writes."""
        scopes = [intent["cache_scope"] for intent in aerospike_initialized["scopes"]]
        result = aerospike_worker(scopes[0], "enum_diagnostic", owned_scopes=scopes, read_only=True)
        assert result["checkpoints"] == 30


    @pytest.mark.aerospike_diagnostic
    @pytest.mark.usefixtures("aerospike_legacy_transport")
    def test_sdk_only_enum_minimal(self, aerospike_initialized, aerospike_worker):
        scopes = [intent["cache_scope"] for intent in aerospike_initialized["scopes"]]
        result = aerospike_worker(scopes[0], "enum_minimal", owned_scopes=scopes, namespace="test")
        assert result["repetitions"] == 30


    @pytest.mark.aerospike_diagnostic
    @pytest.mark.usefixtures("aerospike_legacy_transport")
    def test_sdk_only_enum_wire_attribution(self, aerospike_initialized, aerospike_worker):
        scopes = [intent["cache_scope"] for intent in aerospike_initialized["scopes"]]
        result = aerospike_worker(scopes[0], "enum_wire", owned_scopes=scopes, namespace="test")
        assert result["repetitions"] == 30


    @pytest.mark.parametrize("fault_mode", ["deadline", "eof_persistent"])
    def test_real_query_deadline_after_prefix(self, aerospike_initialized, aerospike_worker, fault_mode):
        result = aerospike_worker(aerospike_initialized["scopes"][0]["cache_scope"],
                                  "stream_failure", fault_mode=fault_mode)
        assert result["observed_rows"] > 0
        assert result["fault_mode"] == fault_mode
        print("OBS stream_failure actual " + fault_mode + " after forwarded real-server frame; "
              "adapter count raised after strict prefix=" + str(result["observed_rows"]))


    def test_transient_eof_resumes_complete_query(self, aerospike_initialized, aerospike_worker):
        result = aerospike_worker(aerospike_initialized["scopes"][0]["cache_scope"],
                                  "stream_failure", fault_mode="eof")
        assert result["errors"] == []
        assert result["returned_count"] == result["expected_count"]
        print("OBS transient_eof partition resumption completes all independently inventoried identities")


    def test_acknowledged_touch_then_session_transport_failure(self, aerospike_initialized, aerospike_worker):
        result = aerospike_worker(aerospike_initialized["scopes"][0]["cache_scope"], "ack_read_failure")
        assert result["cases"] == ["ack_then_read_failure"]
        assert result["touch_requests"] == result["actual_acknowledgments"] == 1
        assert not result["touch_replayed"]
        print("OBS real touch ACK then actual session transport timeout; error surfaced, no touch replay")


    def test_operator_recovers_crashed_admitted_writer(self, aerospike_initialized, aerospike_worker, tmp_path):
        config = aerospike_initialized
        scope, other = [row["cache_scope"] for row in config["scopes"]]
        foreign = aerospike_worker(other, "snapshot")
        seed = aerospike_worker(scope, "mutation_seed", schedule=str(tmp_path))
        qid = seed["ids"][0]
        with ThreadPoolExecutor(max_workers=1) as pool:
            stranded = pool.submit(
                aerospike_worker, scope, "mutation_append_for_recovery",
                expected_termination=-9, schedule=str(tmp_path), qid=qid)
            close = aerospike_worker(scope, "mutation_close_for_recovery",
                                     schedule=str(tmp_path), qid=qid)
            assert not stranded.done(), "Admitted writer already ended before real controller exclusion"
            # The actual operator must terminate this registered writer and settle ASD
            # before resetting the stranded admission and deleting the owned records.
            recovery = config["operator"].recover_session_purge(
                namespace=config["scopes"][0]["namespace"], cache_scope=scope, qids=[qid])
            assert recovery["status"] == "OK" and recovery["results"] == [{"qid": qid, "status": "PURGED"}]
            crashed = stranded.result()
            assert crashed["terminated"] and crashed["returncode"] == -9
        finished = config["operator"].finish_maintenance()
        assert finished["status"] == "PUBLIC"
        result = aerospike_worker(
            scope, "mutation_recovered_inspection", schedule=str(tmp_path), qid=qid, sids=close["sids"])
        assert result["qid"] == qid
        after = aerospike_worker(other, "snapshot")
        for name in ("active", "deleted", "count", "sessions", "reports", "physical", "metadata"):
            assert foreign[name] == after[name], "Recovery changed foreign scope: " + name
        print("OBS operator_crash_recovery actual SIGKILL of admitted registered writer, clean settlement, "
              "tombstone adm1 recovery/PURGED, exact q/s absence, foreign scope unchanged")


    @pytest.mark.parametrize("method", [
        "create", "batch_insert", "get_data_by_id", "mark_deleted", "clear_deleted_data",
        "get_ids", "count", "flush", "add_session", "list_sessions", "delete_session", "report_cache",
    ])
    def test_each_method_preserves_unequal_scope(self, aerospike_initialized, aerospike_worker, method):
        scope, other = [row["cache_scope"] for row in aerospike_initialized["scopes"]]
        before = aerospike_worker(other, "snapshot")
        result = aerospike_worker(scope, "scope_method", method=method)
        after = aerospike_worker(other, "snapshot")
        for name in ("active", "deleted", "count", "sessions", "reports", "physical", "metadata"):
            if before[name] != after[name]:
                print("AEROSPIKE_LIVE_OBSERVATION " + json.dumps({
                    "foreign_snapshot_mismatch": dict(
                        method=method, field=name, before=before[name], after=after[name],
                        controls_before=before["controls"], controls_after=after["controls"])}))
            assert before[name] == after[name], "Foreign scope changed during " + method + ": " + name
        assert result["cases"] == ["scope:" + method]
        print("OBS scope:" + method + " unequal scope physical hashes, metadata, sessions and reports unchanged")
