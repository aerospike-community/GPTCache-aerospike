from datetime import timedelta
import importlib
from importlib import metadata
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call

import numpy as np
import pytest

from test_aerospike_storage import Code, Record, Row, model, no_network_or_installs, queue, sdk
from gptcache import Cache, Config
from gptcache.adapter.api import get, init_similar_cache
from gptcache.manager.data_manager import SSDataManager
from gptcache.manager.eviction.distributed_cache import NoOpEviction
from gptcache.manager.scalar_data.base import CacheData
from gptcache.manager.scalar_data.aerospike_storage import AerospikeStorage, AerospikeStorageError
from gptcache.manager.vector_data.aerospike import AerospikeVectorStore
from gptcache.manager.vector_data.base import VectorBase, VectorData
from gptcache.similarity_evaluation import (
    KReciprocalEvaluation, SearchDistanceEvaluation, SimilarityEvaluation,
)


@pytest.fixture
def capable_model(model, monkeypatch):
    storage, session, module = model
    storage._sdk.Vector = Mock(side_effect=lambda values: np.asarray(values).copy())
    storage._sdk.VectorDistanceMetric = SimpleNamespace(
        EUCLIDEAN_SQUARED=SimpleNamespace(nearest_order="asc"),
        COSINE_SIMILARITY=SimpleNamespace(nearest_order="desc"),
        DOT_PRODUCT=SimpleNamespace(nearest_order="desc"),
    )
    storage._sdk.BinDataType = SimpleNamespace(DOUBLE="double", INTEGER="integer")
    storage._sdk.Order = SimpleNamespace(ASC="asc")
    monkeypatch.setattr(storage._cluster, "supports_vector", Mock(return_value=True), raising=False)
    monkeypatch.setattr(storage._cluster, "supports_query_top_k", Mock(return_value=True), raising=False)
    return storage, session, module


@pytest.fixture
def vector(capable_model):
    storage, session, module = capable_model
    result = AerospikeVectorStore(scalar_storage=storage, dimension=3)
    return result, storage, session, module


@pytest.mark.parametrize("metric", ["inner_product", "cosine"])
@pytest.mark.parametrize("api", ["direct", "default_adapter", "kreciprocal"])
def test_non_l2_cache_initialization_rejects_l2_evaluators(capable_model, metric, api):
    storage, session, _ = capable_model
    backend = AerospikeVectorStore(scalar_storage=storage, dimension=3, metric=metric)
    manager = SSDataManager(storage, backend, None, NoOpEviction(), 10, 1)
    cache = Cache()
    with pytest.raises(ValueError, match=f"Aerospike metric '{metric}'.*incompatible"):
        if api == "default_adapter":
            init_similar_cache(cache_obj=cache, data_manager=manager,
                               embedding=SimpleNamespace(to_embeddings=Mock()))
        else:
            evaluation = (KReciprocalEvaluation(backend) if api == "kreciprocal"
                          else SearchDistanceEvaluation())
            cache.init(data_manager=manager, similarity_evaluation=evaluation)
    assert not cache.has_init
    assert cache.data_manager is None
    assert not session.executed


@pytest.mark.parametrize("aerospike", [True, False])
def test_default_adapter_evaluator_is_accepted_for_l2_and_other_backends(vector, aerospike):
    backend, storage, _, _ = vector
    if not aerospike:
        backend = Mock(spec=VectorBase)
    manager = SSDataManager(storage, backend, None, NoOpEviction(), 10, 1)
    cache = Cache()
    init_similar_cache(cache_obj=cache, data_manager=manager,
                       embedding=SimpleNamespace(to_embeddings=Mock()))
    assert cache.has_init
    assert cache.similarity_evaluation.range() == (0.0, 4.0)


@pytest.mark.parametrize("metric,weak,close", [
    ("inner_product", -0.1, -0.95),
    ("cosine", 0.9, 0.05),
])
def test_adapter_uses_explicit_non_l2_evaluator_for_hit_threshold(
        capable_model, monkeypatch, metric, weak, close):
    storage, _, _ = capable_model
    backend = AerospikeVectorStore(scalar_storage=storage, dimension=3, metric=metric)
    # Mock the provider responses, not cache initialization, manager, or adapter.
    monkeypatch.setattr(backend, "search", Mock(side_effect=[[(weak, 1)], [(close, 1)]]))
    monkeypatch.setattr(storage, "get_data_by_id", Mock(return_value=CacheData("other", "hit")))
    manager = SSDataManager(storage, backend, None, NoOpEviction(), 10, 1)

    class MetricEvaluation(SimilarityEvaluation):
        def range(self):
            return 0.0, 1.0

        def evaluation(self, src_dict, cache_dict, **kwargs):
            distance, _ = cache_dict["search_result"]
            return (1.0 - distance) / 2 if metric == "inner_product" else 1.0 - distance / 2

    cache = Cache()
    init_similar_cache(cache_obj=cache, data_manager=manager,
                       embedding=SimpleNamespace(to_embeddings=Mock(return_value=np.ones(3))),
                       evaluation=MetricEvaluation(),
                       config=Config(similarity_threshold=0.8, disable_report=True))
    assert get("weak", cache_obj=cache) is None
    assert get("close", cache_obj=cache) == "hit"


def test_paired_cache_treats_stale_vector_candidate_as_a_miss(vector, monkeypatch):
    backend, storage, session, _ = vector
    monkeypatch.setattr(backend, "search", Mock(return_value=[(0.0, 1)]))
    queue(session, Row(storage._key("q", 1), result_code=Code.KEY_NOT_FOUND_ERROR))
    manager = SSDataManager(storage, backend, None, NoOpEviction(), 10, 1)
    cache = Cache()
    init_similar_cache(cache_obj=cache, data_manager=manager,
                       embedding=SimpleNamespace(to_embeddings=Mock(return_value=np.ones(3))))
    assert get("stale", cache_obj=cache) is None
    backend.search.assert_called_once()  # No candidate refill if Top-K included stale vectors.


def test_factory_lazily_forwards_only_aerospike_options(monkeypatch):
    from gptcache.manager.vector_data.manager import VectorBase
    backend = importlib.import_module("gptcache.manager.vector_data.aerospike")
    constructor = Mock(return_value=object())
    monkeypatch.setattr(backend, "AerospikeVectorStore", constructor)
    params = dict(namespace="test", cache_scope="chat", dimension=3,
                  cluster_definition=object(), top_k=4)
    assert VectorBase.get("aerospike", **params) is constructor.return_value
    constructor.assert_called_once_with(**params)


@pytest.mark.parametrize("embedding", [
    np.array([1, 2]), np.ones((1, 3)), np.array([1, np.nan, 2]),
    np.array([1, np.inf, 2]), np.array([1e300, 2, 3]), ["a", "b", "c"],
])
def test_all_vectors_validated_before_any_write(vector, embedding):
    backend, storage, session, module = vector
    with pytest.raises(ValueError):
        backend.mul_add([VectorData(1, np.ones(3)), VectorData(2, embedding)])
    assert not session.executed


def test_duplicate_ids_rejected_before_any_write(vector):
    backend, storage, session, module = vector
    with pytest.raises(ValueError, match="Duplicate"):
        backend.mul_add([VectorData(1, np.ones(3)), VectorData(1, np.zeros(3))])
    assert not session.executed


@pytest.mark.parametrize("top_k", [-2, True, 2.5, "3", 2**63])
def test_invalid_top_k_rejected_without_database_work(vector, top_k):
    backend, storage, session, module = vector
    with pytest.raises(ValueError):
        backend.search(np.ones(3), top_k=top_k)
    assert not session.executed


@pytest.mark.parametrize("metric, sdk_metric", [
    ("L2", "EUCLIDEAN_SQUARED"), ("cosine", "COSINE_SIMILARITY"),
    ("inner_product", "DOT_PRODUCT"),
])
@pytest.mark.parametrize("limit", [1000, 1001])
def test_search_uses_exact_projection_fallback_above_native_limit(
        vector, monkeypatch, metric, sdk_metric, limit):
    backend, storage, session, module = vector
    backend.metric = metric
    backend.top_k = limit
    monkeypatch.setattr(backend, "_schema", Mock())
    for name in ("vector_distance", "vector_bin"):
        monkeypatch.setattr(storage._sdk.Exp, name, Mock(), raising=False)
    distances = [float(i // 3) for i in range(1100)]
    rows = Mock()
    rows.__iter__ = Mock(return_value=iter([
        Row(backend._key(i + 1), Record(dict(
            d=d, qid=i + 1, fmt=1, dim=3, scope=storage.cache_scope)))
        for i, d in reversed(list(enumerate(distances)))
    ]))
    builder = Mock()
    builder.with_txn.return_value = builder
    builder.where.return_value = builder
    builder.bin.return_value = builder
    builder.select_from.return_value = builder
    builder.get.return_value = builder
    builder.order_by.return_value = builder
    builder.then_order_by.return_value = builder
    builder.top_k.return_value = builder
    builder.execute.return_value = rows
    monkeypatch.setattr(session, "query", Mock(return_value=builder))
    result = backend.search(np.ones(3))
    expected = sorted(((d if metric == "L2" else 1 - d if metric == "cosine" else -d, i + 1)
                       for i, d in enumerate(distances)))[:limit]
    assert result == expected
    metric_value = getattr(storage._sdk.VectorDistanceMetric, sdk_metric)
    storage._sdk.Exp.vector_bin.assert_called_once_with("vec")
    distance_args = storage._sdk.Exp.vector_distance.call_args.args
    assert distance_args[0] is metric_value
    np.testing.assert_array_equal(distance_args[1], np.ones(3))
    assert distance_args[2] is storage._sdk.Exp.vector_bin.return_value
    assert builder.bin.call_args_list == [call(name) for name in ("d", "qid", "fmt", "dim", "scope")]
    builder.select_from.assert_called_once_with(
        storage._sdk.Exp.vector_distance.return_value, ignore_eval_failure=True)
    if limit > 1000:
        builder.top_k.assert_not_called()
        builder.order_by.assert_not_called()
        builder.then_order_by.assert_not_called()
    else:
        builder.order_by.assert_called_once_with("d", "double", metric_value.nearest_order)
        builder.then_order_by.assert_called_once_with("qid", "integer", "asc")
        builder.top_k.assert_called_once_with(limit)
    rows.close.assert_called_once()


@pytest.mark.parametrize("distance_bin", [{}, {"d": None}])
def test_search_fails_closed_on_an_unknown_distance(vector, monkeypatch, distance_bin):
    backend, storage, session, _ = vector
    monkeypatch.setattr(backend, "_schema", Mock())
    for name in ("vector_distance", "vector_bin"):
        monkeypatch.setattr(storage._sdk.Exp, name, Mock(), raising=False)
    bins = dict(qid=1, fmt=1, dim=3, scope=storage.cache_scope, **distance_bin)
    rows = MagicMock()
    rows.__iter__.return_value = [Row(backend._key(1), Record(bins))]
    builder = Mock()
    for method in ("with_txn", "where", "bin", "select_from", "get"):
        getattr(builder, method).return_value = builder
    builder.execute.return_value = rows
    monkeypatch.setattr(session, "query", Mock(return_value=builder))
    with pytest.raises(AerospikeStorageError, match="Invalid vector search projection"):
        backend.search(np.ones(3), top_k=1001)
    rows.close.assert_called_once()


def test_large_default_top_k_is_accepted(vector):
    backend, storage, session, module = vector
    result = type(backend)(scalar_storage=storage, dimension=3, top_k=1001)
    assert result.top_k == 1001


def test_empty_mutations_and_zero_top_k_do_not_issue_commands(vector):
    backend, storage, session, module = vector
    backend.mul_add([])
    assert backend.delete([]) is True
    assert backend.search(np.ones(3), top_k=0) == []
    assert not session.executed


def test_shared_scalar_lifecycle_is_not_owned_by_vector_store(vector):
    backend, storage, session, module = vector
    backend.close()
    assert not storage._closed
    with pytest.raises(RuntimeError):
        backend.mul_add([VectorData(1, np.ones(3))])


@pytest.mark.parametrize("missing", ["supports_vector", "supports_query_top_k"])
def test_old_sdk_is_rejected_before_shared_scope_activation(capable_model, monkeypatch, missing):
    storage, _, _ = capable_model
    monkeypatch.delattr(storage._cluster, missing)
    ready = Mock()
    monkeypatch.setattr(storage, "_ready", ready)
    with pytest.raises(AerospikeStorageError, match="aerospike-sdk==1.1.0"):
        AerospikeVectorStore(scalar_storage=storage, dimension=3)
    ready.assert_not_called()
    storage._cluster.close.assert_not_called()


@pytest.mark.parametrize("owned", [False, True])
@pytest.mark.parametrize("missing", ["supports_vector", "supports_query_top_k"])
def test_both_server_capabilities_required_before_schema(capable_model, sdk, monkeypatch, owned, missing):
    storage, _, _ = capable_model
    cluster = storage._cluster
    getattr(cluster, missing).return_value = False
    ready, configure = Mock(), Mock()
    monkeypatch.setattr(AerospikeStorage, "_ready", ready)
    monkeypatch.setattr(AerospikeStorage, "_configuration", configure)
    options = dict(cluster_definition=sdk, namespace=storage.namespace,
                   cache_scope=storage.cache_scope) if owned else dict(scalar_storage=storage)
    with pytest.raises(AerospikeStorageError, match="8.2.1 or later"):
        AerospikeVectorStore(dimension=3, **options)
    cluster.supports_vector.assert_called_once_with()
    cluster.supports_query_top_k.assert_called_once_with()
    ready.assert_not_called()
    configure.assert_not_called()
    assert cluster.close.call_count == int(owned)


@pytest.mark.parametrize("failure", ["configuration", "dataset", "manifest"])
def test_owned_connection_is_closed_after_setup_failure(capable_model, sdk, monkeypatch, failure):
    storage, _, _ = capable_model
    error = RuntimeError("injected " + failure + " failure")
    if failure == "configuration":
        monkeypatch.setattr(AerospikeStorage, "_configuration", Mock(side_effect=error))
    elif failure == "dataset":
        of = storage._sdk.DataSet.of

        def fail_vector_dataset(namespace, name):
            if name == "gptc_v":
                raise error
            return of(namespace, name)

        monkeypatch.setattr(storage._sdk.DataSet, "of", fail_vector_dataset)
    else:
        monkeypatch.setattr(AerospikeStorage, "_dataset", Mock(side_effect=error))
    with pytest.raises(RuntimeError) as exc:
        AerospikeVectorStore(dimension=3, cluster_definition=sdk,
                             namespace=storage.namespace, cache_scope=storage.cache_scope)
    assert exc.value is error
    sdk.cluster.close.assert_called_once()


@pytest.mark.parametrize("kwargs", [
    dict(dimension=0), dict(dimension=True), dict(dimension=3, top_k=-2),
    dict(dimension=3, metric="invalid"),
])
def test_invalid_configuration_fails_before_connect(sdk, kwargs):
    with pytest.raises(ValueError):
        AerospikeVectorStore(cluster_definition=sdk, namespace="test", cache_scope="scope", **kwargs)
    sdk.connect.assert_not_called()


def test_float32_dimension_above_server_limit_is_rejected_before_connect(sdk):
    with pytest.raises(ValueError, match="65536"):
        AerospikeVectorStore(cluster_definition=sdk, namespace="test", cache_scope="scope",
                             dimension=65537)
    sdk.connect.assert_not_called()


@pytest.fixture
def released_vector(monkeypatch, no_network_or_installs):
    try:
        versions = [metadata.version(package) for package in ("aerospike-sdk", "aerospike-native")]
    except metadata.PackageNotFoundError:
        pytest.skip("Optional Aerospike wheels are not installed")
    if versions != ["1.1.0", "1.1.0"]:
        pytest.skip("Requires the released Aerospike 1.1.0 wheel pair")
    from aerospike_sdk import Behavior
    from aerospike_sdk.policy import Mode, Settings
    from aerospike_sdk.sync import ClusterDefinition
    from aerospike_sdk.sync.operations.query import QueryBuilder

    behavior = Behavior.DEFAULT.derive_with_changes(
        "gptcache_test_retry_scopes",
        writes_retryable=Settings(max_retries=5),
        writes_non_retryable=Settings(max_retries=7),
        reads_query=Settings(total_timeout=timedelta(seconds=15)),
    )
    pnc = MagicMock()

    def create_session(effective):
        def query(dataset):
            builder = QueryBuilder(client=pnc, namespace=dataset.namespace,
                                   set_name="gptc_v", behavior=effective)
            builder._namespace_mode = Mode.SC
            return builder
        return SimpleNamespace(query=query)

    cluster = SimpleNamespace(supports_vector=lambda: True, supports_query_top_k=lambda: True,
                              create_session=create_session, close=Mock())
    monkeypatch.setattr(ClusterDefinition, "connect", lambda self: cluster)
    storage = AerospikeStorage(cluster_definition=ClusterDefinition("localhost", 3000),
                               namespace="test", cache_scope="release", behavior=behavior)
    storage._active = True
    try:
        backend = AerospikeVectorStore(scalar_storage=storage, dimension=3)
        monkeypatch.setattr(backend, "_schema", Mock())
        yield backend, storage, pnc
    finally:
        storage.close()


@pytest.mark.parametrize("metric, direction", [("L2", "ASC"), ("cosine", "DESC"), ("inner_product", "DESC")])
@pytest.mark.parametrize("limit", [1000, 1001])
def test_released_sdk_builds_native_query_and_preserves_retry_policy(released_vector, metric, direction, limit):
    from aerospike_sdk import BinDataType, Order
    from aerospike_sdk.policy import Mode, OpKind, OpShape

    backend, storage, pnc = released_vector
    backend.metric = metric
    assert backend.search(np.ones(3), top_k=limit) == []
    statement = pnc.query_blocking.call_args.args[0]
    if limit == 1000:
        assert statement.top_k == limit
        assert [(key.bin_name, key.data_type, key.order) for key in statement.order_by] == [
            ("d", BinDataType.DOUBLE, getattr(Order, direction)),
            ("qid", BinDataType.INTEGER, Order.ASC),
        ]
    else:
        assert statement.top_k is None
        assert statement.order_by == []
    for mode in (Mode.AP, Mode.SC):
        for kind, expected in [(OpKind.WRITE_RETRYABLE, 5), (OpKind.WRITE_NON_RETRYABLE, 7)]:
            for shape in (OpShape.POINT, OpShape.BATCH, OpShape.QUERY):
                assert storage._behavior.get_settings(kind, shape, mode).max_retries == 0
                assert storage._caller.get_settings(kind, shape, mode).max_retries == expected


@pytest.mark.parametrize("problem", [None, "dimension", "element_type", "not_vector", "zero_cosine"])
def test_released_sdk_reads_typed_float32_vector_without_rebuilding(released_vector, monkeypatch, problem):
    from aerospike_sdk import Vector

    backend, storage, _ = released_vector
    values = np.array([1.5, -3.25, 4.125], dtype=np.float32)
    if problem == "dimension":
        values = values[:2]
    elif problem == "element_type":
        values = values.astype(np.float64)
    elif problem == "zero_cosine":
        backend.metric = "cosine"
        values = np.zeros_like(values)
    vector = values.tolist() if problem == "not_vector" else Vector(values)
    key = backend._key(9)
    row = Row(key, Record(dict(fmt=1, scope=storage.cache_scope, qid=9, dim=3, vec=vector)))
    monkeypatch.setattr(storage, "_point", Mock(return_value=(row, "ok")))
    monkeypatch.setattr(backend, "_vector", Mock(side_effect=AssertionError("unexpected reconstruction")))
    if problem:
        with pytest.raises(AerospikeStorageError):
            backend.get_embeddings(9)
    else:
        actual = backend.get_embeddings(9)
        original = np.asarray(vector)
        assert actual.dtype == np.float32
        assert actual.flags.writeable and not original.flags.writeable
        assert not np.shares_memory(actual, original)
        np.testing.assert_array_equal(actual, values)
