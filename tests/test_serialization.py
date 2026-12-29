import json
import pickle
import re
import threading
import traceback
from typing import Any

import pytest
from pydantic import ValidationError

import taskiq
from taskiq import serialization
from taskiq.exceptions import SecurityError
from taskiq.result import TaskiqResult
from taskiq.serialization import (
    ExceptionRepr,
    _UnpickleableExceptionWrapper,
    exception_to_python,
    get_pickleable_exception,
    prepare_exception,
    subclass_exception,
)


class WrapObject:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.args = args


class ParamError(Exception):
    def __init__(self, param: Any) -> None:
        self.param = param


class FalseyError(Exception):
    def __bool__(self) -> bool:
        return False


class EmptySizedError(Exception):
    def __len__(self) -> int:
        return 0


class ObjectException:
    class NestedError(Exception):
        pass


Unpickleable = subclass_exception(
    "Unpickleable",
    KeyError,
    "foo.module",
)
Impossible = subclass_exception(
    "Impossible",
    object,  # type: ignore
    "foo.module",
)
Lookalike = subclass_exception(
    "Lookalike",
    WrapObject,  # type: ignore
    "foo.module",
)


class ReprStrException:
    def __repr__(self) -> str:
        raise ValueError("Repr Exception")


class ReprException(ReprStrException):
    def __str__(self) -> str:
        return "123"


class UnrepresentableStr(str):
    def __repr__(self) -> str:
        raise ValueError("Repr Exception")


@pytest.mark.parametrize(
    ("obj", "repr"),
    [
        ["123", repr("123")],
        [int, repr(int)],
        [123, "123"],
        [ReprException(), "123"],
        [UnrepresentableStr("123123"), "123123"],
    ],
)
def test_representable(obj: Any, repr: str) -> None:
    assert serialization.safe_repr(obj=obj) == repr


def test_unrepresentable() -> None:
    obj = ReprStrException()
    repr = serialization.safe_repr(obj=obj)
    assert repr.startswith(f"<Unrepresentable {type(obj)!r}")


def test_create_exception_cls() -> None:
    assert serialization.create_exception_cls("FooError", "m")
    assert serialization.create_exception_cls("FooError", "m", KeyError)


def test_json_py3() -> None:
    expected = (1, "<class 'object'>")
    actual = serialization.ensure_serializable([1, object], coder=json)
    assert expected == actual


def test_pickle() -> None:
    expected = (1, object)
    actual = serialization.ensure_serializable(expected, coder=pickle)
    assert expected == actual


def test_init() -> None:
    x = _UnpickleableExceptionWrapper("foo", "Bar", (10, lambda x: x))
    assert x.exc_args
    assert len(x.exc_args) == 2


def test_unpickleable() -> None:
    coder = pickle
    x = prepare_exception(Unpickleable(1, 2, "foo"), coder)
    assert isinstance(x, KeyError)
    y = exception_to_python(x)
    assert isinstance(y, KeyError)


def test_json_exception_arguments() -> None:
    coder = json
    x = prepare_exception(Exception(object), coder)
    assert x == ExceptionRepr(
        exc_message=serialization.ensure_serializable((object,), coder),
        exc_type=Exception.__name__,
        exc_module=Exception.__module__,
        exc_cause=None,
        exc_context=None,
        exc_suppress_context=False,
    )
    y = exception_to_python(x)
    assert isinstance(y, Exception)


def test_json_exception_nested() -> None:
    coder = json
    x = prepare_exception(ObjectException.NestedError("msg"), coder)
    assert x == ExceptionRepr(
        exc_message=("msg",),
        exc_type="ObjectException.NestedError",
        exc_module=ObjectException.NestedError.__module__,
        exc_cause=None,
        exc_context=None,
        exc_suppress_context=False,
    )
    y = exception_to_python(x)
    assert isinstance(y, ObjectException.NestedError)


def test_impossible() -> None:
    coder = pickle
    with pytest.raises(ValidationError):
        prepare_exception(Impossible(), coder)


def test_regular() -> None:
    coder = pickle
    x = prepare_exception(KeyError("baz"), coder)
    assert isinstance(x, KeyError)
    y = exception_to_python(x)
    assert isinstance(y, KeyError)


def test_unicode_message() -> None:
    coder = json
    message = "\u03ac"
    x = prepare_exception(Exception(message), coder)
    assert x == ExceptionRepr(
        exc_message=(message,),
        exc_type=Exception.__name__,
        exc_module=Exception.__module__,
        exc_cause=None,
        exc_context=None,
        exc_suppress_context=False,
    )


def test_pickle_infinite_loop() -> None:
    error = KeyError("bar")
    error.__cause__ = error
    error.__context__ = error
    error.__suppress_context__ = False
    x = prepare_exception(error, pickle)
    assert x == error


def test_json_infinite_loop() -> None:
    error = KeyError("bar")
    error.__cause__ = error
    error.__context__ = error
    error.__suppress_context__ = False
    x = prepare_exception(error, json)
    assert x == ExceptionRepr(
        exc_type="KeyError",
        exc_message=("bar",),
        exc_module="builtins",
    )


def test_unpickleable_exception_wrapper() -> None:
    class SubError(Exception):
        pass

    error = SubError(lambda x: "123")
    x = prepare_exception(error, pickle)
    assert isinstance(x, _UnpickleableExceptionWrapper)
    assert str(x) == serialization.safe_repr(error)
    y = exception_to_python(x)
    assert isinstance(y, Exception)
    assert y.__class__.__name__ == error.__class__.__name__


def test_exception_to_python_when_none() -> None:
    assert exception_to_python(None) is None


def test_not_an_exception_but_a_callable() -> None:
    x = {"exc_message": ("echo 1",), "exc_type": "system", "exc_module": "os"}

    with pytest.raises(
        SecurityError,
        match=re.escape(
            r"Expected an exception class, got os.system with payload ('echo 1',)",
        ),
    ):
        exception_to_python(x)  # type: ignore


def test_not_an_exception_but_another_object() -> None:
    x = {"exc_message": (), "exc_type": "object", "exc_module": "builtins"}

    with pytest.raises(
        SecurityError,
        match=re.escape(
            r"Expected an exception class, got builtins.object with payload ()",
        ),
    ):
        exception_to_python(x)  # type: ignore


def test_exception_to_python_when_attribute_exception() -> None:
    test_exception = {
        "exc_type": "AttributeDoesNotExist",
        "exc_module": "celery",
        "exc_message": ["Raise Custom Message"],
    }

    result_exc = exception_to_python(test_exception)  # type: ignore
    assert str(result_exc) == "Raise Custom Message"


def test_exception_to_python_when_no_module() -> None:
    test_exception = {
        "exc_type": "TestParamException",
        "exc_module": None,
        "exc_message": ["Raise Custom Message"],
    }

    result_exc = exception_to_python(test_exception)  # type: ignore
    assert isinstance(result_exc, Exception)
    assert result_exc.__module__ == serialization.__name__
    assert result_exc.__class__.__name__ == "TestParamException"
    assert str(result_exc) == "Raise Custom Message"


def test_exception_to_python_when_type_error() -> None:
    taskiq.TestParamException = ParamError  # type: ignore
    test_exception = {
        "exc_type": "TestParamException",
        "exc_module": "taskiq",
        "exc_message": [],
    }

    result_exc = exception_to_python(test_exception)  # type: ignore
    del taskiq.TestParamException  # type: ignore
    assert str(result_exc) == "<class 'tests.test_serialization.ParamError'>(())"


def test_json_context() -> None:
    error1 = ValueError("Context")
    error3 = ValueError("Error")

    try:
        try:
            raise error1
        except Exception as exc:
            raise error3 from exc

    except Exception as exc:
        error = exc

    value = exception_to_python(prepare_exception(error, json))
    text = traceback.format_exception(
        type(value),  # type: ignore
        value,
        tb=value.__traceback__,  # type: ignore
    )

    assert (
        traceback.format_exception_only(type(error1), error1)[0] in text  # type: ignore
    )
    assert (
        traceback.format_exception_only(type(error3), error3)[0] in text  # type: ignore
    )


def test_json_cause() -> None:
    error1 = ValueError("Context")
    error2 = ValueError("Cause")
    error3 = ValueError("Error")

    try:
        try:
            raise error1
        except Exception:
            raise error3 from error2

    except Exception as exc:
        error = exc

    value = exception_to_python(prepare_exception(error, json))
    text = traceback.format_exception(
        type(value),  # type: ignore
        value,
        tb=value.__traceback__,  # type: ignore
    )

    assert (
        traceback.format_exception_only(type(error2), error2)[0] in text  # type: ignore
    )
    assert (
        traceback.format_exception_only(type(error3), error3)[0] in text  # type: ignore
    )


def test_pickle_context() -> None:
    error1 = ValueError("Context")
    error3 = ValueError("Error")

    try:
        try:
            raise error1
        except Exception as exc:
            raise error3 from exc

    except Exception as exc:
        error = exc

    value = exception_to_python(prepare_exception(error, pickle))
    text = traceback.format_exception(
        type(value),  # type: ignore
        value,
        tb=value.__traceback__,  # type: ignore
    )

    assert (
        traceback.format_exception_only(type(error1), error1)[0] in text  # type: ignore
    )
    assert (
        traceback.format_exception_only(type(error3), error3)[0] in text  # type: ignore
    )


def test_pickle_cause() -> None:
    error1 = ValueError("Context")
    error2 = ValueError("Cause")
    error3 = ValueError("Error")

    try:
        try:
            raise error1
        except Exception:
            raise error3 from error2

    except Exception as exc:
        error = exc

    value = exception_to_python(prepare_exception(error, pickle))
    text = traceback.format_exception(
        type(value),  # type: ignore
        value,
        tb=value.__traceback__,  # type: ignore
    )

    assert (
        traceback.format_exception_only(type(error2), error2)[0] in text  # type: ignore
    )
    assert (
        traceback.format_exception_only(type(error3), error3)[0] in text  # type: ignore
    )


def _build_exception_chain(depth: int, *, use_context: bool = False) -> BaseException:
    err: BaseException = ValueError("level-0")
    for idx in range(1, depth + 1):
        nxt = RuntimeError(f"level-{idx}")
        if use_context:
            nxt.__context__ = err
            nxt.__suppress_context__ = False
        else:
            nxt.__cause__ = err
        err = nxt
    return err


@pytest.mark.parametrize("use_context", [False, True], ids=["cause", "context"])
def test_json_chained_exception_linear_complexity(
    monkeypatch: pytest.MonkeyPatch,
    use_context: bool,
) -> None:
    depth = 12
    chain = _build_exception_chain(depth, use_context=use_context)
    prepare_calls = 0
    original_prepare = serialization._prepare_exception

    def counting_prepare(*args: Any, **kwargs: Any) -> Any:
        nonlocal prepare_calls
        prepare_calls += 1
        return original_prepare(*args, **kwargs)

    monkeypatch.setattr(serialization, "_prepare_exception", counting_prepare)

    prepared = prepare_exception(chain, json)
    assert prepare_calls == depth + 1
    assert isinstance(prepared, ExceptionRepr)

    restored = exception_to_python(prepared)
    messages: list[str] = []
    cur = restored
    while cur is not None:
        messages.append(str(cur))
        cur = cur.__context__ if use_context else cur.__cause__
    assert messages == [f"level-{idx}" for idx in range(depth, -1, -1)]

    # End-to-end TaskiqResult JSON serialization must also be linear.
    prepare_calls = 0
    result: TaskiqResult[None] = TaskiqResult(
        is_err=True,
        return_value=None,
        execution_time=0.0,
        error=chain,
    )
    dumped = result.model_dump(mode="json")
    assert prepare_calls == depth + 1
    round_tripped = TaskiqResult[None].model_validate(dumped)
    assert str(round_tripped.error) == f"level-{depth}"


def test_prepare_exception_reentrant_cycle_isolation() -> None:
    cyclic = ValueError("outer")
    cyclic.__cause__ = cyclic
    nested_results: list[BaseException | ExceptionRepr] = []

    class ReentrantJsonCoder:
        def dumps(self, obj: Any) -> str:
            if not nested_results:
                nested_results.append(prepare_exception(ValueError("inner"), json))
            return json.dumps(obj)

        def loads(self, s: str) -> Any:
            return json.loads(s)

    prepared = prepare_exception(cyclic, ReentrantJsonCoder())
    assert len(nested_results) == 1
    assert isinstance(nested_results[0], ExceptionRepr)
    assert nested_results[0].exc_message == ("inner",)
    assert prepared == ExceptionRepr(
        exc_type="ValueError",
        exc_message=("outer",),
        exc_module="builtins",
        exc_cause=None,
        exc_context=None,
        exc_suppress_context=True,
    )


def test_prepare_exception_thread_safe_cycle_detection() -> None:
    cyclic = ValueError("cyclic")
    cyclic.__cause__ = cyclic
    entered = threading.Event()
    release = threading.Event()
    release_wait_results: list[bool] = []

    class BarrierJsonCoder:
        def dumps(self, obj: Any) -> str:
            if not entered.is_set():
                entered.set()
                release_wait_results.append(release.wait(timeout=5.0))
            return json.dumps(obj)

        def loads(self, s: str) -> Any:
            return json.loads(s)

    worker_result: list[BaseException | ExceptionRepr] = []
    worker_error: list[BaseException] = []

    def worker() -> None:
        try:
            worker_result.append(prepare_exception(cyclic, BarrierJsonCoder()))
        except BaseException as exc:
            worker_error.append(exc)

    thread = threading.Thread(target=worker)
    thread.start()
    try:
        assert entered.wait(timeout=5.0)
        other = prepare_exception(ValueError("other"), json)
        assert isinstance(other, ExceptionRepr)
    finally:
        release.set()
        thread.join(timeout=5.0)

    assert not thread.is_alive()
    assert not worker_error
    assert release_wait_results == [True]
    assert worker_result == [
        ExceptionRepr(
            exc_type="ValueError",
            exc_message=("cyclic",),
            exc_module="builtins",
            exc_cause=None,
            exc_context=None,
            exc_suppress_context=True,
        ),
    ]


def test_get_pickleable_exception_returns_none_for_non_pickle_coder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    outer = RuntimeError("outer")
    outer.__cause__ = ValueError("inner")
    prepare_calls = 0
    original_prepare = serialization._prepare_exception

    def counting_prepare(*args: Any, **kwargs: Any) -> Any:
        nonlocal prepare_calls
        prepare_calls += 1
        return original_prepare(*args, **kwargs)

    monkeypatch.setattr(serialization, "_prepare_exception", counting_prepare)

    assert get_pickleable_exception(outer, json) is None
    assert prepare_calls == 0


@pytest.mark.parametrize(
    "falsey_cls",
    [FalseyError, EmptySizedError],
    ids=["bool_false", "len_zero"],
)
def test_falsey_exception_preserved_round_trip(
    falsey_cls: type[Exception],
) -> None:
    unpickleable_sub = subclass_exception(
        f"Unpickleable{falsey_cls.__name__}",
        falsey_cls,
        "foo.module",
    )

    direct = exception_to_python(prepare_exception(falsey_cls("direct"), pickle))
    assert isinstance(direct, falsey_cls)
    assert direct.args == ("direct",)

    via_super = exception_to_python(
        prepare_exception(unpickleable_sub("via-super"), pickle),
    )
    assert isinstance(via_super, falsey_cls)
    assert via_super.args == ("via-super",)

    repr_with_falsey_links = ExceptionRepr(
        exc_type="RuntimeError",
        exc_message=("outer",),
        exc_module="builtins",
        exc_cause=falsey_cls("cause"),
        exc_context=falsey_cls("ctx"),
        exc_suppress_context=False,
    )
    restored = exception_to_python(repr_with_falsey_links)
    assert isinstance(restored, RuntimeError)
    assert isinstance(restored.__cause__, falsey_cls)
    assert restored.__cause__.args == ("cause",)
    assert isinstance(restored.__context__, falsey_cls)
    assert restored.__context__.args == ("ctx",)

    # Live falsey __cause__ and __context__ links round-trip through JSON and pickle.
    outer_json = RuntimeError("outer-json")
    outer_json.__cause__ = falsey_cls("live-cause")
    outer_json.__context__ = falsey_cls("live-ctx")
    outer_json.__suppress_context__ = False
    restored_live = exception_to_python(prepare_exception(outer_json, json))
    assert isinstance(restored_live, RuntimeError)
    assert isinstance(restored_live.__cause__, falsey_cls)
    assert restored_live.__cause__.args == ("live-cause",)
    assert isinstance(restored_live.__context__, falsey_cls)
    assert restored_live.__context__.args == ("live-ctx",)

    class LocalOuterError(Exception):
        pass

    outer_pickle = LocalOuterError(lambda: "outer-pickle")
    outer_pickle.__cause__ = falsey_cls("pickle-cause")
    outer_pickle.__context__ = falsey_cls("pickle-ctx")
    outer_pickle.__suppress_context__ = False
    wrapped_pickle = prepare_exception(outer_pickle, pickle)
    assert isinstance(wrapped_pickle, _UnpickleableExceptionWrapper)
    assert isinstance(wrapped_pickle.__cause__, falsey_cls)
    assert wrapped_pickle.__cause__.args == ("pickle-cause",)
    assert isinstance(wrapped_pickle.__context__, falsey_cls)
    assert wrapped_pickle.__context__.args == ("pickle-ctx",)

    # End-to-end TaskiqResult JSON round-trip + raise_for_error() must preserve error.
    result: TaskiqResult[None] = TaskiqResult(
        is_err=True,
        return_value=None,
        execution_time=0.0,
        error=falsey_cls("result-err"),
    )
    dumped = result.model_dump(mode="json")
    assert dumped["error"] is not None
    loaded = TaskiqResult[None].model_validate(dumped)
    assert isinstance(loaded.error, falsey_cls)
    assert loaded.error.args == ("result-err",)
    with pytest.raises(falsey_cls, match="result-err"):
        loaded.raise_for_error()


def test_unpickleable_wrapper_from_exception_preserves_links_with_json() -> None:
    cause = ValueError("cause")
    context = KeyError("ctx")
    outer = RuntimeError("outer")
    outer.__cause__ = cause
    outer.__context__ = context
    outer.__suppress_context__ = False

    wrapper = _UnpickleableExceptionWrapper.from_exception(outer, json)
    assert isinstance(wrapper, _UnpickleableExceptionWrapper)
    assert wrapper.__cause__ is cause
    assert wrapper.__context__ is context
    assert wrapper.__suppress_context__ is False

    self_cyclic = RuntimeError("self")
    self_cyclic.__cause__ = self_cyclic
    self_cyclic.__context__ = self_cyclic
    self_cyclic.__suppress_context__ = False

    self_wrapper = _UnpickleableExceptionWrapper.from_exception(self_cyclic, json)
    assert isinstance(self_wrapper, _UnpickleableExceptionWrapper)
    assert self_wrapper.__cause__ is self_cyclic
    assert self_wrapper.__context__ is self_cyclic
    assert self_wrapper.__suppress_context__ is False


def test_selective_coder_chained_exception_linear_complexity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class LocalError(Exception):
        pass

    depth = 12
    err: BaseException = LocalError(lambda: 0)
    for idx in range(1, depth + 1):
        nxt = LocalError(lambda idx=idx: idx)
        nxt.__cause__ = err
        err = nxt

    leaf_wrapper_probes = 0

    class SelectiveWrapperCoder:
        def dumps(self, obj: Any) -> bytes:
            nonlocal leaf_wrapper_probes
            if isinstance(obj, _UnpickleableExceptionWrapper):
                if obj.__cause__ is not None or obj.__context__ is not None:
                    raise TypeError("linked wrappers are not supported")
                leaf_wrapper_probes += 1
                return pickle.dumps(obj)
            if isinstance(obj, BaseException):
                raise TypeError("raw exceptions are not supported")
            return pickle.dumps(obj)

        def loads(self, data: bytes) -> Any:
            return pickle.loads(data)

    prepare_calls = 0
    original_prepare = serialization._prepare_exception

    def counting_prepare(*args: Any, **kwargs: Any) -> Any:
        nonlocal prepare_calls
        prepare_calls += 1
        return original_prepare(*args, **kwargs)

    monkeypatch.setattr(serialization, "_prepare_exception", counting_prepare)

    prepared = prepare_exception(err, SelectiveWrapperCoder())
    assert prepare_calls == depth + 1
    # Each node probed bare wrapper once (no redundant second probe on leaf).
    assert leaf_wrapper_probes == depth + 1

    # Top `depth` nodes fall back to ExceptionRepr; leaf succeeds as wrapper.
    cur: BaseException | ExceptionRepr | None = prepared
    repr_count = 0
    while isinstance(cur, ExceptionRepr):
        repr_count += 1
        cur = cur.exc_cause
    assert repr_count == depth
    assert isinstance(cur, _UnpickleableExceptionWrapper)


def test_stateful_coder_first_wrapper_probe_failure_preserves_links() -> None:
    class LocalError(Exception):
        pass

    outer = LocalError(lambda: "outer")
    outer.__cause__ = ValueError("cause")
    outer.__context__ = KeyError("ctx")
    outer.__suppress_context__ = False

    outer_wrapper_probes = 0

    class StatefulWrapperCoder:
        def dumps(self, obj: Any) -> bytes:
            nonlocal outer_wrapper_probes
            if isinstance(obj, _UnpickleableExceptionWrapper):
                if obj.exc_cls_name == "LocalError":
                    outer_wrapper_probes += 1
                    if outer_wrapper_probes == 1:
                        raise TypeError("reject first wrapper probe")
                return pickle.dumps(obj)
            if isinstance(obj, BaseException):
                raise TypeError("raw exceptions are not supported")
            return pickle.dumps(obj)

        def loads(self, data: bytes) -> Any:
            return pickle.loads(data)

    prepared = prepare_exception(outer, StatefulWrapperCoder())
    assert outer_wrapper_probes == 1
    assert isinstance(prepared, ExceptionRepr)
    assert isinstance(prepared.exc_cause, _UnpickleableExceptionWrapper)
    assert prepared.exc_cause.exc_cls_name == "ValueError"
    assert isinstance(prepared.exc_context, _UnpickleableExceptionWrapper)
    assert prepared.exc_context.exc_cls_name == "KeyError"
