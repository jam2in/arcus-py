"""Response cases shared by the protocol tests and the connection drivers."""

from collections.abc import Callable
from dataclasses import dataclass

from arcus import (
    ArcusClientError,
    ArcusConnectionError,
    ArcusDecodeError,
    ArcusError,
    ArcusServerError,
)
from arcus._command.attr import ItemAttributes, prepare_get_attr
from arcus._command.flush import prepare_flush
from arcus._command.kv import prepare_get, prepare_set
from arcus._command.vector import (
    VectorOptions,
    prepare_vop_create,
    prepare_vop_delete,
    prepare_vop_drop,
    prepare_vop_search,
    prepare_vop_upsert,
)
from arcus._protocol.request import Exchange
from arcus._protocol.status import Redirected
from arcus.transcoder import ArcusTranscoder

T = ArcusTranscoder()


@dataclass(frozen=True, slots=True)
class Case:
    name: str
    make: Callable[[], Exchange[object]]
    response: bytes
    result: object = None
    error: type[Exception] | None = None


def _get() -> Exchange[object]:
    return prepare_get(b"k", T)()


def _set() -> Exchange[object]:
    return prepare_set(b"k", "v", 0, T)()


def _get_attr() -> Exchange[object]:
    return prepare_get_attr(b"k")()


def _vop_create() -> Exchange[object]:
    return prepare_vop_create(b"k", VectorOptions(dim=3))()


def _vop_upsert() -> Exchange[object]:
    return prepare_vop_upsert(b"k", "v", [1.0], None)()


def _vop_search() -> Exchange[object]:
    return prepare_vop_search(b"k", "v", 2, None, False)()


def _vop_search_with_meta() -> Exchange[object]:
    return prepare_vop_search(b"k", "v", 2, None, True)()


def _vop_delete() -> Exchange[object]:
    return prepare_vop_delete(b"k", "v")()


def _vop_drop() -> Exchange[object]:
    return prepare_vop_drop(b"k")()


def _flush_all() -> Exchange[object]:
    return prepare_flush(None, 0)()


def _flush_prefix() -> Exchange[object]:
    return prepare_flush(b"p", 0)()


CASES: list[Case] = [
    Case("get_hit", _get, b'VALUE k 0 3\r\n"v"\r\nEND\r\n', result="v"),
    Case("get_miss", _get, b"END\r\n"),
    Case(
        "get_dict",
        _get,
        b'VALUE k 0 8\r\n{"a": 1}\r\nEND\r\n',
        result={"a": 1},
    ),
    Case("get_empty_string", _get, b'VALUE k 0 2\r\n""\r\nEND\r\n', result=""),
    Case("get_ignores_flags", _get, b'VALUE k 512 3\r\n"v"\r\nEND\r\n', result="v"),
    Case(
        "get_bad_terminator",
        _get,
        b'VALUE k 0 3\r\n"v"XXEND\r\n',
        error=ArcusConnectionError,
    ),
    Case(
        "get_missing_end",
        _get,
        b'VALUE k 0 3\r\n"v"\r\nSTORED\r\n',
        error=ArcusConnectionError,
    ),
    Case(
        "get_wrong_key",
        _get,
        b'VALUE other 0 3\r\n"v"\r\nEND\r\n',
        error=ArcusConnectionError,
    ),
    Case(
        "get_bad_length",
        _get,
        b"VALUE k 0 x\r\n",
        error=ArcusConnectionError,
    ),
    Case(
        "get_decode_error",
        _get,
        b"VALUE k 0 3\r\nnot\r\nEND\r\n",
        error=ArcusDecodeError,
    ),
    Case(
        "get_short_eof",
        _get,
        b'VALUE k 0 5\r\n"ab',
        error=ArcusConnectionError,
    ),
    Case("set_stored", _set, b"STORED\r\n", result=True),
    Case("set_type_mismatch", _set, b"TYPE_MISMATCH\r\n", result=False),
    Case(
        "get_attr_kv",
        _get_attr,
        b"ATTR type=kv\r\nATTR flags=0\r\nATTR expiretime=100\r\nEND\r\n",
        result=ItemAttributes(type="kv", flags=0, expiretime=100),
    ),
    Case(
        "get_attr_sticky",
        _get_attr,
        b"ATTR type=kv\r\nATTR flags=0\r\nATTR expiretime=-1\r\nEND\r\n",
        result=ItemAttributes(type="kv", flags=0, expiretime=-1),
    ),
    Case(
        "get_attr_list",
        _get_attr,
        b"ATTR type=list\r\nATTR flags=7\r\nATTR expiretime=0\r\n"
        b"ATTR count=2\r\nATTR maxcount=4000\r\n"
        b"ATTR overflowaction=tail_trim\r\nATTR readable=on\r\nEND\r\n",
        result=ItemAttributes(
            type="list",
            flags=7,
            expiretime=0,
            count=2,
            maxcount=4000,
            overflowaction="tail_trim",
            readable=True,
        ),
    ),
    Case(
        "get_attr_btree",
        _get_attr,
        b"ATTR type=b+tree\r\nATTR flags=0\r\nATTR expiretime=0\r\n"
        b"ATTR count=3\r\nATTR maxcount=4000\r\n"
        b"ATTR overflowaction=smallest_trim\r\nATTR readable=off\r\n"
        b"ATTR maxbkeyrange=0\r\nATTR minbkey=1\r\nATTR maxbkey=30\r\n"
        b"ATTR trimmed=1\r\nEND\r\n",
        result=ItemAttributes(
            type="b+tree",
            flags=0,
            expiretime=0,
            count=3,
            maxcount=4000,
            overflowaction="smallest_trim",
            readable=False,
            maxbkeyrange=0,
            minbkey=1,
            maxbkey=30,
            trimmed=True,
        ),
    ),
    Case(
        "get_attr_btree_byte_array_bkey",
        _get_attr,
        b"ATTR type=b+tree\r\nATTR flags=0\r\nATTR expiretime=0\r\n"
        b"ATTR count=2\r\nATTR maxcount=4000\r\n"
        b"ATTR overflowaction=smallest_trim\r\nATTR readable=on\r\n"
        b"ATTR maxbkeyrange=0x0A\r\nATTR minbkey=0x0001\r\nATTR maxbkey=0xFF\r\n"
        b"ATTR trimmed=0\r\nEND\r\n",
        result=ItemAttributes(
            type="b+tree",
            flags=0,
            expiretime=0,
            count=2,
            maxcount=4000,
            overflowaction="smallest_trim",
            readable=True,
            maxbkeyrange=b"\x0a",
            minbkey=b"\x00\x01",
            maxbkey=b"\xff",
            trimmed=False,
        ),
    ),
    Case(
        "get_attr_empty_btree",
        _get_attr,
        b"ATTR type=b+tree\r\nATTR flags=0\r\nATTR expiretime=0\r\n"
        b"ATTR count=0\r\nATTR maxcount=4000\r\n"
        b"ATTR overflowaction=smallest_trim\r\nATTR readable=on\r\n"
        b"ATTR maxbkeyrange=0\r\nATTR minbkey=-1\r\nATTR maxbkey=-1\r\n"
        b"ATTR trimmed=0\r\nEND\r\n",
        result=ItemAttributes(
            type="b+tree",
            flags=0,
            expiretime=0,
            count=0,
            maxcount=4000,
            overflowaction="smallest_trim",
            readable=True,
            maxbkeyrange=0,
            trimmed=False,
        ),
    ),
    Case("get_attr_not_found", _get_attr, b"NOT_FOUND\r\n"),
    Case(
        "get_attr_client_error",
        _get_attr,
        b"CLIENT_ERROR bad command line format\r\n",
        error=ArcusClientError,
    ),
    Case(
        "get_attr_server_error",
        _get_attr,
        b"SERVER_ERROR out of memory\r\n",
        error=ArcusServerError,
    ),
    Case(
        "get_attr_wrong_order",
        _get_attr,
        b"ATTR flags=0\r\nATTR type=kv\r\nATTR expiretime=100\r\nEND\r\n",
        error=ArcusConnectionError,
    ),
    Case(
        "get_attr_kv_with_collection_line",
        _get_attr,
        b"ATTR type=kv\r\nATTR flags=0\r\nATTR expiretime=0\r\nATTR count=1\r\nEND\r\n",
        error=ArcusConnectionError,
    ),
    Case(
        "get_attr_btree_without_btree_lines",
        _get_attr,
        b"ATTR type=b+tree\r\nATTR flags=0\r\nATTR expiretime=0\r\n"
        b"ATTR count=0\r\nATTR maxcount=4000\r\n"
        b"ATTR overflowaction=smallest_trim\r\nATTR readable=on\r\nEND\r\n",
        error=ArcusConnectionError,
    ),
    Case(
        "get_attr_no_value",
        _get_attr,
        b"ATTR type\r\n",
        error=ArcusConnectionError,
    ),
    Case(
        "get_attr_bad_flags",
        _get_attr,
        b"ATTR type=kv\r\nATTR flags=x\r\nATTR expiretime=100\r\nEND\r\n",
        error=ArcusConnectionError,
    ),
    Case(
        "get_attr_bad_expiretime",
        _get_attr,
        b"ATTR type=kv\r\nATTR flags=0\r\nATTR expiretime=--1\r\nEND\r\n",
        error=ArcusConnectionError,
    ),
    Case(
        "get_attr_bad_bkey",
        _get_attr,
        b"ATTR type=b+tree\r\nATTR flags=0\r\nATTR expiretime=0\r\n"
        b"ATTR count=1\r\nATTR maxcount=4000\r\n"
        b"ATTR overflowaction=smallest_trim\r\nATTR readable=on\r\n"
        b"ATTR maxbkeyrange=0\r\nATTR minbkey=0xZZ\r\nATTR maxbkey=0xZZ\r\n"
        b"ATTR trimmed=0\r\nEND\r\n",
        error=ArcusConnectionError,
    ),
    Case(
        "get_attr_too_few_lines",
        _get_attr,
        b"ATTR type=kv\r\nEND\r\n",
        error=ArcusConnectionError,
    ),
    Case("get_attr_no_lines", _get_attr, b"END\r\n", error=ArcusConnectionError),
    Case(
        "get_attr_missing_end",
        _get_attr,
        b"ATTR type=kv\r\nATTR flags=0\r\nATTR expiretime=100\r\nSTORED\r\n",
        error=ArcusConnectionError,
    ),
    Case(
        "get_attr_switchover",
        _get_attr,
        b"SWITCHOVER 127.0.0.1:11212\r\n",
        error=Redirected,
    ),
    Case("get_attr_repl_slave", _get_attr, b"REPL_SLAVE\r\n", error=Redirected),
    Case("vop_create_created", _vop_create, b"CREATED\r\n", result=True),
    Case("vop_create_exists", _vop_create, b"EXISTS\r\n", result=False),
    Case(
        "vop_create_bad_command_line",
        _vop_create,
        b"CLIENT_ERROR bad command line format\r\n",
        error=ArcusClientError,
    ),
    Case("vop_upsert_stored", _vop_upsert, b"STORED\r\n", result=True),
    Case("vop_upsert_replaced", _vop_upsert, b"REPLACED\r\n", result=True),
    Case("vop_upsert_not_found", _vop_upsert, b"NOT_FOUND\r\n", result=False),
    Case(
        "vop_upsert_type_mismatch",
        _vop_upsert,
        b"TYPE_MISMATCH\r\n",
        result=False,
    ),
    Case("vop_upsert_overflowed", _vop_upsert, b"OVERFLOWED\r\n", result=False),
    Case(
        "vop_upsert_bad_value",
        _vop_upsert,
        b"CLIENT_ERROR bad value\r\n",
        error=ArcusClientError,
    ),
    Case(
        "vop_search_results",
        _vop_search,
        b"VECTORS 2\r\na 0.5\r\nb 1.5e-5\r\nEND\r\n",
        result=[("a", 0.5, None), ("b", 1.5e-5, None)],
    ),
    Case("vop_search_empty", _vop_search, b"VECTORS 0\r\nEND\r\n", result=[]),
    Case(
        "vop_search_with_meta",
        _vop_search_with_meta,
        b'VECTORS 1\r\na 0.5 11\r\n{"n":"\xea\xb0\x80"}\r\nEND\r\n',
        result=[("a", 0.5, {"n": "가"})],
    ),
    Case("vop_search_not_found", _vop_search, b"NOT_FOUND\r\n"),
    Case("vop_search_no_element", _vop_search, b"NOT_FOUND_ELEMENT\r\n"),
    Case("vop_search_type_mismatch", _vop_search, b"TYPE_MISMATCH\r\n"),
    Case(
        "vop_search_bad_count",
        _vop_search,
        b"VECTORS x\r\nEND\r\n",
        error=ArcusConnectionError,
    ),
    Case(
        "vop_search_bad_line",
        _vop_search,
        b"VECTORS 1\r\na\r\nEND\r\n",
        error=ArcusConnectionError,
    ),
    Case(
        "vop_search_missing_end",
        _vop_search,
        b"VECTORS 1\r\na 0.5\r\nSTORED\r\n",
        error=ArcusConnectionError,
    ),
    Case(
        "vop_search_bad_meta",
        _vop_search_with_meta,
        b"VECTORS 1\r\na 0.5 3\r\nnot\r\nEND\r\n",
        error=ArcusDecodeError,
    ),
    Case(
        "vop_search_bad_filter",
        _vop_search,
        b"CLIENT_ERROR bad value\r\n",
        error=ArcusClientError,
    ),
    Case("vop_delete_deleted", _vop_delete, b"DELETED\r\n", result=True),
    Case("vop_delete_not_found", _vop_delete, b"NOT_FOUND\r\n", result=False),
    Case(
        "vop_delete_no_element",
        _vop_delete,
        b"NOT_FOUND_ELEMENT\r\n",
        result=False,
    ),
    Case(
        "vop_delete_type_mismatch",
        _vop_delete,
        b"TYPE_MISMATCH\r\n",
        result=False,
    ),
    Case(
        "vop_delete_unexpected",
        _vop_delete,
        b"STORED\r\n",
        error=ArcusConnectionError,
    ),
    Case("vop_drop_dropped", _vop_drop, b"DROPPED\r\n", result=True),
    Case("vop_drop_not_found", _vop_drop, b"NOT_FOUND\r\n", result=False),
    Case("vop_drop_type_mismatch", _vop_drop, b"TYPE_MISMATCH\r\n", result=False),
    Case(
        "vop_drop_unexpected",
        _vop_drop,
        b"DELETED\r\n",
        error=ArcusConnectionError,
    ),
    Case("flush_all_ok", _flush_all, b"OK\r\n", True),
    Case("flush_prefix_ok", _flush_prefix, b"OK\r\n", True),
    Case("flush_prefix_not_found", _flush_prefix, b"NOT_FOUND\r\n", False),
    Case(
        "flush_prefix_too_long",
        _flush_prefix,
        b"CLIENT_ERROR too long prefix name\r\n",
        error=ArcusClientError,
    ),
    Case(
        "server_error",
        _set,
        b"SERVER_ERROR out of memory\r\n",
        error=ArcusServerError,
    ),
    Case(
        "client_error",
        _set,
        b"CLIENT_ERROR bad data chunk\r\n",
        error=ArcusClientError,
    ),
    Case("error", _set, b"ERROR\r\n", error=ArcusError),
    Case(
        "switchover",
        _set,
        b"SWITCHOVER 127.0.0.1:11212\r\n",
        error=Redirected,
    ),
    Case("repl_slave", _set, b"REPL_SLAVE\r\n", error=Redirected),
    Case(
        "unknown_line",
        _set,
        b"WHAT\r\n",
        error=ArcusConnectionError,
    ),
]
