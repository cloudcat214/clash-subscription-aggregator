from __future__ import annotations

from aggregator.pipeline import _rename_duplicate_proxies


def _proxy(name: str, server: str) -> dict[str, object]:
    return {
        "name": name,
        "type": "ss",
        "server": server,
        "port": 8388,
        "cipher": "aes-256-gcm",
        "password": "synthetic-password",
    }


def test_rename_duplicate_proxies_keeps_every_node() -> None:
    """重名节点必须全部保留，只改名字；否则 mihomo 会拒绝整份配置。"""
    proxies = [
        _proxy("NL-HTTP-34", "a.example.invalid"),
        _proxy("JP-01", "b.example.invalid"),
        _proxy("NL-HTTP-34", "c.example.invalid"),
        _proxy("NL-HTTP-34", "d.example.invalid"),
    ]

    renamed, count = _rename_duplicate_proxies(proxies)

    assert count == 2
    assert len(renamed) == len(proxies)
    names = [str(item["name"]) for item in renamed]
    assert len(set(names)) == len(names)
    assert names[0] == "NL-HTTP-34"
    assert names[1] == "JP-01"
    assert names[2] == "NL-HTTP-34#2"
    assert names[3] == "NL-HTTP-34#3"
    # 服务器等其余字段原样保留
    assert renamed[2]["server"] == "c.example.invalid"
    assert renamed[1]["server"] == "b.example.invalid"


def test_rename_duplicate_proxies_leaves_unique_list_untouched() -> None:
    proxies = [_proxy("A", "a.example.invalid"), _proxy("B", "b.example.invalid")]

    renamed, count = _rename_duplicate_proxies(proxies)

    assert count == 0
    assert renamed == proxies


def test_rename_duplicate_proxies_avoids_colliding_with_existing_suffix() -> None:
    """已经存在 ``X#2`` 时，重复的 ``X`` 不能再撞上去。"""
    proxies = [
        _proxy("X", "a.example.invalid"),
        _proxy("X#2", "b.example.invalid"),
        _proxy("X", "c.example.invalid"),
    ]

    renamed, count = _rename_duplicate_proxies(proxies)

    names = [str(item["name"]) for item in renamed]
    assert len(set(names)) == len(names)
    assert count == 1
    assert names == ["X", "X#2", "X#3"]
