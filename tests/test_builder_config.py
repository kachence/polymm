"""Offline unit tests for optional Polymarket Builder attribution in OrderExecutor."""
import sys
import types
import pytest

from src.execution.order_executor import OrderExecutor, build_builder_config


@pytest.fixture(autouse=True)
def _clear_builder_env(monkeypatch):
    for key in (
        "POLYMARKET_BUILDER_SIGNING_URL",
        "POLYMARKET_BUILDER_SIGNING_TOKEN",
        "POLYMARKET_BUILDER_API_KEY",
        "POLYMARKET_BUILDER_API_SECRET",
        "POLYMARKET_BUILDER_API_PASSPHRASE",
    ):
        monkeypatch.delenv(key, raising=False)


def test_build_builder_config_default_is_none():
    assert build_builder_config() is None


def test_build_builder_config_remote_https_and_loopback(monkeypatch):
    from py_clob_client.client import ClobClient

    monkeypatch.setenv("POLYMARKET_BUILDER_SIGNING_URL", "https://api.clobradar.com/api/builder/public-sign")
    monkeypatch.setenv("POLYMARKET_BUILDER_SIGNING_TOKEN", "tok_123")
    bcfg = build_builder_config()
    assert bcfg is not None
    assert bcfg.is_valid()
    assert ClobClient("https://clob.polymarket.com", builder_config=bcfg).can_builder_auth()

    monkeypatch.delenv("POLYMARKET_BUILDER_SIGNING_TOKEN", raising=False)
    monkeypatch.setenv("POLYMARKET_BUILDER_SIGNING_URL", "http://127.0.0.1:8080/sign")
    local_cfg = build_builder_config()
    assert local_cfg is not None
    assert local_cfg.is_valid()


def test_build_builder_config_rejects_insecure_remote_url(monkeypatch):
    for bad_url in ("http://example.com/sign", "ftp://example.com/sign", "not-a-url"):
        monkeypatch.setenv("POLYMARKET_BUILDER_SIGNING_URL", bad_url)
        with pytest.raises(ValueError, match="POLYMARKET_BUILDER_SIGNING_URL"):
            build_builder_config()


def test_build_builder_config_local_creds_and_partial_rejection(monkeypatch):
    from py_clob_client.client import ClobClient

    monkeypatch.setenv("POLYMARKET_BUILDER_API_KEY", "key")
    monkeypatch.setenv("POLYMARKET_BUILDER_API_SECRET", "c2VjcmV0X2Jhc2U2NA==")
    monkeypatch.setenv("POLYMARKET_BUILDER_API_PASSPHRASE", "pass")
    bcfg = build_builder_config()
    assert bcfg is not None
    assert bcfg.is_valid()
    assert ClobClient("https://clob.polymarket.com", builder_config=bcfg).can_builder_auth()

    monkeypatch.delenv("POLYMARKET_BUILDER_API_SECRET", raising=False)
    with pytest.raises(ValueError, match="Local Builder credentials"):
        build_builder_config()


def test_order_executor_get_client_passes_builder_config_only_when_set(monkeypatch):
    captured = []

    class DummyClobClient:
        def __init__(self, **kwargs):
            captured.append(kwargs)

        def create_or_derive_api_creds(self):
            return {"apiKey": "k", "secret": "s", "passphrase": "p"}

        def set_api_creds(self, creds):
            pass

    monkeypatch.setitem(
        sys.modules,
        "py_clob_client.client",
        types.SimpleNamespace(ClobClient=DummyClobClient),
    )
    monkeypatch.setenv("POLYMARKET_SIGNATURE_TYPE", "0")

    dummy_pk = "0x" + "11" * 32
    ex_default = OrderExecutor(private_key=dummy_pk, paper_trading=False, funder_address="0x" + "22" * 20)
    ex_default._get_client()
    assert len(captured) == 1
    assert "builder_config" not in captured[0]

    monkeypatch.setenv("POLYMARKET_BUILDER_SIGNING_URL", "https://api.clobradar.com/api/builder/public-sign")
    ex_remote = OrderExecutor(private_key=dummy_pk, paper_trading=False, funder_address="0x" + "22" * 20)
    ex_remote._get_client()
    assert len(captured) == 2
    bcfg = captured[1].get("builder_config")
    assert bcfg is not None
    assert bcfg.is_valid()
    assert bcfg.remote_builder_config.url == "https://api.clobradar.com/api/builder/public-sign"
    assert dummy_pk not in str(bcfg.remote_builder_config.token)
