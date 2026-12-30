from nse_tracker.sheets import service_account_json


def test_prefers_existing_gcp_secret(monkeypatch):
    monkeypatch.setenv("GCP_SERVICE_ACCOUNT", '{"client_email":"existing"}')
    monkeypatch.setenv("GOOGLE_SERVICE_ACCOUNT_JSON", '{"client_email":"fallback"}')
    assert "existing" in service_account_json()


def test_falls_back_to_google_service_account_json(monkeypatch):
    monkeypatch.delenv("GCP_SERVICE_ACCOUNT", raising=False)
    monkeypatch.setenv("GOOGLE_SERVICE_ACCOUNT_JSON", '{"client_email":"fallback"}')
    assert "fallback" in service_account_json()


def test_missing_credentials_are_empty(monkeypatch):
    monkeypatch.delenv("GCP_SERVICE_ACCOUNT", raising=False)
    monkeypatch.delenv("GOOGLE_SERVICE_ACCOUNT_JSON", raising=False)
    assert service_account_json() == ""
