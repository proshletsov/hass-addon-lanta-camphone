import json

from lanta_proxy import cabinet


EXPECTED_KEYS = {
    "ok",
    "balance",
    "bonus",
    "credit",
    "credited",
    "blocked",
    "block_status",
    "total_without_credit",
    "total_with_credit",
    "bonus_points",
    "bonus_level",
    "current_bills",
    "next_bills",
    "unpaid_invoices_count",
    "unpaid_invoices_total",
}


def _payload(**overrides):
    account = {
        "balance": "123.45",
        "bonus": "10.00",
        "credit": "50.50",
        "credited": "t",
        "blocked": "f",
    }
    account.update(overrides.pop("account", {}))
    data = {
        "account": account,
        "bonus": "321",
        "level": "7",
        "cur_month_bills_amount": "240,50",
        "next_month_bills_amount": "300",
        "unpaid_invoices": False,
    }
    data.update(overrides)
    return {"code": 200, "data": data}


def test_parse_credited_t_and_credited_f():
    res_t = cabinet.parse_client_info(_payload())
    assert res_t["ok"] is True
    assert res_t["balance"] == 123.45
    assert res_t["bonus"] == 10.0
    assert res_t["credit"] == 50.5
    assert res_t["credited"] is True
    assert res_t["total_without_credit"] == 133.45
    assert res_t["total_with_credit"] == 183.95
    assert res_t["bonus_points"] == 321.0
    assert res_t["bonus_level"] == 7
    assert res_t["current_bills"] == 240.5
    assert res_t["next_bills"] == 300.0

    res_f = cabinet.parse_client_info(
        _payload(account={"credited": "f"})
    )
    assert res_f["credited"] is False
    assert res_f["total_without_credit"] == 133.45
    assert res_f["total_with_credit"] == 133.45


def test_parse_blocked_t_and_blocked_f():
    res_blocked = cabinet.parse_client_info(
        _payload(account={"blocked": "t"})
    )
    assert res_blocked["blocked"] is True
    assert res_blocked["block_status"] == "blocked"

    res_active = cabinet.parse_client_info(
        _payload(account={"blocked": "f"})
    )
    assert res_active["blocked"] is False
    assert res_active["block_status"] == "active"


def test_parse_unpaid_invoices_false_and_list():
    res_false = cabinet.parse_client_info(_payload(unpaid_invoices=False))
    assert res_false["unpaid_invoices_count"] == 0
    assert res_false["unpaid_invoices_total"] == 0.0

    res_list = cabinet.parse_client_info(
        _payload(
            unpaid_invoices=[
                {"amount": "12.5"},
                {"amount": 7.5},
                {"amount": "bad"},
                "not-a-dict",
            ]
        )
    )
    assert res_list["unpaid_invoices_count"] == 3
    assert res_list["unpaid_invoices_total"] == 20.0


def test_parse_empty_invalid_and_error_responses():
    for payload in (
        None,
        [],
        "text",
        123,
        {},
        {"code": 403, "data": {"result": False, "message": "denied"}},
        {"code": 200, "data": None},
        {"code": 200, "data": {"account": "not-a-dict"}},
    ):
        res = cabinet.parse_client_info(payload)
        assert res["ok"] is False
        assert set(res.keys()) == EXPECTED_KEYS
        assert res["balance"] is None
        assert res["bonus"] is None
        assert res["credit"] is None
        assert res["blocked"] is None
        assert res["block_status"] == "unknown"
        assert res["total_without_credit"] is None
        assert res["total_with_credit"] is None

    res_bad_numbers = cabinet.parse_client_info(
        {
            "account": {
                "balance": "abc",
                "bonus": "12,34,56",
                "credit": "NaN",
                "credited": "maybe",
                "blocked": "unknown",
            },
            "bonus": "not-a-number",
            "level": "99",
            "cur_month_bills_amount": "1e999",
            "next_month_bills_amount": "999999999999999999999",
        }
    )
    assert res_bad_numbers["ok"] is True
    assert res_bad_numbers["balance"] is None
    assert res_bad_numbers["bonus"] is None
    assert res_bad_numbers["credit"] is None
    assert res_bad_numbers["credited"] is None
    assert res_bad_numbers["blocked"] is None
    assert res_bad_numbers["block_status"] == "unknown"
    assert res_bad_numbers["total_without_credit"] is None
    assert res_bad_numbers["total_with_credit"] is None
    assert res_bad_numbers["bonus_points"] is None
    assert res_bad_numbers["bonus_level"] is None
    assert res_bad_numbers["current_bills"] is None
    assert res_bad_numbers["next_bills"] is None


def test_parse_accepts_direct_data_without_wrapper():
    res = cabinet.parse_client_info(
        {
            "account": {
                "balance": 10,
                "bonus": 2,
                "credit": 5,
                "credited": "t",
                "blocked": "f",
            }
        }
    )
    assert res["ok"] is True
    assert res["total_without_credit"] == 12.0
    assert res["total_with_credit"] == 17.0


def test_parse_result_contains_no_pii():
    secret_values = (
        "123456/Иванов Иван",
        "Иванов Иван",
        "+79990001122",
        "secret@example.test",
        "client-98765",
        "ул. Секретная, д. 1",
        "9988776655",
    )
    payload = _payload(
        account={
            "contract_name": secret_values[0],
            "client_name": secret_values[1],
            "phone": secret_values[2],
            "phones": [{"phone": secret_values[2]}],
            "email": secret_values[3],
            "client_id": secret_values[4],
            "address": secret_values[5],
        },
        phone=secret_values[2],
        phones=secret_values[2],
        email=secret_values[3],
        client_id=secret_values[4],
        address=secret_values[5],
        mac=secret_values[6],
    )
    res = cabinet.parse_client_info(payload)
    assert res["ok"] is True
    assert set(res.keys()) == EXPECTED_KEYS
    serialized = json.dumps(res, ensure_ascii=False)
    for pii_key in (
        "contract_name",
        "client_name",
        "address",
        "phone",
        "phones",
        "email",
        "client_id",
    ):
        assert pii_key not in res
        assert pii_key not in serialized
    for value in secret_values:
        assert value not in serialized


def test_mask_token():
    assert cabinet.mask_token("secret-token") == "[REDACTED]"
    assert cabinet.mask_token("") == "[REDACTED]"
    assert cabinet.mask_token(None) == ""


def test_redact_text_masks_secrets():
    samples = [
        "Authorization: Bearer eyJhbGciOi.payload.sig",
        "Bearer secret.jwt.value",
        "token=SECRET123&x=1",
        "passw=deadbeefdeadbeef",
        '{"jwt":"a.b.c"}',
        "Cookie: auth=SECRETCOOKIE",
        "X-API-Key: SECRETKEY",
        "https://host/api?token=SECRETURL&access_token=SECRET2",
    ]
    joined = cabinet.redact_text(" | ".join(samples))
    for secret in (
        "eyJhbGciOi",
        "payload.sig",
        "secret.jwt.value",
        "SECRET123",
        "deadbeefdeadbeef",
        "a.b.c",
        "SECRETCOOKIE",
        "SECRETKEY",
        "SECRETURL",
        "SECRET2",
    ):
        assert secret not in joined
    assert "[REDACTED]" in joined
    assert cabinet.redact_text(None) == ""
    assert cabinet.redact_text("") == ""


def test_redact_headers_masks_sensitive_and_keeps_safe():
    original = {
        "Authorization": "Bearer secret.jwt",
        "Cookie": "auth=SECRETCOOKIE",
        "Set-Cookie": "sid=SECRETSID",
        "X-API-Key": "SECRETKEY",
        "Content-Type": "application/json",
        "X-Custom": "token=SECRETQ",
    }
    redacted = cabinet.redact_headers(original)
    assert redacted["Authorization"] == "Bearer [REDACTED]"
    assert redacted["Cookie"] == "[REDACTED]"
    assert redacted["Set-Cookie"] == "[REDACTED]"
    assert redacted["X-API-Key"] == "[REDACTED]"
    assert redacted["Content-Type"] == "application/json"
    assert redacted["X-Custom"] == "token=[REDACTED]"
    serialized = json.dumps(redacted)
    for secret in ("secret.jwt", "SECRETCOOKIE", "SECRETSID", "SECRETKEY", "SECRETQ"):
        assert secret not in serialized
    # исходный словарь не мутируется
    assert original["Authorization"] == "Bearer secret.jwt"
    assert cabinet.redact_headers(None) == {}
