"""Настройки: бюджет ожидания дубликата обязан покрывать TTL клейма."""

import pytest

from payment.config import Settings

pytestmark = [
    pytest.mark.unit,
    pytest.mark.config,
]


@pytest.fixture(autouse=True)
def disable_local_env_file(monkeypatch: pytest.MonkeyPatch) -> None:
    """Не позволяет конфигурационным тестам читать локальный .env разработчика."""
    monkeypatch.setitem(Settings.model_config, "env_file", None)


def make_settings(**overrides) -> Settings:
    return Settings(
        api_key="k" * 10,
        webhook_secret="s" * 10,
        **overrides,
    )


class TestClaimBudget:
    def test_defaults_satisfy_the_invariant(self) -> None:
        settings = make_settings()

        assert settings.claim_ttl_seconds + 2 * settings.claim_poll_seconds < (
            settings.retry_wait_budget
        )

    def test_ttl_below_gateway_time_is_rejected(self) -> None:
        # короче шлюза: второй consumer перехватил бы клейм у работающего первого
        with pytest.raises(
            ValueError,
            match="must be at least",
        ):
            make_settings(
                claim_ttl_seconds=3,
                process_max_seconds=5.0,
            )

    def test_ttl_must_cover_gateway_plus_finalize_margin(self) -> None:
        # 5с шлюза + 5с запаса на финализацию = 10с минимум
        with pytest.raises(
            ValueError,
            match="at least",
        ):
            make_settings(
                claim_ttl_seconds=8,
                process_max_seconds=5.0,
            )

    def test_ttl_needs_strict_margin_below_budget(self) -> None:
        # budget = 48 при дефолтах: 47 + 2*0.5 = 48 -> запаса нет, отклоняем
        with pytest.raises(
            ValueError,
            match="duplicate-wait budget",
        ):
            make_settings(claim_ttl_seconds=47)

    def test_budget_counts_waits_and_retry_ttls(self) -> None:
        settings = make_settings(
            max_attempts=3,
            claim_wait_seconds=10,
            retry_base_delay=1.0,
            retry_factor=2.0,
        )

        # 3 ожидания по 10с + TTL retry.1 (1с) и retry.2 (2с)
        assert settings.retry_wait_budget == pytest.approx(33.0)

    def test_ttl_above_budget_is_rejected(self) -> None:
        # TTL 60с превышает бюджет ожидания дубликата и не даёт перехватить клейм.
        with pytest.raises(
            ValueError,
            match="duplicate-wait budget",
        ):
            make_settings(
                claim_ttl_seconds=60,
                claim_wait_seconds=15,
            )

    def test_ttl_can_be_reduced_to_fit(self) -> None:
        settings = make_settings(
            claim_ttl_seconds=30,
            claim_wait_seconds=15,
        )

        assert settings.claim_ttl_seconds < settings.retry_wait_budget

    def test_ttl_just_below_the_strict_limit_is_accepted(self) -> None:
        settings = make_settings(
            claim_ttl_seconds=46,
            claim_wait_seconds=15,
        )

        assert settings.claim_ttl_seconds + 2 * settings.claim_poll_seconds < (
            settings.retry_wait_budget
        )

    def test_bigger_wait_allows_bigger_ttl(self) -> None:
        settings = make_settings(
            claim_ttl_seconds=60,
            claim_wait_seconds=25,
        )

        assert settings.claim_ttl_seconds <= settings.retry_wait_budget


class TestNumericLimits:
    """Конфиг не должен пропускать значения, ломающие TTL-цепочки и клеймы.

    Ноль в `retry_base_delay` даёт TTL 0 — retry-очередь возвращает сообщение
    мгновенно, то есть горячий цикл; `claim_poll_seconds=0` — busy-loop опроса
    клейма; `consumer_prefetch=0` в aio-pika означает «без ограничения».
    """

    @pytest.mark.parametrize(
        "delay",
        [
            0,
            -1.0,
        ],
    )
    def test_non_positive_retry_base_delay_is_rejected(
        self,
        delay: float,
    ) -> None:
        with pytest.raises(
            ValueError,
            match="PAYMENT_RETRY_BASE_DELAY",
        ):
            make_settings(retry_base_delay=delay)

    @pytest.mark.parametrize(
        "factor",
        [
            0,
            -2.0,
            0.5,
        ],
    )
    def test_retry_factor_below_one_is_rejected(
        self,
        factor: float,
    ) -> None:
        with pytest.raises(
            ValueError,
            match="PAYMENT_RETRY_FACTOR",
        ):
            make_settings(retry_factor=factor)

    @pytest.mark.parametrize(
        "attempts",
        [
            0,
            -1,
            1,
        ],
    )
    def test_max_attempts_below_two_is_rejected(
        self,
        attempts: int,
    ) -> None:
        with pytest.raises(
            ValueError,
            match="PAYMENT_MAX_ATTEMPTS",
        ):
            make_settings(max_attempts=attempts)

    @pytest.mark.parametrize(
        "prefetch",
        [
            0,
            -5,
        ],
    )
    def test_non_positive_prefetch_is_rejected(
        self,
        prefetch: int,
    ) -> None:
        with pytest.raises(
            ValueError,
            match="PAYMENT_CONSUMER_PREFETCH",
        ):
            make_settings(consumer_prefetch=prefetch)

    @pytest.mark.parametrize(
        "poll",
        [
            0,
            -0.5,
        ],
    )
    def test_non_positive_claim_poll_is_rejected(
        self,
        poll: float,
    ) -> None:
        with pytest.raises(
            ValueError,
            match="PAYMENT_CLAIM_POLL_SECONDS",
        ):
            make_settings(claim_poll_seconds=poll)

    @pytest.mark.parametrize(
        "wait",
        [
            0,
            -1.0,
        ],
    )
    def test_non_positive_claim_wait_is_rejected(
        self,
        wait: float,
    ) -> None:
        with pytest.raises(
            ValueError,
            match="PAYMENT_CLAIM_WAIT_SECONDS",
        ):
            make_settings(claim_wait_seconds=wait)

    @pytest.mark.parametrize(
        "delay",
        [
            0,
            -3.0,
        ],
    )
    def test_non_positive_infra_retry_delay_is_rejected(
        self,
        delay: float,
    ) -> None:
        with pytest.raises(
            ValueError,
            match="PAYMENT_INFRA_RETRY_BASE_DELAY",
        ):
            make_settings(infra_retry_base_delay=delay)

    def test_defaults_are_accepted(self) -> None:
        settings = make_settings()

        assert settings.max_attempts >= 2
        assert settings.consumer_prefetch >= 1
        assert settings.claim_poll_seconds > 0
        assert settings.claim_wait_seconds > 0
        assert settings.infra_retry_base_delay > 0

    def test_infra_retry_policy_shares_the_attempt_budget(self) -> None:
        settings = make_settings(
            max_attempts=4,
            infra_retry_base_delay=3.0,
            retry_factor=2.5,
        )

        policy = settings.infra_retry_policy

        assert policy.max_attempts == 4
        assert policy.base_delay == 3.0
        assert policy.factor == 2.5
        assert policy.delay_for_attempt(attempt=2) == pytest.approx(7.5)


class TestSecrets:
    @pytest.mark.parametrize("field", ["api_key", "webhook_secret"])
    @pytest.mark.parametrize(
        "placeholder",
        [
            "local-dev-key",
            "local-webhook-secret",
            " LOCAL-DEV-KEY ",
            " LOCAL-WEBHOOK-SECRET ",
        ],
    )
    def test_compose_local_placeholders_are_rejected(
        self, field: str, placeholder: str
    ) -> None:
        with pytest.raises(ValueError, match="insecure default"):
            Settings(
                api_key=placeholder if field == "api_key" else "k" * 10,
                webhook_secret=placeholder if field == "webhook_secret" else "s" * 10,
            )

    @pytest.mark.parametrize("field", ["api_key", "webhook_secret"])
    def test_missing_secret_is_rejected(
        self, field: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv(f"PAYMENT_{field.upper()}", raising=False)

        with pytest.raises(ValueError, match=f"PAYMENT_{field.upper()}"):
            if field == "api_key":
                Settings(webhook_secret="s" * 10)
            else:
                Settings(api_key="k" * 10)

    @pytest.mark.parametrize("field", ["api_key", "webhook_secret"])
    @pytest.mark.parametrize("blank", ["", "   "])
    def test_blank_secret_is_rejected(self, field: str, blank: str) -> None:
        with pytest.raises(ValueError, match=f"PAYMENT_{field.upper()}"):
            Settings(
                api_key=blank if field == "api_key" else "k" * 10,
                webhook_secret=blank if field == "webhook_secret" else "s" * 10,
            )

    def test_explicit_non_placeholder_secrets_are_accepted(self) -> None:
        settings = make_settings()

        assert settings.api_key == "k" * 10
        assert settings.webhook_secret == "s" * 10

    def test_empty_key_is_rejected(self) -> None:
        with pytest.raises(
            ValueError,
            match="PAYMENT_API_KEY",
        ):
            Settings(
                api_key="",
                webhook_secret="s" * 10,
            )

    def test_default_placeholder_is_rejected(self) -> None:
        with pytest.raises(
            ValueError,
            match="PAYMENT_WEBHOOK_SECRET",
        ):
            Settings(
                api_key="k" * 10,
                webhook_secret="change-me-webhook-signing-secret",
            )

    @pytest.mark.parametrize(
        (
            "api_key",
            "webhook_secret",
            "message",
        ),
        [
            (
                "change-this-api-key",
                "s" * 10,
                "PAYMENT_API_KEY",
            ),
            (
                "k" * 10,
                "change-this-webhook-secret",
                "PAYMENT_WEBHOOK_SECRET",
            ),
        ],
    )
    def test_env_example_placeholders_are_rejected(
        self,
        api_key: str,
        webhook_secret: str,
        message: str,
    ) -> None:
        with pytest.raises(
            ValueError,
            match=message,
        ):
            Settings(
                api_key=api_key,
                webhook_secret=webhook_secret,
            )
