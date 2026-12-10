from orderservice.settings import Settings


def test_settings_reuse_existing_external_api_configuration() -> None:
    settings = Settings(
        POSTGRES_USERNAME="user",
        POSTGRES_PASSWORD="password",
        POSTGRES_HOST="localhost",
        POSTGRES_DATABASE_NAME="orders",
        EXTERNAL_API_KEY="shared-key",
        EXTERNAL_API_URL="https://external.test",
        KUBE_URL="https://orders.test",
        KAFKA_BOOTSTRAP_SERVERS="localhost:9092",
    )

    assert settings.EXTERNAL_API_URL == "https://external.test"
    assert settings.EXTERNAL_API_KEY == "shared-key"
    assert settings.ORDER_EVENTS_TOPIC == "student_system-order.events"
    assert not hasattr(settings, "NOTIFICATIONS_SERVICE_URL")
    assert not hasattr(settings, "NOTIFICATIONS_API_KEY")
