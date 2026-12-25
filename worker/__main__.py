from shared.runtime import idle_until_signal


def main() -> None:
    """Start the trace worker and leave it idle until a signal. The stream consumer is
    phase 5 and is not running.

    Used by: python -m worker and the worker service in docker-compose.yml.
    Changing this: makes the worker exit immediately or skip migrations. Compose expects this process
    to stay up.
    Test: `uv run python -m worker`.
    """
    idle_until_signal("trace-worker", "trace-worker idle; stream consumer starts in phase 5")


if __name__ == "__main__":
    main()
