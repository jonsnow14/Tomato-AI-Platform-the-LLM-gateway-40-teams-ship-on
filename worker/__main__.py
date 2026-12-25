from shared.runtime import idle_until_signal


def main() -> None:
    idle_until_signal("trace-worker", "trace-worker idle; stream consumer starts in phase 5")


if __name__ == "__main__":
    main()
