from shared.runtime import serve


def main() -> None:
    serve("gateway.app:app", 8080)


if __name__ == "__main__":
    main()
