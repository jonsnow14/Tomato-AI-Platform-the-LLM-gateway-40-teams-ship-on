from shared.runtime import serve


def main() -> None:
    serve("control.app:app", 8081)


if __name__ == "__main__":
    main()
