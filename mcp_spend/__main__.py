"""Run the spend MCP server on stdin and stdout."""

from mcp_spend.server import serve


def main() -> None:
    """Start the stdio server.

    Used by: `python -m mcp_spend`.
    Changing this: returns before reading stdin, so a client gets no initialize result.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_returns_the_highest_team`.
    """
    serve()


if __name__ == "__main__":
    main()
