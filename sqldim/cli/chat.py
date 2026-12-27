"""CLI chat command — ``sqldim nl chat``.

Interactive conversational REPL for the DGM Supervisor agent.  Answering a
data question needs a language model (``--model-provider``): without one
``dgm_query`` is NOT_IMPLEMENTED and only the other contract tools run.
``--demo`` selects the heuristic path instead (D47).
Uses rich for output rendering and prompt_toolkit for input handling,
maintaining conversation history across turns within a session.
"""

from __future__ import annotations

import argparse
import uuid
from collections.abc import Callable
from typing import Any


def _check_interactive_deps() -> tuple[bool, str]:
    """Check if interactive dependencies (rich, prompt_toolkit) are available."""
    missing: list[str] = []
    try:
        import rich  # noqa: F401
    except ImportError:
        missing.append("rich")
    try:
        import prompt_toolkit  # noqa: F401
    except ImportError:
        missing.append("prompt-toolkit")
    if missing:
        return False, (
            f"Missing: {', '.join(missing)}. "
            "Install with: pip install 'sqldim[interactive]'"
        )
    return True, ""


def _select_datasets_interactive(
    all_datasets: list[str],
    *,
    _prompt_fn: Callable[[str], str] | None = None,
) -> list[str]:
    """Present an interactive dataset picker using prompt_toolkit."""
    from rich.console import Console
    from rich.table import Table

    if _prompt_fn is None:
        from prompt_toolkit import prompt as _pt_prompt

        _prompt_fn = _pt_prompt

    console = Console()

    table = Table(title="Available Datasets", show_lines=False)
    table.add_column("#", style="bold cyan", width=4)
    table.add_column("Dataset", style="green")
    for i, ds in enumerate(all_datasets, 1):
        table.add_row(str(i), ds)
    console.print(table)
    console.print(
        "\n[dim]Enter dataset numbers (comma-separated) or 'all' for all datasets:[/dim]"
    )

    while True:
        choice = _prompt_fn("datasets> ").strip()
        if not choice or choice.lower() == "all":
            return all_datasets
        picked, retry_silently = _parse_dataset_choice(choice, all_datasets, console)
        if picked:
            return picked
        if retry_silently:
            continue
        console.print("[yellow]Try again — enter numbers, names, or 'all'.[/yellow]")


def _pick_by_index(choice: str, all_datasets: list[str], console: Any) -> list[str]:
    """Select datasets by 1-based numbers; raises ValueError on non-integers."""
    indices = [int(x.strip()) for x in choice.split(",")]
    selected = []
    for idx in indices:
        if not 1 <= idx <= len(all_datasets):
            console.print(f"[red]Invalid number: {idx}[/red]")
            return []
        selected.append(all_datasets[idx - 1])
    return sorted(set(selected))


def _parse_dataset_choice(
    choice: str, all_datasets: list[str], console: Any
) -> tuple[list[str], bool]:
    """Parse a picker answer into datasets.

    Returns ``(selection, retry_silently)``: an empty selection means the
    answer was not usable; ``retry_silently`` is set when an error message
    was already printed for unknown names.
    """
    try:
        return _pick_by_index(choice, all_datasets, console), False
    except ValueError:
        # Try matching by name
        names = [x.strip() for x in choice.split(",")]
        valid = [n for n in names if n in all_datasets]
        invalid = [n for n in names if n not in all_datasets]
        if invalid:
            console.print(f"[red]Unknown: {', '.join(invalid)}[/red]")
            return [], True
        return sorted(set(valid)), False


def _run_repl(
    new_runtime: Callable[[], Any],
    datasets: list[str],
    *,
    verbose: bool = False,
    _session_factory: Callable[[], Any] | None = None,
) -> int:
    """Run the interactive REPL loop."""
    from rich.console import Console
    from rich.panel import Panel

    from sqldim.core.query.dgm.nl.supervisor._graph import run_supervisor

    console = Console()

    if _session_factory is not None:
        session = _session_factory()
    else:
        from prompt_toolkit import PromptSession
        from prompt_toolkit.history import InMemoryHistory

        session = PromptSession(history=InMemoryHistory())

    thread_id_base = f"chat-{uuid.uuid4().hex[:8]}"
    turn_counter = 0
    conversation_history: list[dict[str, str]] = []
    asked_back: Any = None  # what the last answer asked of the user

    # Welcome banner
    console.print(
        Panel.fit(
            "[bold cyan]sqldim chat[/bold cyan] — Interactive DGM Supervisor\n"
            f"[dim]Datasets: {', '.join(datasets)}[/dim]\n"
            "[dim]Type [bold]/help[/bold] for commands, "
            "[bold]/quit[/bold] or Ctrl-D to exit[/dim]",
            border_style="cyan",
        )
    )

    while True:
        try:
            utterance = session.prompt("\n🔍 sqldim> ").strip()
        except (EOFError, KeyboardInterrupt):
            console.print("\n[dim]Goodbye![/dim]")
            return 0

        if not utterance:
            continue

        # Slash commands
        if utterance.startswith("/"):
            if _handle_slash_command(
                utterance, console, datasets, conversation_history
            ):
                return 0
            continue

        # One supervisor turn; a fresh runtime gives each turn its own deadline
        with console.status("[bold cyan]Thinking...[/bold cyan]", spinner="dots"):
            turn_counter += 1
            result = run_supervisor(
                utterance,
                new_runtime(),
                thread_id=f"{thread_id_base}-{turn_counter}",
                history=list(conversation_history),
                open_question=asked_back if conversation_history else None,
            )
        asked_back = result.asked_back

        _render_turn(result, utterance, console, conversation_history, verbose)

    return 0  # pragma: no cover  — loop exits via return above


def _print_history(console: Any, conversation_history: list[dict[str, str]]) -> None:
    """Print the conversation history, truncating long assistant replies."""
    if not conversation_history:
        console.print("[dim]No conversation history yet.[/dim]")
        return
    for entry in conversation_history:
        role = entry["role"]
        content = entry["content"]
        if role == "user":
            console.print(f"[bold green]You:[/bold green] {content}")
        else:
            console.print(
                f"[bold cyan]sqldim:[/bold cyan] {content[:120]}..."
                if len(content) > 120
                else f"[bold cyan]sqldim:[/bold cyan] {content}"
            )


def _handle_slash_command(
    utterance: str,
    console: Any,
    datasets: list[str],
    conversation_history: list[dict[str, str]],
) -> bool:
    """Handle a ``/command``; return True when the REPL must exit."""
    from rich.panel import Panel

    cmd = utterance.lower().split()[0]
    if cmd in ("/quit", "/exit", "/q"):
        console.print("[dim]Goodbye![/dim]")
        return True
    if cmd == "/help":
        console.print(
            Panel(
                "[bold]/help[/bold]     — Show this help\n"
                "[bold]/datasets[/bold] — List active datasets\n"
                "[bold]/history[/bold]  — Show conversation history\n"
                "[bold]/clear[/bold]    — Clear conversation history\n"
                "[bold]/quit[/bold]     — Exit the REPL",
                title="Commands",
                border_style="blue",
            )
        )
    elif cmd == "/datasets":
        console.print(f"[cyan]Active datasets:[/cyan] {', '.join(datasets)}")
    elif cmd == "/history":
        _print_history(console, conversation_history)
    elif cmd == "/clear":
        conversation_history.clear()
        console.print("[dim]Conversation history cleared.[/dim]")
    else:
        console.print(f"[yellow]Unknown command: {cmd}. Type /help.[/yellow]")
    return False


def _render_turn(
    result: Any,
    utterance: str,
    console: Any,
    conversation_history: list[dict[str, str]],
    verbose: bool,
) -> None:
    """Print one supervisor answer and record it in the history."""
    from rich.markdown import Markdown
    from rich.panel import Panel

    synthesis = result.synthesis or ""
    if synthesis:
        console.print()
        console.print(Panel(Markdown(synthesis), border_style="green"))

        # Update conversation history
        conversation_history.append({"role": "user", "content": utterance})
        conversation_history.append({"role": "assistant", "content": synthesis})
    else:
        console.print("[yellow]No synthesis produced.[/yellow]")

    if verbose:
        visited = result.visited_nodes
        timings = result.node_timings
        console.print(f"\n[dim]Nodes: {' → '.join(visited)}[/dim]")
        timing_parts = [f"{n}: {ms}ms" for n, ms in timings.items()]
        console.print(f"[dim]Timings: {', '.join(timing_parts)}[/dim]")


def cmd_chat(args: argparse.Namespace) -> int:
    """Run the interactive chat REPL."""
    ok, msg = _check_interactive_deps()
    if not ok:
        print(f"[sqldim chat] {msg}")
        return 1

    from sqldim.application.ask import KNOWN_DATASETS
    from sqldim.core.query.dgm.nl._agents import make_model
    from sqldim.application.supervisor_host import local_supervisor_runtime

    all_datasets = sorted(KNOWN_DATASETS.keys())
    if not all_datasets:
        print("[sqldim chat] No datasets discovered.")
        return 1  # pragma: no cover

    # Dataset selection
    selected: list[str] | None = getattr(args, "datasets", None)
    if selected:
        unknown = [d for d in selected if d not in all_datasets]
        if unknown:
            print(f"[sqldim chat] Unknown dataset(s): {', '.join(unknown)}")
            print(f"[sqldim chat] Available: {', '.join(all_datasets)}")
            return 1
        datasets = sorted(selected)
    else:
        datasets = _select_datasets_interactive(all_datasets)

    # Build LLM model
    model_provider: str | None = getattr(args, "model_provider", None)
    model_name: str | None = getattr(args, "model", None)

    llm_model = None
    if model_provider:
        try:
            llm_model = make_model(provider=model_provider, model_name=model_name)
        except Exception as exc:
            print(f"[sqldim chat] Warning: could not build LLM model: {exc}")

    demo = bool(getattr(args, "demo", False))

    def new_runtime() -> Any:
        return local_supervisor_runtime(datasets, model=llm_model, demo=demo)

    return _run_repl(new_runtime, datasets, verbose=getattr(args, "verbose", False))
