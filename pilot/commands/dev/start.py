from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated, ClassVar

from pilot.commands import Arg, BenchMode, Command


@dataclass(kw_only=True)
class DevStartCommand(Command):
    name: ClassVar[str] = "start"
    help: ClassVar[str] = "Run the app's bench in the foreground until Ctrl-C."
    group: ClassVar[str] = "dev"
    bench_mode: ClassVar[BenchMode] = BenchMode.NONE

    memray: Annotated[bool, Arg(help="Profile the web process with memray (lite mode only).")] = False
    no_watch: Annotated[bool, Arg(help="Disable the Python auto-reload watch thread.")] = False

    def run(self) -> None:
        """Start the workspace bench."""
        from pilot.core.workspace import Workspace

        Workspace.current().start(on_progress=self.report, memray=self.memray, no_watch=self.no_watch)
