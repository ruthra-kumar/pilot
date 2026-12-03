from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated, ClassVar

from pilot.commands import Arg, Command


@dataclass(kw_only=True)
class RunCommand(Command):
    name: ClassVar[str] = "start"
    help: ClassVar[str] = "Start all bench processes."
    supports_all_benches: ClassVar[bool] = True

    memray: Annotated[bool, Arg(help="Profile the web process with memray (lite mode only).")] = False
    no_watch: Annotated[bool, Arg(help="Disable the Python auto-reload watch thread.")] = False

    def run(self) -> None:
        """Start the bench."""
        self.bench.start(on_progress=self.report, memray=self.memray, no_watch=self.no_watch)
