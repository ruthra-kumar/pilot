"""The Turso daemon: one resident database engine per site, shared by every
process on a bench so BEGIN CONCURRENT transactions can conflict-check against
each other instead of each process opening the file on its own."""
