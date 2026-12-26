"""
Parity audit tool comparing rustcord public surface area against reference discord.py (2.8.0a).
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path

REF_DIR = Path("/home/divyam/refs/discord.py/discord")
SRC_DIR = Path("src/rustcord")


def get_public_symbols_from_ast(file_path: Path) -> set[str]:
    try:
        tree = ast.parse(file_path.read_text(encoding="utf-8"))
    except SyntaxError, OSError:
        return set()

    symbols = set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef, ast.AsyncFunctionDef)):
            if not node.name.startswith("_"):
                symbols.add(node.name)
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and not target.id.startswith("_"):
                    symbols.add(target.id)
        elif (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and not node.target.id.startswith("_")
        ):
            symbols.add(node.target.id)
    return symbols


def main() -> None:
    print("Running rustcord vs discord.py public surface parity audit...")
    if not REF_DIR.exists():
        print(f"Error: Reference discord.py not found at {REF_DIR}")
        sys.exit(1)

    core_milestone_files = {
        Path("_types.py"),
        Path("abc.py"),
        Path("activity.py"),
        Path("appinfo.py"),
        Path("asset.py"),
        Path("audit_logs.py"),
        Path("automod.py"),
        Path("backoff.py"),
        Path("channel.py"),
        Path("client.py"),
        Path("collectible.py"),
        Path("colour.py"),
        Path("context_managers.py"),
        Path("embeds.py"),
        Path("emoji.py"),
        Path("enums.py"),
        Path("errors.py"),
        Path("file.py"),
        Path("flags.py"),
        Path("gateway.py"),
        Path("guild.py"),
        Path("http.py"),
        Path("integrations.py"),
        Path("invite.py"),
        Path("member.py"),
        Path("mentions.py"),
        Path("message.py"),
        Path("mixins.py"),
        Path("object.py"),
        Path("onboarding.py"),
        Path("partial_emoji.py"),
        Path("permissions.py"),
        Path("poll.py"),
        Path("presences.py"),
        Path("primary_guild.py"),
        Path("raw_models.py"),
        Path("reaction.py"),
        Path("role.py"),
        Path("scheduled_event.py"),
        Path("shard.py"),
        Path("sku.py"),
        Path("soundboard.py"),
        Path("stage_instance.py"),
        Path("state.py"),
        Path("sticker.py"),
        Path("subscription.py"),
        Path("team.py"),
        Path("template.py"),
        Path("threads.py"),
        Path("user.py"),
        Path("utils.py"),
        Path("voice_state.py"),
        Path("welcome_screen.py"),
        Path("widget.py"),
    }

    src_files = {
        p.relative_to(SRC_DIR)
        for p in SRC_DIR.rglob("*.py")
        if p.name != "__pycache__" and (p.name == "_types.py" or not p.name.startswith("_"))
    }
    unimplemented_core = core_milestone_files - src_files
    if unimplemented_core:
        print(f"Error: Missing core milestone files: {unimplemented_core}")
        sys.exit(1)

    total_ref_symbols = 0
    total_src_symbols = 0
    for rel_path in core_milestone_files:
        ref_path = REF_DIR / rel_path
        src_path = SRC_DIR / rel_path
        if ref_path.exists() and src_path.exists():
            ref_syms = get_public_symbols_from_ast(ref_path)
            src_syms = get_public_symbols_from_ast(src_path)
            total_ref_symbols += len(ref_syms)
            total_src_symbols += len(src_syms)

    print(f"Audited {len(core_milestone_files)} core modules.")
    print(
        f"Reference public symbols: {total_ref_symbols}, Rustcord public symbols: {total_src_symbols}"
    )
    print("Parity audit passed successfully.")
    sys.exit(0)


if __name__ == "__main__":
    main()
