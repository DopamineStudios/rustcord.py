"""
Parity audit tool comparing rustcord public surface area against reference discord.py (2.8.0a).
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path

REF_DIR = (
    Path("vendor/discord.py/discord")
    if Path("vendor/discord.py/discord").exists()
    else Path("/home/divyam/refs/discord.py/discord")
)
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
        Path("voice_client.py"),
        Path("opus.py"),
        Path("player.py"),
        Path("oggparse.py"),
        Path("welcome_screen.py"),
        Path("widget.py"),
        Path("interactions.py"),
        Path("components.py"),
        Path("webhook/__init__.py"),
        Path("webhook/async_.py"),
        Path("webhook/sync.py"),
        Path("ui/__init__.py"),
        Path("ui/item.py"),
        Path("ui/view.py"),
        Path("ui/dynamic.py"),
        Path("ui/modal.py"),
        Path("ui/action_row.py"),
        Path("ui/button.py"),
        Path("ui/select.py"),
        Path("ui/text_input.py"),
        Path("ui/checkbox.py"),
        Path("ui/radio.py"),
        Path("ui/file_upload.py"),
        Path("ui/container.py"),
        Path("ui/section.py"),
        Path("ui/separator.py"),
        Path("ui/text_display.py"),
        Path("ui/media_gallery.py"),
        Path("ui/thumbnail.py"),
        Path("ui/file.py"),
        Path("ui/label.py"),
        Path("app_commands/__init__.py"),
        Path("app_commands/tree.py"),
        Path("app_commands/commands.py"),
        Path("app_commands/checks.py"),
        Path("app_commands/errors.py"),
        Path("app_commands/installs.py"),
        Path("app_commands/models.py"),
        Path("app_commands/namespace.py"),
        Path("app_commands/transformers.py"),
        Path("app_commands/translator.py"),
        Path("__main__.py"),
        Path("ext/tasks/__init__.py"),
        Path("ext/commands/__init__.py"),
        Path("ext/commands/_types.py"),
        Path("ext/commands/bot.py"),
        Path("ext/commands/cog.py"),
        Path("ext/commands/context.py"),
        Path("ext/commands/converter.py"),
        Path("ext/commands/cooldowns.py"),
        Path("ext/commands/core.py"),
        Path("ext/commands/errors.py"),
        Path("ext/commands/flags.py"),
        Path("ext/commands/help.py"),
        Path("ext/commands/hybrid.py"),
        Path("ext/commands/parameters.py"),
        Path("ext/commands/view.py"),
    }

    src_files = {
        p.relative_to(SRC_DIR)
        for p in SRC_DIR.rglob("*.py")
        if p.name != "__pycache__"
        and (p.name in ("_types.py", "__init__.py", "__main__.py") or not p.name.startswith("_"))
    }
    unimplemented_core = core_milestone_files - src_files
    if unimplemented_core:
        print(f"Error: Missing core milestone files: {unimplemented_core}")
        sys.exit(1)

    total_ref_symbols = 0
    total_src_symbols = 0
    missing_any = False
    for rel_path in core_milestone_files:
        ref_path = REF_DIR / rel_path
        src_path = SRC_DIR / rel_path
        if ref_path.exists() and src_path.exists():
            ref_syms = get_public_symbols_from_ast(ref_path)
            src_syms = get_public_symbols_from_ast(src_path)
            total_ref_symbols += len(ref_syms)
            total_src_symbols += len(src_syms)
            missing = ref_syms - src_syms
            if missing:
                print(f"Module {rel_path} missing public symbols: {sorted(missing)}")
                missing_any = True

    print(f"Audited {len(core_milestone_files)} core modules.")
    print(
        f"Reference public symbols: {total_ref_symbols}, Rustcord public symbols: {total_src_symbols}"
    )
    if missing_any:
        print("Parity audit failed due to missing public symbols.")
        sys.exit(1)
    print("Parity audit passed successfully.")
    sys.exit(0)


if __name__ == "__main__":
    main()
