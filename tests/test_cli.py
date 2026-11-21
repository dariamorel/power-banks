import subprocess
import sys

from rental.auth import verify


def test_cli_entrypoints_do_not_shadow_python_standard_library():
    stack_help = subprocess.run(
        [sys.executable, "scripts/stack.py", "--help"], check=True, capture_output=True, text=True
    )
    assert "restart" in stack_help.stdout and "config" in stack_help.stdout
    help_result = subprocess.run(
        [sys.executable, "scripts/emulate.py", "--help"], check=True, capture_output=True, text=True
    )
    assert "--rps" in help_result.stdout
    result = subprocess.run(
        [sys.executable, "scripts/issue_token.py", "alice"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert verify(result.stdout.strip(), "local-demo-auth-secret") == "alice"
