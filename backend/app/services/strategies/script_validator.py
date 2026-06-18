"""AST-based validation for user-uploaded trading scripts.

Checks for dangerous imports, function calls, and patterns before
allowing a script to be executed.
"""

import ast
import logging

logger = logging.getLogger(__name__)

# Modules the user script is allowed to import
ALLOWED_IMPORTS = {
    "math", "statistics", "decimal", "fractions",
    "datetime", "time",
    "json", "csv",
    "collections", "itertools", "functools",
    "typing",
    "numpy", "pandas", "ta",
    "logging",
}

# Built-in functions that are blocked
BLOCKED_BUILTINS = {
    "exec", "eval", "compile", "__import__",
    "globals", "locals", "vars", "dir",
    "getattr", "setattr", "delattr",
    "open", "input", "breakpoint",
    "exit", "quit",
}

# Attribute access patterns that are blocked
BLOCKED_ATTRIBUTES = {
    "__subclasses__", "__bases__", "__class__",
    "__globals__", "__code__", "__builtins__",
    "__import__",
}


class ScriptValidationError(Exception):
    """Raised when a script fails validation."""
    pass


def validate_script(source_code: str) -> list[str]:
    """Validate a user script. Returns list of issues found.

    Raises ScriptValidationError if the script is invalid/dangerous.
    """
    issues = []

    # Parse the AST
    try:
        tree = ast.parse(source_code)
    except SyntaxError as e:
        raise ScriptValidationError(f"Syntax error: {e}")

    # Walk the AST
    for node in ast.walk(tree):
        # Check imports
        if isinstance(node, ast.Import):
            for alias in node.names:
                module = alias.name.split(".")[0]
                if module not in ALLOWED_IMPORTS:
                    issues.append(f"Forbidden import: '{alias.name}'. Allowed: {sorted(ALLOWED_IMPORTS)}")

        elif isinstance(node, ast.ImportFrom):
            if node.module:
                module = node.module.split(".")[0]
                if module not in ALLOWED_IMPORTS:
                    issues.append(f"Forbidden import: 'from {node.module}'. Allowed: {sorted(ALLOWED_IMPORTS)}")

        # Check blocked built-in calls
        elif isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name):
                if node.func.id in BLOCKED_BUILTINS:
                    issues.append(f"Forbidden function call: '{node.func.id}()'")

        # Check blocked attribute access
        elif isinstance(node, ast.Attribute):
            if node.attr in BLOCKED_ATTRIBUTES:
                issues.append(f"Forbidden attribute access: '.{node.attr}'")

    # Check for the required class structure
    has_strategy_class = False
    has_on_tick = False

    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef):
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    if item.name == "on_tick":
                        has_on_tick = True
                        has_strategy_class = True

    if not has_strategy_class or not has_on_tick:
        issues.append(
            "Script must contain a class with an 'on_tick' method. "
            "See the template for the expected format."
        )

    if issues:
        raise ScriptValidationError("; ".join(issues))

    return []


def validate_script_file(file_path: str) -> list[str]:
    """Validate a script file on disk."""
    with open(file_path, "r") as f:
        source = f.read()
    return validate_script(source)
