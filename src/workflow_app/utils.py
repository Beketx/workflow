import re
from typing import Any, Dict

TEMPLATE_PATTERN = re.compile(r"\{\{\s*([a-zA-Z0-9_\-]+)\.(\w+)\s*\}\}")


def resolve_templates(config: Dict[str, Any], results: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    def resolve_value(val: Any) -> Any:
        if isinstance(val, str):
            def repl(m: re.Match[str]) -> str:
                node_id = m.group(1)
                key = m.group(2)
                return str(results.get(node_id, {}).get(key, ""))

            return TEMPLATE_PATTERN.sub(repl, val)
        if isinstance(val, dict):
            return {k: resolve_value(v) for k, v in val.items()}
        if isinstance(val, list):
            return [resolve_value(v) for v in val]
        return val

    return resolve_value(config)  # type: ignore[return-value]
