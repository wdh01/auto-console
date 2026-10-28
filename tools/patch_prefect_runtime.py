"""Apply AutoConsole's small patches to the bundled Prefect runtime.

Run this after rebuilding ``runtime/`` with ``tools/build_runtime.py`` (the
build script calls it automatically).  The patches are intentionally narrow and
idempotent, so running this file multiple times is safe.

Three patches are applied:

0. Prefect server - ``RunDeployment.render_parameters`` registers the event
   Jinja filters (``ui_url``, ``flow_run_id``, ...).  Without this, using
   ``{{ flow_run | ui_url }}`` in deployment parameters fails because only
   webhook/notification actions register those filters.

1. Prefect UI v2 - "Run a deployment" automation action gets a
   ``Parameters (JSON)`` field.  The server and the form schema in Prefect 3.8
   already support templated action parameters; only the field was missing from
   the bundled UI.  This lets an Automation pass flow execution details (flow
   name, run id, state, timestamps, UI URL, ...) to a notification deployment.

2. Prefect server - user Jinja templates with ``| tojson`` can serialise the
   common Prefect types UUID / datetime / date / time / timedelta / Decimal.
   Without this, a template such as ``{{ flow_run.id }}`` in a RunDeployment
   action fails with ``TypeError: Object of type UUID is not JSON
   serializable`` because Prefect wraps v1-style parameter templates in a
   ``| tojson`` expression to preserve their type.
"""

from __future__ import annotations

import sys
from pathlib import Path

APP_ROOT = Path(__file__).resolve().parents[1]
SITE_PACKAGES = APP_ROOT / "runtime" / "python" / "Lib" / "site-packages"
PREFECT_DIR = SITE_PACKAGES / "prefect"
USER_TEMPLATES = PREFECT_DIR / "server" / "utilities" / "user_templates.py"
ACTIONS = PREFECT_DIR / "server" / "events" / "actions.py"

UI_GLOB = "**/assets/automation-wizard-*.js"

PARAMETERS_COMPONENT = r'''Pt2=({index:e})=>{let t=v(),[n,r]=(0,U.useState)(``),[i,a]=(0,U.useState)(null);(0,U.useEffect)(()=>{let n=t.getValues(`actions.${e}.parameters`);typeof n===`string`?r(n):n&&typeof n===`object`&&r(JSON.stringify(n,null,2))},[e]);let o=n=>{r(n);if(!n.trim()){a(null);t.setValue(`actions.${e}.parameters`,void 0,{shouldDirty:!0,shouldValidate:!0});return}try{let i=JSON.parse(n);if(!i||typeof i!==`object`||Array.isArray(i))throw Error(`Parameters must be a JSON object`);a(null);t.setValue(`actions.${e}.parameters`,i,{shouldDirty:!0,shouldValidate:!0})}catch(i){a(`Invalid JSON: ${i.message}`);t.setValue(`actions.${e}.parameters`,n,{shouldDirty:!0,shouldValidate:!0})}};return(0,H.jsxs)(F,{className:`flex flex-col`,children:[(0,H.jsx)(R,{children:`Parameters (JSON)`}),(0,H.jsx)(L,{children:(0,H.jsxs)(`div`,{className:`space-y-2`,children:[(0,H.jsx)(Pe,{value:n,onChange:e=>o(e.target.value),placeholder:`{"flow_name": "{{ flow.name }}", "flow_run_id": "{{ flow_run.id }}"}`,className:i?`border-destructive`:``,rows:6}),i&&(0,H.jsx)(`p`,{className:`text-sm text-destructive`,children:i}),(0,H.jsx)(`p`,{className:`text-sm text-muted-foreground`,children:`Jinja templates can use flow, flow_run, deployment, work_pool, work_queue, task_run, event and labels. Example: {{ flow.name }}, {{ flow_run.id }}, {{ flow_run.state.name }}, {{ flow_run.state.message }}, {{ flow_run | ui_url }}`})]})}),(0,H.jsx)(z,{})]})},'''

UI_ANCHOR_ET = "Et=({action:e,index:t})=>{"
UI_ANCHOR_FRAGMENT = (
    "return(0,H.jsx)(H.Fragment,{children:(0,H.jsx)(I,{control:i.control,"
    "name:`actions.${t}.deployment_id`,render:({field:t})=>{let i=Tt(s,t.value);"
)
UI_ANCHOR_TAIL = "(0,H.jsx)(z,{})]})}})})},Dt=({deploymentWithFlow:e})=>"


def patch_user_templates() -> bool:
    if not USER_TEMPLATES.is_file():
        print(f"  ! not found: {USER_TEMPLATES}")
        return False

    text = USER_TEMPLATES.read_text(encoding="utf-8")

    if "isinstance(value, uuid.UUID)" in text:
        print("  = user_templates.py already patched")
        return False

    old_imports = (
        "from collections.abc import Mapping\n"
        "from typing import TYPE_CHECKING, Any, Optional\n"
    )
    new_imports = (
        "import datetime\n"
        "import uuid\n"
        "from collections.abc import Mapping\n"
        "from decimal import Decimal\n"
        "from typing import TYPE_CHECKING, Any, Optional\n"
    )
    if old_imports not in text:
        print("  ! user_templates.py: import block not recognised")
        return False
    text = text.replace(old_imports, new_imports, 1)

    old_json = (
        "    elif isinstance(value, tuple):\n"
        "        return tuple(_prepare_value_for_json(nested_value) for nested_value in value)\n"
        "    else:\n"
        "        return value\n"
    )
    new_json = (
        "    elif isinstance(value, tuple):\n"
        "        return tuple(_prepare_value_for_json(nested_value) for nested_value in value)\n"
        "    elif isinstance(value, (datetime.datetime, datetime.date, datetime.time)):\n"
        "        return value.isoformat()\n"
        "    elif isinstance(value, datetime.timedelta):\n"
        "        return value.total_seconds()\n"
        "    elif isinstance(value, uuid.UUID):\n"
        "        return str(value)\n"
        "    elif isinstance(value, Decimal):\n"
        "        return float(value)\n"
        "    else:\n"
        "        return value\n"
    )
    if old_json not in text:
        print("  ! user_templates.py: _prepare_value_for_json not recognised")
        return False
    text = text.replace(old_json, new_json, 1)

    USER_TEMPLATES.write_text(text, encoding="utf-8", newline="")
    print("  + user_templates.py: UUID/datetime JSON serialisation")
    return True


def patch_run_deployment_filters() -> bool:
    if not ACTIONS.is_file():
        print(f"  ! not found: {ACTIONS}")
        return False

    text = ACTIONS.read_text(encoding="utf-8")
    marker = "Register the event-related Jinja filters"
    if marker in text:
        print("  = actions.py already patched")
        return False

    old = (
        "    async def render_parameters(\n"
        '        self, triggered_action: "TriggeredAction"\n'
        "    ) -> Dict[str, Any]:\n"
        "        parameters = copy.deepcopy(self.parameters) or {}\n"
    )
    new = (
        "    async def render_parameters(\n"
        '        self, triggered_action: "TriggeredAction"\n'
        "    ) -> Dict[str, Any]:\n"
        "        # Register the event-related Jinja filters (ui_url, flow_run_id, ...)\n"
        "        # before rendering.  _render() does this for webhook/notification\n"
        "        # actions, but deployment parameters are rendered through hydrate()\n"
        "        # instead, so without this call `{{ flow_run | ui_url }}` fails with\n"
        '        # "No filter named \'ui_url\'".\n'
        "        self._register_filters_if_needed()\n"
        "\n"
        "        parameters = copy.deepcopy(self.parameters) or {}\n"
    )
    if old not in text:
        print("  ! actions.py: render_parameters not recognised")
        return False
    text = text.replace(old, new, 1)
    ACTIONS.write_text(text, encoding="utf-8", newline="")
    print("  + actions.py: register Jinja filters for deployment parameters")
    return True


def patch_ui_bundle(path: Path) -> bool:
    text = path.read_text(encoding="utf-8")

    if "Parameters (JSON)" in text:
        print(f"  = already patched: {path.relative_to(APP_ROOT)}")
        return False

    if (
        text.count(UI_ANCHOR_ET) != 1
        or text.count(UI_ANCHOR_FRAGMENT) != 1
        or text.count(UI_ANCHOR_TAIL) != 1
    ):
        print(f"  ! UI anchors not recognised: {path.relative_to(APP_ROOT)}")
        return False

    text = text.replace(UI_ANCHOR_ET, PARAMETERS_COMPONENT + UI_ANCHOR_ET, 1)
    text = text.replace(
        UI_ANCHOR_FRAGMENT,
        "return(0,H.jsxs)(H.Fragment,{children:[(0,H.jsx)(I,{control:i.control,"
        "name:`actions.${t}.deployment_id`,render:({field:t})=>{let i=Tt(s,t.value);",
        1,
    )
    text = text.replace(
        UI_ANCHOR_TAIL,
        "(0,H.jsx)(z,{})]})}}),(e===`Run`&&(0,H.jsx)(Pt2,{index:t}))]})},"
        "Dt=({deploymentWithFlow:e})=>",
        1,
    )

    path.write_text(text, encoding="utf-8", newline="")
    print(f"  + UI parameters field: {path.relative_to(APP_ROOT)}")
    return True


def patch_ui() -> int:
    changed = 0
    for path in sorted(PREFECT_DIR.glob(UI_GLOB)):
        if patch_ui_bundle(path):
            changed += 1
    if not changed:
        print("  = UI bundle already patched or not found")
    return changed


def patch_all() -> int:
    if not PREFECT_DIR.is_dir():
        print(f"error: bundled Prefect not found at {PREFECT_DIR}", file=sys.stderr)
        return 2

    print("patching bundled Prefect runtime ...")
    patch_user_templates()
    patch_run_deployment_filters()
    patch_ui()
    print("done")
    return 0


if __name__ == "__main__":
    raise SystemExit(patch_all())
