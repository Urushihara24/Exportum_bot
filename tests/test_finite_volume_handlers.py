"""Offline checks for grain-volume entry; no Telegram or persistence."""

import ast
import unittest
from math import isfinite
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

RUNTIME = Path(__file__).resolve().parents[1] / "main.py"
HANDLERS = {
    "add_batch_volume": ("AddBatch", "price"),
    "create_pull_volume": ("CreatePullStatesGroup", "price"),
    "logistic_volume": ("LogisticStatesGroup", "desired_price"),
}


class VolumeHandlersTest(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        tree = ast.parse(RUNTIME.read_text(encoding="utf-8"), filename=str(RUNTIME))
        cls.handlers = {
            node.name: node for node in tree.body
            if isinstance(node, ast.AsyncFunctionDef) and node.name in HANDLERS
        }
        if cls.handlers.keys() != HANDLERS.keys():
            raise AssertionError("Expected volume handlers were not found")

    async def invoke(self, name, value):
        # Compile only the named handler: importing main would initialize the bot.
        handler = self.handlers[name]
        handler.decorator_list = []
        mod = ast.Module(body=[handler], type_ignores=[])
        next_step = AsyncMock()
        group, field = HANDLERS[name]
        namespace = {
            "types": SimpleNamespace(Message=object),
            "FSMContext": object,
            "isfinite": isfinite,
            group: SimpleNamespace(**{field: SimpleNamespace(set=next_step)}),
        }
        exec(compile(mod, str(RUNTIME), "exec"), namespace)
        answer = AsyncMock()
        update = AsyncMock()
        await namespace[name](
            SimpleNamespace(text=value, answer=answer),
            SimpleNamespace(update_data=update),
        )
        return answer, update, next_step

    async def test_invalid_volumes_are_rejected_without_advancing(self):
        for name in HANDLERS:
            for value in ("nan", "inf", "-inf", "1e999", "0", "-2", "abc"):
                with self.subTest(handler=name, volume=value):
                    answer, update, next_step = await self.invoke(name, value)
                    update.assert_not_awaited()
                    next_step.assert_not_awaited()
                    answer.assert_awaited_once()
                    self.assertTrue(answer.await_args.args[0].startswith("❌"))

    async def test_valid_integer_and_comma_decimal_advance(self):
        for name in HANDLERS:
            for value, expected in (("10", 10.0), ("12,5", 12.5)):
                with self.subTest(handler=name, volume=value):
                    answer, update, next_step = await self.invoke(name, value)
                    update.assert_awaited_once_with(volume=expected)
                    next_step.assert_awaited_once()
                    answer.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
