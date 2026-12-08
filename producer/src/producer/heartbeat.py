"""Batimento do producer: um arquivo pequeno que diz que o processo esta vivo e
quando chegou o ultimo frame do Jetstream.

Sem ele, "parou de chegar post" nao distingue o producer caido do Jetstream
mudo. So contadores e horarios: nenhum conteudo de post entra aqui.
"""

import contextlib
import json
import logging
import os
import time

logger = logging.getLogger("producer")

EVERY_S = 10.0


class Heartbeat:
    """Grava no maximo uma vez a cada EVERY_S; caminho vazio desliga."""

    def __init__(self, path: str, every_s: float = EVERY_S, clock=time.time) -> None:
        self.path = path
        self.every_s = every_s
        self.clock = clock
        self.started_at = clock()
        self.last_frame_at: float | None = None
        self._last_write: float | None = None

    def frame(self) -> None:
        self.last_frame_at = self.clock()

    def beat(self, stats) -> bool:
        now = self.clock()
        if not self.path:
            return False
        if self._last_write is not None and now - self._last_write < self.every_s:
            return False
        self._last_write = now
        tmp = f"{self.path}.tmp"
        try:
            os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
            with open(tmp, "w", encoding="utf-8") as handle:
                json.dump(
                    {
                        "updated_at": now,
                        "started_at": self.started_at,
                        "last_frame_at": self.last_frame_at,
                        "received": stats.received,
                        "published": stats.published,
                    },
                    handle,
                )
            os.replace(tmp, self.path)
        except OSError as exc:  # disco cheio nao pode parar a ingestao
            logger.warning("heartbeat_failed: %s", exc)
            with contextlib.suppress(OSError):
                os.unlink(tmp)
            return False
        return True
