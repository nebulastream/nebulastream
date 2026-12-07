# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The pygame window: the workload's frame, and beside it a panel with what the engine found."""

from __future__ import annotations

import os
from typing import Any, Sequence

import numpy as np



def draw_box(img: np.ndarray, x0: float, y0: float, x1: float, y1: float, color: tuple[int, int, int], thickness: int = 1) -> None:
    """A rectangle outline, clipped to the image."""
    h, w = img.shape[:2]
    xa, ya, xb, yb = int(round(x0)), int(round(y0)), int(round(x1)), int(round(y1))
    for t in range(thickness):
        xa_, ya_, xb_, yb_ = xa - t, ya - t, xb + t, yb + t
        if 0 <= ya_ < h:
            img[ya_, max(0, xa_):min(w, xb_ + 1)] = color
        if 0 <= yb_ < h:
            img[yb_, max(0, xa_):min(w, xb_ + 1)] = color
        if 0 <= xa_ < w:
            img[max(0, ya_):min(h, yb_ + 1), xa_] = color
        if 0 <= xb_ < w:
            img[max(0, ya_):min(h, yb_ + 1), xb_] = color


class Viewer:
    """The pygame window: the workload's frame (exactly the frame that is encoded and sent) and the engine's panel beside it."""

    TEXT_H = 150

    def __init__(self, geo: Any, show_panel: bool, title: str):
        os.environ.setdefault("PYGAME_HIDE_SUPPORT_PROMPT", "1")
        import pygame

        self.pg = pygame
        pygame.init()
        pygame.display.set_caption(title)
        self.geo = geo
        self.show_panel = show_panel
        self.font = pygame.font.Font(None, 20)
        self.screen = None
        self._resize()

    def _resize(self) -> None:
        w = self.geo.width * (2 if self.show_panel else 1)
        self.screen = self.pg.display.set_mode((w, self.geo.height + self.TEXT_H))

    def toggle_panel(self) -> None:
        self.show_panel = not self.show_panel
        self._resize()

    def events(self) -> list[Any]:
        return self.pg.event.get()

    def _blit(self, img: np.ndarray, x: int) -> None:
        rgb = np.ascontiguousarray(img[:, :, ::-1])
        surf = self.pg.image.frombuffer(rgb.tobytes(), (img.shape[1], img.shape[0]), "RGB")
        self.screen.blit(surf, (x, 0))

    def show(self, game: np.ndarray, panel: np.ndarray | None, lines: Sequence[str], help_line: str) -> None:
        self.screen.fill((12, 12, 12))
        self._blit(game, 0)
        if self.show_panel and panel is not None:
            self._blit(panel, self.geo.width)
        y = self.geo.height + 6
        for line in [help_line, *lines][: self.TEXT_H // 18]:
            self.screen.blit(self.font.render(line, True, (220, 220, 220)), (8, y))
            y += 18
        self.pg.display.flip()

    def close(self) -> None:
        self.pg.quit()
