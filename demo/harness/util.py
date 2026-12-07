# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Small helpers: a log function per component, percentiles."""

from __future__ import annotations

import sys
from typing import Callable, Sequence

import numpy as np


def logger(tag: str) -> Callable[..., None]:
    """A log function that prefixes every line with [tag], so that the log shows who says what (the workload, an engine)."""

    def log(*parts: object) -> None:
        print(f"[{tag}]", *parts, file=sys.stderr, flush=True)

    return log


def percentile(values: Sequence[float], q: float) -> float | None:
    return float(np.percentile(np.asarray(values, dtype=float), q)) if values else None
