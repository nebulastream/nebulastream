# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The random numbers of K_mat's ICP (milestone M3). His code draws them with tf.random.uniform and tf.random.normal, whose
streams a port cannot reproduce. record_m3.py replaces these two calls in his ICP module with this generator, and the
port draws from it in the same order, so both see the same numbers. Plain Python, the same in CPython and Codon: a 31-bit
LCG (products stay below 2**62), 24 bits per float32 uniform, Box-Muller for the normal, and TensorFlow's float32 formulas
for the scaling."""

import math

import numpy as np


class Stream:
    state: int

    def __init__(self, seed: int):
        self.state = seed % 2147483648

    def _next24(self) -> int:
        self.state = (self.state * 1103515245 + 12345) % 2147483648
        return self.state >> 7

    def unit(self) -> float:
        """A uniform value in [0, 1), exact in float32."""
        return float(self._next24()) / 16777216.0

    def uniform(self, count: int, minval, maxval):
        """tf.random.uniform: rnd * (maxval - minval) + minval in float32. minval and maxval are float32 arrays of count
        values (broadcast by the caller)."""
        out = np.zeros(count, dtype=np.float32)
        for i in range(count):
            span = np.float32(maxval[i] - minval[i])
            out[i] = np.float32(np.float32(np.float32(self.unit()) * span) + minval[i])
        return out

    def normal(self, count: int, mean, stddev):
        """tf.random.normal: rnd * stddev + mean in float32; rnd by Box-Muller from two uniforms, in float64."""
        out = np.zeros(count, dtype=np.float32)
        for i in range(count):
            u1 = (float(self._next24()) + 0.5) / 16777216.0
            u2 = self.unit()
            z = np.float32(math.sqrt(-2.0 * math.log(u1)) * math.cos(2.0 * math.pi * u2))
            out[i] = np.float32(np.float32(z * stddev[i]) + mean[i])
        return out
