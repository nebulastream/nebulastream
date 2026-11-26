# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""UDFs over the frames of the Video source: IMAGE holds the pixels row after row (HEIGHT * WIDTH * channels bytes)."""


def bright(image):
    """1 if the mean pixel value is above the middle of the range, else 0."""
    total = 0
    for value in image:
        total += value
    return 1 if total > 127 * len(image) else 0


def byte_length(image):
    return len(image)
