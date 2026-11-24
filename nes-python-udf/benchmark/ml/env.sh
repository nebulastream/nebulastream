# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Source this file. ML_PYTHON runs the CPython of the ML suite (reference of the verbatim cases, prepare.py): uv makes the
# environment on first use and caches it; nothing is installed. Models and the Hugging Face cache are kept in ML_MODELS.
export ML_MODELS=${ML_MODELS:-/data-ssd/lukas/nes-ml-models}
export HF_HOME=$ML_MODELS/hf-cache
export ML_PYTHON="uv run --python 3.12 --index https://download.pytorch.org/whl/cpu --index-strategy unsafe-best-match \
--with torch==2.15.0 --with transformers==5.24.1 --with onnx==1.23.2 --with onnxruntime==1.32.0 --with timm==1.0.31 \
--with pillow --with scikit-learn==1.9.1 --with pandas==2.3.3 --with sentence-transformers==6.3.0 --with skl2onnx --with soundfile --with librosa --with numpy python"
